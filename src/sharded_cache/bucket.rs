//! The table's buckets: ten slots of tags and handles in one cache line.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use crate::sharded_arena::advise_huge_pages;

use super::zeroed::zeroed_slice;

pub(super) const SLOTS: usize = 10;
/// Slots whose tags fill a bucket's tag word; the rest are in its meta word.
pub(super) const WORD_SLOTS: usize = 8;
pub(super) const TAG_MASK: u64 = 0xff;
/// The meta word's count of keys that probed past the bucket.
const OVERFLOW_SHIFT: u32 = 16;
pub(super) const OVERFLOW_MAX: u64 = 0xff;
/// The meta word marks a key living in its alternate bucket at this bit
/// plus its slot.
pub(super) const DISPLACED_SHIFT: usize = 24;
/// The meta word holds the placement counts of the slots past `WORD_SLOTS`
/// from this bit.
pub(super) const META_GENERATION_SHIFT: usize = 40;
/// Meta bits a clear keeps: placement counts.
pub(super) const META_GENERATIONS: u64 = 0xffff << META_GENERATION_SHIFT;

pub(super) const BYTE_ONES: u64 = 0x0101_0101_0101_0101;
/// High bits of a word's bytes.
const BYTE_HIGH_BITS: u64 = 0x8080_8080_8080_8080;
/// High bits of the meta word's two tag bytes.
pub(super) const META_TAG_HIGH_BITS: u64 = 0x8080;

/// Ten slots in one cache line. Writers store to the tag and meta words
/// with release, as readers acquire both, and only under the shard lock.
#[repr(C, align(64))]
pub(super) struct Bucket {
    /// Tag bytes for slots 0 to 7; zero marks an empty slot.
    pub(super) tags: AtomicU64,
    /// Tag bytes for slots 8 and 9, then the count of keys that probed past
    /// this bucket. Writers also keep here a bit per slot set while its key
    /// lives in its alternate bucket, and slots 8 and 9's placement counts.
    pub(super) meta: AtomicU64,
    pub(super) handles: [AtomicU32; SLOTS],
    /// A byte per slot 0 to 7 counting its placements, so a main-queue
    /// record of a slot can tell its key from a later one. Only writers use
    /// it.
    pub(super) generations: AtomicU64,
}

impl Bucket {
    /// Puts `handle` in `slot` and returns the handle it held. Requires the
    /// shard lock, under which writers make every change to a handle: the
    /// load sees the current handle, and the lock orders the entry it names
    /// before this writer. Readers acquire the entry `handle` names through
    /// the release store. Readers still holding the old handle are covered
    /// by the writer's pin, as for any unpublication, so a swap's
    /// read-modify-write would buy nothing.
    #[inline]
    pub(super) fn exchange(&self, slot: usize, handle: u32) -> u32 {
        let current = &self.handles[slot];
        let previous = current.load(Ordering::Relaxed);
        current.store(handle, Ordering::Release);
        previous
    }

    /// The word holding `slot`'s tag, and the tag's shift in it.
    #[inline]
    pub(super) fn tag_word(&self, slot: usize) -> (&AtomicU64, usize) {
        if slot < WORD_SLOTS {
            (&self.tags, slot * 8)
        } else {
            (&self.meta, (slot - WORD_SLOTS) * 8)
        }
    }

    /// `slot`'s tag. Requires the shard lock.
    #[inline]
    pub(super) fn tag(&self, slot: usize) -> u8 {
        let (word, shift) = self.tag_word(slot);
        (word.load(Ordering::Relaxed) >> shift).to_le_bytes()[0]
    }

    /// `slot`'s placement count. Requires the shard lock.
    #[inline]
    pub(super) fn generation(&self, slot: usize) -> u8 {
        let word = if slot < WORD_SLOTS {
            self.generations.load(Ordering::Relaxed) >> (slot * 8)
        } else {
            self.meta.load(Ordering::Relaxed) >> (META_GENERATION_SHIFT + (slot - WORD_SLOTS) * 8)
        };
        word.to_le_bytes()[0]
    }

    /// Whether the key in `slot` lives in its alternate bucket.
    #[inline]
    pub(super) fn is_displaced(&self, slot: usize) -> bool {
        self.meta.load(Ordering::Relaxed) >> (DISPLACED_SHIFT + slot) & 1 != 0
    }

    /// The lowest empty slot. Requires the shard lock.
    #[inline]
    pub(super) fn empty_slot(&self) -> Option<usize> {
        // The lowest flag of `zero_tag_bytes` is always exact.
        let empty = zero_tag_bytes(self.tags.load(Ordering::Relaxed));
        if empty != 0 {
            return Some(empty.trailing_zeros() as usize / 8);
        }
        let empty = zero_tag_bytes(self.meta.load(Ordering::Relaxed)) & META_TAG_HIGH_BITS;
        (empty != 0).then(|| WORD_SLOTS + empty.trailing_zeros() as usize / 8)
    }

    /// Adds `delta` to the count of keys that probed past this bucket. A
    /// saturated count stays saturated: lookups past it are only slower,
    /// never wrong. Requires the shard lock.
    #[inline]
    pub(super) fn add_overflow(&self, delta: i8) {
        let meta = self.meta.load(Ordering::Relaxed);
        let count = overflow(meta);
        debug_assert!(
            delta > 0 || count != 0,
            "a key in its alternate is counted at home"
        );
        if count < OVERFLOW_MAX {
            let count = count.wrapping_add_signed(i64::from(delta)) & OVERFLOW_MAX;
            self.meta.store(
                meta & !(OVERFLOW_MAX << OVERFLOW_SHIFT) | count << OVERFLOW_SHIFT,
                Ordering::Release,
            );
        }
    }
}

/// Flags bytes of `word` that are zero in their high bit. The lowest flag is
/// exact; a borrow can also flag a 0x01 byte above a zero byte, which callers
/// tolerate: a candidate tag is checked against the entry's key, and only the
/// lowest empty slot is used.
#[inline]
pub(super) const fn zero_tag_bytes(word: u64) -> u64 {
    word.wrapping_sub(BYTE_ONES) & !word & BYTE_HIGH_BITS
}

/// A meta word's count of keys that probed past its bucket.
#[inline]
pub(super) const fn overflow(meta: u64) -> u64 {
    meta >> OVERFLOW_SHIFT & OVERFLOW_MAX
}

/// A table of `buckets` empty buckets. Zeroed memory is an empty table, so
/// a large one comes straight from the kernel, untouched until written,
/// and is advised for huge pages before its first write.
#[allow(unsafe_code, reason = "an all-zero bucket is empty")]
pub(super) fn empty_table(buckets: usize) -> Box<[Bucket]> {
    // SAFETY: a bucket is atomics and arrays of them, valid as all-zero
    // bits, and zero tags and handles mark every slot empty.
    let table = unsafe { zeroed_slice::<Bucket>(buckets) };
    advise_huge_pages(table.as_ptr().cast(), size_of_val(&*table));
    table
}

/// A slot tag: bits 32 to 39 of the hash, never zero. The shard and the home
/// bucket come from products that mix every hash bit, so keys that share
/// both still differ in their tags if the hasher spreads these bits.
#[inline]
pub(super) fn tag(hash: u64) -> u8 {
    (hash >> 32).to_le_bytes()[0].max(1)
}
