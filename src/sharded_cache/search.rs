//! Finding a key's slot: its two candidate buckets and the lock-free search
//! of them.

use std::sync::atomic::Ordering;

use crate::sharded_arena::OVERFLOW_HANDLE;

use super::bucket::{
    BYTE_ONES, Bucket, META_TAG_HIGH_BITS, SLOTS, WORD_SLOTS, overflow, tag, zero_tag_bytes,
};
use super::convert::to_index;
use super::entry::Handle;
#[cfg(test)]
use super::probes::{AFTER_META_LOAD, AFTER_TAGS_LOAD, BETWEEN_BUCKETS};
use super::shard::ShardView;

/// A lookup reached an overflow handle with its key's tag.
pub(super) struct Overflowed;

/// A found key's slot index and handle.
type Found<T> = (usize, Handle<T>);

impl<T> ShardView<'_, T> {
    #[inline]
    pub(super) fn bucket(&self, slot: usize) -> &Bucket {
        &self.buckets[slot / SLOTS]
    }

    /// Multiply-shift range reduction of 32 bits: the table need not be a
    /// power of two.
    #[inline]
    fn reduce(&self, bits: u64) -> usize {
        let scaled = ((bits & 0xffff_ffff) * self.buckets.len() as u64) >> 32;
        to_index(scaled)
    }

    /// One multiply spreads every hash bit into the high half that picks
    /// the home: for some seeds the fast hasher's low half alone clusters.
    #[inline]
    pub(super) fn home(&self, hash: u64) -> usize {
        self.reduce(hash.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 32)
    }

    /// How far past its home a key with `tag` has its alternate: one to
    /// one less than the bucket count, so the two always differ.
    #[inline]
    fn offset(&self, tag: u8) -> usize {
        // Multiples of 2^32 / phi spread the tags evenly over the range.
        let spread = (u64::from(tag) * 0x9e37_79b9) & 0xffff_ffff;
        let scaled = (spread * (self.buckets.len() as u64 - 1)) >> 32;
        1 + to_index(scaled)
    }

    #[inline]
    pub(super) fn alternate(&self, home: usize, tag: u8) -> usize {
        let alternate = home + self.offset(tag);
        if alternate >= self.buckets.len() {
            alternate - self.buckets.len()
        } else {
            alternate
        }
    }

    /// The home of a key with `tag` that lives in its alternate, `bucket`.
    #[inline]
    pub(super) fn displaced_home(&self, bucket: usize, tag: u8) -> usize {
        let offset = self.offset(tag);
        if bucket >= offset {
            bucket - offset
        } else {
            bucket + self.buckets.len() - offset
        }
    }

    /// The two buckets a key may live in: its home and an alternate, so a
    /// full region never chains into the next and displacement cannot grow.
    /// The alternate lies its tag's offset past the home, so a resident's
    /// other bucket follows from its slot without reading its key.
    /// Lookups reach the alternate only after the home misses.
    #[inline]
    pub(super) fn candidates(&self, hash: u64) -> (usize, usize) {
        let home = self.home(hash);
        (home, self.alternate(home, tag(hash)))
    }

    /// Finds the slot whose handle `matches` in the key's home bucket, then
    /// in its alternate if any key from that home lives in its alternate.
    /// Lock-free; decodes overflow handles, for writers.
    #[allow(
        clippy::inline_always,
        reason = "with `insert_many` as a second caller of the insert body, it stayed out of line"
    )]
    #[inline(always)]
    pub(super) fn find(
        &self,
        hash: u64,
        matches: impl FnMut(Handle<T>) -> bool,
    ) -> Option<(usize, Handle<T>)> {
        let found = self.search::<true>(hash, matches);
        debug_assert!(
            found.is_ok(),
            "a search that decodes overflow handles never gives up on one"
        );
        found.unwrap_or_default()
    }

    /// As [`Self::find`], but gives up on reaching an overflow handle with
    /// the key's tag; the caller then searches again with `find`. Readers
    /// use it: decoding an overflow handle within the lookup, though no
    /// such handle exists while the region has room, made the compiler lay
    /// out `get` so that resident hits at 1,000,000 entries ran 23% slower
    /// on Apple Silicon.
    #[inline]
    pub(super) fn find_in_region(
        &self,
        hash: u64,
        matches: impl FnMut(Handle<T>) -> bool,
    ) -> Result<Option<Found<T>>, Overflowed> {
        self.search::<false>(hash, matches)
    }

    #[allow(
        clippy::inline_always,
        reason = "out of line, its call passed the view and the found entry through memory"
    )]
    #[inline(always)]
    fn search<const DECODE_OVERFLOW: bool>(
        &self,
        hash: u64,
        mut matches: impl FnMut(Handle<T>) -> bool,
    ) -> Result<Option<Found<T>>, Overflowed> {
        let tag = tag(hash);
        let home = self.home(hash);
        let (found, mut meta, passed) = self.find_in::<DECODE_OVERFLOW>(home, tag, &mut matches)?;
        if found.is_some() {
            return Ok(found);
        }
        if passed {
            // The key may have left the slot since the load of `meta`, whose
            // count then predates its move to the alternate. The slot's
            // handle was acquired, so a load after it does not.
            meta = self.buckets[home].meta.load(Ordering::Acquire);
        }
        if overflow(meta) == 0 {
            return Ok(None);
        }
        #[cfg(test)]
        if let Some(between) = BETWEEN_BUCKETS.take() {
            between();
        }
        Ok(self
            .find_in::<DECODE_OVERFLOW>(self.alternate(home, tag), tag, &mut matches)?
            .0)
    }

    /// Finds the slot whose handle `matches` among `bucket`'s slots with
    /// `tag`, and returns the meta word if it loaded it, and whether it
    /// passed over a slot whose tag that word gave. The meta word, with
    /// slots 8 and 9's tags and the overflow count, is acquired only after
    /// slots 0 to 7 miss: a hit there waits on one acquiring load before
    /// its handle's, not two.
    #[allow(
        clippy::inline_always,
        reason = "out of line, its call passed the view and the found entry through memory"
    )]
    #[inline(always)]
    fn find_in<const DECODE_OVERFLOW: bool>(
        &self,
        bucket: usize,
        tag: u8,
        matches: &mut impl FnMut(Handle<T>) -> bool,
    ) -> Result<(Option<Found<T>>, u64, bool), Overflowed> {
        let current = &self.buckets[bucket];
        let pattern = BYTE_ONES * u64::from(tag);
        let tags = current.tags.load(Ordering::Acquire);
        #[cfg(test)]
        if let Some(after) = AFTER_TAGS_LOAD.take() {
            after();
        }
        let candidates = zero_tag_bytes(tags ^ pattern);
        if let Some(found) = self.find_among::<DECODE_OVERFLOW>(bucket, candidates, 0, matches)? {
            return Ok((Some(found), 0, false));
        }
        let meta = current.meta.load(Ordering::Acquire);
        #[cfg(test)]
        if let Some(after) = AFTER_META_LOAD.take() {
            after();
        }
        let candidates = zero_tag_bytes(meta ^ pattern) & META_TAG_HIGH_BITS;
        let found = self.find_among::<DECODE_OVERFLOW>(bucket, candidates, WORD_SLOTS, matches)?;
        Ok((found, meta, candidates != 0))
    }

    /// Finds the slot whose handle `matches` among `candidates`, tag-byte
    /// flags for slots from `first` on.
    #[allow(
        clippy::inline_always,
        reason = "out of line, its call passed the view and the found entry through memory"
    )]
    #[inline(always)]
    fn find_among<const DECODE_OVERFLOW: bool>(
        &self,
        bucket: usize,
        mut candidates: u64,
        first: usize,
        matches: &mut impl FnMut(Handle<T>) -> bool,
    ) -> Result<Option<Found<T>>, Overflowed> {
        let current = &self.buckets[bucket];
        while candidates != 0 {
            let slot = first + candidates.trailing_zeros() as usize / 8;
            candidates &= candidates - 1;
            // Acquire pairs with the release store of a replacement handle,
            // which does not touch the tag words.
            let raw = current.handles[slot].load(Ordering::Acquire);
            if !DECODE_OVERFLOW && raw & OVERFLOW_HANDLE != 0 {
                return Err(Overflowed);
            }
            if raw == 0 {
                continue;
            }
            let handle = self.handle(raw);
            if matches(handle) {
                return Ok(Some((bucket * SLOTS + slot, handle)));
            }
        }
        Ok(None)
    }

    /// The handle `raw`, published in this shard's table.
    #[inline]
    pub(super) fn handle(&self, raw: u32) -> Handle<T> {
        Handle {
            raw,
            slot: self.slots.slot(raw),
        }
    }
}
