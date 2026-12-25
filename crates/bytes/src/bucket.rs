//! One cache line of the table: ten slots, each a tag and the place of an
//! entry, and the version that lets readers check what they copied.
//!
//! Only a writer that holds the shard's lock changes a bucket, apart from the
//! marks, which readers set. The version is odd while an entry of the bucket
//! changes in place, and grows whenever one leaves the bucket. A reader that
//! sees the same even version before and after its copy has copied an entry
//! that was there, unchanged, the whole time.
//!
//! The version's high part counts arrivals: keys of this home that entered the
//! cache, or that a writer removed or tried to. A reader that found a key
//! absent, and later the same count, knows that the key was absent all along.

use std::array;
use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};

use crate::sync::{AtomicU32, AtomicU64, fence};

pub(crate) const SLOTS: usize = 10;
const WORD_SLOTS: usize = 8;

/// The place of no entry: past the end of every region.
const NOWHERE: u32 = u32::MAX;

const ONES: u64 = 0x0101_0101_0101_0101;
const HIGH_BITS: u64 = 0x8080_8080_8080_8080;

// The `more` word: the last two slots' tags, then one bit for each slot whose
// entry's home is another bucket, then how many entries whose home is this
// bucket live in another.
const MORE_TAGS: u32 = 0xffff;
const DISPLACED_SHIFT: usize = 16;
const OVERFLOW_ONE: u32 = 1 << 26;

/// The arrivals start at this bit of the version. The bits below count the
/// other changes, and spill into the arrivals once in half a million, which
/// can only make an absence look outdated.
const ARRIVALS_SHIFT: u32 = 20;

/// A slot's marks: none, one (`0b01`), or two (`0b10` or `0b11`).
const MARKS: u32 = 0b11;

#[repr(C, align(64))]
pub(crate) struct Bucket {
    version: AtomicU64,
    tags: AtomicU64,
    places: [AtomicU32; SLOTS],
    marks: AtomicU32,
    more: AtomicU32,
}

/// The slots whose tag matched, plus rarely one that didn't: a set high bit
/// for each, the first eight slots in one word and the last two in the other.
pub(crate) struct Slots {
    first: u64,
    last: u64,
}

impl Iterator for Slots {
    type Item = usize;

    #[inline]
    fn next(&mut self) -> Option<usize> {
        let (word, base) = if self.first != 0 {
            (&mut self.first, 0)
        } else {
            (&mut self.last, WORD_SLOTS)
        };
        if *word == 0 {
            return None;
        }
        let slot = usize::try_from(word.trailing_zeros() >> 3).unwrap_or(0);
        *word &= word.wrapping_sub(1);
        Some(base | slot)
    }
}

/// A high bit for each zero byte, exact up to the first one.
#[inline]
const fn zero_bytes(word: u64) -> u64 {
    word.wrapping_sub(ONES) & !word & HIGH_BITS
}

/// Where a tag lives in its word: the bits before it.
#[inline]
fn tag_shift(slot: usize) -> u32 {
    u32::try_from(slot % WORD_SLOTS).unwrap_or(0) << 3
}

#[inline]
fn mark_shift(slot: usize) -> u32 {
    u32::try_from(slot).unwrap_or(0) << 1
}

impl Bucket {
    pub(crate) fn new() -> Self {
        Self {
            version: AtomicU64::new(0),
            tags: AtomicU64::new(0),
            places: array::from_fn(|_| AtomicU32::new(NOWHERE)),
            marks: AtomicU32::new(0),
            more: AtomicU32::new(0),
        }
    }

    /// The version to check a read against, unless an entry is changing.
    #[inline]
    pub(crate) fn version(&self) -> Option<u64> {
        let version = self.version.load(Acquire);
        (version & 1 == 0).then_some(version)
    }

    /// Whether everything read since [`Bucket::version`] returned `version`
    /// belongs together.
    #[inline]
    pub(crate) fn is_still(&self, version: u64) -> bool {
        // Pairs with the release fence that comes before every change of an
        // entry's words, or the release store that makes it: a reader that saw
        // a changed word sees the version change that came before it.
        fence(Acquire);
        self.version.load(Relaxed) == version
    }

    /// Runs `change`, which rewrites words that readers of this bucket may be
    /// copying, and makes those readers start over.
    pub(crate) fn change<R>(&self, change: impl FnOnce() -> R) -> R {
        let version = self.version.load(Relaxed);
        self.version.store(version.wrapping_add(1), Relaxed);
        fence(Release);
        let result = change();
        self.version.store(version.wrapping_add(2), Release);
        result
    }

    /// Counts an arrival. This outdates every absence seen before.
    pub(crate) fn arrive(&self) {
        self.advance(1 << ARRIVALS_SHIFT);
    }

    /// Makes readers of this bucket start over.
    fn advance(&self, by: u64) {
        let version = self.version.load(Relaxed);
        self.version.store(version.wrapping_add(by), Release);
    }

    /// The arrivals that a version counts.
    #[inline]
    pub(crate) const fn arrivals(version: u64) -> u64 {
        version >> ARRIVALS_SHIFT
    }

    /// The slots that may hold `tag`.
    #[inline]
    pub(crate) fn matching(&self, tag: u8) -> Slots {
        let pattern = ONES.wrapping_mul(u64::from(tag));
        let first = zero_bytes(self.tags.load(Acquire) ^ pattern);
        let more = u64::from(self.more.load(Acquire) & MORE_TAGS);
        let last = zero_bytes((more ^ (pattern & 0xffff)) | !0xffff);
        Slots { first, last }
    }

    pub(crate) fn empty_slot(&self) -> Option<usize> {
        self.matching(0).next()
    }

    pub(crate) fn tag(&self, slot: usize) -> u8 {
        let word = if slot < WORD_SLOTS {
            self.tags.load(Relaxed)
        } else {
            u64::from(self.more.load(Relaxed) & MORE_TAGS)
        };
        let [tag, ..] = (word >> tag_shift(slot)).to_le_bytes();
        tag
    }

    fn set_tag(&self, slot: usize, tag: u8) {
        let shift = tag_shift(slot);
        if slot < WORD_SLOTS {
            let others = self.tags.load(Relaxed) & !(0xff << shift);
            self.tags.store(others | (u64::from(tag) << shift), Release);
        } else {
            let others = self.more.load(Relaxed) & !(0xff << shift);
            self.more.store(others | (u32::from(tag) << shift), Release);
        }
    }

    /// Where the slot's entry starts in the region.
    #[inline]
    pub(crate) fn place(&self, slot: usize) -> usize {
        let place = self
            .places
            .get(slot)
            .map_or(NOWHERE, |place| place.load(Acquire));
        usize::try_from(place).unwrap_or(usize::MAX)
    }

    /// Points a slot at an entry already written at `place`.
    pub(crate) fn set_place(&self, slot: usize, place: usize) {
        if let Some(into) = self.places.get(slot) {
            into.store(u32::try_from(place).unwrap_or(NOWHERE), Release);
        }
    }

    /// Lists an entry in an empty slot.
    pub(crate) fn enter(&self, slot: usize, tag: u8, place: usize, displaced: bool) {
        self.set_place(slot, place);
        if displaced {
            self.more
                .fetch_or(1 << slot.wrapping_add(DISPLACED_SHIFT), Relaxed);
        }
        self.set_tag(slot, tag);
    }

    /// Empties a slot, and returns whether its entry's home is another bucket.
    pub(crate) fn leave(&self, slot: usize) -> bool {
        let displaced = self.is_displaced(slot);
        self.set_tag(slot, 0);
        self.more
            .fetch_and(!(1 << slot.wrapping_add(DISPLACED_SHIFT)), Relaxed);
        self.set_place(slot, usize::MAX);
        self.clear_marks(slot);
        self.advance(2);
        displaced
    }

    pub(crate) fn is_displaced(&self, slot: usize) -> bool {
        self.more.load(Relaxed) >> slot.wrapping_add(DISPLACED_SHIFT) & 1 != 0
    }

    /// Whether an entry whose home is this bucket lives in another.
    #[inline]
    pub(crate) fn overflows(&self) -> bool {
        self.more.load(Acquire) >= OVERFLOW_ONE
    }

    /// Counts an entry that left for, or came back from, another bucket. A
    /// full count stays: readers then always look at the other bucket.
    pub(crate) fn count_overflow(&self, more: bool) {
        let word = self.more.load(Relaxed);
        if word > u32::MAX.wrapping_sub(OVERFLOW_ONE) {
            return;
        }
        let delta = if more {
            OVERFLOW_ONE
        } else {
            OVERFLOW_ONE.wrapping_neg()
        };
        self.more.store(word.wrapping_add(delta), Release);
    }

    /// Notes that the slot's entry was read. Writes only while the marks can
    /// still grow, so a hot bucket's line stays shared between readers.
    #[inline]
    pub(crate) fn mark(&self, slot: usize) {
        let shift = mark_shift(slot);
        let next = match (self.marks.load(Relaxed) >> shift) & MARKS {
            0 => 0b01,
            0b01 => 0b10,
            _ => return,
        };
        self.marks.fetch_or(next << shift, Relaxed);
    }

    /// The slot's marks: at least two if two or more reads were noted.
    pub(crate) fn marks(&self, slot: usize) -> u32 {
        (self.marks.load(Relaxed) >> mark_shift(slot)) & MARKS
    }

    pub(crate) fn clear_marks(&self, slot: usize) {
        self.marks.fetch_and(!(MARKS << mark_shift(slot)), Relaxed);
    }

    /// Takes one mark back, and returns whether there was one.
    pub(crate) fn unmark(&self, slot: usize) -> bool {
        let taken = match self.marks(slot) {
            0 => return false,
            0b01 => 0b01,
            _ => 0b10,
        };
        self.marks.fetch_and(!(taken << mark_shift(slot)), Relaxed);
        true
    }

    pub(crate) fn set_marks(&self, slot: usize, marks: u32) {
        self.marks
            .fetch_or((marks & MARKS) << mark_shift(slot), Relaxed);
    }
}
