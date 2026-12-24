//! A shard's table: which two buckets a key may be in, and how entries enter,
//! move between, and leave them.

use crate::bucket::{Bucket, SLOTS};
use crate::entry::Entry;
use crate::sync::{ATTEMPTS, AtomicU64, pause};

/// The shared part of a shard: its buckets, and the words of its entries.
#[derive(Clone, Copy)]
pub(crate) struct Table<'a> {
    pub(crate) buckets: &'a [Bucket],
    pub(crate) region: &'a [AtomicU64],
}

/// A slot of the table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Slot {
    bucket: usize,
    index: usize,
}

/// A key's home bucket and its tag.
#[derive(Clone, Copy)]
struct Probe {
    home: usize,
    tag: u8,
}

/// What a lookup found: the result of reading the entry, or the version of
/// the home bucket at which the key was absent.
pub(crate) enum Search<R> {
    Found(R),
    Absent(u64),
}

/// `bits`, taken as a fraction of 2^32, of `length`.
#[inline]
fn scale(bits: u64, length: usize) -> usize {
    let length = u64::try_from(length).unwrap_or(0);
    usize::try_from((bits & 0xffff_ffff).wrapping_mul(length) >> 32).unwrap_or(0)
}

impl<'a> Table<'a> {
    /// The home is taken from the high half of a multiply that every hash bit
    /// reaches, and the tag from below it.
    #[inline]
    fn probe(&self, hash: u64) -> Probe {
        let mixed = hash.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let [_, _, _, _, tag, ..] = mixed.to_be_bytes();
        Probe {
            home: scale(mixed >> 32, self.buckets.len()),
            tag: tag.max(1),
        }
    }

    /// How far a tag's other bucket is: from the tag alone, so the other
    /// bucket of an entry is known without reading its key.
    #[inline]
    fn offset(&self, tag: u8) -> usize {
        let others = self.buckets.len().saturating_sub(1);
        scale(u64::from(tag).wrapping_mul(0x9e37_79b9), others).wrapping_add(1)
    }

    #[inline]
    fn alternate(&self, probe: Probe) -> usize {
        let bucket = probe.home.wrapping_add(self.offset(probe.tag));
        bucket.checked_sub(self.buckets.len()).unwrap_or(bucket)
    }

    /// The home of an entry with `tag` that lives in its other bucket.
    fn home_of_displaced(&self, bucket: usize, tag: u8) -> usize {
        let offset = self.offset(tag);
        bucket
            .checked_sub(offset)
            .unwrap_or_else(|| bucket.wrapping_add(self.buckets.len()).wrapping_sub(offset))
    }

    /// Looks `key` up without a lock, and returns what `read` returned for
    /// its entry, called again whenever a writer got in the way. With `mark`,
    /// a found entry counts as read. `None` after too many such calls.
    #[inline]
    pub(crate) fn search<R>(
        &self,
        hash: u64,
        key: &[u8],
        mark: bool,
        mut read: impl FnMut(Entry<'_>) -> R,
    ) -> Option<Search<R>> {
        let probe = self.probe(hash);
        let home = self.buckets.get(probe.home)?;
        let (found, version) = self.search_bucket(home, probe.tag, key, mark, &mut read)?;
        if let Some(found) = found {
            return Some(Search::Found(found));
        }
        if !home.overflows() {
            return Some(Search::Absent(version));
        }
        let other = self.buckets.get(self.alternate(probe))?;
        let (found, _) = self.search_bucket(other, probe.tag, key, mark, &mut read)?;
        Some(found.map_or(Search::Absent(version), Search::Found))
    }

    #[inline]
    fn search_bucket<R>(
        &self,
        bucket: &Bucket,
        tag: u8,
        key: &[u8],
        mark: bool,
        read: &mut impl FnMut(Entry<'_>) -> R,
    ) -> Option<(Option<R>, u64)> {
        for _ in 0..ATTEMPTS {
            let Some(version) = bucket.version() else {
                pause();
                continue;
            };
            if let Ok(found) = self.search_once(bucket, version, tag, key, mark, read) {
                return Some((found, version));
            }
        }
        None
    }

    /// One pass over a bucket. An error if it changed meanwhile.
    #[inline]
    fn search_once<R>(
        &self,
        bucket: &Bucket,
        version: u64,
        tag: u8,
        key: &[u8],
        mark: bool,
        read: &mut impl FnMut(Entry<'_>) -> R,
    ) -> Result<Option<R>, ()> {
        for slot in bucket.matching(tag) {
            let found = Entry::read_of(self.region, bucket.place(slot), key).map(&mut *read);
            if !bucket.is_still(version) {
                return Err(());
            }
            if mark && found.is_some() {
                bucket.mark(slot);
            }
            if found.is_some() {
                return Ok(found);
            }
        }
        Ok(None)
    }

    // What follows is for the writer that holds the shard's lock.

    #[inline]
    fn bucket(&self, slot: Slot) -> Option<&'a Bucket> {
        self.buckets.get(slot.bucket)
    }

    /// The slot of the key's entry.
    pub(crate) fn find(&self, hash: u64, key: &[u8]) -> Option<Slot> {
        self.find_by(hash, |bucket, index| {
            Entry::read_of(self.region, bucket.place(index), key).is_some()
        })
    }

    /// The slot of the entry at `place`, whose key hashes to `hash`.
    pub(crate) fn find_place(&self, hash: u64, place: usize) -> Option<Slot> {
        self.find_by(hash, |bucket, index| bucket.place(index) == place)
    }

    fn find_by(&self, hash: u64, is_it: impl Fn(&Bucket, usize) -> bool) -> Option<Slot> {
        let probe = self.probe(hash);
        let home = self.buckets.get(probe.home)?;
        if let Some(index) = home.matching(probe.tag).find(|index| is_it(home, *index)) {
            return Some(Slot {
                bucket: probe.home,
                index,
            });
        }
        if !home.overflows() {
            return None;
        }
        let other = self.alternate(probe);
        let bucket = self.buckets.get(other)?;
        let index = bucket
            .matching(probe.tag)
            .find(|index| is_it(bucket, *index))?;
        Some(Slot {
            bucket: other,
            index,
        })
    }

    /// Loads the home bucket of a hash, so that the loads of several run at
    /// once. The result only keeps the load from being dropped.
    #[inline]
    pub(crate) fn touch(&self, hash: u64) -> bool {
        self.buckets
            .get(self.probe(hash).home)
            .is_some_and(Bucket::overflows)
    }

    /// The entry a slot points at, and where it starts.
    pub(crate) fn entry(&self, slot: Slot) -> Option<(usize, Entry<'a>)> {
        let place = self.bucket(slot)?.place(slot.index);
        Some((place, Entry::read(self.region, place)?))
    }

    /// Runs `change` on the words of the slot's entry. Readers of the bucket
    /// start over.
    pub(crate) fn change<R>(&self, slot: Slot, change: impl FnOnce() -> R) -> Option<R> {
        Some(self.bucket(slot)?.change(change))
    }

    /// Points the slot at `place`. Only inside [`Table::change`].
    pub(crate) fn set_place(&self, slot: Slot, place: usize) {
        if let Some(bucket) = self.bucket(slot) {
            bucket.set_place(slot.index, place);
        }
    }

    pub(crate) fn unmark(&self, slot: Slot) -> bool {
        self.bucket(slot)
            .is_some_and(|bucket| bucket.unmark(slot.index))
    }

    pub(crate) fn clear_marks(&self, slot: Slot) {
        if let Some(bucket) = self.bucket(slot) {
            bucket.clear_marks(slot.index);
        }
    }

    pub(crate) fn marks(&self, slot: Slot) -> u32 {
        self.bucket(slot)
            .map_or(0, |bucket| bucket.marks(slot.index))
    }

    /// The home bucket's version, which every entering or leaving entry of
    /// that home changes.
    pub(crate) fn home_version(&self, hash: u64) -> Option<u64> {
        self.buckets.get(self.probe(hash).home)?.version()
    }

    /// Outdates every absence a reader saw for keys of this home.
    pub(crate) fn turn_home(&self, hash: u64) {
        if let Some(home) = self.buckets.get(self.probe(hash).home) {
            home.turn();
        }
    }

    /// Lists the entry at `place` in one of its two buckets, if either has
    /// room or an entry of its home can move to the other of its own.
    pub(crate) fn enter(&self, hash: u64, place: usize) -> Option<Slot> {
        let probe = self.probe(hash);
        let home = self.buckets.get(probe.home)?;
        if let Some(index) = home.empty_slot() {
            home.enter(index, probe.tag, place, false);
            home.turn();
            return Some(Slot {
                bucket: probe.home,
                index,
            });
        }
        let other = self.alternate(probe);
        let bucket = self.buckets.get(other)?;
        if let Some(index) = bucket.empty_slot() {
            home.count_overflow(true);
            bucket.enter(index, probe.tag, place, true);
            home.turn();
            return Some(Slot {
                bucket: other,
                index,
            });
        }
        let index = (0..SLOTS).find(|index| self.relocate(probe.home, *index))?;
        home.enter(index, probe.tag, place, false);
        home.turn();
        Some(Slot {
            bucket: probe.home,
            index,
        })
    }

    /// Moves an entry from its home to its other bucket, if that has room.
    /// The entry is listed there before it leaves here, and never moves back,
    /// so a reader always finds it.
    fn relocate(&self, bucket: usize, index: usize) -> bool {
        self.try_relocate(bucket, index).is_some()
    }

    fn try_relocate(&self, bucket: usize, index: usize) -> Option<()> {
        let from = self.buckets.get(bucket)?;
        if from.is_displaced(index) {
            return None;
        }
        let tag = from.tag(index);
        let to = self
            .buckets
            .get(self.alternate(Probe { home: bucket, tag }))?;
        let free = to.empty_slot()?;
        from.count_overflow(true);
        to.enter(free, tag, from.place(index), true);
        to.set_marks(free, from.marks(index));
        from.leave(index);
        Some(())
    }

    /// The slot to give up when neither bucket of a key has room: one of its
    /// home, the first with the fewest marks.
    pub(crate) fn crowded(&self, hash: u64) -> Option<Slot> {
        let bucket = self.probe(hash).home;
        let home = self.buckets.get(bucket)?;
        let index = (0..SLOTS).min_by_key(|index| home.marks(*index))?;
        Some(Slot { bucket, index })
    }

    /// Empties a slot. Its entry's words may be reused at once: readers that
    /// were copying them start over.
    pub(crate) fn leave(&self, slot: Slot) {
        let Some(bucket) = self.bucket(slot) else {
            return;
        };
        let tag = bucket.tag(slot.index);
        if bucket.leave(slot.index)
            && let Some(home) = self.buckets.get(self.home_of_displaced(slot.bucket, tag))
        {
            home.count_overflow(false);
        }
    }

    /// The occupied slots of one bucket.
    pub(crate) fn slots_of(&self, bucket: usize) -> impl Iterator<Item = Slot> + use<'a> {
        let tags = self.buckets.get(bucket);
        (0..SLOTS)
            .filter(move |index| tags.is_some_and(|tags| tags.tag(*index) != 0))
            .map(move |index| Slot { bucket, index })
    }
}
