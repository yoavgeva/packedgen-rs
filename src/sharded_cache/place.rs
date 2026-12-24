//! Placing keys in the table, moving them between their buckets, and clearing
//! their slots. Every change requires the shard lock.

use std::sync::atomic::Ordering;

use crate::sharded_arena::{OVERFLOW_HANDLE, prefetch, prefetch_write};

use super::bucket::{DISPLACED_SHIFT, META_GENERATION_SHIFT, SLOTS, TAG_MASK, WORD_SLOTS, tag};
use super::entry::Handle;
#[cfg(test)]
use super::probes::{BETWEEN_RELOCATION_STEPS, EVICTION_PREFETCHES};
use super::shard::ShardView;
use super::sketch::SketchCounter;
use super::writer::{LockedShard, ShardWriter};

impl<T> ShardView<'_, T> {
    /// Starts loading the lines every insert of `hash` reads under the shard
    /// lock: the shard's limits, its lock word with the counts and the
    /// probation queue, the filters and the main queue on the next line, and
    /// the key's home bucket. An insert calls it before it pins and fills its
    /// slot, so these misses overlap that work rather than waiting behind
    /// the lock's acquire, which no later load passes.
    #[inline]
    pub(super) fn prefetch_for_insert(&self, hash: u64) {
        prefetch(std::ptr::from_ref(&self.state.limits));
        let lock = std::ptr::from_ref(&self.state.writer).cast::<u8>();
        prefetch_write(lock);
        prefetch(lock.wrapping_add(64));
        prefetch(self.buckets.as_ptr().wrapping_add(self.home(hash)));
    }

    /// Starts loading the lines an insert of `hash` that evicts the next
    /// probationary victim touches: the victim's bucket, entry, and ghost
    /// line, and the new key's home bucket, ghost line, and sketch line,
    /// which it counts in. (The victim's count travels in its probation
    /// record.) Each was
    /// most likely last written on another core, and fetched together their
    /// misses overlap instead of following one another under the lock.
    /// Lines the insert writes are fetched for writing. Inserts call it only
    /// once a new key's lookup has missed in a full shard, so writes that
    /// evict nothing, replacements included, fetch nothing extra.
    #[inline]
    pub(super) fn prefetch_eviction(
        &self,
        writer: &ShardWriter,
        hash: u64,
        counters: [SketchCounter; 2],
    ) {
        #[cfg(test)]
        EVICTION_PREFETCHES.with(|count| count.set(count.get() + 1));
        if let Some(next) = writer.probation.front() {
            let slot = usize::try_from(next.record >> 8).expect("a slot fits usize");
            prefetch_write(self.buckets.as_ptr().wrapping_add(slot / SLOTS));
            // The record may be stale; only a region handle decodes without
            // reading anything.
            if next.handle & OVERFLOW_HANDLE == 0 {
                prefetch(self.slots.slot(next.handle).as_ptr());
            }
            prefetch_write(writer.filters.ghost_line(u64::from(next.hash)));
        }
        prefetch_write(self.buckets.as_ptr().wrapping_add(self.home(hash)));
        prefetch(writer.filters.ghost_line(hash));
        prefetch_write(std::ptr::from_ref(&self.state.sketch.lines[counters[0].0]));
    }

    /// Publishes `handle` in a free slot of the key's home bucket, or else of
    /// its alternate, counting it in the home's overflow first. Returns
    /// `None` when both are full. Requires the shard lock.
    #[inline]
    pub(super) fn place(&self, hash: u64, handle: Handle<T>) -> Option<usize> {
        let (home, alternate) = self.candidates(hash);
        if let Some(slot) = self.place_in(home, tag(hash), handle.raw, false) {
            return Some(slot);
        }
        self.buckets[alternate].empty_slot()?;
        // Counted before lookups can need it. Ten keys per bucket keep the
        // count far below saturation.
        self.buckets[home].add_overflow(1);
        self.place_in(alternate, tag(hash), handle.raw, true)
    }

    /// A main-queue record of `slot`'s current key.
    #[inline]
    pub(super) fn record(&self, slot: usize) -> u32 {
        let generation = self.bucket(slot).generation(slot % SLOTS);
        let slot = u32::try_from(slot).expect("shard slots fit 24 bits");
        (slot << 8) | u32::from(generation)
    }

    /// The slot a main-queue record names, if it still holds the key the
    /// record was made for.
    #[inline]
    pub(super) fn live_record(&self, record: u32) -> Option<usize> {
        let slot = usize::try_from(record >> 8).expect("a slot fits usize");
        self.is_live(record).then_some(slot)
    }

    /// Whether `record`'s slot still holds the key the record was made for,
    /// tested without branching on the answer.
    #[inline]
    pub(super) fn is_live(&self, record: u32) -> bool {
        let slot = usize::try_from(record >> 8).expect("a slot fits usize");
        if slot >= self.buckets.len() * SLOTS {
            return false;
        }
        let bucket = self.bucket(slot);
        (u32::from(bucket.generation(slot % SLOTS)) == record & 0xff)
            & (bucket.handles[slot % SLOTS].load(Ordering::Relaxed) != 0)
    }

    /// Prefetches the bucket of `record`'s slot.
    #[inline]
    pub(super) fn prefetch_record(&self, record: u32) {
        let slot = usize::try_from(record >> 8).expect("a slot fits usize");
        prefetch(self.buckets.as_ptr().wrapping_add(slot / SLOTS));
    }

    /// Moves the key in `slot`, its home, to `alternate`, its alternate
    /// bucket, if that has room, and returns its new slot. The key is
    /// counted in its home's overflow and published in the alternate before
    /// its old slot is cleared, so a lookup that misses it at home finds it
    /// there. Requires the shard lock.
    #[inline]
    fn relocate(&self, slot: usize, alternate: usize) -> Option<usize> {
        self.buckets[alternate].empty_slot()?;
        let current = self.bucket(slot);
        let raw = current.handles[slot % SLOTS].load(Ordering::Relaxed);
        current.add_overflow(1);
        let tag = current.tag(slot % SLOTS);
        let moved_to = self.place_in(alternate, tag, raw, true)?;
        #[cfg(test)]
        if let Some(between) = BETWEEN_RELOCATION_STEPS.take() {
            between();
        }
        let moved = self.clear(slot);
        debug_assert_eq!(moved.raw, raw);
        Some(moved_to)
    }

    /// Frees a slot in the two full buckets `hash` may occupy by moving one
    /// resident key from its home to its alternate, which follows from its
    /// slot: no resident's entry is read. Requires the shard lock.
    ///
    /// Keys never move back home. A lookup searches the home before the
    /// alternate, so a key published at home after the lookup searched
    /// there, and cleared from its alternate before the lookup arrived,
    /// would be missed though resident throughout.
    pub(super) fn relocate_candidate(self, writer: &mut LockedShard<'_>, hash: u64) -> bool {
        let (home, alternate) = self.candidates(hash);
        for slot in [home, alternate]
            .into_iter()
            .flat_map(|bucket| bucket * SLOTS..(bucket + 1) * SLOTS)
        {
            let bucket = self.bucket(slot);
            if bucket.is_displaced(slot % SLOTS) {
                continue;
            }
            let other = self.alternate(slot / SLOTS, bucket.tag(slot % SLOTS));
            if other == home || other == alternate {
                continue;
            }
            if let Some(moved_to) = self.relocate(slot, other) {
                // Its old record no longer matches; a probationary key
                // gains a main record it does not need, which only gives it
                // a second life after probation.
                writer.enter_main(self, self.record(moved_to));
                return true;
            }
        }
        false
    }

    /// Publishes `handle`, of a key with `tag`, in a free slot of `bucket`,
    /// marking whether that is the key's alternate. Returns the slot, or
    /// `None` when `bucket` is full. Requires the shard lock.
    #[inline]
    fn place_in(&self, bucket: usize, tag: u8, handle: u32, displaced: bool) -> Option<usize> {
        let current = &self.buckets[bucket];
        let slot = current.empty_slot()?;
        // The handle first: a reader that sees the tag acquires it.
        current.handles[slot].store(handle, Ordering::Release);
        let generation = u64::from(current.generation(slot).wrapping_add(1));
        let flag = 1 << (DISPLACED_SHIFT + slot);
        let meta = current.meta.load(Ordering::Relaxed);
        let mut placed = meta & !flag | if displaced { flag } else { 0 };
        if slot < WORD_SLOTS {
            let tags = current.tags.load(Ordering::Relaxed);
            current
                .tags
                .store(tags | u64::from(tag) << (slot * 8), Ordering::Release);
            let generations = current.generations.load(Ordering::Relaxed);
            current.generations.store(
                generations & !(0xff << (slot * 8)) | generation << (slot * 8),
                Ordering::Relaxed,
            );
        } else {
            let shift = (slot - WORD_SLOTS) * 8;
            let counts = META_GENERATION_SHIFT + shift;
            placed = placed & !(0xff << counts) | generation << counts | u64::from(tag) << shift;
        }
        if placed != meta {
            current.meta.store(placed, Ordering::Release);
        }
        Some(bucket * SLOTS + slot)
    }

    /// Unpublishes `slot`, releasing its key's count in its home's overflow
    /// if the key lived in its alternate. Returns the handle it held.
    /// Requires the shard lock.
    #[inline]
    pub(super) fn clear(&self, slot: usize) -> Handle<T> {
        let bucket = slot / SLOTS;
        let current = &self.buckets[bucket];
        let tag = current.tag(slot % SLOTS);
        let (word, shift) = current.tag_word(slot % SLOTS);
        word.store(
            word.load(Ordering::Relaxed) & !(TAG_MASK << shift),
            Ordering::Release,
        );
        let removed = self.handle(current.exchange(slot % SLOTS, 0));
        if current.is_displaced(slot % SLOTS) {
            self.buckets[self.displaced_home(bucket, tag)].add_overflow(-1);
        }
        removed
    }
}
