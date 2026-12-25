//! Which entries stay: the two rings that entries pass through, and the
//! fingerprints of those that left.
//!
//! The policy is S3-FIFO. A new entry waits in the small probation ring and
//! goes on to the main ring if it is read twice there. Otherwise it is evicted
//! and its fingerprint remembered, and if the key returns soon it enters main
//! at once. Main is a clock: an entry read since the hand last passed re-enters
//! at the tail.
//!
//! As in `TinyLFU`, a sketch also counts how often each key comes back. A key
//! enters main unread only if it was counted as often as those that main
//! evicts, and one counted clearly more often enters it from probation.

use std::hash::BuildHasher;
use std::sync::atomic::Ordering::Release;

use crate::batch::{Budget, Need, Victim, victims};
use crate::entry::KeyPart;
use crate::ghost::Ghost;
use crate::ring::Ring;
use crate::sketch::Sketch;
use crate::space::Space;
use crate::sync::fence;
use crate::table::{Slot, Table};

/// The reads that move an entry from probation to main.
const PROMOTION: u32 = 2;
/// An unread entry leaving probation goes to main instead if its key was
/// counted more than this above the keys that main evicts.
const MARGIN: u32 = 2;
/// Batches that one write evicts to stay under the most entries. Words that
/// removed entries left can fill all of them. The write then goes on anyway:
/// the table has room for some more entries, and the next writes catch up.
const MAX_BATCHES: usize = 16;
/// The entries that the average count of main's victims spans.
const VICTIMS: u32 = 16;
/// ...and it falls by one part in [`VICTIMS`] each time that probation evicted
/// this many. A main ring that lets nothing in evicts nothing, so keys that
/// nobody reads any more would otherwise keep the average up, and their places.
const EASING: u32 = 512;

/// What a shard counted since it was built.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Counts {
    pub(crate) evictions: u64,
    pub(crate) expirations: u64,
}

/// The entries of a shard in the order they leave it.
pub(crate) struct Queues {
    probation: Ring,
    main: Ring,
    ghost: Ghost,
    sketch: Sketch,
    /// The average count of the keys that main evicted lately, times
    /// [`VICTIMS`].
    victim_counts: u32,
    /// How many entries probation evicted.
    unread: u32,
    entries: usize,
    max_entries: usize,
    /// Whether main has never been full: until then, entries skip probation.
    filling: bool,
    counts: Counts,
    /// Where the keys of leaving entries are hashed.
    part: KeyPart,
}

/// What the policy knows of an entry, for the one that replaces it.
#[derive(Clone, Copy, Default)]
pub(crate) struct Standing {
    in_main: bool,
    marks: u32,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Lane {
    Probation,
    Main,
}

impl Queues {
    /// Queues over a region of `words` words, `probation` of them for the
    /// probation ring.
    pub(crate) fn new(
        words: usize,
        probation: usize,
        max_entries: usize,
        ghost: Ghost,
        sketch: Sketch,
    ) -> Self {
        Self {
            probation: Ring::new(0, probation),
            main: Ring::new(probation, words),
            ghost,
            sketch,
            victim_counts: 0,
            unread: 0,
            entries: 0,
            max_entries: max_entries.max(1),
            filling: true,
            counts: Counts::default(),
            part: [0; size_of::<KeyPart>()],
        }
    }

    pub(crate) fn entries(&self) -> usize {
        self.entries
    }

    pub(crate) fn live_words(&self) -> usize {
        self.probation.live().saturating_add(self.main.live())
    }

    /// The entries in both rings, removed ones included.
    #[cfg(test)]
    pub(crate) fn queued(&self) -> usize {
        self.probation.entries() + self.main.entries()
    }

    /// The words that new entries wait in.
    #[cfg(test)]
    pub(crate) fn waiting_room(&self) -> usize {
        self.probation.capacity()
    }

    pub(crate) fn counts(&self) -> Counts {
        self.counts
    }

    pub(crate) fn ghost_bytes(&self) -> usize {
        self.ghost.bytes().saturating_add(self.sketch.bytes())
    }

    /// The words of the largest entry the shard takes: a quarter of main, so
    /// that one write never empties it.
    pub(crate) fn max_words(&self) -> usize {
        self.main.capacity() >> 2
    }

    /// Forgets every entry, once the table has.
    pub(crate) fn clear(&mut self) {
        let (probation, main) = (self.probation.capacity(), self.main.capacity());
        self.probation = Ring::new(0, probation);
        self.main = Ring::new(probation, probation.wrapping_add(main));
        self.ghost.clear();
        self.sketch.clear();
        self.victim_counts = 0;
        self.entries = 0;
        self.filling = true;
    }

    /// Lists a written entry in the table, evicting another if both of its
    /// buckets are full.
    pub(crate) fn enter(&mut self, table: &Table<'_>, hash: u64, place: usize, was: Standing) {
        let slot = loop {
            if let Some(slot) = table.enter(hash, place) {
                break slot;
            }
            let Some(slot) = table.crowded(hash) else {
                return;
            };
            self.counts.evictions = self.counts.evictions.wrapping_add(1);
            self.discard(table, slot);
        };
        if was.marks != 0 {
            table.set_marks(slot, was.marks);
        }
        self.entries = self.entries.wrapping_add(1);
    }

    /// Takes an entry out of the table. Its words stay in their ring until
    /// the head reaches them.
    pub(crate) fn discard(&mut self, table: &Table<'_>, slot: Slot) -> Standing {
        let Some((place, entry)) = table.entry(slot) else {
            return Standing::default();
        };
        let was = Standing {
            in_main: self.main.covers(place),
            marks: table.marks(slot),
        };
        table.leave(slot);
        fence(Release);
        entry.mark_dead();
        let lane = if was.in_main {
            Lane::Main
        } else {
            Lane::Probation
        };
        self.ring(lane).died(entry.words());
        self.entries = self.entries.saturating_sub(1);
        was
    }

    fn ring(&mut self, lane: Lane) -> &mut Ring {
        match lane {
            Lane::Probation => &mut self.probation,
            Lane::Main => &mut self.main,
        }
    }

    /// Finds room for an entry of `words` words, in the ring it belongs in:
    /// for a key that missed, or for one whose entry `was` there.
    pub(crate) fn make_place(
        &mut self,
        space: &Space<'_, impl BuildHasher>,
        hash: u64,
        words: usize,
        was: Option<Standing>,
    ) -> Option<usize> {
        let to_main = was.map_or_else(|| self.returns(hash), |was| was.in_main);
        let mut budget = Budget::new(words);
        for _ in 0..MAX_BATCHES {
            if self.entries < self.max_entries {
                break;
            }
            self.filling = false;
            let lane = if self.probation_has_its_share() {
                Lane::Probation
            } else {
                Lane::Main
            };
            self.evict(space, lane, Need::Slot, &mut budget);
        }
        self.filling &= self.main.fits(words);
        let to_main = to_main || self.filling || words > self.probation.capacity();
        let lane = if to_main { Lane::Main } else { Lane::Probation };
        self.make_room(space, lane, words, &mut budget);
        self.ring(lane).push(words)
    }

    fn make_room(
        &mut self,
        space: &Space<'_, impl BuildHasher>,
        lane: Lane,
        words: usize,
        budget: &mut Budget,
    ) {
        while !self.has(lane, Need::Words(words)) {
            self.evict(space, lane, Need::Words(words), budget);
        }
    }

    fn has(&mut self, lane: Lane, need: Need) -> bool {
        match need {
            Need::Slot => self.entries < self.max_entries,
            Need::Words(words) => self.ring(lane).fits(words),
        }
    }

    /// Whether probation holds as large a part of the entries as it has of the
    /// room. It then gives way first.
    fn probation_has_its_share(&self) -> bool {
        let room = self.probation.capacity();
        let all = room.saturating_add(self.main.capacity());
        self.probation.entries().saturating_mul(all) >= self.entries.saturating_mul(room)
    }

    /// Whether a quarter of main holds nothing: then every entry leaving
    /// probation goes there, and main's hand moves entries on rather than
    /// evicting them, which closes the gaps that removed ones left.
    fn main_is_sparse(&self) -> bool {
        let capacity = self.main.capacity();
        self.entries < self.max_entries && capacity.saturating_sub(self.main.live()) > capacity >> 2
    }

    /// Passes the head of a ring over a batch of entries: each leaves the
    /// cache, or moves to main's tail.
    fn evict(
        &mut self,
        space: &Space<'_, impl BuildHasher>,
        lane: Lane,
        need: Need,
        budget: &mut Budget,
    ) {
        // Decided for the whole batch: the first entry to leave makes room
        // for one, which must not let the others in unread.
        let sparse = self.main_is_sparse();
        let ring = *self.ring(lane);
        for victim in victims(space, ring, &mut self.part, &self.sketch) {
            // Entries that were read go only as far as they must.
            if budget.is_spent() && self.has(lane, need) {
                return;
            }
            let listed = victim
                .hash
                .and_then(|hash| Some((space.table.find_place(hash, victim.place)?, hash)));
            let Some((slot, hash)) = listed else {
                self.ring(lane).pop(victim.words, true);
                continue;
            };
            let stays = !budget.is_spent()
                && !is_expired(&space.table, slot, space.now)
                && (self.stays(&space.table, lane, slot, hash) || sparse);
            if !stays {
                self.expel(space, lane, slot, &victim);
                continue;
            }
            budget.spend(victim.words);
            if lane == Lane::Probation {
                // Main's evictions don't touch probation, nor this slot.
                self.make_room(space, Lane::Main, victim.words, budget);
                space.table.clear_marks(slot);
            }
            self.move_to_main(&space.table, lane, slot, &victim);
        }
    }

    /// Counts a key that missed. Returns whether it left lately, and came as
    /// often as the keys that main evicts.
    fn returns(&mut self, hash: u64) -> bool {
        let count = self.sketch.increment(hash);
        self.ghost.recall(hash) && u32::from(count) >= self.victim_count()
    }

    /// How often the keys that main evicted lately were counted, on average.
    /// It is rounded up, and about one too high.
    fn victim_count(&self) -> u32 {
        self.victim_counts.div_ceil(VICTIMS)
    }

    /// Whether an entry was read or missed often enough to stay. In main,
    /// that takes one of its marks, and counts it.
    fn stays(&mut self, table: &Table<'_>, lane: Lane, slot: Slot, hash: u64) -> bool {
        if lane == Lane::Probation {
            let count = u32::from(self.sketch.estimate(hash));
            return table.marks(slot) >= PROMOTION
                || count > MARGIN.saturating_add(self.victim_count());
        }
        let read = table.unmark(slot);
        if read {
            self.sketch.increment(hash);
        }
        read
    }

    /// Takes the entry at the head of a ring out of the cache.
    fn expel<S>(&mut self, space: &Space<'_, S>, lane: Lane, slot: Slot, victim: &Victim) {
        let expired = is_expired(&space.table, slot, space.now);
        let counts = &mut self.counts;
        if expired {
            counts.expirations = counts.expirations.wrapping_add(1);
        } else {
            counts.evictions = counts.evictions.wrapping_add(1);
        }
        self.sketch.age(self.entries);
        // An entry that expired in probation says nothing of its key. In main,
        // it still shows what a place there takes.
        if let Some(hash) = victim.hash.filter(|_| !expired || lane == Lane::Main) {
            self.remember(lane, hash);
        }
        space.table.leave(slot);
        self.ring(lane).pop(victim.words, false);
        self.entries = self.entries.saturating_sub(1);
    }

    /// Remembers a key that a ring evicted: by its fingerprint, or by its
    /// count in the average of main's victims.
    fn remember(&mut self, lane: Lane, hash: u64) {
        if lane == Lane::Probation {
            self.ghost.remember(hash);
            self.unread = self.unread.wrapping_add(1);
            if self.unread.is_multiple_of(EASING) {
                let part = self.victim_counts.div_ceil(VICTIMS);
                self.victim_counts = self.victim_counts.saturating_sub(part);
            }
            return;
        }
        let left = self
            .victim_counts
            .saturating_sub(self.victim_counts / VICTIMS);
        self.victim_counts = left.saturating_add(self.sketch.estimate(hash).into());
    }

    /// Moves the entry at the head of a ring to main's tail, where there is
    /// room for it.
    fn move_to_main(&mut self, table: &Table<'_>, lane: Lane, slot: Slot, victim: &Victim) {
        self.ring(lane).pop(victim.words, false);
        let Some(to) = self.main.push(victim.words) else {
            // An entry that main just popped always fits its tail again.
            table.leave(slot);
            self.entries = self.entries.saturating_sub(1);
            return;
        };
        let Some((_, entry)) = table.entry(slot) else {
            return;
        };
        // The target may overlap the entry's own words, so readers wait.
        table.change(slot, || {
            entry.copy_to(table.region, to);
            table.set_place(slot, to);
        });
    }
}

fn is_expired(table: &Table<'_>, slot: Slot, now: u64) -> bool {
    table
        .entry(slot)
        .is_some_and(|(_, entry)| entry.is_expired(now))
}
