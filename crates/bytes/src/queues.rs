//! Which entries stay: the two rings that entries pass through, and the
//! fingerprints of those that left.
//!
//! The policy is S3-FIFO. A new entry waits in the small probation ring and
//! goes on to the main ring if it is read twice there. Otherwise it is evicted
//! and its fingerprint remembered, and if the key returns soon it enters main
//! at once. Main is a clock: an entry read since the hand last passed re-enters
//! at the tail.

use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::Ordering::Release;

use crate::entry::Entry;
use crate::ghost::Ghost;
use crate::ring::Ring;
use crate::sync::fence;
use crate::table::{Slot, Table};

/// The reads that move an entry from probation to main.
const PROMOTION: u32 = 2;
/// Entries evicted together, so that the loads of their buckets overlap.
const BATCH: usize = 8;
/// A batch ends early once it holds one word in this many of its ring.
const BATCH_SHARE: usize = 64;
/// Entries that main's hand may pass over for one write. It then evicts the
/// next ones even if they were read, which bounds the work.
const MAX_PASSED: usize = 64;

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
    entries: usize,
    max_entries: usize,
    /// Whether main has never been full: until then, entries skip probation.
    filling: bool,
    counts: Counts,
    key: Vec<u8>,
}

/// What every write works on.
pub(crate) struct Space<'a, S> {
    pub(crate) table: Table<'a>,
    pub(crate) hasher: &'a S,
    /// The caller's time. Entries whose deadline it reached go first.
    pub(crate) now: u64,
}

/// An entry at the head of a ring.
#[derive(Clone, Copy, Default)]
struct Victim {
    place: usize,
    words: usize,
    /// The hash of its key, or `None` if it already left the table.
    hash: Option<u64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Lane {
    Probation,
    Main,
}

impl Queues {
    /// Queues over a region of `words` words, `probation` of them for the
    /// probation ring, that remember up to `remembered` evicted keys.
    pub(crate) fn new(
        words: usize,
        probation: usize,
        max_entries: usize,
        remembered: usize,
    ) -> Self {
        Self {
            probation: Ring::new(0, probation),
            main: Ring::new(probation, words),
            ghost: Ghost::new(remembered),
            entries: 0,
            max_entries: max_entries.max(1),
            filling: true,
            counts: Counts::default(),
            key: Vec::new(),
        }
    }

    pub(crate) fn entries(&self) -> usize {
        self.entries
    }

    pub(crate) fn live_words(&self) -> usize {
        self.probation.live().saturating_add(self.main.live())
    }

    pub(crate) fn counts(&self) -> Counts {
        self.counts
    }

    pub(crate) fn ghost_bytes(&self) -> usize {
        self.ghost.bytes()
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
        self.entries = 0;
        self.filling = true;
    }

    /// Lists a written entry in the table, evicting another if both of its
    /// buckets are full.
    pub(crate) fn enter(&mut self, table: &Table<'_>, hash: u64, place: usize) {
        while table.enter(hash, place).is_none() {
            let Some(slot) = table.crowded(hash) else {
                return;
            };
            self.counts.evictions = self.counts.evictions.wrapping_add(1);
            self.discard(table, slot);
        }
        self.entries = self.entries.wrapping_add(1);
    }

    /// Takes an entry out of the table. Its words stay in their ring until
    /// the head reaches them.
    pub(crate) fn discard(&mut self, table: &Table<'_>, slot: Slot) {
        let Some((place, entry)) = table.entry(slot) else {
            return;
        };
        table.leave(slot);
        fence(Release);
        entry.mark_dead();
        let ring = if self.probation.covers(place) {
            &mut self.probation
        } else {
            &mut self.main
        };
        ring.died(entry.words());
        self.entries = self.entries.saturating_sub(1);
    }

    fn ring(&mut self, lane: Lane) -> &mut Ring {
        match lane {
            Lane::Probation => &mut self.probation,
            Lane::Main => &mut self.main,
        }
    }

    /// Finds room for a new entry of `words` words, in the ring it belongs in.
    pub(crate) fn make_place(
        &mut self,
        space: &Space<'_, impl BuildHasher>,
        hash: u64,
        words: usize,
    ) -> Option<usize> {
        while self.entries >= self.max_entries {
            self.filling = false;
            // As with room: probation gives way while it holds its share.
            let probation = self.probation.entries().saturating_mul(10) >= self.entries;
            let lane = if probation {
                Lane::Probation
            } else {
                Lane::Main
            };
            self.evict(space, lane, &mut 0);
        }
        self.filling &= self.main.fits(words);
        let lane =
            if self.filling || words > self.probation.capacity() >> 2 || self.ghost.recall(hash) {
                Lane::Main
            } else {
                Lane::Probation
            };
        self.make_room(space, lane, words, &mut 0);
        self.ring(lane).push(words)
    }

    fn make_room(
        &mut self,
        space: &Space<'_, impl BuildHasher>,
        lane: Lane,
        words: usize,
        passed: &mut usize,
    ) {
        while !self.ring(lane).fits(words) {
            self.evict(space, lane, passed);
        }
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
    fn evict(&mut self, space: &Space<'_, impl BuildHasher>, lane: Lane, passed: &mut usize) {
        let victims = self.victims(space, lane);
        for victim in victims.iter().take_while(|victim| victim.words != 0) {
            let slot = victim
                .hash
                .and_then(|hash| space.table.find_place(hash, victim.place));
            let Some(slot) = slot else {
                self.ring(lane).pop(victim.words, true);
                continue;
            };
            if !self.stays(space, lane, slot, *passed) {
                self.expel(space, lane, slot, victim);
                continue;
            }
            *passed = passed.wrapping_add(1);
            if lane == Lane::Probation {
                // Main's evictions don't touch probation, nor this slot.
                self.make_room(space, Lane::Main, victim.words, passed);
                space.table.clear_marks(slot);
            }
            self.move_to_main(&space.table, lane, slot, victim);
        }
    }

    /// Whether the entry at the head of a ring stays in the cache.
    fn stays<S>(&self, space: &Space<'_, S>, lane: Lane, slot: Slot, passed: usize) -> bool {
        let table = &space.table;
        if passed >= MAX_PASSED || is_expired(table, slot, space.now) {
            return false;
        }
        let read = match lane {
            Lane::Probation => table.marks(slot) >= PROMOTION,
            Lane::Main => table.unmark(slot),
        };
        read || self.main_is_sparse()
    }

    /// Takes the entry at the head of a ring out of the cache.
    fn expel<S>(&mut self, space: &Space<'_, S>, lane: Lane, slot: Slot, victim: &Victim) {
        let counts = &mut self.counts;
        if is_expired(&space.table, slot, space.now) {
            counts.expirations = counts.expirations.wrapping_add(1);
        } else {
            counts.evictions = counts.evictions.wrapping_add(1);
            if let (Lane::Probation, Some(hash)) = (lane, victim.hash) {
                self.ghost.remember(hash);
            }
        }
        space.table.leave(slot);
        self.ring(lane).pop(victim.words, false);
        self.entries = self.entries.saturating_sub(1);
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

    /// The entries at the head of a ring, with the hashes of their keys. Their
    /// buckets are loaded on the way, so that those loads overlap.
    fn victims(&mut self, space: &Space<'_, impl BuildHasher>, lane: Lane) -> [Victim; BATCH] {
        let mut victims = [Victim::default(); BATCH];
        let table = &space.table;
        let mut ring = *self.ring(lane);
        let enough = ring.capacity() / BATCH_SHARE;
        let mut words = 0_usize;
        let mut loaded = false;
        for victim in &mut victims {
            if words > enough {
                break;
            }
            let Some(place) = ring.front() else { break };
            let Some(entry) = Entry::read(table.region, place) else {
                break;
            };
            *victim = Victim {
                place,
                words: entry.words(),
                hash: None,
            };
            if !entry.is_dead() {
                entry.copy_key(&mut self.key);
                let hash = hash_of(space.hasher, &self.key);
                loaded ^= table.touch(hash);
                victim.hash = Some(hash);
            }
            words = words.wrapping_add(victim.words);
            ring.pop(victim.words, false);
        }
        std::hint::black_box(loaded);
        victims
    }
}

/// The hash of a key, as every use of it must compute it.
#[inline]
pub(crate) fn hash_of(hasher: &impl BuildHasher, key: &[u8]) -> u64 {
    let mut hasher = hasher.build_hasher();
    hasher.write(key);
    hasher.finish()
}

fn is_expired(table: &Table<'_>, slot: Slot, now: u64) -> bool {
    table
        .entry(slot)
        .is_some_and(|(_, entry)| entry.is_expired(now))
}
