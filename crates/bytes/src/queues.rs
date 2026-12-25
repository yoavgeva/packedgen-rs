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
//!
//! Entries that leave the table early, or change their length, leave gaps in
//! the rings. An entry takes one in its ring that it nearly fills. While main
//! has many, or is mostly empty, it moves its entries together. An unread entry
//! then gets in if there is such a gap, or if one write's moves free enough
//! room. No entry in main that is still valid is evicted for it.

use std::hash::BuildHasher;
use std::sync::atomic::Ordering::Release;

use crate::batch::{Budget, MAX_BATCHES, Need, Victim, victims};
use crate::entry::{Header, KeyPart};
use crate::history::{Counts, History};
use crate::queue::Queue;
use crate::ring::Ring;
use crate::space::Space;
use crate::sync::fence;
use crate::table::{Slot, Table};

/// The reads that move an entry from probation to main.
const PROMOTION: u32 = 2;

/// The entries of a shard in the order they leave it.
pub(crate) struct Queues {
    probation: Queue,
    main: Queue,
    history: History,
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
    pub(crate) fn new(probation: Queue, main: Queue, max_entries: usize, history: History) -> Self {
        Self {
            probation,
            main,
            history,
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
        let [probation, main] = [&self.probation, &self.main].map(|queue| queue.ring.live());
        probation.saturating_add(main)
    }

    #[cfg(test)]
    pub(crate) fn both(&self) -> [&Queue; 2] {
        [&self.probation, &self.main]
    }

    pub(crate) fn counts(&self) -> Counts {
        self.counts
    }

    pub(crate) fn history_bytes(&self) -> usize {
        self.history.bytes()
    }

    /// The bytes that the lists of gaps take.
    pub(crate) fn gap_bytes(&self) -> usize {
        self.probation.bytes().saturating_add(self.main.bytes())
    }

    /// The words of the largest entry the shard takes: a quarter of main, so
    /// that one write never empties it.
    pub(crate) fn max_words(&self) -> usize {
        self.main.ring.capacity() >> 2
    }

    /// Forgets every entry, once the table has.
    pub(crate) fn clear(&mut self) {
        self.probation.clear();
        self.main.clear();
        self.history.clear();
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
            self.counts.add(false);
            self.discard(table, slot);
        };
        if was.marks != 0 {
            table.set_marks(slot, was.marks);
        }
        self.entries = self.entries.wrapping_add(1);
    }

    /// Takes an entry out of the table. Its words are a gap in their ring
    /// until another entry takes them or the head reaches them.
    pub(crate) fn discard(&mut self, table: &Table<'_>, slot: Slot) -> Standing {
        let Some((place, entry)) = table.entry(slot) else {
            return Standing::default();
        };
        let was = Standing {
            in_main: self.main.ring.covers(place),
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
        self.queue(lane).died(table.region, place, entry.words());
        self.entries = self.entries.saturating_sub(1);
        was
    }

    fn queue(&mut self, lane: Lane) -> &mut Queue {
        match lane {
            Lane::Probation => &mut self.probation,
            Lane::Main => &mut self.main,
        }
    }

    /// Finds room for an entry with `header`, in the ring it belongs in: for a
    /// key that missed, or for one whose entry `was` there. Returns its place,
    /// and its header with the length of that.
    pub(crate) fn make_place(
        &mut self,
        space: &Space<'_, impl BuildHasher>,
        hash: u64,
        header: Header,
        was: Option<Standing>,
    ) -> Option<(usize, Header)> {
        let words = header.words();
        let to_main = was.map_or_else(|| self.history.returns(hash), |was| was.in_main);
        let mut budget = Budget::new(words);
        for _ in 0..MAX_BATCHES {
            if self.entries < self.max_entries {
                break;
            }
            self.filling = false;
            // Probation gives way first, once it holds its share.
            let waiting = self.probation.ring;
            let lane = if self.are_its_share(waiting.entries(), waiting, self.entries) {
                Lane::Probation
            } else {
                Lane::Main
            };
            self.evict(space, lane, Need::Slot, &mut budget);
        }
        self.filling &= self.main.ring.fits(words);
        let to_main = to_main || self.filling || words > self.probation.ring.capacity();
        let lane = if to_main { Lane::Main } else { Lane::Probation };
        self.settle(space, lane, header, &mut budget)
    }

    /// Takes room in a ring: a gap that the entry nearly fills, or else its
    /// tail.
    #[inline]
    fn settle(
        &mut self,
        space: &Space<'_, impl BuildHasher>,
        lane: Lane,
        header: Header,
        budget: &mut Budget,
    ) -> Option<(usize, Header)> {
        if let Some(gap) = self.queue(lane).take_gap(space.table.region, header) {
            return Some(gap);
        }
        let words = header.words();
        while !self.queue(lane).ring.fits(words) {
            self.evict(space, lane, Need::Words(words), budget);
        }
        self.queue(lane).push(header)
    }

    /// Whether main has room for an unread entry, or gets it from moves alone.
    /// Only expired entries leave for it. Moves that aren't enough help the
    /// next one.
    fn has_spare_room(
        &mut self,
        space: &Space<'_, impl BuildHasher>,
        header: Header,
        budget: &mut Budget,
    ) -> bool {
        // Close to the most entries, and with more than its share of them, main
        // would have to evict others for the slots of the next ones.
        let most = self.max_entries;
        let in_main = self.entries.saturating_sub(self.probation.ring.entries());
        if self.entries.saturating_add(most >> 4) >= most
            && self.are_its_share(in_main, self.main.ring, most)
        {
            return false;
        }
        if self.main.find_gap(space.table.region, header).is_some() {
            return true;
        }
        while !self.main.ring.fits(header.words()) {
            if budget.is_low() {
                return false;
            }
            self.evict(space, Lane::Main, Need::Spare, budget);
        }
        true
    }

    /// Whether a write that needs this passes no more entries, given what it
    /// may still move. Entries that were read go only as far as they must.
    fn is_done(&mut self, lane: Lane, need: Need, budget: &Budget) -> bool {
        match need {
            Need::Spare => budget.is_low(),
            _ if !budget.is_spent() => false,
            Need::Slot => self.entries < self.max_entries,
            Need::Words(words) => self.queue(lane).ring.fits(words),
        }
    }

    /// Whether `entries` in a ring are as large a part of `all` entries as the
    /// ring has of the room.
    fn are_its_share(&self, entries: usize, ring: Ring, all: usize) -> bool {
        let [probation, main] = [self.probation.ring, self.main.ring].map(|ring| ring.capacity());
        let room = probation.saturating_add(main);
        entries.saturating_mul(room) >= all.saturating_mul(ring.capacity())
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
        // While main is sparse, entries leaving probation go there if it has
        // spare room, and main's hand first moves entries on rather than
        // evicting them, which closes the gaps. Decided for the whole batch:
        // the first entry to leave makes room for one, which must not let the
        // others in unread.
        let sparse =
            matches!(need, Need::Spare) || self.entries < self.max_entries && self.main.is_sparse();
        let ring = self.queue(lane).ring;
        for victim in victims(space, ring, &mut self.part, &self.history.sketch) {
            if self.is_done(lane, need, budget) {
                return;
            }
            let Some(hash) = victim.hash else {
                let queue = self.queue(lane);
                queue.pass_gap(space.table.region, victim.place, victim.words);
                continue;
            };
            let slot = space.table.find_place(hash, victim.place);
            // A hasher that gives a key another hash each time breaks its
            // contract, but no slot may keep a place whose words are reused.
            let slot = slot.or_else(|| space.table.search_place(victim.place));
            let found = slot.and_then(|slot| Some((slot, space.table.entry(slot)?.1)));
            let Some((slot, entry)) = found else {
                self.queue(lane).ring.pop(victim.words, false);
                continue;
            };
            let expired = entry.is_expired(space.now);
            // Such a move doesn't cost an entry its marks.
            let closes_gaps = lane == Lane::Main && sparse && !budget.is_low();
            let stays = !budget.is_spent()
                && !expired
                && match lane {
                    Lane::Main => closes_gaps || self.stays(&space.table, lane, slot, hash),
                    Lane::Probation => {
                        self.stays(&space.table, lane, slot, hash)
                            || sparse
                                && self.has_spare_room(space, entry.header().trimmed(), budget)
                    }
                };
            if !stays {
                self.expel(&space.table, lane, slot, &victim, expired);
                continue;
            }
            budget.spend(victim.words, closes_gaps);
            self.move_to_main(space, lane, slot, &victim, budget);
        }
    }

    /// Whether an entry was read or missed often enough to stay. In main,
    /// that takes one of its marks, and counts it.
    fn stays(&mut self, table: &Table<'_>, lane: Lane, slot: Slot, hash: u64) -> bool {
        if lane == Lane::Probation {
            return table.marks(slot) >= PROMOTION || self.history.is_regular(hash);
        }
        let read = table.unmark(slot);
        if read {
            self.history.sketch.increment(hash);
        }
        read
    }

    /// Takes the entry at the head of a ring out of the cache.
    fn expel(&mut self, table: &Table<'_>, lane: Lane, slot: Slot, victim: &Victim, expired: bool) {
        self.counts.add(expired);
        self.history.sketch.age(self.entries);
        match (lane, victim.hash) {
            // An entry that expired there says nothing of its key...
            (Lane::Probation, Some(hash)) if !expired => self.history.left_probation(hash),
            // ...but in main, it still shows what a place there takes.
            (Lane::Main, Some(hash)) => self.history.left_main(hash),
            _ => {}
        }
        table.leave(slot);
        self.queue(lane).ring.pop(victim.words, false);
        self.entries = self.entries.saturating_sub(1);
    }

    /// Moves the entry at the head of a ring into main: from probation to
    /// wherever there is room, and from main itself to the tail.
    fn move_to_main(
        &mut self,
        space: &Space<'_, impl BuildHasher>,
        lane: Lane,
        slot: Slot,
        victim: &Victim,
        budget: &mut Budget,
    ) {
        let table = &space.table;
        let Some((_, entry)) = table.entry(slot) else {
            return;
        };
        let header = entry.header().trimmed();
        let to = if lane == Lane::Probation {
            // Main's evictions don't touch probation, nor this slot.
            let to = self.settle(space, Lane::Main, header, budget);
            table.clear_marks(slot);
            self.probation.ring.pop(victim.words, false);
            to
        } else {
            // An entry that main just popped always fits its tail again.
            self.main.ring.pop(victim.words, false);
            self.main.push(header)
        };
        let Some((to, header)) = to else {
            table.leave(slot);
            self.entries = self.entries.saturating_sub(1);
            return;
        };
        // The target may overlap the entry's own words, so readers wait.
        table.change(slot, || {
            entry.copy_to(table.region, to, header);
            table.set_place(slot, to);
        });
    }
}
