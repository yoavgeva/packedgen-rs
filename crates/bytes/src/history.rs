//! What the policy remembers of keys: how often each came, which ones left
//! probation unread lately, and how often those that main evicts came.

use crate::ghost::Ghost;
use crate::sketch::Sketch;

/// An unread entry leaving probation goes to main instead if its key was
/// counted more than this above the keys that main evicts.
const MARGIN: u32 = 2;
/// The entries that the average count of main's victims spans.
const VICTIMS: u32 = 16;
/// ...and it falls by one part in [`VICTIMS`] each time that probation evicted
/// this many. A main ring that lets nothing in evicts nothing, so keys that
/// nobody reads any more would otherwise keep the average up, and their places.
const EASING: u32 = 512;

pub(crate) struct History {
    ghost: Ghost,
    pub(crate) sketch: Sketch,
    /// The average count of the keys that main evicted lately, times
    /// [`VICTIMS`].
    victim_counts: u32,
    /// How many entries probation evicted.
    unread: u32,
}

impl History {
    pub(crate) fn new(ghost: Ghost, sketch: Sketch) -> Self {
        Self {
            ghost,
            sketch,
            victim_counts: 0,
            unread: 0,
        }
    }

    pub(crate) fn bytes(&self) -> usize {
        self.ghost.bytes().saturating_add(self.sketch.bytes())
    }

    pub(crate) fn clear(&mut self) {
        self.ghost.clear();
        self.sketch.clear();
        self.victim_counts = 0;
    }

    /// Counts a key that missed. Returns whether it left lately, and came as
    /// often as the keys that main evicts.
    pub(crate) fn returns(&mut self, hash: u64) -> bool {
        let count = self.sketch.increment(hash);
        self.ghost.recall(hash) && u32::from(count) >= self.victim_count()
    }

    /// Whether a key came clearly more often than those that main evicts.
    pub(crate) fn is_regular(&self, hash: u64) -> bool {
        let count = u32::from(self.sketch.estimate(hash));
        count > MARGIN.saturating_add(self.victim_count())
    }

    /// How often the keys that main evicted lately were counted, on average.
    /// It is rounded up, and about one too high.
    fn victim_count(&self) -> u32 {
        self.victim_counts.div_ceil(VICTIMS)
    }

    /// Remembers the fingerprint of a key that left probation.
    pub(crate) fn left_probation(&mut self, hash: u64) {
        self.ghost.remember(hash);
        self.unread = self.unread.wrapping_add(1);
        if self.unread.is_multiple_of(EASING) {
            let part = self.victim_counts.div_ceil(VICTIMS);
            self.victim_counts = self.victim_counts.saturating_sub(part);
        }
    }

    /// Adds the count of a key that main evicted to the average.
    pub(crate) fn left_main(&mut self, hash: u64) {
        let left = self
            .victim_counts
            .saturating_sub(self.victim_counts / VICTIMS);
        self.victim_counts = left.saturating_add(self.sketch.estimate(hash).into());
    }
}

/// How many entries left a shard on its own account since it was built.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Counts {
    pub(crate) evictions: u64,
    pub(crate) expirations: u64,
}

impl Counts {
    /// Counts an entry that left to make room, or because it had `expired`.
    pub(crate) fn add(&mut self, expired: bool) {
        let count = if expired {
            &mut self.expirations
        } else {
            &mut self.evictions
        };
        *count = count.wrapping_add(1);
    }
}
