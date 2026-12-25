//! What leaves a ring next, and how much work one write may do about it.

use std::hash::BuildHasher;

use crate::entry::{Entry, KeyPart};
use crate::ring::Ring;
use crate::sketch::Sketch;
use crate::space::{Space, hash_of_entry};

/// Batches that one write evicts to stay under the most entries. Words that
/// removed entries left can fill all of them. The write then goes on anyway:
/// the table has room for some more entries, and the next writes catch up.
pub(crate) const MAX_BATCHES: usize = 16;
/// Entries evicted together, so that the loads of their buckets overlap.
const BATCH: usize = 8;
/// A batch ends early once it holds one word in this many of its ring.
const BATCH_SHARE: usize = 64;
/// Entries that one write may move to main's tail instead of evicting them.
/// It then evicts the next ones even if they were read, which bounds the time
/// it holds the lock for.
const MAX_MOVED: usize = 64;
/// The words that it may move, unless it writes a large entry itself. The last
/// entry may exceed this by its own size, and so may the last that is moved
/// only to close gaps.
const MAX_MOVED_WORDS: usize = 32 << 10;
/// Moves that only close gaps leave one part in this many for entries that
/// were read.
const KEPT: usize = 4;

/// What a write needs from the entries it evicts.
#[derive(Clone, Copy)]
pub(crate) enum Need {
    /// Fewer entries.
    Slot,
    /// Room for this many words in the ring they leave.
    Words(usize),
    /// As much room as moves alone make by closing gaps.
    Spare,
}

/// What one write may still move.
pub(crate) struct Budget {
    entries: usize,
    words: usize,
    /// The words kept for entries that were read.
    kept: usize,
}

impl Budget {
    /// For the write of an entry of `words` words.
    pub(crate) fn new(words: usize) -> Self {
        let words = words.saturating_mul(8).max(MAX_MOVED_WORDS);
        Self {
            entries: MAX_MOVED,
            words,
            kept: words / KEPT,
        }
    }

    pub(crate) fn is_spent(&self) -> bool {
        self.entries == 0 || self.words == 0
    }

    /// Whether only the part is left that is kept for entries that were read.
    pub(crate) fn is_low(&self) -> bool {
        self.entries <= MAX_MOVED / KEPT || self.words <= self.kept
    }

    /// For moving an entry of `words` words. A move that only closes gaps, made
    /// while the budget isn't low, leaves the part that is kept.
    pub(crate) fn spend(&mut self, words: usize, closes_gaps: bool) {
        let kept = if closes_gaps { self.kept } else { 0 };
        self.entries = self.entries.saturating_sub(1);
        self.words = self.words.saturating_sub(words).max(kept);
    }
}

/// An entry at the head of a ring.
#[derive(Clone, Copy, Default)]
pub(crate) struct Victim {
    pub(crate) place: usize,
    pub(crate) words: usize,
    /// The hash of its key, or `None` if it already left the table.
    pub(crate) hash: Option<u64>,
}

/// The entries at the head of `ring`, with the hashes of their keys. Their
/// buckets are loaded on the way, so that those loads overlap.
pub(crate) fn victims<S: BuildHasher>(
    space: &Space<'_, S>,
    mut ring: Ring,
    part: &mut KeyPart,
    counts: &Sketch,
) -> impl Iterator<Item = Victim> + use<S> {
    let mut victims = [Victim::default(); BATCH];
    let table = &space.table;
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
            let hash = hash_of_entry(space.hasher, entry, part);
            loaded ^= table.touch(hash);
            counts.touch(hash);
            victim.hash = Some(hash);
        }
        words = words.wrapping_add(victim.words);
        ring.pop(victim.words, false);
    }
    std::hint::black_box(loaded);
    victims.into_iter().take_while(|victim| victim.words != 0)
}
