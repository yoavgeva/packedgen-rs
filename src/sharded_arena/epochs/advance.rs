//! Advancing the epoch generation once no pin is left in the epochs it retires.

use std::sync::atomic::{Ordering, fence};

use super::announcers::{ANNOUNCERS_HELD, shared_pinners};
use super::fences::{ANNOUNCEABLE, heavy_fence};
use super::{Epochs, READER_SHARDS};
use crate::direct_epoch_protocol::{
    Announced, EVICTING, Eviction, classify_announcement, epoch_slot, eviction_outcome,
    held_announcers, plan_epoch_advance,
};
use crate::thread_index::assigned_thread_shards;

/// Retirements across the cache between tries to advance the generation. A
/// try scans every reader counter, so trying per shard write would cost more
/// than the writes.
const ADVANCE_AFTER: usize = 512;
/// Retirements per reader shard in use before an advance is tried.
const ADVANCE_PER_SHARD: usize = 32;

/// Retirements pending across a cache before an advance is tried: 32 per
/// reader shard any thread has used, at most `ADVANCE_AFTER`.
#[inline]
fn advance_after() -> usize {
    (ADVANCE_PER_SHARD * assigned_thread_shards().count_ones() as usize)
        .clamp(ADVANCE_PER_SHARD, ADVANCE_AFTER)
}

impl Epochs {
    /// Reports `count` retirements; returns whether enough are pending
    /// across the cache to try advancing the generation.
    #[inline]
    pub(crate) fn note_retired(&self, count: usize) -> bool {
        self.pending.0.fetch_add(count, Ordering::Relaxed) + count >= advance_after()
    }

    /// Advances the generation if no reader remains in the epoch slots the
    /// advance retires; returns whether it advanced. Skips when another
    /// thread is advancing.
    pub(crate) fn try_advance(&self) -> bool {
        let Some(_advancing) = self.advancing.try_lock() else {
            return false;
        };
        let generation = self.generation.load(Ordering::SeqCst);
        // Read after the generation, and with a read-modify-write, as the
        // counters are: a reader in an epoch this advance must find quiescent
        // claimed its shard before loading the generation that an earlier
        // advance replaced.
        let shards = shared_pinners();
        // Pairs with the fence of a fresh announcement: either this advance
        // reads it, or that pin reads this generation or a later one.
        if ANNOUNCEABLE {
            fence(Ordering::SeqCst);
        }
        let announcers = if self.announcements.is_empty() {
            0
        } else {
            held_announcers(|order| ANNOUNCERS_HELD.load(order))
        };
        let mut evicting = 0_u64;
        let Some(advance) = plan_epoch_advance(generation, |epoch| {
            self.uncounted(epoch, shards) && self.unannounced(epoch, announcers, &mut evicting)
        }) else {
            // Readers still hold an old epoch: wait for half as many more
            // retirements before scanning again.
            self.pending.0.store(advance_after() / 2, Ordering::Relaxed);
            return false;
        };
        if evicting != 0 && !self.evict(evicting, generation) {
            self.pending.0.store(advance_after() / 2, Ordering::Relaxed);
            return false;
        }
        self.pending.0.store(0, Ordering::Relaxed);
        self.generation
            .compare_exchange(
                generation,
                advance.next_generation,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_ok()
    }

    /// Whether the reader counters in `shards` count no pin in `epoch`.
    #[inline]
    fn uncounted(&self, epoch: usize, shards: u64) -> bool {
        let counters = &self.readers[epoch * READER_SHARDS..(epoch + 1) * READER_SHARDS];
        let mut remaining = shards;
        while remaining != 0 {
            let shard = remaining.trailing_zeros() as usize;
            remaining &= remaining - 1;
            // A zero-delta RMW observes the immediately preceding counter
            // modification, which a load racing a registration may not.
            if counters[shard].0.fetch_add(0, Ordering::SeqCst) != 0 {
                return false;
            }
        }
        true
    }

    /// Whether no announcement in `announcers` holds a pin in `epoch`,
    /// adding the ones parked there, which the advance must evict, to
    /// `evicting`.
    #[inline]
    fn unannounced(&self, epoch: usize, announcers: u64, evicting: &mut u64) -> bool {
        let mut remaining = announcers;
        while remaining != 0 {
            let slot = remaining.trailing_zeros() as usize;
            remaining &= remaining - 1;
            let announcement = &self.announcements[slot];
            match classify_announcement(
                announcement.word.load(Ordering::Acquire),
                || announcement.evicted.load(Ordering::Relaxed),
                epoch,
            ) {
                Announced::Clear => {}
                Announced::Blocks => return false,
                Announced::Evict => *evicting |= 1 << slot,
            }
        }
        true
    }

    /// Evicts the parked announcements in `slots`, which block the advance
    /// from `generation`; returns false if one turned active first.
    #[cold]
    fn evict(&self, slots: u64, generation: usize) -> bool {
        let mut remaining = slots;
        while remaining != 0 {
            let slot = remaining.trailing_zeros() as usize;
            remaining &= remaining - 1;
            self.announcements[slot]
                .evicted
                .store(EVICTING, Ordering::Relaxed);
        }
        if !heavy_fence() {
            return false;
        }
        let current = epoch_slot(generation);
        let mut remaining = slots;
        while remaining != 0 {
            let slot = remaining.trailing_zeros() as usize;
            remaining &= remaining - 1;
            let announcement = &self.announcements[slot];
            match eviction_outcome(announcement.word.load(Ordering::Acquire), current) {
                // A pin marked it active before the barrier.
                Eviction::Blocked => return false,
                Eviction::Evicted(state) => {
                    announcement.evicted.store(state, Ordering::Relaxed);
                }
                Eviction::Announced => {}
            }
        }
        true
    }
}
