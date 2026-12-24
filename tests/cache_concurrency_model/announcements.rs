//! Pins announced on the reader's own line: parked, reused, evicted, and
//! given up at thread exit.

use loom::cell::Cell;
use loom::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering, fence};
use loom::sync::{Arc, Mutex};

use crate::direct_epoch_protocol::{
    ANNOUNCED, Announced, EPOCHS, EVICTING, Eviction, announce_afresh, classify_announcement,
    enter_epoch, epoch_slot, eviction_outcome, held_announcers, leave_announcement, leave_epoch,
    plan_epoch_advance, reclaim_at, reuse_announcement,
};
use crate::{ABSENT, NO_RETIRED_EPOCH, OLD, join, lock, model_bounded, spawn_on};

/// `ShardedCache`'s parked announcements, with one announcing reader. Its
/// pins reuse a parked epoch behind a light fence; an advance that the
/// parked epoch blocks evicts it behind a heavy fence.
///
/// Production's light fence is a compiler fence, and its heavy fence is
/// `membarrier`, which makes each running thread execute a full barrier at
/// some point of its program. The light fence orders with the heavy fence
/// only, not with the advance's ordinary fence, so the model does not issue
/// a fence for it. It holds `barrier` across a reuse instead, and the heavy
/// fence takes `barrier`: the reader's whole reuse then precedes the heavy
/// fence or follows it, the outcomes of a barrier before the reuse's store
/// or after its loads. A barrier between them only adds ordering.
struct AnnouncedModel {
    generation: AtomicUsize,
    /// The writer pins through a shared counter, as production threads
    /// without an announcer slot do.
    counters: [AtomicUsize; EPOCHS],
    word: AtomicUsize,
    evicted: AtomicUsize,
    index: AtomicUsize,
    old_alive: AtomicBool,
    due: AtomicUsize,
    barrier: Mutex<()>,
    light_fence: bool,
    heavy_fence: bool,
}

impl AnnouncedModel {
    fn new(generation: usize, word: usize, light_fence: bool, heavy_fence: bool) -> Self {
        Self {
            generation: AtomicUsize::new(generation),
            counters: std::array::from_fn(|_| AtomicUsize::new(0)),
            word: AtomicUsize::new(word),
            evicted: AtomicUsize::new(0),
            index: AtomicUsize::new(OLD),
            old_alive: AtomicBool::new(true),
            due: AtomicUsize::new(NO_RETIRED_EPOCH),
            barrier: Mutex::new(()),
            light_fence,
            heavy_fence,
        }
    }

    fn pin(&self) {
        let barrier = self.light_fence.then(|| lock(&self.barrier));
        let reused = reuse_announcement(
            self.word.load(Ordering::Relaxed),
            |word| self.word.store(word, Ordering::Relaxed),
            || {},
            || self.evicted.load(Ordering::Relaxed),
            || self.generation.load(Ordering::Relaxed),
        );
        drop(barrier);
        if reused.is_none() {
            announce_afresh(
                || self.generation.load(Ordering::Relaxed),
                |word| self.word.store(word, Ordering::Release),
                || fence(Ordering::SeqCst),
                || self.evicted.load(Ordering::Relaxed),
                || self.evicted.store(0, Ordering::Relaxed),
            );
        }
    }

    fn unpin(&self) {
        let word = leave_announcement(self.word.load(Ordering::Relaxed));
        self.word.store(word, Ordering::Release);
    }

    fn read_once(&self) {
        self.pin();
        if self.index.load(Ordering::Acquire) == OLD {
            assert!(
                self.old_alive.load(Ordering::SeqCst),
                "a pinned reader observed a reclaimed slot"
            );
        }
        self.unpin();
    }

    fn enter_counter(&self) -> usize {
        enter_epoch(
            || self.generation.load(Ordering::SeqCst),
            |epoch| {
                self.counters[epoch].fetch_add(1, Ordering::SeqCst);
            },
            |epoch| self.counters[epoch].fetch_sub(1, Ordering::SeqCst),
        )
    }

    fn leave_counter(&self, epoch: usize) {
        leave_epoch(epoch, |epoch| {
            self.counters[epoch].fetch_sub(1, Ordering::SeqCst)
        });
    }

    /// As `Epochs::try_advance` for the one announcement.
    fn advance(&self) {
        let generation = self.generation.load(Ordering::SeqCst);
        fence(Ordering::SeqCst);
        let mut evict = false;
        let Some(advance) = plan_epoch_advance(generation, |epoch| {
            if self.counters[epoch].fetch_add(0, Ordering::SeqCst) != 0 {
                return false;
            }
            match classify_announcement(
                self.word.load(Ordering::Acquire),
                || self.evicted.load(Ordering::Relaxed),
                epoch,
            ) {
                Announced::Clear => true,
                Announced::Blocks => false,
                Announced::Evict => {
                    evict = true;
                    true
                }
            }
        }) else {
            return;
        };
        if evict {
            self.evicted.store(EVICTING, Ordering::Relaxed);
            if self.heavy_fence {
                drop(lock(&self.barrier));
            }
            match eviction_outcome(self.word.load(Ordering::Acquire), epoch_slot(generation)) {
                Eviction::Blocked => return,
                Eviction::Evicted(state) => self.evicted.store(state, Ordering::Relaxed),
                Eviction::Announced => {}
            }
        }
        assert_eq!(
            self.generation.compare_exchange(
                generation,
                advance.next_generation,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ),
            Ok(generation),
            "the modeled advances are serialized"
        );
    }

    fn reclaim_if_due(&self) {
        let due = self.due.load(Ordering::Acquire);
        if due != NO_RETIRED_EPOCH && self.generation.load(Ordering::SeqCst) >= due {
            self.old_alive.store(false, Ordering::SeqCst);
        }
    }
}

/// A reader pins `pins` times through its announcement, starting from
/// `word`, while a writer retires the old slot and the main thread advances
/// through a full aging and reclaims when due. Every pin that finds the old
/// slot published must find it alive.
fn model_announced_reclamation(word: usize, pins: usize, light_fence: bool, heavy_fence: bool) {
    model_bounded(move || {
        let state = Arc::new(AnnouncedModel::new(0, word, light_fence, heavy_fence));
        let reader = spawn_on(&state, move |state| {
            for _ in 0..pins {
                state.read_once();
            }
        });
        let writer = spawn_on(&state, |state| {
            let epoch = state.enter_counter();
            state.index.swap(ABSENT, Ordering::AcqRel);
            let tag = state.generation.load(Ordering::SeqCst);
            state.due.store(reclaim_at(tag), Ordering::Release);
            state.leave_counter(epoch);
        });
        for _ in 0..EPOCHS {
            state.advance();
            state.reclaim_if_due();
        }
        join(reader);
        join(writer);
    });
}

#[test]
#[cfg_attr(
    debug_assertions,
    ignore = "minutes unoptimized; CI runs it with --release"
)]
fn a_parked_announcement_reused_under_a_light_fence_survives_its_eviction() {
    model_announced_reclamation(ANNOUNCED, 1, true, true);
}

#[test]
#[cfg_attr(
    debug_assertions,
    ignore = "minutes unoptimized; CI runs it with --release"
)]
fn an_announcement_made_afresh_and_then_reused_protects_both_pins() {
    model_announced_reclamation(0, 2, true, true);
}

#[test]
fn an_eviction_never_covers_the_announcement_made_after_it() {
    // The reader is parked in the epoch before the current one, which the
    // first advance needs. It announces the current epoch while that advance
    // evicts it, so the mark can land on the new announcement. Later
    // advances must not take that for an eviction of the new one.
    model_bounded(|| {
        let state = Arc::new(AnnouncedModel::new(1, ANNOUNCED, true, true));
        let reader = spawn_on(&state, |state| {
            state.read_once();
            state.read_once();
        });
        state.advance();
        state.index.swap(ABSENT, Ordering::AcqRel);
        let tag = state.generation.load(Ordering::SeqCst);
        state.due.store(reclaim_at(tag), Ordering::Release);
        for _ in 0..EPOCHS {
            state.advance();
        }
        state.reclaim_if_due();
        join(reader);
    });
}

#[test]
#[cfg_attr(
    debug_assertions,
    ignore = "minutes unoptimized; CI runs it with --release"
)]
#[should_panic(expected = "a pinned reader observed a reclaimed slot")]
fn reusing_a_parked_announcement_without_the_light_fence_can_miss_an_eviction() {
    // Negative control: the light fence orders the active mark before the
    // eviction check.
    model_announced_reclamation(ANNOUNCED, 1, false, true);
}

#[test]
#[cfg_attr(
    debug_assertions,
    ignore = "minutes unoptimized; CI runs it with --release"
)]
#[should_panic(expected = "a pinned reader observed a reclaimed slot")]
fn evicting_without_the_heavy_fence_can_reclaim_under_a_reused_announcement() {
    // Negative control: the heavy fence orders the eviction mark before the
    // advance reads the announcement again.
    model_announced_reclamation(ANNOUNCED, 1, true, false);
}

/// The held-slot mask, and an entry in a cell whose accesses Loom checks for
/// races: the reader's read against the reclamation's write.
struct ExitedAnnouncer {
    mask: AtomicU64,
    entry: Cell<usize>,
}

/// A reader that read an entry under its pin, then exited and gave back its
/// announcer slot, races an advance that finds the slot free, skips its
/// announcement, and reclaims the entry. `held` loads the held-slot mask
/// for the advance.
fn model_exited_announcer(held: fn(&AtomicU64) -> u64) {
    model_bounded(move || {
        let state = Arc::new(ExitedAnnouncer {
            mask: AtomicU64::new(1),
            entry: Cell::new(OLD),
        });
        let reader = spawn_on(&state, |state| {
            assert_eq!(state.entry.get(), OLD);
            state.mask.fetch_and(!1, Ordering::Release);
        });
        if held(&state.mask) & 1 == 0 {
            state.entry.set(ABSENT);
        }
        join(reader);
    });
}

#[test]
fn an_advance_orders_an_exited_announcers_reads_before_reclaiming() {
    model_exited_announcer(|mask| held_announcers(|order| mask.load(order)));
}

#[test]
#[should_panic(expected = "Causality violation")]
fn an_advance_that_loads_the_mask_relaxed_races_an_exited_announcers_reads() {
    // Negative control: a relaxed load of the mask leaves the exited
    // reader's read unordered with the reclamation.
    model_exited_announcer(|mask| mask.load(Ordering::Relaxed));
}
