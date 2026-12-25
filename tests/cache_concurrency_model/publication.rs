//! Publishing a replacement or a removal, and reclaiming the old value.

use loom::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use loom::sync::{Arc, Mutex};

use crate::direct_epoch_protocol::{
    EPOCHS, enter_epoch, epoch_slot, leave_epoch, plan_epoch_advance,
};
use crate::{
    ABSENT, Handshake, NEW, NO_RETIRED_EPOCH, OLD, join, lock, model_bounded, spawn_on, wait_until,
};

struct ModelState {
    current_epoch: AtomicUsize,
    reclaim_gate: Mutex<()>,
    mutator_activity: AtomicBool,
    mutator: AtomicBool,
    readers: [AtomicUsize; EPOCHS],
    index: AtomicUsize,
    new_value: AtomicUsize,
    old_alive: AtomicBool,
    retired_epoch: AtomicUsize,
}

impl ModelState {
    fn new() -> Self {
        Self {
            current_epoch: AtomicUsize::new(0),
            reclaim_gate: Mutex::new(()),
            // Match production's real initial state. The first standalone
            // mutation must establish permanent observation under the gate.
            mutator_activity: AtomicBool::new(false),
            mutator: AtomicBool::new(false),
            readers: std::array::from_fn(|_| AtomicUsize::new(0)),
            index: AtomicUsize::new(OLD),
            new_value: AtomicUsize::new(0),
            old_alive: AtomicBool::new(true),
            retired_epoch: AtomicUsize::new(NO_RETIRED_EPOCH),
        }
    }

    fn enter(&self) -> usize {
        enter_epoch(
            || self.current_epoch.load(Ordering::SeqCst),
            |epoch| {
                self.readers[epoch].fetch_add(1, Ordering::SeqCst);
            },
            |epoch| self.readers[epoch].fetch_sub(1, Ordering::SeqCst),
        )
    }

    fn leave(&self, epoch: usize) {
        leave_epoch(epoch, |epoch| {
            self.readers[epoch].fetch_sub(1, Ordering::SeqCst)
        });
    }

    fn read_once(&self) {
        let epoch = self.enter();
        match self.index.load(Ordering::Acquire) {
            ABSENT => {}
            OLD => assert!(
                self.old_alive.load(Ordering::SeqCst),
                "an epoch-protected reader observed reclaimed storage"
            ),
            handle => {
                assert_eq!(handle, NEW, "unknown modeled handle");
                assert_eq!(
                    self.new_value.load(Ordering::Relaxed),
                    42,
                    "release publication must expose the initialized replacement"
                );
            }
        }
        self.leave(epoch);
    }

    fn activate_mutators(&self) {
        if self.mutator_activity.load(Ordering::SeqCst) {
            return;
        }
        let _reclaim = lock(&self.reclaim_gate);
        if !self.mutator_activity.load(Ordering::Relaxed) {
            self.mutator_activity.store(true, Ordering::SeqCst);
        }
    }

    fn retire_old_after(&self, replacement: usize) {
        self.activate_mutators();
        assert_eq!(
            self.mutator
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst),
            Ok(false),
            "the modeled mutation slot is unoccupied"
        );
        if replacement == NEW {
            self.new_value.store(42, Ordering::Relaxed);
        }
        self.index.store(replacement, Ordering::Release);
        let retirement_epoch = epoch_slot(self.current_epoch.load(Ordering::SeqCst));
        self.retired_epoch
            .store(retirement_epoch, Ordering::Release);
        self.mutator.store(false, Ordering::SeqCst);
    }

    fn reclaim_after_full_epoch_cycle(&self) {
        for _ in 0..EPOCHS {
            self.force_advance_once();
        }
    }

    fn force_advance_once(&self) {
        let Ok(_reclaim) = self.reclaim_gate.try_lock() else {
            return;
        };
        if self.mutator_activity.load(Ordering::SeqCst)
            && self
                .mutator
                .compare_exchange(false, false, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
        {
            return;
        }
        let generation = self.current_epoch.load(Ordering::SeqCst);
        let Some(advance) = plan_epoch_advance(generation, |epoch| {
            self.readers[epoch].fetch_add(0, Ordering::SeqCst) == 0
        }) else {
            return;
        };
        let retired_epoch = self.retired_epoch.load(Ordering::Acquire);
        if retired_epoch == advance.next_epoch {
            self.old_alive.store(false, Ordering::SeqCst);
            self.retired_epoch
                .store(NO_RETIRED_EPOCH, Ordering::Release);
        }
        assert_eq!(
            self.current_epoch.compare_exchange(
                generation,
                advance.next_generation,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ),
            Ok(generation),
            "the modeled collector is serialized"
        );
    }
}

fn model_retirement(replacement: usize) {
    model_bounded(move || {
        let state = Arc::new(ModelState::new());

        let reader = spawn_on(&state, ModelState::read_once);
        let writer = spawn_on(&state, move |state| state.retire_old_after(replacement));
        let reclaimer = spawn_on(&state, ModelState::reclaim_after_full_epoch_cycle);

        join(reader);
        join(writer);
        join(reclaimer);
    });
}

#[test]
fn replacement_publication_and_old_value_reclamation_are_ordered() {
    model_retirement(NEW);
}

#[test]
fn removal_cannot_reclaim_a_value_still_visible_to_a_reader() {
    model_retirement(ABSENT);
}

/// A reader pinned across an advance, then a retirement and a full cycle of
/// advances, each step waiting for the one before.
struct ForcedAdvance {
    state: ModelState,
    reader_entered: AtomicBool,
    first_advance_finished: AtomicBool,
    reader_loaded: AtomicBool,
    reclamation_finished: AtomicBool,
}

impl ForcedAdvance {
    fn new() -> Self {
        Self {
            state: ModelState::new(),
            reader_entered: AtomicBool::new(false),
            first_advance_finished: AtomicBool::new(false),
            reader_loaded: AtomicBool::new(false),
            reclamation_finished: AtomicBool::new(false),
        }
    }

    fn read(&self) {
        let epoch = self.state.enter();
        self.reader_entered.store(true, Ordering::Release);
        wait_until(&self.first_advance_finished);
        assert_eq!(self.state.index.load(Ordering::Acquire), OLD);
        self.reader_loaded.store(true, Ordering::Release);
        wait_until(&self.reclamation_finished);
        assert!(
            self.state.old_alive.load(Ordering::SeqCst),
            "forced empty-epoch reuse detached a live reader from retirement"
        );
        self.state.leave(epoch);
    }

    fn maintain(&self) {
        wait_until(&self.reader_entered);
        self.state.force_advance_once();
        self.first_advance_finished.store(true, Ordering::Release);
        wait_until(&self.reader_loaded);
        self.state.retire_old_after(ABSENT);
        for _ in 0..EPOCHS {
            self.state.force_advance_once();
        }
        self.reclamation_finished.store(true, Ordering::Release);
    }
}

#[test]
fn forced_empty_epoch_advance_cannot_detach_a_reader_from_later_retirement() {
    model_bounded(|| {
        let model = Arc::new(ForcedAdvance::new());
        let reader = spawn_on(&model, ForcedAdvance::read);
        let maintainer = spawn_on(&model, ForcedAdvance::maintain);

        join(reader);
        join(maintainer);
    });
}

#[test]
fn rotation_during_a_mutation_cannot_reclaim_under_a_new_epoch_reader() {
    model_bounded(|| {
        let model = Arc::new(Handshake::new(ModelState::new()));
        let state = &model.state;

        let writer_epoch = state.enter();
        state.force_advance_once();

        let reader = spawn_on(&model, |model| {
            let reader_epoch = model.state.enter();
            assert_eq!(model.state.index.load(Ordering::Acquire), OLD);
            model.reader_loaded.store(true, Ordering::Release);
            wait_until(&model.reclamation_attempted);
            assert!(
                model.state.old_alive.load(Ordering::SeqCst),
                "a second rotation reclaimed beneath a later-epoch reader"
            );
            model.state.leave(reader_epoch);
        });

        wait_until(&model.reader_loaded);
        state.index.store(ABSENT, Ordering::Release);
        let retirement_epoch = epoch_slot(state.current_epoch.load(Ordering::SeqCst));
        state
            .retired_epoch
            .store(retirement_epoch, Ordering::Release);
        state.leave(writer_epoch);
        for _ in 0..EPOCHS {
            state.force_advance_once();
        }
        model.reclamation_attempted.store(true, Ordering::Release);
        join(reader);
    });
}
