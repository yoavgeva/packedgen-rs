//! `ShardedCache`'s reclamation by generation token: how far the generation
//! must advance past a retired slot's tag.

use loom::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use loom::sync::{Arc, Mutex};

use crate::direct_epoch_protocol::{
    EPOCHS, enter_epoch, leave_epoch, next_epoch_token, plan_epoch_advance, reclaim_at,
};
use crate::{ABSENT, Handshake, NO_RETIRED_EPOCH, OLD, join, model_bounded, spawn_on, wait_until};

/// `ShardedCache`'s reclamation: a writer pinned before unpublishing a slot
/// tags it with the generation token read afterwards, and any thread may
/// free it once the generation reaches the slot's due token.
struct TokenModel {
    generation: AtomicUsize,
    readers: [AtomicUsize; EPOCHS],
    advancing: Mutex<()>,
    index: AtomicUsize,
    old_alive: AtomicBool,
    due: AtomicUsize,
}

impl TokenModel {
    fn new() -> Self {
        Self {
            generation: AtomicUsize::new(0),
            readers: std::array::from_fn(|_| AtomicUsize::new(0)),
            advancing: Mutex::new(()),
            index: AtomicUsize::new(OLD),
            old_alive: AtomicBool::new(true),
            due: AtomicUsize::new(NO_RETIRED_EPOCH),
        }
    }

    fn enter(&self) -> usize {
        enter_epoch(
            || self.generation.load(Ordering::SeqCst),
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
        if self.index.load(Ordering::Acquire) == OLD {
            assert!(
                self.old_alive.load(Ordering::SeqCst),
                "a pinned reader observed a reclaimed slot"
            );
        }
        self.leave(epoch);
    }

    /// Unpublishes the old slot while pinned and tags it with `age`
    /// applied to the generation read afterwards.
    fn retire_old(&self, age: fn(usize) -> usize) {
        let epoch = self.enter();
        self.index.swap(ABSENT, Ordering::AcqRel);
        let tag = self.generation.load(Ordering::SeqCst);
        // Production queues the slot under a mutex; release-acquire on the
        // due token models that hand-off to the reclaimer.
        self.due.store(age(tag), Ordering::Release);
        self.leave(epoch);
    }

    fn try_advance(&self) {
        let Ok(_advancing) = self.advancing.try_lock() else {
            return;
        };
        let generation = self.generation.load(Ordering::SeqCst);
        let Some(advance) = plan_epoch_advance(generation, |epoch| {
            self.readers[epoch].fetch_add(0, Ordering::SeqCst) == 0
        }) else {
            return;
        };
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

fn one_advance(tag: usize) -> usize {
    let next = next_epoch_token(tag);
    assert!(next.is_some(), "the model's tokens stay small");
    next.unwrap_or(NO_RETIRED_EPOCH)
}

#[test]
fn token_aged_reclamation_never_frees_under_a_reader() {
    model_bounded(|| {
        let state = Arc::new(TokenModel::new());
        let reader = spawn_on(&state, TokenModel::read_once);
        let writer = spawn_on(&state, |state| state.retire_old(reclaim_at));
        let reclaimer = spawn_on(&state, |state| {
            for _ in 0..EPOCHS {
                state.try_advance();
                state.reclaim_if_due();
            }
        });
        join(reader);
        join(writer);
        join(reclaimer);
    });
}

/// Admits a reader at the epoch after the writer's pin, as a racing rotation
/// can, and checks that `age` keeps the slot alive until that reader leaves.
fn model_reader_admitted_after_the_writers_pin(age: fn(usize) -> usize) {
    model_bounded(move || {
        let model = Arc::new(Handshake::new(TokenModel::new()));
        let state = &model.state;

        let writer_epoch = state.enter();
        state.try_advance();

        let reader = spawn_on(&model, |model| {
            let epoch = model.state.enter();
            assert_eq!(model.state.index.load(Ordering::Acquire), OLD);
            model.reader_loaded.store(true, Ordering::Release);
            wait_until(&model.reclamation_attempted);
            assert!(
                model.state.old_alive.load(Ordering::SeqCst),
                "a slot was reclaimed beneath a later-epoch reader"
            );
            model.state.leave(epoch);
        });

        wait_until(&model.reader_loaded);
        state.index.swap(ABSENT, Ordering::AcqRel);
        let tag = state.generation.load(Ordering::SeqCst);
        state.due.store(age(tag), Ordering::Release);
        state.leave(writer_epoch);
        for _ in 0..EPOCHS {
            state.try_advance();
        }
        state.reclaim_if_due();
        model.reclamation_attempted.store(true, Ordering::Release);
        join(reader);
    });
}

#[test]
fn token_aged_reclamation_waits_for_a_reader_admitted_after_the_writers_pin() {
    model_reader_admitted_after_the_writers_pin(reclaim_at);
}

#[test]
#[should_panic(expected = "a slot was reclaimed beneath a later-epoch reader")]
fn one_advance_of_aging_reclaims_beneath_a_later_epoch_reader() {
    // Negative control: the model must catch aging too short to cover a
    // reader admitted during a racing rotation.
    model_reader_admitted_after_the_writers_pin(one_advance);
}
