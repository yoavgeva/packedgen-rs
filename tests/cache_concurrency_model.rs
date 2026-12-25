//! Exhaustive small-state models for the direct cache publication and QSBR protocol.

#[path = "../src/direct_epoch_protocol.rs"]
mod direct_epoch_protocol;

/// The models, by the part of the protocol each checks.
mod cache_concurrency_model {
    mod announcements;
    mod masked_advances;
    mod publication;
    mod token_aging;
    mod writer_counter;
}

use std::sync::PoisonError;

use loom::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use loom::sync::{Arc, Mutex, MutexGuard};
use loom::thread::{self, JoinHandle};

const ABSENT: usize = 0;
const OLD: usize = 1;
const NEW: usize = 2;
const NO_RETIRED_EPOCH: usize = usize::MAX;

fn model_bounded(model: impl Fn() + Send + Sync + 'static) {
    let mut builder = loom::model::Builder::new();
    // Three preemptions cover every deliberately forced regression below and
    // keep the general three-thread models practical in ordinary CI. A caller
    // can request a deeper run with LOOM_MAX_PREEMPTIONS.
    if builder.preemption_bound.is_none() {
        builder.preemption_bound = Some(3);
    }
    builder.check(model);
}

/// An atomic that one modeled thread at a time changes, as production's
/// generation and announcement words are.
///
/// Loom tries another order of two accesses only if the first is the last one
/// that the atomic has seen. The thread that changes it reads it first, and
/// that read would hide another thread's from Loom. So it reads its own value
/// with `own`, from a copy that Loom doesn't watch.
struct Owned {
    modeled: AtomicUsize,
    latest: std::sync::atomic::AtomicUsize,
}

impl Owned {
    fn new(value: usize) -> Self {
        Self {
            modeled: AtomicUsize::new(value),
            latest: std::sync::atomic::AtomicUsize::new(value),
        }
    }

    /// The value, for the thread that changes it.
    fn own(&self) -> usize {
        self.latest.load(Ordering::Relaxed)
    }

    fn load(&self, ordering: Ordering) -> usize {
        self.modeled.load(ordering)
    }

    fn store(&self, value: usize, ordering: Ordering) {
        self.modeled.store(value, ordering);
        self.latest.store(value, Ordering::Relaxed);
    }

    /// Replaces the thread's own value, as an advance does.
    fn replace(&self, value: usize) {
        let own = self.own();
        assert_eq!(
            self.modeled
                .compare_exchange(own, value, Ordering::SeqCst, Ordering::SeqCst),
            Ok(own),
            "the modeled changes are serialized"
        );
        self.latest.store(value, Ordering::Relaxed);
    }
}

/// Starts a modeled thread that runs `body` on a share of `state`.
fn spawn_on<S: 'static>(state: &Arc<S>, body: impl FnOnce(&S) + 'static) -> JoinHandle<()> {
    let state = Arc::clone(state);
    thread::spawn(move || body(&state))
}

/// Waits for a modeled thread. One that panics fails the model by itself.
fn join(thread: JoinHandle<()>) {
    assert!(thread.join().is_ok(), "a modeled thread panicked");
}

/// Locks a modeled mutex, which Loom never poisons.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn wait_until(flag: &AtomicBool) {
    while !flag.load(Ordering::Acquire) {
        thread::yield_now();
    }
}

/// A model whose reader loads the old handle before a reclamation is
/// attempted, and checks it afterwards.
struct Handshake<S> {
    state: S,
    reader_loaded: AtomicBool,
    reclamation_attempted: AtomicBool,
}

impl<S> Handshake<S> {
    fn new(state: S) -> Self {
        Self {
            state,
            reader_loaded: AtomicBool::new(false),
            reclamation_attempted: AtomicBool::new(false),
        }
    }
}
