//! A counter of open writers that a closer must never mistake for idle.

use loom::sync::Arc;
use loom::sync::atomic::{AtomicUsize, Ordering};

use crate::{join, model_bounded, spawn_on};

const WRITER_COUNT_MASK: usize = 0b11;
const WRITER_CLOSED: usize = 0b100;

fn try_acquire_writer(counter: &AtomicUsize) -> bool {
    let mut state = counter.load(Ordering::Relaxed);
    loop {
        if state & WRITER_CLOSED != 0 || state & WRITER_COUNT_MASK == WRITER_COUNT_MASK {
            return false;
        }
        match counter.compare_exchange_weak(state, state + 1, Ordering::Acquire, Ordering::Relaxed)
        {
            Ok(_) => return true,
            Err(observed) => state = observed,
        }
    }
}

fn close_writer_counter(counter: &AtomicUsize) {
    let mut state = counter.load(Ordering::Acquire);
    loop {
        if state & WRITER_CLOSED != 0 || state & WRITER_COUNT_MASK != 0 {
            return;
        }
        match counter.compare_exchange_weak(
            state,
            state | WRITER_CLOSED,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => return,
            Err(observed) => state = observed,
        }
    }
}

fn acquire_and_release(counter: &AtomicUsize) {
    if try_acquire_writer(counter) {
        let previous = counter.fetch_sub(1, Ordering::Release);
        assert_ne!(previous & WRITER_COUNT_MASK, 0);
    }
}

#[test]
fn full_writer_counter_never_looks_quiescent_to_a_closer() {
    model_bounded(|| {
        // Two long-lived guards are already present. Of two racing new
        // acquisitions, at most one can consume the final modeled count.
        let counter = Arc::new(AtomicUsize::new(WRITER_COUNT_MASK - 1));
        let mut joins = Vec::new();
        for _ in 0..2 {
            joins.push(spawn_on(&counter, acquire_and_release));
        }
        let closer = spawn_on(&counter, close_writer_counter);

        for writer in joins {
            join(writer);
        }
        join(closer);
        let final_state = counter.load(Ordering::Acquire);
        assert_eq!(final_state & WRITER_COUNT_MASK, WRITER_COUNT_MASK - 1);
        assert_eq!(final_state & WRITER_CLOSED, 0);
    });
}
