//! Retired slots: how soon they are reclaimed, by whom, and only once.

use std::collections::VecDeque;
use std::error::Error;
use std::ptr::NonNull;
use std::sync::{Arc, mpsc};
use std::thread;

use super::TestResult;
use crate::sharded_arena::memory_hints::PREFETCHED;
use crate::sharded_arena::retired::ring::RetiredRing;
use crate::sharded_arena::retired::{FOREIGN_DRAIN_EVERY, RETIRED_QUEUES, retired_queue_index};
use crate::sharded_arena::slot::NEVER_EXPIRES;
use crate::sharded_arena::{Epochs, RECLAIM_BATCH, Reclaimed, RetiredSlots, Slot, SlotStore, fill};

/// Retires `count` filled slots from this thread, as one write would,
/// and returns how many aged slots the write reclaimed from its own queue.
#[allow(unsafe_code, reason = "fills slots taken from the test's store")]
fn retire_filled(
    epochs: &Epochs,
    retired: &RetiredSlots<u64>,
    store: &SlotStore<u64>,
    count: usize,
) -> usize {
    let pin = epochs.pin();
    let slots: Vec<_> = (0..count)
        .map(|value| {
            let (slot, _) = store.take();
            // SAFETY: `take` handed the vacant slot to this test alone.
            unsafe { fill(slot, value as u64, 1, NEVER_EXPIRES) };
            slot
        })
        .collect();
    let mut reclaimed = Reclaimed::new();
    retired.retire(&pin, slots.into_iter(), &mut reclaimed, store);
    let count = reclaimed.len;
    reclaimed.finish(store);
    drop(pin);
    count
}

#[test]
fn writes_reclaim_as_many_slots_as_they_retire() {
    let epochs = Epochs::new();
    // Declared first so it drops last: retired values live in its region.
    let store = SlotStore::new(4_096);
    let retired = RetiredSlots::new();
    assert_eq!(retire_filled(&epochs, &retired, &store, 64), 0);
    for _ in 0..3 {
        assert!(epochs.try_advance());
    }
    // All 64 are due. Dropping them in bursts would overflow allocators'
    // per-thread caches, so each write frees as many as it retires.
    for _ in 0..32 {
        assert_eq!(retire_filled(&epochs, &retired, &store, 1), 1);
    }
    assert!(epochs.try_advance());
    // The 32 left became due before the latest advance: a backlog, which
    // each write drains by as many more as it retires, while they fit
    // one reclamation batch.
    for _ in 0..8 {
        assert_eq!(retire_filled(&epochs, &retired, &store, 1), 2);
    }
    for _ in 0..4 {
        assert_eq!(retire_filled(&epochs, &retired, &store, 2), 4);
    }
    assert_eq!(
        retire_filled(&epochs, &retired, &store, 1),
        0,
        "only the backlog was due"
    );
}

#[test]
fn a_write_prefetches_the_slot_the_next_write_reclaims() -> TestResult {
    // Dropping a reclaimed value reads its slot, last touched a few
    // advances earlier. On x86, with a 1 MB L2, that read and the
    // value's own then missed in series.
    let epochs = Epochs::new();
    // Declared first so it drops last: retired values live in its region.
    let store = SlotStore::new(4_096);
    let retired = RetiredSlots::new();
    assert_eq!(retire_filled(&epochs, &retired, &store, 4), 0);
    for _ in 0..3 {
        assert!(epochs.try_advance());
    }
    PREFETCHED.with(|lines| lines.borrow_mut().clear());
    assert_eq!(retire_filled(&epochs, &retired, &store, 1), 1);
    let next = retired
        .front(retired_queue_index())
        .ok_or("three aged slots remain")?;
    assert!(
        PREFETCHED.with(|lines| lines.borrow().contains(&next)),
        "the next slot to reclaim was not prefetched"
    );
    Ok(())
}

#[test]
fn foreign_drains_leave_a_retiring_threads_queue_alone() -> TestResult {
    let epochs = Epochs::new();
    // Declared first so it drops last: retired values live in its region.
    let store = SlotStore::new(4_096);
    let retired = RetiredSlots::new();
    let (to_other, other_requests) = mpsc::channel::<usize>();
    let (to_main, other_retired) = mpsc::channel();
    thread::scope(|scope| {
        scope.spawn(|| {
            for count in other_requests {
                retire_filled(&epochs, &retired, &store, count);
                to_main.send(retired_queue_index())?;
            }
            Ok::<_, mpsc::SendError<usize>>(())
        });
        let retire_on_other = |count| -> Result<usize, Box<dyn Error>> {
            to_other.send(count)?;
            Ok(other_retired.recv()?)
        };
        let other = retire_on_other(64)?;
        if other == retired_queue_index() {
            // Thread indices 64 apart share a queue; nothing to compare.
            return Ok(());
        }
        for _ in 0..3 {
            assert!(epochs.try_advance());
        }
        // The other thread retires again, so its queue is its own to
        // drain, at its own pace.
        retire_on_other(1)?;
        let visit_every_queue = RETIRED_QUEUES * FOREIGN_DRAIN_EVERY as usize;
        for _ in 0..visit_every_queue {
            retire_filled(&epochs, &retired, &store, 1);
        }
        // Its own write reclaimed one of the 64 and queued one.
        assert_eq!(
            retired.queued(other),
            64,
            "a writer took aged slots from a thread still retiring"
        );
        // Three advances later, the other thread has retired nothing
        // since: writers drain its queue.
        for _ in 0..3 {
            assert!(epochs.try_advance());
        }
        for _ in 0..8 {
            for _ in 0..visit_every_queue {
                retire_filled(&epochs, &retired, &store, 1);
            }
            if retired.queued(other) == 0 {
                break;
            }
        }
        assert_eq!(retired.queued(other), 0, "the idle queue was not drained");
        drop(to_other);
        Ok(())
    })
}

#[test]
fn retired_rings_keep_slots_oldest_first_as_they_grow_and_wrap() {
    let slot = |index: usize| {
        NonNull::<Slot<u64>>::dangling().map_addr(|first| first.saturating_add(index * 64))
    };
    let mut ring = RetiredRing::<u64>::new();
    let mut model = VecDeque::new();
    let mut next = 0;
    // Pushes outrun pops, then pops outrun pushes, so the ring both
    // grows with its oldest slot mid-buffer and wraps without growing.
    for (pushes, pops) in [
        (5, 2),
        (40, 30),
        (3, 0),
        (100, 7),
        (0, 60),
        (17, 20),
        (64, 64),
    ] {
        for _ in 0..pushes {
            ring.push_back((next, slot(next)));
            model.push_back((next, slot(next)));
            next += 1;
        }
        assert_eq!(ring.back(), model.back().copied());
        for _ in 0..pops {
            assert_eq!(ring.front(), model.front().copied());
            assert_eq!(ring.pop_front(), model.pop_front());
        }
        assert_eq!(ring.len(), model.len());
        assert!(ring.capacity().is_power_of_two() || ring.capacity() == 0);
    }
    while let Some(oldest) = model.pop_front() {
        assert_eq!(ring.pop_front(), Some(oldest));
    }
    assert_eq!(
        (ring.pop_front(), ring.front(), ring.back()),
        (None, None, None)
    );
}

#[test]
fn a_writes_reclamation_batch_fits_a_cache_line() {
    assert!(std::mem::size_of::<Reclaimed<u64>>() <= 64);
}

#[test]
#[allow(unsafe_code, reason = "fills slots taken from the test's store")]
fn a_finished_batch_drops_its_values_once() {
    let drops = Arc::new(());
    // Declared first so it drops last: the values live in its region.
    let store = SlotStore::<Arc<()>>::new(64);
    for count in [1, 2, RECLAIM_BATCH] {
        let mut batch = Reclaimed::new();
        for _ in 0..count {
            let (slot, _) = store.take();
            // SAFETY: `take` handed the vacant slot to this test alone.
            unsafe { fill(slot, Arc::clone(&drops), 1, NEVER_EXPIRES) };
            batch.slots[batch.len] = slot;
            batch.len += 1;
        }
        batch.finish(&store);
        assert_eq!(Arc::strong_count(&drops), 1, "{count} values dropped");
        // Finished, the batch holds nothing: finishing again drops
        // nothing twice.
        batch.finish(&store);
        assert_eq!(Arc::strong_count(&drops), 1);
    }
}
