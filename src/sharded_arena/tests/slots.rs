//! The slab: its region, its overflow chunks, and each thread's stacks.

use std::sync::Arc;
use std::thread;

use super::{TestResult, joined};
use crate::sharded_arena::{OVERFLOW_HANDLE, STACK_BORROWS, SlotStore};

#[test]
fn slots_come_from_one_region_until_it_fills() {
    let store = SlotStore::<u64>::new(100);
    let taken: Vec<_> = (0..100).map(|_| store.take()).collect();
    for &(slot, handle) in &taken {
        assert_eq!(handle & OVERFLOW_HANDLE, 0);
        assert_eq!(store.slot(handle), slot, "a region handle names its slot");
    }
    let slots: Vec<_> = taken.iter().map(|&(slot, _)| slot).collect();
    assert!(
        slots.iter().all(|&slot| store.in_region(slot)),
        "a slot came from outside the region"
    );
    let mut addresses: Vec<_> = slots.iter().map(|slot| slot.as_ptr() as usize).collect();
    addresses.sort_unstable();
    addresses.dedup();
    assert_eq!(addresses.len(), 100, "a region slot was handed out twice");
    let (extra, handle) = store.take();
    assert!(!store.in_region(extra), "the region holds only 100 slots");
    assert_ne!(handle & OVERFLOW_HANDLE, 0);
    assert_eq!(
        store.slot(handle),
        extra,
        "an overflow handle names its slot"
    );
    store.give(&slots);
    store.give(&[extra]);
}

#[test]
fn a_threads_first_stack_passes_to_a_live_store_once_its_store_drops() -> TestResult {
    joined(thread::spawn(|| {
        let first = SlotStore::<u64>::new(64);
        let (slot, _) = first.take();
        first.give(&[slot]);
        drop(first);
        let second = SlotStore::<u64>::new(64);
        let (slot, _) = second.take();
        let before = STACK_BORROWS.with(std::cell::Cell::get);
        for _ in 0..100 {
            second.give(&[slot]);
            assert_eq!(second.take().0, slot, "the stack is last in, first out");
        }
        assert_eq!(
            STACK_BORROWS.with(std::cell::Cell::get),
            before,
            "the second store's slots went through the list of stacks"
        );
        second.give(&[slot]);
    }))
}

#[test]
fn a_threads_vacant_slots_return_to_the_depot_when_it_exits() -> TestResult {
    let store = Arc::new(SlotStore::<u64>::new(256));
    let writer = Arc::clone(&store);
    // Joined, not scoped: a scope can end before the thread's
    // thread-locals are destroyed.
    joined(thread::spawn(move || {
        let slots: Vec<_> = (0..40).map(|_| writer.take().0).collect();
        writer.give(&slots);
    }))?;
    // Two batches of 32 left the depot; all 64 came back.
    assert_eq!(store.depot_len(), 64);
    Ok(())
}

#[test]
fn overflow_chunks_are_freed_once_their_slots_return() {
    let store = SlotStore::<u64>::new(16);
    assert!(!store.names_chunk(0), "no chunk was allocated yet");
    let region: Vec<_> = (0..16).map(|_| store.take().0).collect();
    let overflow: Vec<_> = (0..1_000)
        .map(|_| {
            let (slot, handle) = store.take();
            assert_eq!(
                store.slot(handle),
                slot,
                "an overflow handle names its slot"
            );
            slot
        })
        .collect();
    assert!(overflow.iter().all(|&slot| !store.in_region(slot)));
    assert!(store.overflow_chunks() > 0);
    assert!(store.names_chunk(0));
    // Ids no chunk has reached: in a directory block never allocated, and
    // past the directory's end.
    assert!(!store.names_chunk(4_096), "no chunk has this id yet");
    assert!(!store.names_chunk(usize::MAX), "no chunk can have this id");
    store.give(&overflow[..500]);
    assert!(
        store.overflow_chunks() > 0,
        "half the overflow is still out"
    );
    store.give(&overflow[500..]);
    assert_eq!(
        store.overflow_chunks(),
        0,
        "a vacant overflow chunk was kept"
    );
    assert!(
        !store.names_chunk(0),
        "a freed chunk's handles still decode"
    );
    store.give(&region);
    assert!(
        store.in_region(store.take().0),
        "vacant region slots come first"
    );
}
