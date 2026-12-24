//! Removed values and their slots coming back.

use super::*;

#[test]
fn drop_releases_every_value() {
    let value = Arc::new(());
    {
        let cache = ShardedCache::new(100);
        for key in 0..1_000_u64 {
            cache.insert(key, Arc::clone(&value));
        }
        cache.remove(&999);
    }
    assert_eq!(Arc::strong_count(&value), 1);
}

#[test]
fn maintain_drops_removed_values() {
    let value = Arc::new(());
    let cache = ShardedCacheBuilder::new(64)
        .shards(1)
        .build::<u64, Arc<()>>();
    for key in 0..1_000 {
        cache.insert(key, Arc::clone(&value));
    }
    cache.clear();
    assert!(
        Arc::strong_count(&value) > 1,
        "a write reclaims only entries aged past three advances"
    );
    cache.maintain();
    assert_eq!(
        Arc::strong_count(&value),
        1,
        "maintain dropped every removed value"
    );
}

#[test]
#[cfg_attr(miri, ignore = "twenty thousand inserts past the slab region")]
fn memory_a_guard_held_is_freed_after_it_drops() {
    let cache = ShardedCacheBuilder::new(256).shards(1).build::<u64, u64>();
    let guard = cache.pin();
    for key in 0..20_000 {
        cache.insert(key, key);
    }
    assert!(
        cache.slots.overflow_chunks() > 0,
        "a guard keeps every removed entry, past the slab region"
    );
    let in_overflow = cache
        .table
        .iter()
        .flat_map(|bucket| &bucket.handles)
        .filter(|handle| handle.load(Ordering::Relaxed) & OVERFLOW_HANDLE != 0)
        .count();
    assert!(in_overflow > 0, "cached entries live in overflow slots");
    let found = (0..20_000_u64)
        .filter(|key| {
            let value = cache.get(key);
            assert!(value.is_none_or(|value| value == *key));
            value.is_some()
        })
        .count();
    assert_eq!(found, cache.len(), "every cached entry reads back");
    drop(guard);
    cache.clear();
    cache.maintain();
    assert_eq!(
        cache.slots.overflow_chunks(),
        0,
        "the slots the guard held stayed allocated"
    );
    for key in 0..20_000 {
        cache.insert(key, key);
    }
    assert_eq!(
        cache.slots.overflow_chunks(),
        0,
        "writes took overflow slots while region slots were vacant"
    );
}

#[test]
// Threads take turns, so no parking_lot lock is ever contended.
fn a_thread_that_exits_returns_its_vacant_slots() -> TestResult {
    let cache = Arc::new(ShardedCacheBuilder::new(64).shards(1).build::<u64, u64>());
    {
        let cache = Arc::clone(&cache);
        thread::spawn(move || {
            for key in 0..2_000 {
                cache.insert(key, key);
            }
            cache.clear();
            cache.maintain();
        })
        .join()
        .map_err(|_| "the writer panicked")?;
    }
    assert!(
        cache.slots.depot_len() > 0,
        "the exited thread's stack returned to the depot"
    );
    Ok(())
}

#[test]
// Threads take turns, so no parking_lot lock is ever contended.
fn dropping_a_cache_leaves_other_threads_stacks_harmless() -> TestResult {
    let first = Arc::new(ShardedCache::<u64, u64>::new(64));
    let (go, wait) = std::sync::mpsc::channel::<()>();
    let (done, finished) = std::sync::mpsc::channel::<()>();
    let worker = {
        let first = Arc::clone(&first);
        thread::spawn(move || {
            for key in 0..500 {
                first.insert(key, key);
            }
            first.clear();
            first.maintain();
            drop(first);
            done.send(()).map_err(|_| "the test waits")?;
            // The first cache is gone; this thread's stack for it holds
            // freed slots that must never be touched again.
            wait.recv().map_err(|_| "the test releases the worker")?;
            let second = ShardedCache::<u64, u64>::new(64);
            for key in 0..500 {
                second.insert(key, key + 1);
            }
            assert_eq!(second.get(&499), Some(500));
            Ok::<_, &str>(())
        })
    };
    finished.recv()?;
    drop(first);
    go.send(())?;
    worker.join().map_err(|_| "the worker panicked")??;
    Ok(())
}

#[test]
fn writes_that_remove_one_entry_retire_it_without_the_loop() {
    let cache: ShardedCache<u64, u64> = ShardedCacheBuilder::new(64).shards(1).build();
    let looped = || LOOPED_RETIREMENTS.with(std::cell::Cell::get);
    for key in 0..32 {
        cache.insert(key, key);
    }
    let before = looped();
    for key in 0..32 {
        assert!(cache.insert(key, key + 1), "a replacement");
    }
    assert!(cache.remove(&0));
    assert!(cache.remove_if(&1, |_| true));
    assert!(cache.replace(2, 3).is_ok());
    assert_eq!(looped(), before, "one removed entry went through the loop");
    cache.clear();
    assert_eq!(looped(), before + 1, "a clear's many entries take the loop");
}

#[test]
fn writes_reach_the_threads_slot_stack_without_searching() -> TestResult {
    // A thread of its own, whose first slot stack is this cache's.
    thread::spawn(|| {
        let cache: ShardedCache<u64, u64> = ShardedCacheBuilder::new(64).shards(1).build();
        let searches = || STACK_SEARCHES.with(std::cell::Cell::get);
        for key in 0..32 {
            cache.insert(key, key);
        }
        let before = searches();
        for round in 1..=8 {
            for key in 0..32 {
                assert!(cache.insert(key, key + round), "a replacement");
            }
        }
        // Only refilling an empty stack searches, once per batch of
        // slots; taking a slot and giving one back do not.
        assert!(
            searches() - before <= 256 / 16,
            "{} searches in 256 writes",
            searches() - before
        );
    })
    .join()
    .map_err(|_| "the writer panicked")?;
    Ok(())
}

#[test]
fn a_single_cache_threads_writes_skip_the_shared_stack_list() -> TestResult {
    thread::spawn(|| {
        let cache: ShardedCache<u64, u64> = ShardedCacheBuilder::new(64).shards(1).build();
        let borrows = || STACK_BORROWS.with(std::cell::Cell::get);
        let before = borrows();
        for round in 0..=8 {
            for key in 0..32 {
                cache.insert(key, key + round);
            }
        }
        assert_eq!(
            borrows(),
            before,
            "a write borrowed the list of slot stacks"
        );
    })
    .join()
    .map_err(|_| "the writer panicked")?;
    Ok(())
}

#[test]
#[cfg_attr(miri, ignore = "parking_lot's futex wait fails Miri's variadic check")]
fn other_writers_drain_the_retired_queue_of_an_idle_thread() -> TestResult {
    let cache = Arc::new(ShardedCacheBuilder::new(256).shards(4).build::<u64, u64>());
    let idle_queue = {
        let cache = Arc::clone(&cache);
        thread::spawn(move || {
            for key in 0..5_000 {
                cache.insert(key, key);
            }
            crate::sharded_arena::retired_queue_index()
        })
        .join()
        .map_err(|_| "the idle thread panicked")?
    };
    if idle_queue == crate::sharded_arena::retired_queue_index() {
        // Thread indices 64 apart share a queue; nothing to compare.
        return Ok(());
    }
    assert!(
        cache.retired.queued(idle_queue) > 0,
        "the idle thread left retirements"
    );
    // Only this thread's periodic foreign drains reach the idle queue.
    for key in 10_000..10_000 + 40_000 * CHURN_SCALE {
        cache.insert(key, key);
    }
    assert_eq!(
        cache.retired.queued(idle_queue),
        0,
        "the idle thread's queue was not drained"
    );
    Ok(())
}
