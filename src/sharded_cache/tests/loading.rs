//! Loads shared by the callers that miss a key together.

use super::*;

#[test]
#[cfg_attr(miri, ignore = "parking_lot's futex wait fails Miri's variadic check")]
fn get_or_insert_with_loads_a_missing_key_once_across_racing_threads() -> TestResult {
    let cache = Arc::new(ShardedCache::<u64, u64>::new(1_000));
    let loads = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let cache = Arc::clone(&cache);
            let loads = Arc::clone(&loads);
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                barrier.wait();
                cache.get_or_insert_with(&7, || {
                    loads.fetch_add(1, Ordering::Relaxed);
                    thread::sleep(Duration::from_millis(20));
                    70
                })
            })
        })
        .collect();
    for thread in threads {
        assert_eq!(thread.join().map_err(|_| "a caller panicked")?, 70);
    }
    assert_eq!(loads.load(Ordering::Relaxed), 1);
    assert_eq!(cache.get(&7), Some(70));
    assert_eq!(
        cache.get_or_insert_with(&7, || 71),
        70,
        "a cached key is not loaded"
    );
    assert!(cache.flights.iter().all(|lane| lane.0.lock().is_empty()));
    Ok(())
}

#[test]
#[cfg_attr(miri, ignore = "parking_lot's futex wait fails Miri's variadic check")]
fn a_failed_or_panicking_load_hands_the_key_to_a_waiter() -> TestResult {
    for panics in [false, true] {
        let cache = Arc::new(ShardedCache::<u64, u64>::new(1_000));
        let (release, released) = std::sync::mpsc::channel::<()>();
        let load = move || {
            released
                .recv()
                .map_err(|_| "the test releases the loader")?;
            assert!(!panics, "the loader panics");
            Err("the loader fails")
        };
        let leader = {
            let cache = Arc::clone(&cache);
            thread::spawn(move || cache.get_or_try_insert_with(&5, load))
        };
        wait_for_waiters(&cache, 5, 0)?;
        let waiter = {
            let cache = Arc::clone(&cache);
            thread::spawn(move || cache.get_or_try_insert_with(&5, || Ok::<_, &str>(50)))
        };
        wait_for_waiters(&cache, 5, 1)?;
        release.send(())?;
        let led = leader.join();
        if panics {
            assert!(led.is_err(), "the leader's panic propagates");
        } else {
            let led = led.map_err(|_| "the leader panicked")?;
            assert_eq!(led, Err("the loader fails"));
        }
        let value = waiter.join().map_err(|_| "the waiter panicked")?;
        assert_eq!(value, Ok(50));
        assert_eq!(cache.get(&5), Some(50));
        assert!(cache.flights.iter().all(|lane| lane.0.lock().is_empty()));
    }
    Ok(())
}

#[test]
fn a_load_takes_its_shard_lock_twice() -> TestResult {
    // Once to list its flight, and once to insert its value, which
    // unlists the flight; the landing then has nothing left to do.
    let cache = ShardedCache::<u64, u64>::new(100);
    let locks = || SHARD_LOCKS.with(std::cell::Cell::get);
    let before = locks();
    assert_eq!(cache.get_or_insert_with(&1, || 10), 10);
    assert_eq!(locks() - before, 2);
    let before = locks();
    let GuardResult::Guard(guard) = cache.get_value_or_guard(&2, None) else {
        return Err("a missing key hands its caller the guard".into());
    };
    assert!(guard.insert(20));
    assert_eq!(locks() - before, 2);
    // A failed load has no insert: its landing unlists the flight.
    let before = locks();
    assert_eq!(cache.get_or_try_insert_with(&3, || Err(())), Err(()));
    assert_eq!(locks() - before, 2);
    assert!(cache.flights.iter().all(|lane| lane.0.lock().is_empty()));
    Ok(())
}

/// Loads `key` awaiting it, or blocking on it.
fn load(
    cache: &ShardedCache<u64, u64>,
    key: u64,
    awaited: bool,
    load: impl FnOnce() -> u64,
) -> u64 {
    if awaited {
        block_on(cache.get_or_insert_async(&key, async move { load() }))
    } else {
        cache.get_or_insert_with(&key, load)
    }
}

#[test]
#[cfg_attr(miri, ignore = "parking_lot's futex wait fails Miri's variadic check")]
fn async_and_blocking_callers_that_miss_together_load_once() -> TestResult {
    for async_leader in [true, false] {
        let cache = Arc::new(ShardedCache::<u64, u64>::new(1_000));
        let loads = Arc::new(AtomicUsize::new(0));
        let (release, released) = std::sync::mpsc::channel::<()>();
        let leader = {
            let cache = Arc::clone(&cache);
            let loads = Arc::clone(&loads);
            // 70 once the test releases the loader.
            let release = move || {
                loads.fetch_add(1, Ordering::Relaxed);
                released.recv().map_or(0, |()| 70)
            };
            thread::spawn(move || load(&cache, 7, async_leader, release))
        };
        wait_for_waiters(&cache, 7, 0)?;
        let waiters: Vec<_> = (0..6)
            .map(|index| {
                let cache = Arc::clone(&cache);
                let loads = Arc::clone(&loads);
                let count = move || {
                    loads.fetch_add(1, Ordering::Relaxed);
                    71
                };
                thread::spawn(move || load(&cache, 7, index % 2 == 0, count))
            })
            .collect();
        wait_for_waiters(&cache, 7, 6)?;
        release.send(())?;
        assert_eq!(leader.join().map_err(|_| "the leader panicked")?, 70);
        for waiter in waiters {
            assert_eq!(waiter.join().map_err(|_| "a waiter panicked")?, 70);
        }
        assert_eq!(loads.load(Ordering::Relaxed), 1, "one load");
        assert!(cache.flights.iter().all(|lane| lane.0.lock().is_empty()));
    }
    Ok(())
}
