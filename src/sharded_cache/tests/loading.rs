//! Loads shared by the callers that miss a key together.

use super::*;

#[test]
#[cfg_attr(miri, ignore = "parking_lot's futex wait fails Miri's variadic check")]
fn get_or_insert_with_loads_a_missing_key_once_across_racing_threads() {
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
        assert_eq!(thread.join().expect("caller completes"), 70);
    }
    assert_eq!(loads.load(Ordering::Relaxed), 1);
    assert_eq!(cache.get(&7), Some(70));
    assert_eq!(
        cache.get_or_insert_with(&7, || unreachable!("a cached key is not loaded")),
        70
    );
    assert!(cache.flights.iter().all(|lane| lane.0.lock().is_empty()));
}

#[test]
#[cfg_attr(miri, ignore = "parking_lot's futex wait fails Miri's variadic check")]
fn a_failed_or_panicking_load_hands_the_key_to_a_waiter() {
    for panics in [false, true] {
        let cache = Arc::new(ShardedCache::<u64, u64>::new(1_000));
        let (release, released) = std::sync::mpsc::channel::<()>();
        let leader = {
            let cache = Arc::clone(&cache);
            thread::spawn(move || {
                cache.get_or_try_insert_with(&5, || {
                    released.recv().expect("the test releases the loader");
                    assert!(!panics, "the loader panics");
                    Err("the loader fails")
                })
            })
        };
        wait_for_waiters(&cache, 5, 0);
        let waiter = {
            let cache = Arc::clone(&cache);
            thread::spawn(move || cache.get_or_try_insert_with(&5, || Ok::<_, &str>(50)))
        };
        wait_for_waiters(&cache, 5, 1);
        release.send(()).expect("the leader is loading");
        let led = leader.join();
        if panics {
            assert!(led.is_err(), "the leader's panic propagates");
        } else {
            assert_eq!(led.expect("the leader returns"), Err("the loader fails"));
        }
        assert_eq!(waiter.join().expect("the waiter completes"), Ok(50));
        assert_eq!(cache.get(&5), Some(50));
        assert!(cache.flights.iter().all(|lane| lane.0.lock().is_empty()));
    }
}

#[test]
fn a_load_takes_its_shard_lock_twice() {
    // Once to list its flight, and once to insert its value, which
    // unlists the flight; the landing then has nothing left to do.
    let cache = ShardedCache::<u64, u64>::new(100);
    let locks = || SHARD_LOCKS.with(std::cell::Cell::get);
    let before = locks();
    assert_eq!(cache.get_or_insert_with(&1, || 10), 10);
    assert_eq!(locks() - before, 2);
    let before = locks();
    let GuardResult::Guard(guard) = cache.get_value_or_guard(&2, None) else {
        panic!("a missing key hands its caller the guard");
    };
    assert!(guard.insert(20));
    assert_eq!(locks() - before, 2);
    // A failed load has no insert: its landing unlists the flight.
    let before = locks();
    assert_eq!(cache.get_or_try_insert_with(&3, || Err(())), Err(()));
    assert_eq!(locks() - before, 2);
    assert!(cache.flights.iter().all(|lane| lane.0.lock().is_empty()));
}

#[test]
#[cfg_attr(miri, ignore = "parking_lot's futex wait fails Miri's variadic check")]
fn async_and_blocking_callers_that_miss_together_load_once() {
    for async_leader in [true, false] {
        let cache = Arc::new(ShardedCache::<u64, u64>::new(1_000));
        let loads = Arc::new(AtomicUsize::new(0));
        let (release, released) = std::sync::mpsc::channel::<()>();
        let leader = {
            let cache = Arc::clone(&cache);
            let loads = Arc::clone(&loads);
            thread::spawn(move || {
                let load = move || {
                    loads.fetch_add(1, Ordering::Relaxed);
                    released.recv().expect("the test releases the loader");
                    70
                };
                if async_leader {
                    block_on(cache.get_or_insert_async(&7, async move { load() }))
                } else {
                    cache.get_or_insert_with(&7, load)
                }
            })
        };
        wait_for_waiters(&cache, 7, 0);
        let waiters: Vec<_> = (0..6)
            .map(|index| {
                let cache = Arc::clone(&cache);
                let loads = Arc::clone(&loads);
                thread::spawn(move || {
                    let load = move || {
                        loads.fetch_add(1, Ordering::Relaxed);
                        71
                    };
                    if index % 2 == 0 {
                        block_on(cache.get_or_insert_async(&7, async move { load() }))
                    } else {
                        cache.get_or_insert_with(&7, load)
                    }
                })
            })
            .collect();
        wait_for_waiters(&cache, 7, 6);
        release.send(()).expect("the leader is loading");
        assert_eq!(leader.join().expect("the leader completes"), 70);
        for waiter in waiters {
            assert_eq!(waiter.join().expect("a waiter completes"), 70);
        }
        assert_eq!(loads.load(Ordering::Relaxed), 1, "one load");
        assert!(cache.flights.iter().all(|lane| lane.0.lock().is_empty()));
    }
}
