//! Writes that supersede the loads of their keys.

use super::*;

#[test]
fn a_write_while_a_key_loads_keeps_the_load_from_caching_over_it() {
    // A source updated and the key removed while its old value loads,
    // as an invalidation does: the load is stale and must not land.
    let cache = ShardedCache::<u64, u64>::new(100);
    let GuardResult::Guard(stale) = cache.get_value_or_guard(&1, None) else {
        panic!("a missing key hands its caller the guard");
    };
    assert!(!cache.remove(&1), "nothing was cached to remove");
    let GuardResult::Guard(fresh) = cache.get_value_or_guard(&1, Some(Duration::ZERO)) else {
        panic!("a caller after the removal loads again instead of waiting");
    };
    assert!(!stale.insert(10), "the load the removal superseded");
    assert_eq!(cache.get(&1), None);
    assert!(fresh.insert(11));
    assert_eq!(cache.get(&1), Some(11));

    // An insert while the key loads wins over the loaded value.
    let GuardResult::Guard(stale) = cache.get_value_or_guard(&2, None) else {
        panic!("a missing key hands its caller the guard");
    };
    assert!(cache.insert(2, 21));
    assert!(!stale.insert(20));
    assert_eq!(cache.get(&2), Some(21));

    // Loaders get their value, but do not cache it over the write.
    assert_eq!(
        cache.get_or_insert_with(&3, || {
            cache.remove(&3);
            30
        }),
        30
    );
    assert_eq!(cache.get(&3), None);
    assert_eq!(
        block_on(cache.get_or_insert_async(&4, async {
            cache.insert_many([(4, 41), (5, 51)]);
            40
        })),
        40
    );
    assert_eq!(cache.get(&4), Some(41));

    // Clearing or draining the cache supersedes every load.
    let GuardResult::Guard(stale) = cache.get_value_or_guard(&6, None) else {
        panic!("a missing key hands its caller the guard");
    };
    cache.clear();
    assert!(!stale.insert(60));
    let GuardResult::Guard(stale) = cache.get_value_or_guard(&7, None) else {
        panic!("a missing key hands its caller the guard");
    };
    cache.drain().for_each(drop);
    assert!(!stale.insert(70));
    assert!(cache.is_empty());
    assert!(cache.flights.iter().all(|lane| lane.0.lock().is_empty()));
}

#[test]
#[cfg_attr(miri, ignore = "parking_lot's futex wait fails Miri's variadic check")]
fn loads_racing_invalidations_never_leave_a_stale_value_cached() {
    // A writer updates a source, then invalidates the key by removing
    // it or writing the new version through; loaders read the source on
    // a miss. Once a version is invalidated, the key holds it or
    // nothing: never a version loaded before it.
    for write_through in [false, true] {
        let cache = ShardedCache::<u64, u64>::new(64);
        let source = Mutex::new(0_u64);
        let done = AtomicBool::new(false);
        thread::scope(|scope| {
            scope.spawn(|| {
                // Stops the loaders even if an assertion fails.
                struct Done<'flag>(&'flag AtomicBool);
                impl Drop for Done<'_> {
                    fn drop(&mut self) {
                        self.0.store(true, Ordering::Relaxed);
                    }
                }
                let _done = Done(&done);
                for version in 1..=500 {
                    *source.lock() = version;
                    if write_through {
                        cache.insert(0, version);
                    } else {
                        cache.remove(&0);
                    }
                    for _ in 0..20 {
                        if let Some(cached) = cache.peek(&0) {
                            assert_eq!(cached, version, "write-through {write_through}");
                        }
                        thread::yield_now();
                    }
                }
            });
            for loader in 0..3 {
                let (cache, source, done) = (&cache, &source, &done);
                scope.spawn(move || {
                    let load = || {
                        let version = *source.lock();
                        thread::yield_now();
                        version
                    };
                    let mut round = 0_u64;
                    while !done.load(Ordering::Relaxed) {
                        round += 1;
                        if loader == 0 {
                            if let GuardResult::Guard(guard) = cache.get_value_or_guard(&0, None) {
                                guard.insert(load());
                            }
                        } else if round.is_multiple_of(2) {
                            cache.get_or_insert_with(&0, load);
                        } else {
                            block_on(cache.get_or_insert_async(&0, async { load() }));
                        }
                    }
                });
            }
        });
        assert!(cache.flights.iter().all(|lane| lane.0.lock().is_empty()));
        assert!(cache.shards.iter().all(|shard| shard.lock().loads() == 0));
    }
}

#[test]
fn superseded_loads_give_back_their_slots_and_drop_their_values() {
    static LIVE: AtomicUsize = AtomicUsize::new(0);

    struct Tracked;

    impl Tracked {
        fn new() -> Self {
            LIVE.fetch_add(1, Ordering::Relaxed);
            Self
        }
    }

    impl Clone for Tracked {
        fn clone(&self) -> Self {
            Self::new()
        }
    }

    impl Drop for Tracked {
        fn drop(&mut self) {
            LIVE.fetch_sub(1, Ordering::Relaxed);
        }
    }

    let cache = ShardedCache::<u64, Tracked>::new(64);
    let rounds = if cfg!(miri) { 200 } else { 20_000 };
    for round in 0..rounds {
        let key = round % 8;
        drop(cache.get_or_insert_with(&key, || {
            cache.remove(&key);
            Tracked::new()
        }));
    }
    assert!(cache.is_empty(), "every load was superseded");
    let entries = cache.memory_used().entries;
    assert!(
        entries < size_of::<Slot<(u64, Tracked)>>() * 4_096,
        "{entries} bytes of slots for loads that cached nothing"
    );
    cache.maintain();
    assert_eq!(LIVE.load(Ordering::Relaxed), 0);
}
