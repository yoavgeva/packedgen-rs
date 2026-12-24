//! Threads racing on the same keys.

use super::*;

#[test]
// A contended parking_lot mutex parks through a futex syscall whose
// variadic argument type current Miri rejects; ASan and TSan run these.
#[cfg_attr(miri, ignore = "parking_lot's futex wait fails Miri's variadic check")]
fn racing_replacements_removals_loads_clears_and_evictions_retire_every_value_once() {
    static LIVE: AtomicUsize = AtomicUsize::new(0);

    struct Tracked(u64);

    impl Tracked {
        fn new(key: u64) -> Self {
            LIVE.fetch_add(1, Ordering::Relaxed);
            Self(key)
        }
    }

    impl Clone for Tracked {
        fn clone(&self) -> Self {
            Self::new(self.0)
        }
    }

    impl Drop for Tracked {
        fn drop(&mut self) {
            let previous = LIVE.fetch_sub(1, Ordering::Relaxed);
            assert_ne!(previous, 0, "a value was dropped twice");
        }
    }

    {
        // Few keys and a small capacity keep replacements, removals, and
        // evictions colliding on the same slots.
        let cache = Arc::new(ShardedCache::<u64, Tracked>::new(64));
        let threads: Vec<_> = (0..8_u64)
            .map(|thread| {
                let cache = Arc::clone(&cache);
                thread::spawn(move || {
                    let mut state = thread * 7 + 1;
                    for round in 0..STRESS_ROUNDS {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        let key = state % 96;
                        if thread == 0 && round % 1_009 == 0 {
                            cache.clear();
                        }
                        match round % 4 {
                            0 => {
                                cache.remove(&key);
                            }
                            1 => {
                                if let Some(value) = cache.get(&key) {
                                    assert_eq!(value.0, key);
                                }
                            }
                            2 => {
                                let value = cache.get_or_insert_with(&key, || Tracked::new(key));
                                assert_eq!(value.0, key);
                            }
                            _ => {
                                cache.insert(key, Tracked::new(key));
                            }
                        }
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().expect("worker completes");
        }
        assert!(cache.len() <= 64);
    }
    assert_eq!(
        LIVE.load(Ordering::Relaxed),
        0,
        "every value was dropped once"
    );
}

#[test]
// A contended parking_lot mutex parks through a futex syscall whose
// variadic argument type current Miri rejects; ASan and TSan run these.
#[cfg_attr(miri, ignore = "parking_lot's futex wait fails Miri's variadic check")]
fn concurrent_readers_and_writers_see_only_their_own_values() {
    let cache = Arc::new(ShardedCache::new(2_000));
    let threads: Vec<_> = (0..8_u64)
        .map(|thread| {
            let cache = Arc::clone(&cache);
            thread::spawn(move || {
                let mut state = thread + 1;
                for round in 0..STRESS_ROUNDS {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    let key = state % 5_000;
                    match round % 4 {
                        0 => {
                            cache.insert(key, (key, round));
                        }
                        1 => {
                            cache.remove(&key);
                        }
                        _ => {
                            if let Some((stored, _)) = cache.get(&key) {
                                assert_eq!(stored, key, "a read returned another key's value");
                            }
                        }
                    }
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().expect("worker completes");
    }
    assert!(cache.len() <= 2_000);
    for key in 0..5_000_u64 {
        if let Some((stored, _)) = cache.get(&key) {
            assert_eq!(stored, key);
        }
    }
}
