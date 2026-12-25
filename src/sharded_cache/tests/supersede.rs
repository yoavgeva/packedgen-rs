//! Writes that supersede the loads of their keys.

use super::*;

#[test]
fn a_write_while_a_key_loads_keeps_the_load_from_caching_over_it() -> TestResult {
    // A source updated and the key removed while its old value loads,
    // as an invalidation does: the load is stale and must not land.
    let cache = ShardedCache::<u64, u64>::new(100);
    let GuardResult::Guard(stale) = cache.get_value_or_guard(&1, None) else {
        return Err("a missing key hands its caller the guard".into());
    };
    assert!(!cache.remove(&1), "nothing was cached to remove");
    let GuardResult::Guard(fresh) = cache.get_value_or_guard(&1, Some(Duration::ZERO)) else {
        return Err("a caller after the removal loads again instead of waiting".into());
    };
    assert!(!stale.insert(10), "the load the removal superseded");
    assert_eq!(cache.get(&1), None);
    assert!(fresh.insert(11));
    assert_eq!(cache.get(&1), Some(11));

    // An insert while the key loads wins over the loaded value.
    let GuardResult::Guard(stale) = cache.get_value_or_guard(&2, None) else {
        return Err("a missing key hands its caller the guard".into());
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
        return Err("a missing key hands its caller the guard".into());
    };
    cache.clear();
    assert!(!stale.insert(60));
    let GuardResult::Guard(stale) = cache.get_value_or_guard(&7, None) else {
        return Err("a missing key hands its caller the guard".into());
    };
    cache.drain().for_each(drop);
    assert!(!stale.insert(70));
    assert!(cache.is_empty());
    assert!(cache.flights.iter().all(|lane| lane.0.lock().is_empty()));
    Ok(())
}

/// Sets its flag when dropped, so the loaders stop even if an assertion
/// fails.
struct Done<'flag>(&'flag AtomicBool);

impl Drop for Done<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Updates `source`, invalidates key 0 by writing the version through or
/// removing the key, and checks that no older version is cached after.
fn invalidate(cache: &ShardedCache<u64, u64>, source: &Mutex<u64>, write_through: bool) {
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
}

/// Loads key 0 from `source` whenever it misses, through the API that
/// `loader` picks, until `done`.
fn keep_loading(
    cache: &ShardedCache<u64, u64>,
    source: &Mutex<u64>,
    done: &AtomicBool,
    loader: usize,
) {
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
                let _done = Done(&done);
                invalidate(&cache, &source, write_through);
            });
            for loader in 0..3 {
                let (cache, source, done) = (&cache, &source, &done);
                scope.spawn(move || keep_loading(cache, source, done, loader));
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

/// The guard a caller that misses `key` is handed.
fn miss(
    cache: &ShardedCache<u64, u64>,
    key: u64,
) -> Result<PlaceholderGuard<'_, u64, u64>, &'static str> {
    match cache.get_value_or_guard(&key, None) {
        GuardResult::Guard(guard) => Ok(guard),
        _ => Err("a missing key hands its caller the guard"),
    }
}

#[test]
fn remove_if_supersedes_the_load_of_its_key() -> TestResult {
    let cache = ShardedCache::<u64, u64>::new(100);
    let stale = miss(&cache, 1)?;
    assert!(!cache.remove_if(&1, |_| true), "nothing cached to remove");
    assert!(!stale.insert(10), "a load the removal superseded");
    assert_eq!(cache.get(&1), None);

    // An expired value is as good as none.
    cache.insert_with_ttl(2, 20, HOUR);
    cache.advance_clock(HOUR + MINUTE);
    let stale = miss(&cache, 2)?;
    assert!(!cache.remove_if(&2, |_| true));
    assert!(!stale.insert(21), "a load the removal superseded");
    assert_eq!(cache.get(&2), None);

    // Only that key's.
    let other = miss(&cache, 3)?;
    assert!(!cache.remove_if(&4, |_| true));
    assert!(other.insert(30));
    assert!(cache.flights.iter().all(|lane| lane.0.lock().is_empty()));
    Ok(())
}

#[test]
fn retain_supersedes_every_load() -> TestResult {
    // It may be invalidating a key whose old value is still loading, which
    // its predicate never sees.
    let cache = ShardedCacheBuilder::new(100).shards(4).build();
    let loads = (0..20_u64)
        .map(|key| miss(&cache, key))
        .collect::<Result<Vec<_>, _>>()?;
    cache.insert(100, 100);
    cache.retain(|_, _| true);
    for (key, load) in (0..).zip(loads) {
        assert!(!load.insert(key), "key {key} loaded before the retain");
    }
    assert_eq!(cache.len(), 1);
    assert!(miss(&cache, 1)?.insert(1), "a load after the retain");
    assert!(cache.flights.iter().all(|lane| lane.0.lock().is_empty()));
    Ok(())
}

/// Leaves key 1 with a live value, 10, and a load in progress, whose guard it
/// returns. `cache` is new, with a time to idle of an hour.
fn revive_a_loading_key(
    cache: &ShardedCache<u64, u64>,
) -> Result<PlaceholderGuard<'_, u64, u64>, &'static str> {
    cache.insert(1, 10);
    // A read finds the entry live and reads the clock, then stalls before
    // it moves the deadline to an hour from then.
    cache.advance_clock(59 * MINUTE);
    let pin = cache.epochs.pin();
    let entry = cache
        .live_entry(&pin, &1, cache.hash(&1))
        .ok_or("the entry has a minute left")?;
    let read_at = cache.deadline(Duration::from_nanos(1));
    let idle_until = cache.deadline(HOUR);
    // Meanwhile the entry expires, and a caller loads the key.
    cache.advance_clock(2 * MINUTE);
    let load = miss(cache, 1)?;
    entry.extend_deadline(idle_until, read_at);
    assert_eq!(
        cache.peek(&1),
        Some(10),
        "the stalled read revives the entry"
    );
    Ok(load)
}

#[test]
fn replace_supersedes_the_load_of_a_key_a_stalled_read_revived() -> TestResult {
    let cache = ShardedCacheBuilder::new(100).time_to_idle(HOUR).build();
    let stale = revive_a_loading_key(&cache)?;
    assert_eq!(cache.replace(1, 11), Ok(()));
    assert!(!stale.insert(9), "a load the replacement superseded");
    assert_eq!(cache.get(&1), Some(11));
    assert!(cache.flights.iter().all(|lane| lane.0.lock().is_empty()));
    Ok(())
}

#[test]
fn remove_if_supersedes_the_load_of_a_key_whose_value_it_leaves() -> TestResult {
    // The predicate would accept the value still loading, but is offered the
    // one it leaves.
    let cache = ShardedCacheBuilder::new(100).time_to_idle(HOUR).build();
    let stale = revive_a_loading_key(&cache)?;
    assert!(!cache.remove_if(&1, |value| *value == 9));
    assert!(!stale.insert(9), "a load the removal superseded");
    assert_eq!(cache.get(&1), Some(10));
    assert!(cache.flights.iter().all(|lane| lane.0.lock().is_empty()));
    Ok(())
}
