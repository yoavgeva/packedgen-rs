//! Iterating while the cache changes.

use super::*;

#[test]
fn iteration_visits_each_live_entry_once_without_reading_it() {
    let cache = ShardedCacheBuilder::new(2_000)
        .shards(4)
        .build::<u64, u64>();
    for key in 0..500_u64 {
        cache.insert(key, key * 10);
    }
    cache.insert_with_ttl(1_000, 1, HOUR);
    cache.advance_clock(HOUR + MINUTE);
    let expected: Vec<(u64, u64)> = (0..500).map(|key| (key, key * 10)).collect();
    let mut cloned: Vec<(u64, u64)> = cache.iter().collect();
    cloned.sort_unstable();
    assert_eq!(cloned, expected, "live entries, each once, none expired");
    let guard = cache.pin();
    let mut borrowed: Vec<(u64, u64)> = guard.iter().map(|(key, value)| (*key, *value)).collect();
    borrowed.sort_unstable();
    assert_eq!(borrowed, expected);
    drop(guard);
    assert!(
        (0..500).all(|key| !is_marked(&cache, key)),
        "iteration is not a read"
    );
    assert_eq!(cache.stats().hits + cache.stats().misses, 0);
}

/// Keys below 10,000 hold ten times the key; the iteration tests add keys
/// above it holding one more.
fn consistent(key: u64, value: u64) -> bool {
    value == key * 10 || key >= 10_000 && value == key * 10 + 1
}

/// A two-shard cache of keys below 200, each holding ten times the key.
fn iteration_cache() -> ShardedCache<u64, u64> {
    let cache = ShardedCacheBuilder::new(1_000)
        .shards(2)
        .build::<u64, u64>();
    for key in 0..200_u64 {
        cache.insert(key, key * 10);
    }
    cache
}

#[test]
fn iterating_while_the_loop_body_writes_neither_blocks_nor_tears() {
    // Each shard is copied under its lock and visited after, so writes
    // from the loop body never wait on the iteration.
    let cache = iteration_cache();
    let guard = cache.pin();
    for (key, value) in guard.iter() {
        assert!(consistent(*key, *value), "{key} held {value}");
        if *key < 10_000 {
            cache.insert(key + 10_000, (key + 10_000) * 10 + 1);
            cache.remove(&(key + 1));
        }
    }
    drop(guard);
    for (key, value) in cache.iter() {
        cache.insert(key, value);
    }
}

#[test]
#[cfg_attr(miri, ignore = "parking_lot's futex wait fails Miri's variadic check")]
fn iterating_while_another_thread_writes_yields_consistent_entries() {
    let cache = iteration_cache();
    let writer = {
        let cache = &cache;
        move || {
            for round in 0..STRESS_ROUNDS / 10 {
                let key = round % 300;
                cache.insert(key, key * 10);
                cache.remove(&((round * 7) % 300));
            }
        }
    };
    thread::scope(|scope| {
        scope.spawn(writer);
        for _ in 0..10 {
            for (key, value) in cache.iter() {
                assert!(consistent(key, value), "{key} held {value}");
            }
        }
    });
}

#[test]
fn iteration_skips_entries_that_expire_before_it_reaches_their_shard() {
    let filled = || {
        let cache = ShardedCacheBuilder::new(1_000)
            .shards(4)
            .time_to_live(HOUR)
            .build::<u64, u64>();
        for key in 0..400 {
            cache.insert(key, key);
        }
        cache
    };
    // The clock is read when the iteration reaches a shard, so what is left
    // of the first is still yielded.
    let cache = filled();
    let first_shard = cache.shards[0].lock().len();
    let mut iterated = cache.iter();
    assert!(iterated.next().is_some());
    cache.advance_clock(HOUR + MINUTE);
    assert_eq!(iterated.count(), first_shard - 1);

    let cache = filled();
    let first_shard = cache.shards[0].lock().len();
    let guard = cache.pin();
    let mut borrowed = guard.iter();
    assert!(borrowed.next().is_some());
    cache.advance_clock(HOUR + MINUTE);
    assert_eq!(borrowed.count(), first_shard - 1);
}
