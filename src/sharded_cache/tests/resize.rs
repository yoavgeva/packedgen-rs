//! Changing a cache's limits.

use super::*;

#[test]
fn set_capacity_evicts_at_once_and_grows_back_within_the_reserve() {
    // At full size the scenario takes minutes under Miri, which runs the
    // tenth-size one alone.
    if !cfg!(miri) {
        resize_scenario(1_000);
    }
    resize_scenario(100);
}

/// Builds a cache of `built` entries with room for four times as many,
/// shrinks it to a fifth, grows it past the reserve, and shrinks it to
/// one entry per shard.
fn resize_scenario(built: usize) {
    let (reserve, shrunk) = (4 * built, built / 5);
    let key = |count: usize| count as u64;
    let heard = Arc::new(Mutex::new(Vec::new()));
    let cache = ShardedCacheBuilder::new(built)
        .max_capacity(reserve)
        .shards(4)
        .removal_listener({
            let heard = Arc::clone(&heard);
            move |_: &u64, _: &u64, cause| heard.lock().push(cause)
        })
        .build::<u64, u64>();
    assert_eq!((cache.capacity(), cache.max_capacity()), (built, reserve));
    for key in 0..key(built) {
        cache.insert(key, key);
    }
    let full = cache.len();
    heard.lock().clear();
    assert_eq!(cache.set_capacity(shrunk), shrunk);
    assert_eq!(cache.capacity(), shrunk);
    assert!(
        cache.len() <= shrunk,
        "{} entries in a cache of {shrunk}",
        cache.len()
    );
    let evicted = heard.lock().clone();
    assert_eq!(evicted.len(), full - cache.len());
    assert!(evicted.iter().all(|cause| *cause == RemovalCause::Size));
    for key in key(built)..key(built + 2 * shrunk) {
        cache.insert(key, key);
    }
    assert!(cache.len() <= shrunk);
    assert_eq!(
        cache.set_capacity(10 * built),
        reserve,
        "capped at the reserve"
    );
    let grown = key(2 * built)..key(2 * built + reserve);
    for key in grown.clone() {
        cache.insert(key, key);
    }
    assert!(
        (reserve / 2..=reserve).contains(&cache.len()),
        "{} entries after growing to {reserve}",
        cache.len()
    );
    assert!(grown.filter(|key| cache.get(key) == Some(*key)).count() >= reserve / 2);
    assert_eq!(cache.set_capacity(1), 4, "one entry per shard");
    assert!(cache.len() <= 4);
}

#[test]
fn a_cache_reserves_its_built_capacity_and_its_weight_limit_resizes() {
    let cache = ShardedCacheBuilder::new(1_000)
        .max_weight(1_000)
        .weighter(|_: &u64, value: &u64| *value)
        .shards(4)
        .build::<u64, u64>();
    assert_eq!(cache.max_capacity(), 1_000);
    assert_eq!(cache.set_capacity(2_000), 1_000);
    for key in 0..100_u64 {
        cache.insert(key, 10);
    }
    assert!(cache.weight() > 300);
    cache.set_max_weight(300);
    assert_eq!(cache.max_weight(), 300);
    assert!(cache.weight() <= 300, "weight {}", cache.weight());
    assert!(
        !cache.insert(1_000, 200),
        "heavier than a shard's new share"
    );
    cache.set_max_weight(u64::MAX);
    assert!(cache.insert(1_000, 200));
}

/// Writes thread `thread`'s keys and reads their neighbours back.
fn write_and_read(cache: &ShardedCache<u64, u64>, thread: u64) {
    for round in 0..STRESS_ROUNDS / 4 {
        let key = (thread << 32) | (round % 5_000);
        cache.insert(key, key);
        if let Some(value) = cache.get(&(key ^ 1)) {
            assert_eq!(value, key ^ 1);
        }
    }
}

#[test]
#[cfg_attr(miri, ignore = "parking_lot's futex wait fails Miri's variadic check")]
fn resizing_while_other_threads_write_and_read_keeps_the_last_limit() {
    let cache = ShardedCacheBuilder::new(2_000)
        .max_capacity(4_000)
        .build::<u64, u64>();
    thread::scope(|scope| {
        for thread in 0..4_u64 {
            let cache = &cache;
            scope.spawn(move || write_and_read(cache, thread));
        }
        for round in 0..20 {
            cache.set_capacity(if round % 2 == 0 { 300 } else { 4_000 });
            thread::yield_now();
        }
    });
    assert_eq!(cache.set_capacity(300), 300);
    assert!(
        cache.len() <= 300,
        "{} entries in a cache of 300",
        cache.len()
    );
    for key in 0..1_000_u64 {
        cache.insert(key, key);
    }
    assert!(cache.len() <= 300);
}

#[test]
fn a_capacity_reserve_costs_its_table_alone() {
    let (built, reserve) = (100, 1_000);
    let plain = ShardedCacheBuilder::new(built)
        .shards(2)
        .build::<u64, u64>();
    let reserved = ShardedCacheBuilder::new(built)
        .max_capacity(reserve)
        .shards(2)
        .build::<u64, u64>();
    let (bare, roomy) = (plain.memory_used(), reserved.memory_used());
    assert_eq!(
        roomy.policy, bare.policy,
        "the policy is sized for the capacity"
    );
    // About 8 bytes of table per reserved entry.
    let (table, entries) = (roomy.table - bare.table, reserve - built);
    assert!(
        2 * table < 17 * entries,
        "{table} bytes of table for {entries} reserved entries"
    );
    // Raised to the reserve, the cache fills its main area, whose queue
    // grows with it.
    reserved.set_capacity(reserve);
    for key in 0..2 * reserve as u64 {
        reserved.insert(key, key);
        reserved.get(&key);
    }
    assert!(
        reserved.len() > reserve * 9 / 10,
        "{} entries",
        reserved.len()
    );
    assert!(reserved.memory_used().policy > bare.policy);
}

#[test]
fn a_reserve_keeps_the_entry_limit_the_cache_was_built_with() {
    // Shards counted for the reserve alone raised a ten-entry limit to
    // one entry per shard: at least 16 for a reserve of 4,096, and 256
    // for a million on sixteen threads.
    let cache = ShardedCacheBuilder::new(10)
        .max_capacity(4_096)
        .build::<u64, u64>();
    assert_eq!(cache.capacity(), 10);
    for key in 0..200 {
        cache.insert(key, key);
    }
    assert!(
        cache.len() <= 10,
        "{} entries in a cache of 10",
        cache.len()
    );
    assert_eq!(cache.set_capacity(4_096), 4_096);
}

#[test]
#[cfg_attr(miri, ignore = "four hundred thousand hashes and thousands of inserts")]
fn a_resized_shard_counts_keys_in_a_sketch_sized_for_its_new_capacity() {
    // A sketch kept at the capacity a cache was built with gave each
    // counter of one grown sixteenfold sixteen times the keys.
    let lines = |cache: &ShardedCache<u64, u64>| cache.shards[0].sketch.lines();
    let built = |capacity| ShardedCacheBuilder::new(capacity).shards(1).build();
    let cache = ShardedCacheBuilder::new(256)
        .max_capacity(4_096)
        .shards(1)
        .build::<u64, u64>();
    for capacity in [256, 4_096, 64, 1_000] {
        cache.set_capacity(capacity);
        let sketch = &cache.shards[0].sketch;
        assert_eq!(lines(&cache), lines(&built(capacity)), "at {capacity}");
        // Keys spread over every line of it and none past.
        let reached: std::collections::HashSet<usize> = (0..100_000_u64)
            .map(|key| sketch.line_index(FrequencySketch::mixed(cache.hash(&key))))
            .collect();
        assert_eq!(reached.len(), lines(&cache), "at {capacity}");
        assert!(reached.iter().all(|line| *line < lines(&cache)));
        for key in 0..2 * capacity as u64 {
            cache.insert(key, key);
            let _ = cache.get(&(key / 2));
        }
    }
    // The memory report counts the lines in use.
    let (policy, wide) = (cache.memory_used().policy, lines(&cache));
    cache.set_capacity(64);
    let narrowed = (wide - lines(&cache)) * size_of::<SketchLine>();
    assert!(policy - cache.memory_used().policy >= narrowed);
}
