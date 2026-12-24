//! What single operations do to a cache.

use super::*;

#[test]
fn inserts_reads_replaces_and_removes() {
    let cache = ShardedCache::new(1_000);
    assert_eq!(cache.get(&1_u64), None);
    cache.insert(1_u64, "one".to_owned());
    cache.insert(2, "two".to_owned());
    assert_eq!(cache.get(&1).as_deref(), Some("one"));
    cache.insert(1, "uno".to_owned());
    assert_eq!(cache.get(&1).as_deref(), Some("uno"));
    assert_eq!(cache.len(), 2);
    assert!(cache.remove(&1));
    assert!(!cache.remove(&1));
    assert_eq!(cache.get(&1), None);
    assert_eq!(cache.get(&2).as_deref(), Some("two"));
    assert_eq!(cache.len(), 1);
}

#[test]
fn a_guard_keeps_borrowed_values_alive_across_replacement_and_eviction() -> TestResult {
    let cache = ShardedCache::new(8);
    cache.insert(1_u64, "first".to_owned());
    let mut guard = cache.pin();
    let first = guard.get(&1).ok_or("the key is resident")?;
    cache.insert(1, "second".to_owned());
    for key in 100..1_000_u64 {
        cache.insert(key, key.to_string());
    }
    assert_eq!(first, "first", "the guard keeps a replaced value alive");
    guard.refresh();
    assert_ne!(guard.get(&1).map(String::as_str), Some("first"));
    Ok(())
}

#[test]
fn weights_bound_each_shard_and_oversized_values_replace_nothing() -> TestResult {
    struct Length;
    impl Weighter<u64, String> for Length {
        fn weight(&self, _key: &u64, value: &String) -> u64 {
            value.len() as u64
        }
    }
    let cache = ShardedCacheBuilder::new(1_000)
        .max_weight(400)
        .shards(4)
        .weighter(Length)
        .build();
    for key in 0..1_000_u64 {
        assert!(cache.insert(key, "x".repeat(10)));
        assert!(cache.weight() <= 400);
    }
    assert!(cache.len() <= 40);
    // Growing a resident value evicts others in its shard.
    let resident = (0..1_000_u64)
        .find(|key| cache.get(key).is_some())
        .ok_or("some key is resident")?;
    assert!(cache.insert(resident, "y".repeat(90)));
    assert_eq!(cache.get(&resident).map(|value| value.len()), Some(90));
    assert!(cache.weight() <= 400);
    // A value heavier than a shard's share is refused and drops the old one.
    assert!(!cache.insert(resident, "z".repeat(101)));
    assert_eq!(cache.get(&resident), None);
    assert_eq!(
        cache.weight(),
        (0..1_000_u64)
            .filter_map(|key| cache.get(&key))
            .map(|value| value.len() as u64)
            .sum::<u64>()
    );
    Ok(())
}

#[test]
fn borrowed_keys_find_owned_keys() {
    let cache: ShardedCache<String, u32> = ShardedCache::new(16);
    cache.insert("alpha".to_owned(), 1);
    assert_eq!(cache.get("alpha"), Some(1));
    assert!(cache.remove("alpha"));
}

#[test]
fn never_exceeds_its_capacity_and_keeps_recent_keys_findable() {
    let cache = ShardedCache::new(500);
    let keys = 2_000 * CHURN_SCALE;
    for key in 0..keys {
        cache.insert(key, key * 3);
        assert_eq!(
            cache.get(&key),
            Some(key * 3),
            "a just-inserted key is resident"
        );
        assert!(cache.len() <= 500);
    }
    let resident = (0..keys)
        .filter(|key| cache.get(key) == Some(key * 3))
        .count();
    assert!(resident >= 400, "only {resident} of 500 entries resident");
    assert!(resident <= 500);
}

#[test]
fn peek_and_contains_key_leave_no_access_mark() {
    let cache = ShardedCache::new(100);
    cache.insert(1_u64, 1_u64);
    assert_eq!(cache.peek(&1), Some(1));
    assert!(cache.contains_key(&1));
    assert!(!is_marked(&cache, 1));
    assert_eq!(cache.get(&1), Some(1));
    assert!(is_marked(&cache, 1));
}

#[test]
fn caches_guards_and_results_print_for_debugging() -> TestResult {
    // A struct holding a cache derives `Debug` whatever its entries are.
    #[derive(Debug)]
    struct State {
        cache: ShardedCache<u64, std::cell::RefCell<()>>,
    }
    let cache = ShardedCacheBuilder::new(100).shards(1).build::<u64, u64>();
    cache.insert(1, 10);
    assert_eq!(
        format!("{cache:?}"),
        "ShardedCache { len: 1, weight: 1, capacity: 100, max_weight: None, shards: 1, .. }"
    );
    assert_eq!(format!("{:?}", cache.pin()), "ShardedCacheGuard { .. }");
    assert_eq!(
        format!("{:?}", cache.get_value_or_guard(&1, None)),
        "Value(10)"
    );
    let GuardResult::Guard(guard) = cache.get_value_or_guard(&2, None) else {
        return Err("a missing key hands its caller the guard".into());
    };
    assert_eq!(format!("{guard:?}"), "PlaceholderGuard { key: 2, .. }");
    assert_eq!(
        format!("{:?}", cache.get_value_or_guard(&2, Some(Duration::ZERO))),
        "Timeout"
    );
    drop(guard);
    let state = State {
        cache: ShardedCache::new(10),
    };
    assert!(state.cache.is_empty());
    assert!(format!("{state:?}").starts_with("State { cache: ShardedCache {"));
    Ok(())
}

#[test]
fn zero_sized_and_over_aligned_entries_round_trip() {
    // Handles count eight-byte words from the region's base, so slots
    // of any size and alignment must keep them exact.
    #[repr(align(128))]
    #[derive(Clone, Debug, PartialEq)]
    struct Wide([u64; 3]);

    let units: ShardedCache<(), ()> = ShardedCache::new(4);
    assert!(units.insert((), ()));
    assert_eq!(units.get(&()), Some(()));
    assert!(units.remove(&()));
    assert_eq!(units.get(&()), None);
    let cache = ShardedCacheBuilder::new(512).shards(2).build::<u64, Wide>();
    let keys = if cfg!(miri) { 300 } else { 2_000 };
    for key in 0..keys {
        cache.insert(key, Wide([key, key + 1, key + 2]));
    }
    let guard = cache.pin();
    let mut found = 0;
    for key in 0..keys {
        if let Some(value) = guard.get(&key) {
            assert_eq!(*value, Wide([key, key + 1, key + 2]));
            assert_eq!(std::ptr::from_ref(value).addr() % 128, 0);
            found += 1;
        }
    }
    assert_eq!(found, cache.len());
}

#[test]
fn more_shards_than_entries_still_bound_the_cache() {
    let cache = ShardedCacheBuilder::new(100)
        .shards(1024)
        .build::<u64, u64>();
    // Under Miri, 2,000 keys: they still reach about 880 of 1,024
    // shards, so shards that each admitted an entry would hold far over
    // 100.
    let keys = if cfg!(miri) { 2_000 } else { 10_000 };
    for key in 0..keys {
        cache.insert(key, key);
    }
    assert!(
        cache.len() <= 100,
        "{} entries in a cache of 100",
        cache.len()
    );
}
