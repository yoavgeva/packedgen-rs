//! Replacing the values of keys that have one.

use super::*;

#[test]
fn replace_writes_only_a_live_key_and_returns_the_pair_otherwise() {
    let (cache, heard) = heard_cache(100);
    assert_eq!(cache.replace(1, 10), Err((1, 10)), "absent");
    assert!(cache.is_empty());
    // A failed replace gives its slot back: slots are reused last in,
    // first out, so the next one taken is the one it borrowed.
    let (slot, _) = cache.slots.take();
    cache.slots.give(&[slot]);
    assert_eq!(cache.replace(7, 70), Err((7, 70)));
    assert_eq!(cache.slots.take().0, slot, "the slot came back");
    cache.insert(1, 10);
    assert_eq!(cache.replace(1, 11), Ok(()));
    assert_eq!(cache.get(&1), Some(11));
    cache.insert_with_ttl(2, 20, HOUR);
    cache.advance_clock(HOUR + MINUTE);
    assert_eq!(cache.replace(2, 21), Err((2, 21)), "expired");
    assert_eq!(cache.get(&2), None);
    assert_eq!(cache.len(), 2, "the expired entry waits for eviction");
    assert_eq!(*heard.lock(), [(1, RemovalCause::Replaced)]);
    // Replacing restarts the time to live, as inserting does.
    let expiring = ShardedCacheBuilder::new(100)
        .time_to_live(HOUR)
        .build::<u64, u64>();
    expiring.insert(1, 10);
    expiring.advance_clock(59 * MINUTE);
    assert_eq!(expiring.replace(1, 11), Ok(()));
    expiring.advance_clock(59 * MINUTE);
    assert_eq!(expiring.get(&1), Some(11));
}

#[test]
fn replace_reweighs_and_a_value_too_heavy_removes_the_old_one() {
    let cache = ShardedCacheBuilder::new(100)
        .max_weight(100)
        .shards(1)
        .weighter(|_: &u64, value: &u64| *value)
        .build::<u64, u64>();
    for key in 0..4 {
        cache.insert(key, 20);
    }
    assert_eq!(cache.weight(), 80);
    assert_eq!(cache.replace(0, 50), Ok(()));
    assert!(cache.weight() <= 100, "evicted down to the limit");
    assert_eq!(
        cache.get(&0),
        Some(50),
        "the replacement is never evicted for itself"
    );
    assert_eq!(cache.replace(0, 101), Err((0, 101)));
    assert_eq!(
        cache.get(&0),
        None,
        "too heavy: the old value goes, as with insert"
    );
}

#[test]
fn a_replacement_that_evicts_leaves_its_key_evictable() {
    // Probation holds the last five keys. Replacing the oldest of them
    // with a heavier value evicts, and the eviction pops the replaced
    // key's own record from probation.
    let cache = ShardedCacheBuilder::new(64)
        .max_weight(64)
        .shards(1)
        .weighter(|_: &u64, value: &u64| *value)
        .build::<u64, u64>();
    for key in 0..40 {
        cache.insert(key, 1);
    }
    cache.insert(35, 30);
    assert_eq!(cache.get(&35), Some(30));
    // Clear the access mark that read set, as an eviction sweep would.
    let _ = cache
        .live_entry(&cache.epochs.pin(), &35, cache.hash(&35))
        .map(|entry| (entry.take_accessed(), entry.take_accessed()));
    // Keys read during probation join the main area and push it to
    // evict: the cold keys already there leave, and so should key 35.
    for key in 1_000..3_000 {
        cache.insert(key, 1);
        cache.get(&key);
    }
    let survivors: Vec<u64> = (0..40).filter(|key| cache.contains_key(key)).collect();
    assert_eq!(survivors, Vec::<u64>::new(), "cold keys outlived the churn");
}
