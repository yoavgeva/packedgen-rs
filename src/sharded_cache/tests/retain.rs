//! Keeping the entries a predicate picks.

use super::*;

#[test]
fn retain_removes_rejected_and_expired_entries_and_reports_why() {
    let heard = Arc::new(Mutex::new(Vec::new()));
    let cache = ShardedCacheBuilder::new(2_000)
        .shards(4)
        .removal_listener({
            let heard = Arc::clone(&heard);
            move |key: &u64, _: &u64, cause| heard.lock().push((*key, cause))
        })
        .build::<u64, u64>();
    for key in 0..300_u64 {
        cache.insert(key, key);
    }
    cache.insert_with_ttl(1_000, 1, HOUR);
    cache.advance_clock(HOUR + MINUTE);
    let mut tested = Vec::new();
    cache.retain(|key, value| {
        assert_eq!(key, value);
        tested.push(*key);
        key % 3 != 0
    });
    tested.sort_unstable();
    assert_eq!(
        tested,
        (0..300).collect::<Vec<_>>(),
        "expired entries are not offered"
    );
    assert_eq!(cache.len(), 200);
    assert!((0..300).all(|key| cache.contains_key(&key) == (key % 3 != 0)));
    let mut heard = heard.lock().clone();
    heard.sort_unstable_by_key(|(key, _)| *key);
    let mut expected: Vec<(u64, RemovalCause)> = (0..300)
        .filter(|key| key % 3 == 0)
        .map(|key| (key, RemovalCause::Explicit))
        .collect();
    expected.push((1_000, RemovalCause::Expired));
    assert_eq!(heard, expected);
    assert_eq!(cache.stats().expirations, 1);
}

#[test]
fn retain_tests_outside_every_lock_and_spares_entries_replaced_meanwhile() {
    // The predicate may write to the cache. A key it replaces was
    // tested by its old value, so the new one stays.
    let cache = ShardedCacheBuilder::new(1_000)
        .shards(2)
        .build::<u64, u64>();
    for key in 0..100_u64 {
        cache.insert(key, key);
    }
    cache.retain(|key, _| {
        cache.insert(*key, key + 1_000);
        cache.insert(key + 5_000, *key);
        false
    });
    for key in 0..100 {
        assert_eq!(cache.get(&key), Some(key + 1_000), "replaced key {key}");
    }
}
