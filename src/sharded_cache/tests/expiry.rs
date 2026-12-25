//! Times to live and to idle.

use super::*;

#[test]
fn reads_keep_an_entry_for_its_time_to_idle_and_peeks_do_not() {
    let cache = ShardedCacheBuilder::new(100)
        .time_to_idle(HOUR)
        .build::<u64, u64>();
    cache.insert(1, 10);
    cache.insert(2, 20);
    assert_eq!(cache.insert_many([(4, 40), (5, 50)]), 2);
    cache.insert_with_ttl(3, 30, 3 * HOUR);
    cache.advance_clock(59 * MINUTE);
    assert_eq!(cache.get(&1), Some(10));
    assert_eq!(cache.pin().get(&4), Some(&40));
    assert_eq!(cache.get_or_insert_with(&5, || 0), 50);
    assert_eq!(cache.get(&3), Some(30), "its own deadline is later");
    assert!(cache.contains_key(&2) && cache.peek(&2) == Some(20));
    assert_eq!(cache.iter().count(), 5);
    cache.advance_clock(2 * MINUTE);
    assert_eq!(cache.peek(&2), None, "unread for its time to idle");
    for (key, value) in [(1, 10), (4, 40), (5, 50), (3, 30)] {
        assert_eq!(
            cache.peek(&key),
            Some(value),
            "read within its time to idle"
        );
    }
    // A read moves a deadline later, never earlier: key 3 keeps its own
    // until reads come within the time to idle of it.
    cache.advance_clock(HOUR);
    assert_eq!((cache.get(&1), cache.get(&4)), (None, None));
    assert_eq!(cache.get(&3), Some(30));
    cache.advance_clock(59 * MINUTE);
    assert_eq!(cache.get(&3), Some(30));
    cache.advance_clock(59 * MINUTE);
    assert_eq!(cache.get(&3), Some(30), "the last read extended it");
    cache.advance_clock(HOUR + MINUTE);
    assert_eq!(cache.get(&3), None);
    assert_eq!(
        cache.stats().expirations,
        0,
        "expired entries stay until reached"
    );
}

#[test]
#[should_panic(expected = "a time to live or a time to idle")]
fn a_cache_expires_after_a_time_to_live_or_a_time_to_idle_not_both() {
    drop(
        ShardedCacheBuilder::new(100)
            .time_to_live(HOUR)
            .time_to_idle(HOUR)
            .build::<u64, u64>(),
    );
}

#[test]
fn expired_entries_read_as_missing() {
    let cache = ShardedCacheBuilder::new(100)
        .time_to_live(10 * HOUR)
        .build::<u64, u64>();
    cache.insert(1, 10);
    cache.insert_with_ttl(2, 20, HOUR);
    cache.insert_with_ttl(3, 30, Duration::ZERO);
    assert_eq!(cache.get(&3), None, "a zero time to live is never readable");
    assert_eq!((cache.get(&1), cache.get(&2)), (Some(10), Some(20)));
    cache.advance_clock(HOUR + MINUTE);
    assert_eq!(cache.get(&2), None);
    assert_eq!(cache.pin().get(&2), None);
    assert_eq!(cache.peek(&2), None);
    assert!(!cache.contains_key(&2));
    assert_eq!(cache.get(&1), Some(10));
    // Replacing a value restarts its time to live.
    cache.insert(1, 11);
    cache.advance_clock(9 * HOUR);
    assert_eq!(cache.get(&1), Some(11));
    cache.advance_clock(HOUR + MINUTE);
    assert_eq!(cache.get(&1), None);
    assert!(!cache.remove(&1), "an expired key was already absent");
}

#[test]
fn expired_entries_leave_before_read_live_ones() {
    // Read marks would keep expired entries in the CLOCK for two more
    // sweeps; expiry overrides them, so read live keys outlast them. A
    // fixed hasher keeps the run, including its rare full-pair
    // evictions, the same every time.
    let cache = ShardedCacheBuilder::new(64)
        .shards(1)
        .hasher(BuildHasherDefault::<DefaultHasher>::default())
        .build::<u64, u64>();
    for key in 0..64_u64 {
        if key < 32 {
            cache.insert(key, key);
        } else {
            cache.insert_with_ttl(key, key, HOUR);
        }
    }
    for _ in 0..2 {
        for key in 0..64 {
            assert_eq!(cache.get(&key), Some(key));
        }
    }
    cache.advance_clock(2 * HOUR);
    for key in 100..132_u64 {
        cache.insert(key, key);
        assert_eq!(cache.get(&key), Some(key));
    }
    let evicted: Vec<u64> = (0..32).filter(|key| !cache.contains_key(key)).collect();
    assert!(
        evicted.is_empty(),
        "read live keys were evicted: {evicted:?}"
    );
    let stats = cache.stats();
    assert_eq!(stats.evictions + stats.expirations, 32);
    // Further churn reaches every expired entry still in the table.
    for key in 200..264_u64 {
        cache.insert(key, key);
        assert_eq!(cache.get(&key), Some(key));
    }
    assert_eq!(cache.stats().expirations, 32);
}
