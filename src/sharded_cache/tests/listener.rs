//! What the removal listener hears and the statistics count.

use super::*;

#[test]
fn stats_count_hits_misses_evictions_and_expirations() {
    let cache = ShardedCacheBuilder::new(64)
        .shards(1)
        .record_stats()
        .build::<u64, u64>();
    for key in 0..64 {
        cache.insert(key, key);
    }
    assert_eq!(
        [0, 1, 1_000].map(|key| cache.get(&key)),
        [Some(0), Some(1), None]
    );
    assert_eq!(cache.pin().get(&2), Some(&2));
    assert_eq!(cache.pin().get(&2_000), None);
    assert_eq!([3, 3_000].map(|key| cache.peek(&key)), [Some(3), None]);
    assert!(cache.contains_key(&4));
    assert_eq!(cache.get_or_insert_with(&5, || 6), 5, "key 5 is cached");
    cache.get_or_insert_with(&3_001, || 1);
    for key in 64..96 {
        cache.insert(key, key);
    }
    cache.insert_with_ttl(200, 200, HOUR);
    cache.advance_clock(2 * HOUR);
    assert!(!cache.remove(&200));
    let stats = cache.stats();
    assert_eq!((stats.hits, stats.misses), (4, 3));
    assert_eq!((stats.evictions, stats.expirations), (34, 1));

    let uncounted = ShardedCacheBuilder::new(8).shards(1).build::<u64, u64>();
    for key in 0..10 {
        uncounted.insert(key, key);
        let _ = uncounted.get(&key);
    }
    let stats = uncounted.stats();
    assert_eq!((stats.hits, stats.misses, stats.evictions), (0, 0, 2));
}

#[test]
fn the_removal_listener_hears_each_cause() {
    let heard = Arc::new(Mutex::new(Vec::new()));
    let cache = {
        let heard = Arc::clone(&heard);
        ShardedCacheBuilder::new(8)
            .shards(1)
            .removal_listener(move |key: &u64, value: &u64, cause| {
                heard.lock().push((*key, *value, cause));
            })
            .build::<u64, u64>()
    };
    for key in 0..8 {
        cache.insert(key, key * 10);
    }
    cache.insert(3, 31);
    assert!(cache.remove(&4));
    cache.insert_with_ttl(9, 90, HOUR);
    cache.advance_clock(2 * HOUR);
    assert!(!cache.remove(&9));
    cache.insert(10, 100);
    cache.insert(11, 110);
    {
        let heard = heard.lock();
        assert_eq!(
            heard[..3],
            [
                (3, 30, RemovalCause::Replaced),
                (4, 40, RemovalCause::Explicit),
                (9, 90, RemovalCause::Expired),
            ]
        );
        assert_eq!(heard.len(), 4);
        assert_eq!(heard[3].2, RemovalCause::Size);
        assert!(heard[3].0 < 10, "the newest key stays");
    }
    cache.clear();
    let heard = heard.lock();
    assert_eq!(heard.len(), 12);
    assert!(
        heard[4..]
            .iter()
            .all(|(.., cause)| *cause == RemovalCause::Explicit)
    );
}

#[test]
fn a_write_too_heavy_to_cache_reports_the_value_it_displaced_as_replaced() {
    let heard: Heard = Arc::new(Mutex::new(Vec::new()));
    let cache = ShardedCacheBuilder::new(16)
        .max_weight(16)
        .shards(1)
        .weighter(|_: &u64, value: &u64| *value)
        .removal_listener({
            let heard = Arc::clone(&heard);
            move |key: &u64, _: &u64, cause| heard.lock().push((*key, cause))
        })
        .build::<u64, u64>();
    cache.insert(1, 1);
    cache.insert(2, 2);
    // Each new value outweighs the whole cache.
    assert!(!cache.insert(1, 100));
    assert_eq!(cache.replace(2, 100), Err((2, 100)));
    assert_eq!(
        *heard.lock(),
        [(1, RemovalCause::Replaced), (2, RemovalCause::Replaced)]
    );
    assert!(cache.is_empty());
}

#[test]
fn a_panicking_listener_still_drops_removed_values() {
    struct Counted(Arc<AtomicUsize>);
    impl Clone for Counted {
        fn clone(&self) -> Self {
            Counted(Arc::clone(&self.0))
        }
    }
    impl Drop for Counted {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let dropped = Arc::new(AtomicUsize::new(0));
    {
        let cache = ShardedCacheBuilder::new(64)
            .shards(1)
            .removal_listener(|_: &u64, _: &Counted, _| {
                std::panic::resume_unwind(Box::new("listener"))
            })
            .build::<u64, Counted>();
        for key in 0..64 {
            cache.insert(key, Counted(Arc::clone(&dropped)));
        }
        // The 65th entry evicts one, and the listener panics on it.
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            cache.insert(1_000, Counted(Arc::clone(&dropped)))
        }));
        assert!(panicked.is_err());
    }
    assert_eq!(
        dropped.load(Ordering::Relaxed),
        65,
        "every value dropped once"
    );
}
