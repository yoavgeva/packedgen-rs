//! Removing keys and emptying the cache.

use super::*;

#[test]
fn remove_if_decides_and_removes_under_one_lock() {
    let (cache, heard) = heard_cache(100);
    cache.insert(1, 10);
    cache.insert(2, 20);
    cache.insert_with_ttl(3, 30, HOUR);
    assert!(!cache.remove_if(&1, |value| *value == 11));
    assert_eq!(
        cache.get(&1),
        Some(10),
        "a rejected removal leaves the value"
    );
    assert!(cache.remove_if(&1, |value| *value == 10));
    assert_eq!(cache.get(&1), None);
    let offered = std::cell::Cell::new(false);
    let offer = |_: &u64| offered.replace(true);
    assert!(!cache.remove_if(&9, offer));
    assert!(!offered.get(), "an absent key is not offered");
    cache.advance_clock(HOUR + MINUTE);
    assert!(!cache.remove_if(&3, offer));
    assert!(!offered.get(), "an expired value is not offered");
    assert!(!cache.contains_key(&3));
    assert_eq!(cache.len(), 1);
    assert_eq!(
        *heard.lock(),
        [(1, RemovalCause::Explicit), (3, RemovalCause::Expired)]
    );
    assert_eq!(cache.stats().expirations, 1);
}

#[test]
fn drain_yields_live_entries_and_leaves_the_cache_empty() {
    let (cache, heard) = heard_cache(2_000);
    for key in 0..300_u64 {
        cache.insert(key, key * 10);
    }
    cache.insert_with_ttl(1_000, 1, HOUR);
    cache.advance_clock(HOUR + MINUTE);
    let mut drained: Vec<(u64, u64)> = cache.drain().collect();
    drained.sort_unstable();
    assert_eq!(
        drained,
        (0..300).map(|key| (key, key * 10)).collect::<Vec<_>>()
    );
    assert_eq!((cache.len(), cache.weight()), (0, 0));
    assert!((0..300).all(|key| !cache.contains_key(&key)));
    let mut heard = heard.lock().clone();
    heard.sort_unstable_by_key(|(key, _)| *key);
    let mut expected: Vec<(u64, RemovalCause)> =
        (0..300).map(|key| (key, RemovalCause::Explicit)).collect();
    expected.push((1_000, RemovalCause::Expired));
    assert_eq!(heard, expected);
    assert_eq!(cache.stats().expirations, 1);
    for key in 0..300_u64 {
        cache.insert(key, key);
    }
    assert_eq!(cache.len(), 300, "a drained cache refills");
}

#[test]
fn a_dropped_drain_stops_after_the_shard_it_reached() -> TestResult {
    let heard = Arc::new(AtomicUsize::new(0));
    let cache = ShardedCacheBuilder::new(2_000)
        .shards(4)
        .removal_listener({
            let heard = Arc::clone(&heard);
            move |_: &u64, _: &u64, _| {
                heard.fetch_add(1, Ordering::Relaxed);
            }
        })
        .build::<u64, u64>();
    for key in 0..400_u64 {
        cache.insert(key, key);
    }
    let first_shard = cache.shards[0].writer.len.load(Ordering::Relaxed);
    let mut drain = cache.drain();
    let first = drain.next().ok_or("the drain yields nothing")?;
    // The loop body may write: each shard is emptied under its lock and
    // its entries yielded after it is released. The key goes back to
    // the shard just emptied.
    cache.insert(first.0, first.1);
    drop(drain);
    assert_eq!(
        heard.load(Ordering::Relaxed),
        first_shard,
        "dropping retires the whole shard it emptied"
    );
    let left = cache.len();
    assert_eq!(left, 400 - first_shard + 1, "only the first shard drained");
    assert_eq!(cache.drain().count(), left);
    assert!(cache.is_empty());
    Ok(())
}

#[test]
#[allow(
    unsafe_code,
    reason = "reads entries the table publishes under the test's pin"
)]
fn clear_removes_every_entry_and_the_cache_refills_cleanly() -> TestResult {
    let value = Arc::new(());
    let capacity = 100 * CHURN_SCALE;
    let cache = ShardedCacheBuilder::new(usize::try_from(capacity)?)
        .shards(2)
        .build::<u64, Arc<()>>();
    for key in 0..2 * capacity {
        cache.insert(key, Arc::clone(&value));
    }
    cache.clear();
    assert_eq!((cache.len(), cache.weight()), (0, 0));
    assert!((0..2 * capacity).all(|key| !cache.contains_key(&key)));
    let refill = 5 * capacity;
    for key in refill..refill + 2 * capacity {
        cache.insert(key, Arc::clone(&value));
    }
    assert!(cache.len() as u64 <= capacity);
    let pin = cache.epochs.pin();
    let mut resident = 0;
    for current in &cache.table {
        for handle in &current.handles {
            let raw = handle.load(Ordering::Relaxed);
            if raw != 0 {
                let handle = Handle {
                    raw,
                    slot: cache.slots.slot(raw),
                };
                // SAFETY: the table publishes this handle while
                // `pin` is held.
                let key = unsafe { entry(&pin, handle) }.value().0;
                assert!(key >= refill, "cleared key {key} is still published");
                assert!(cache.contains_key(&key), "key {key} is not findable");
                resident += 1;
            }
        }
    }
    assert_eq!(resident, cache.len());
    drop(pin);
    drop(cache);
    assert_eq!(Arc::strong_count(&value), 1);
    Ok(())
}
