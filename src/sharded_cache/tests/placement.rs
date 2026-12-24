//! Where keys live in the table, and readers finding keys as they move.

use super::*;

#[test]
#[allow(
    unsafe_code,
    reason = "reads entries the table publishes under the test's pin"
)]
#[cfg_attr(miri, ignore = "a statistical churn of up to a million inserts")]
fn live_keys_stay_in_their_two_candidate_buckets_under_long_churn() {
    // Linear probing with holes clustered under this churn until keys
    // lived hundreds of buckets from home and every probe scanned the
    // table.
    let cache: ShardedCache<u64, u64> = ShardedCacheBuilder::new(800).shards(1).build();
    let shard = cache.view(0);
    for key in 0..1_000_000_u64 {
        cache.insert(key, key);
        if key % 5 == 0 {
            let _ = cache.get(&(key / 3));
        }
    }
    let pin = cache.epochs.pin();
    let mut displaced_from = vec![0_u64; shard.buckets.len()];
    for (bucket, current) in shard.buckets.iter().enumerate() {
        for (slot, handle) in current.handles.iter().enumerate() {
            let raw = handle.load(Ordering::Relaxed);
            if raw == 0 {
                continue;
            }
            // SAFETY: the table publishes this handle while `pin` is held.
            let key = unsafe { entry(&pin, shard.handle(raw)) }.value().0;
            let (home, alternate) = shard.candidates(cache.hash(&key));
            assert!(
                bucket == home || bucket == alternate,
                "key {key} lives in bucket {bucket}, outside {home} and {alternate}"
            );
            // Relocation and clears find a key's other bucket from its
            // slot alone.
            assert_eq!(current.is_displaced(slot), bucket != home);
            let tag = current.tag(slot);
            if bucket == home {
                assert_eq!(shard.alternate(bucket, tag), alternate);
            } else {
                assert_eq!(shard.displaced_home(bucket, tag), home);
            }
            displaced_from[home] += u64::from(bucket != home);
        }
    }
    for (bucket, displaced) in shard.buckets.iter().zip(displaced_from) {
        let overflow = overflow(bucket.meta.load(Ordering::Relaxed));
        assert_eq!(
            overflow, displaced,
            "a home counts its keys in their alternate"
        );
    }
}

#[test]
#[cfg_attr(miri, ignore = "a statistical churn of up to a million inserts")]
fn full_candidate_buckets_rarely_force_an_eviction() {
    // Evicting from a key's two buckets overrides the cache's policy, so
    // relocation must make room in nearly every case.
    let cache = ShardedCacheBuilder::new(10_000).shards(1).build();
    let before = WINDOW_EVICTIONS.with(std::cell::Cell::get);
    for key in 0..200_000_u64 {
        cache.insert(key, key);
        if key % 4 == 0 {
            let _ = cache.get(&(key / 2));
        }
    }
    let forced = WINDOW_EVICTIONS.with(std::cell::Cell::get) - before;
    assert!(
        forced * 1_000 <= 200_000,
        "{forced} of 200000 inserts evicted from a full pair"
    );
}

#[test]
fn keys_whose_hashes_share_their_top_bits_spread_over_the_shards() {
    // For about one process seed in a hundred, the fast hasher's hashes
    // of consecutive integer keys differ only below their top bits, as
    // identity hashes do. Shards picked by the top bits then took every
    // key into one or two shards, which kept a quarter or half of the
    // capacity.
    let cache = ShardedCacheBuilder::new(1_000)
        .shards(4)
        .hasher(Identity)
        .build::<u64, u64>();
    for key in 0..1_000_u64 {
        cache.insert(key, key);
    }
    assert!(cache.len() >= 900, "{} of 1,000 keys kept", cache.len());
    let hits = (0..1_000_u64)
        .filter(|key| cache.get(key) == Some(*key))
        .count();
    assert_eq!(hits, cache.len());
}

#[test]
fn readers_find_a_key_that_moves_while_they_search_its_buckets() {
    // A key moving back home was published there after a reader missed
    // it at home, and cleared from its alternate before the reader
    // looked there: the reader reported a resident key absent.
    let cache = Arc::new(
        ShardedCacheBuilder::new(64)
            .shards(1)
            .hasher(Identity)
            .build::<u64, u64>(),
    );
    let shard = cache.view(0);
    let (home, alternate, other, spare) = (0, 1, 2, 3);
    assert!(shard.buckets.len() > spare);
    let mut unused = (1..).map(|index: u64| index.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    let mut keys = |count: usize, wanted: &dyn Fn((usize, usize)) -> bool| -> Vec<u64> {
        unused
            .by_ref()
            .filter(|&key| wanted(shard.candidates(key)))
            .take(count)
            .collect()
    };
    let at_home = keys(SLOTS, &|(first, second)| {
        first == home && second != alternate
    });
    let moving = keys(1, &|buckets| buckets == (home, alternate))[0];
    let at_alternate = keys(SLOTS - 1, &|buckets| buckets == (alternate, spare));
    let in_other = keys(SLOTS, &|(first, _)| first == other);
    let arriving = keys(1, &|buckets| buckets == (alternate, other))[0];
    for &key in &at_home {
        cache.insert(key, key);
    }
    // Its home is full, so it takes its alternate's first slot.
    cache.insert(moving, moving);
    for &key in at_alternate.iter().chain(&in_other) {
        cache.insert(key, key);
    }
    assert!(cache.remove(&at_home[0]));
    assert!(shard.buckets[alternate].is_displaced(0));
    assert!(shard.buckets[home].empty_slot().is_some());
    assert!(shard.buckets[alternate].empty_slot().is_none());
    assert!(shard.buckets[other].empty_slot().is_none());

    // Both of the arriving key's buckets are full, so its insert moves
    // a resident while the reader is between the moving key's buckets.
    let writer = Arc::clone(&cache);
    BETWEEN_BUCKETS.set(Some(Box::new(move || {
        writer.insert(arriving, arriving);
    })));
    assert_eq!(cache.get(&moving), Some(moving));
    assert!(
        BETWEEN_BUCKETS.take().is_none(),
        "the read searched both buckets"
    );
    for key in at_home[1..]
        .iter()
        .chain([&moving, &arriving])
        .chain(&at_alternate)
        .chain(&in_other)
    {
        assert_eq!(cache.get(key), Some(*key));
    }
}

#[test]
fn readers_find_a_key_midway_through_its_move() {
    // A move that cleared the key at home before publishing it in its
    // alternate left a reader between the two steps finding it in
    // neither bucket.
    let cache = Arc::new(
        ShardedCacheBuilder::new(64)
            .shards(1)
            .hasher(Identity)
            .build::<u64, u64>(),
    );
    let shard = cache.view(0);
    let mut unused = (1..).map(|index: u64| index.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    let mut keys = |count: usize, wanted: &dyn Fn((usize, usize)) -> bool| -> Vec<u64> {
        unused
            .by_ref()
            .filter(|&key| wanted(shard.candidates(key)))
            .take(count)
            .collect()
    };
    // Bucket 0 holds keys whose alternate, bucket 2, has room, and
    // bucket 1 keys at home; the arriving key's buckets are 0 and 1.
    let movable = keys(SLOTS, &|buckets| buckets == (0, 2));
    let settled = keys(SLOTS, &|(home, alternate)| home == 1 && alternate != 0);
    let arriving = keys(1, &|buckets| buckets == (0, 1))[0];
    for &key in movable.iter().chain(&settled) {
        cache.insert(key, key);
    }
    assert!(shard.buckets[0].empty_slot().is_none());
    assert!(shard.buckets[1].empty_slot().is_none());
    // The first key in bucket 0 moves to bucket 2.
    let moving = movable[0];
    let reader = Arc::clone(&cache);
    let found = Arc::new(Mutex::new(None));
    let midway = Arc::clone(&found);
    BETWEEN_RELOCATION_STEPS.set(Some(Box::new(move || {
        *midway.lock() = Some(reader.get(&moving));
    })));
    cache.insert(arriving, arriving);
    assert!(
        BETWEEN_RELOCATION_STEPS.take().is_none(),
        "the insert moved a key"
    );
    assert_eq!(
        *found.lock(),
        Some(Some(moving)),
        "a reader missed the moving key"
    );
    assert!(shard.buckets[2].is_displaced(0));
    for key in movable.iter().chain(&settled).chain([&arriving]) {
        assert_eq!(cache.get(key), Some(*key));
    }
}

type Hook = thread::LocalKey<std::cell::Cell<Option<Box<dyn FnOnce()>>>>;

/// Reads the key in `slot` of bucket 0 while a write, run at `hook`, moves
/// it to its alternate and frees its slot, or gives the slot to another key
/// if `reused`.
fn read_a_key_moving_from(slot: usize, hook: &'static Hook, reused: bool) {
    let cache = Arc::new(
        ShardedCacheBuilder::new(64)
            .shards(1)
            .hasher(Identity)
            .build::<u64, u64>(),
    );
    let shard = cache.view(0);
    let mut unused = (1..).map(|index: u64| index.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    let mut keys = |count: usize, wanted: (usize, usize)| -> Vec<u64> {
        unused
            .by_ref()
            .filter(|&key| shard.candidates(key) == wanted)
            .take(count)
            .collect()
    };
    // Only the key in `slot` can move: the others in buckets 0 and 1 have
    // the other of the two as their alternate.
    let mut first = keys(SLOTS - 1, (0, 1));
    let moving = keys(1, (0, 2))[0];
    first.insert(slot, moving);
    let second = keys(SLOTS, (1, 0));
    let arriving = keys(1, (0, 1))[0];
    for &key in first.iter().chain(&second) {
        cache.insert(key, key);
    }
    assert!(shard.buckets[0].empty_slot().is_none());
    assert!(shard.buckets[1].empty_slot().is_none());
    let writer = Arc::clone(&cache);
    hook.set(Some(Box::new(move || {
        writer.insert(arriving, arriving);
        if !reused {
            writer.remove(&arriving);
        }
    })));
    assert_eq!(
        cache.get(&moving),
        Some(moving),
        "missed in slot {slot}, reused {reused}"
    );
    assert!(shard.buckets[2].is_displaced(0), "the key moved");
    assert_eq!(shard.buckets[0].empty_slot(), (!reused).then_some(slot));
}

#[test]
fn readers_find_a_key_whose_slot_empties_after_they_load_its_tag() {
    // The word with the tags of slots 8 and 9 also counts the keys that
    // moved to their alternates. A reader that loaded it before the move
    // and the slot's handle after held a count of zero, and never looked
    // in the alternate.
    for reused in [false, true] {
        for slot in 0..SLOTS {
            read_a_key_moving_from(slot, &AFTER_TAGS_LOAD, reused);
        }
        for slot in WORD_SLOTS..SLOTS {
            read_a_key_moving_from(slot, &AFTER_META_LOAD, reused);
        }
    }
}

#[test]
fn colliding_keys_fill_their_two_buckets_and_unlink_cleanly() {
    // Every key shares one home bucket, so keys beyond its ten slots
    // live in the alternate and count in the home's overflow.
    let cache = ShardedCacheBuilder::new(40).hasher(Colliding).build();
    let pair = 2 * SLOTS as u64;
    for key in 0..pair {
        cache.insert(key, key);
    }
    for key in 0..pair {
        assert_eq!(cache.get(&key), Some(key));
    }
    let shard = cache.view(0);
    let (home, _) = shard.candidates(0);
    assert_eq!(
        overflow(shard.buckets[home].meta.load(Ordering::Relaxed)),
        SLOTS as u64
    );
    for key in (0..pair).step_by(2) {
        assert!(cache.remove(&key));
    }
    for key in 0..pair {
        assert_eq!(cache.get(&key), (key % 2 == 1).then_some(key));
    }
    // Freed slots are reused; one more colliding key evicts one.
    let last = 100 + SLOTS as u64;
    for key in 100..=last {
        cache.insert(key, key);
    }
    assert_eq!(cache.len(), 2 * SLOTS);
    assert_eq!(cache.get(&last), Some(last));
    let resident: Vec<u64> = (0..pair)
        .chain(100..=last)
        .filter(|key| cache.get(key).is_some())
        .collect();
    assert_eq!(resident.len(), 2 * SLOTS);
    for key in resident {
        assert!(cache.remove(&key));
    }
    assert!(cache.is_empty());
    assert!(
        shard.buckets.iter().all(|bucket| {
            let meta = bucket.meta.load(Ordering::Relaxed);
            bucket.tags.load(Ordering::Relaxed) == 0
                && zero_tag_bytes(meta) & META_TAG_HIGH_BITS == META_TAG_HIGH_BITS
                && overflow(meta) == 0
        }),
        "removing every key restores empty buckets and zero overflow"
    );
}
