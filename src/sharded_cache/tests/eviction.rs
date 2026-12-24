//! Which entries leave a full shard.

use super::*;

#[test]
fn unread_main_area_keys_leave_in_insertion_order() {
    // CLOCK over the table's own slots evicted in hash order; on
    // recency-heavy traces (ARC's P3) insertion order read 1.8 points more.
    let cache = ShardedCacheBuilder::new(256).shards(1).build();
    for key in 0..256_u64 {
        cache.insert(key, key);
    }
    // Read the keys still in probation, so later inserts promote them
    // and evictions fall through to the main area.
    for key in 0..256_u64 {
        if cache.shards[0]
            .lock()
            .probation
            .iter()
            .any(|probationary| probationary.hash == ghost_half(cache.hash(&key)))
        {
            let _ = cache.get(&key);
        }
    }
    for key in 1_000..1_064_u64 {
        cache.insert(key, key);
        let _ = cache.get(&key);
    }
    let evicted: Vec<u64> = (0..256_u64)
        .filter(|key| cache.get(key).is_none())
        .collect();
    assert!(
        evicted.len() >= 32,
        "only {} original keys were evicted",
        evicted.len()
    );
    // A key moved to its other bucket rejoins the queue's back, and a
    // rare eviction from a full bucket pair takes any key; hash order
    // takes about half from the newer half.
    let newer = evicted.iter().filter(|key| **key >= 128).count();
    assert!(
        newer * 10 <= evicted.len(),
        "{newer} of {} evictions came from the newer half: {evicted:?}",
        evicted.len()
    );
}

#[test]
fn unread_probationary_keys_leave_before_read_ones() -> TestResult {
    let capacity = 100 * CHURN_SCALE;
    // One shard: with several, a hash seed that loads one shard heavily
    // evicts during the first pass, which is not what this test probes.
    let cache = ShardedCacheBuilder::new(usize::try_from(capacity)?)
        .shards(1)
        .build();
    for key in 0..capacity {
        cache.insert(key, key);
    }
    let working_set: Vec<u64> = (0..capacity)
        .filter(|key| cache.get(key).is_some())
        .collect();
    // A full bucket pair can force an eviction before the shard fills.
    assert!(
        working_set.len() as u64 * 100 >= capacity * 99,
        "only {} keys resident after the first pass",
        working_set.len()
    );
    // A scan of one-hit keys displaces itself, not the read working set.
    for key in capacity * 10..capacity * 20 {
        cache.insert(key, key);
    }
    let survivors = working_set
        .iter()
        .filter(|key| cache.get(*key).is_some())
        .count();
    assert!(
        survivors * 10 >= working_set.len() * 8,
        "only {survivors} of {} read keys survived a scan",
        working_set.len()
    );
    Ok(())
}

#[test]
fn keys_evicted_from_probation_return_to_the_main_area() {
    let cache = ShardedCacheBuilder::new(256).shards(1).build::<u64, u64>();
    let in_probation = |key: u64| {
        let hash = cache.hash(&key);
        cache.shards[0]
            .lock()
            .probation
            .iter()
            .any(|probationary| probationary.hash == ghost_half(hash))
    };
    for key in 0..1_000 {
        cache.insert(key, key);
    }
    // Unread, the late keys left probation as later keys arrived, and
    // the ghost remembers them.
    let evicted = (900..990)
        .filter(|key| !cache.contains_key(key))
        .collect::<Vec<_>>();
    assert!(
        evicted.len() > 80,
        "{} of 90 late keys were evicted",
        evicted.len()
    );
    // Counted often enough as they return to skip probation whatever
    // the main area holds: the sketch may have aged their first count.
    let sketch = &cache.shards[0].sketch;
    for &key in &evicted {
        let hash = cache.hash(&key);
        while sketch.estimate(hash) < REMEMBERED_ADMISSION - 1 {
            sketch.increment(hash);
        }
        cache.insert(key, key);
        assert!(!in_probation(key), "remembered key {key} entered probation");
    }
    // Keys the ghost never saw start in probation, but for the rare one
    // its words remember by chance: the filter's false positives, which
    // failed a lone key here on 1 hash seed in 300.
    let fresh = (5_000..5_020)
        .filter(|&key| {
            cache.insert(key, key);
            in_probation(key)
        })
        .count();
    assert!(fresh >= 17, "{fresh} of 20 fresh keys started in probation");
}

#[test]
fn a_remembered_key_enters_the_main_area_counted_three_times_or_as_often_as_its_victims() {
    let cache = ShardedCacheBuilder::new(256)
        .shards(1)
        .hasher(BuildHasherDefault::<DefaultHasher>::default())
        .build::<u64, u64>();
    let sketch = &cache.shards[0].sketch;
    let in_probation = |key: u64| {
        let hash = cache.hash(&key);
        cache.shards[0]
            .lock()
            .probation
            .iter()
            .any(|probationary| probationary.hash == ghost_half(hash))
    };
    // Read once each, the first keys fill the main area.
    for key in 0..256 {
        cache.insert(key, key);
        assert_eq!(cache.get(&key), Some(key));
    }
    let mut fresh = 2_000;
    // A key leaves probation unread, which the ghost remembers, and
    // returns, the sketch's `count`th count of it, while the keys the
    // main area evicts are counted `victims` times on average.
    let mut leave_and_return = |key: u64, count: u8, victims: u32| {
        cache.insert(key, key);
        while cache.contains_key(&key) {
            cache.insert(fresh, fresh);
            fresh += 1;
            assert!(fresh < 2_050, "{key} never left probation");
        }
        let hash = cache.hash(&key);
        while sketch.estimate(hash) < count - 1 {
            sketch.increment(hash);
        }
        cache.shards[0].lock().victim_counts = victims * 16;
        cache.insert(key, key);
    };
    // Counted as often as the main area's victims, it joins the main
    // area.
    leave_and_return(1_000, 2, 2);
    assert!(!in_probation(1_000));
    // Counted less often, it starts in probation.
    leave_and_return(1_001, 2, 4);
    assert!(in_probation(1_001));
    // Counted three times, it joins the main area whatever it evicts.
    leave_and_return(1_002, 3, 8);
    assert!(!in_probation(1_002));
}

#[test]
fn clearing_forgets_how_often_the_evicted_keys_were_counted() {
    // Clearing empties the sketch, so an average of its old counts would
    // hold the new keys to a bar none of them can reach.
    let clear: fn(&ShardedCache<u64, u64>) = ShardedCache::clear;
    let drain: fn(&ShardedCache<u64, u64>) = |cache| cache.drain().for_each(drop);
    for empty in [clear, drain] {
        let cache = ShardedCacheBuilder::new(256).shards(1).build::<u64, u64>();
        cache.insert(1, 1);
        cache.shards[0].lock().victim_counts = 8 * 16;
        empty(&cache);
        assert!(cache.shards[0].lock().admits_remembered(1));
    }
}

#[test]
fn an_insert_evicting_from_probation_places_its_key_once_and_looks_up_no_count() {
    // It counts its own key in, and the evicted key's count arrived
    // with it. One placement gives both the sketch line it prefetches
    // and the counters it raises.
    let cache = ShardedCacheBuilder::new(256).shards(1).build::<u64, u64>();
    for key in 0..1_000 {
        cache.insert(key, key);
    }
    // Until the next insert must evict a live probation front, one the
    // sketch does not count above the main area's victims.
    let shard = cache.view(0);
    let mut key = 1_000;
    while {
        let writer = shard.lock();
        writer.probation.len() <= writer.filters.probation_target()
            || writer.probation.front().is_none_or(|front| {
                shard.live_record(front.record).is_none() || writer.outcounts_victims(front.count)
            })
    } {
        cache.insert(key, key);
        key += 1;
    }
    SKETCH_ESTIMATES.with(|count| count.set(0));
    SKETCH_PLACEMENTS.with(|count| count.set(0));
    cache.insert(5_000, 5_000);
    assert_eq!(SKETCH_ESTIMATES.with(std::cell::Cell::get), 0);
    assert_eq!(SKETCH_PLACEMENTS.with(std::cell::Cell::get), 1);
}

#[test]
#[allow(
    unsafe_code,
    reason = "reads the main area's front key through its published handle"
)]
fn main_area_evictions_leave_their_sketch_counts_for_the_next() -> TestResult {
    // An insert after every probationary key was read moves them to the
    // main area and evicts from it.
    let cache = ShardedCacheBuilder::new(256).shards(1).build::<u64, u64>();
    let shard = cache.view(0);
    let line = |hash: u64| std::ptr::from_ref(shard.state.sketch.line(hash)) as usize;
    let mut next = 0_u64;
    let mut insert_evicting_from_main = || {
        for key in next.saturating_sub(512)..next {
            let probationary = shard
                .lock()
                .probation
                .iter()
                .any(|probationary| probationary.hash == ghost_half(cache.hash(&key)));
            if probationary {
                let _ = cache.get(&key);
            }
        }
        cache.insert(next, next);
        next += 1;
    };
    for _ in 0..400 {
        insert_evicting_from_main();
    }
    // Read the main area's front key: the next sweep passes it.
    let front = {
        let mut writer = shard.lock();
        let raw = loop {
            let record = writer.main.front().ok_or("the main area holds keys")?;
            if let Some(slot) = shard.live_record(record) {
                break shard.bucket(slot).handles[slot % SLOTS].load(Ordering::Relaxed);
            }
            writer.main.pop_front();
        };
        let pin = cache.epochs.pin();
        // SAFETY: published in the shard, whose lock is held, under `pin`.
        unsafe { entry(&pin, shard.handle(raw)) }.value().0
    };
    assert_eq!(cache.get(&front), Some(front));
    let read = cache.hash(&front);
    let count = shard.state.sketch.estimate(read);
    PREFETCHED.with(|prefetched| prefetched.borrow_mut().clear());
    insert_evicting_from_main();
    let prefetched = PREFETCHED.with(std::cell::RefCell::take);
    let (victim, averaged) = {
        let writer = shard.lock();
        (writer.pending.victim, writer.victim_counts)
    };
    assert_eq!(shard.state.sketch.estimate(read), count, "counted at once");
    assert!(
        prefetched.contains(&line(read)),
        "its line was not prefetched"
    );
    assert_ne!(victim, 0, "the victim's count was taken at once");
    assert!(
        prefetched.contains(&line(victim)),
        "the victim's line was not prefetched"
    );
    // The next main-area eviction takes both.
    insert_evicting_from_main();
    assert_eq!(shard.state.sketch.estimate(read), count + 1);
    let expected = averaged - averaged / 16 + u32::from(shard.state.sketch.estimate(victim));
    assert_eq!(shard.lock().victim_counts, expected);
    Ok(())
}

#[test]
#[cfg_attr(miri, ignore = "thousands of inserts")]
fn a_key_that_keeps_missing_takes_an_unread_main_entrys_place() {
    // Read once each, 1,000 keys fill the main area. Another key misses
    // again and again, each time leaving probation unread and returning
    // after the ghost, which remembers 500 keys, has forgotten it.
    let cache = fixed_hash_cache(25);
    for key in 0..1_000 {
        cache.insert(key, key);
        assert_eq!(cache.get(&key), Some(key));
    }
    let missing = 1_000_000;
    let mut fresh = 2_000_000;
    let stayed = (1..=8).find(|_| {
        cache.insert(missing, missing);
        for _ in 0..600 {
            cache.insert(fresh, fresh);
            fresh += 1;
        }
        cache.contains_key(&missing)
    });
    // Once the sketch counts it more than two above the main area's
    // next victim, it takes that victim's place.
    assert!(
        stayed.is_some_and(|round| round <= 5),
        "the missing key stayed from round {stayed:?}"
    );
    // Of the 3,000 keys inserted once, only the few whose two counters
    // both collide with other keys' do.
    let kept = (0..1_000).filter(|key| cache.contains_key(key)).count();
    assert!(kept >= 980, "{kept} of 1,000 main keys kept");
}

type FixedHashCache = ShardedCache<u64, u64, UnitWeighter, BuildHasherDefault<DefaultHasher>>;

/// A one-shard cache whose hashes, and so whose evictions, repeat from
/// run to run.
fn fixed_hash_cache(probation_bps: u16) -> FixedHashCache {
    ShardedCacheBuilder::new(1_000)
        .shards(1)
        .probation_bps(probation_bps)
        .hasher(BuildHasherDefault::<DefaultHasher>::default())
        .build()
}

/// A look-aside read: a miss inserts the key. Returns whether it hit.
fn read_through(cache: &FixedHashCache, key: u64) -> bool {
    let hit = cache.get(&key).is_some();
    if !hit {
        cache.insert(key, key);
    }
    hit
}

#[test]
#[cfg_attr(miri, ignore = "a hit-ratio run of tens of thousands of requests")]
fn probation_grows_to_hold_keys_read_again_soon_after_arriving() {
    // Every key is read twice, 40 new keys apart. A probation of 20 keys
    // evicts each before its second read, and the ghost then admits it to
    // the main area, where nothing reads it again.
    const GAP: u64 = 40;
    let cache = fixed_hash_cache(200);
    let steps = 20_000;
    let mut late_hits = 0;
    for step in 0..steps {
        read_through(&cache, step);
        if step >= GAP && read_through(&cache, step - GAP) && step >= steps / 2 {
            late_hits += 1;
        }
    }
    let late_reads = steps / 2;
    assert!(
        late_hits * 10 > late_reads * 9,
        "{late_hits} of {late_reads} second reads hit"
    );
}

#[test]
#[cfg_attr(miri, ignore = "a hit-ratio run of tens of thousands of requests")]
fn probation_shrinks_until_a_hot_loop_fits_the_main_area() {
    // 960 keys read in a loop fit a 1,000-entry shard, but not beside a
    // 10% probation; one-time keys arrive between them.
    const HOT: u64 = 960;
    let cache = fixed_hash_cache(1_000);
    let rounds = 40;
    let mut late_hits = 0;
    let mut fresh = HOT;
    for round in 0..rounds {
        for key in 0..HOT {
            if read_through(&cache, key) && round >= rounds / 2 {
                late_hits += 1;
            }
            if key % 10 == 0 {
                read_through(&cache, fresh);
                fresh += 1;
            }
        }
    }
    let late_reads = HOT * rounds / 2;
    assert!(
        late_hits * 10 > late_reads * 9,
        "{late_hits} of {late_reads} hot reads hit"
    );
}
