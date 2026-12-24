//! The lines writes prefetch.

use super::*;

#[test]
fn writes_that_evict_nothing_prefetch_no_victim() {
    let cache: ShardedCache<u64, u64> = ShardedCacheBuilder::new(64).shards(1).build();
    let mut next = 0;
    while cache.len() < 64 {
        cache.insert(next, next);
        next += 1;
    }
    let resident: Vec<u64> = (0..next).filter(|key| cache.peek(key).is_some()).collect();
    let prefetches = || EVICTION_PREFETCHES.with(std::cell::Cell::get);
    let before = prefetches();
    for &key in &resident {
        assert!(cache.insert(key, key + 1), "a replacement");
    }
    assert_eq!(prefetches(), before, "replacing a key evicts nothing");
    assert!(cache.insert(next, next));
    assert_eq!(prefetches(), before + 1, "a new key evicts");
    assert_eq!(cache.len(), 64);
}

#[test]
fn probation_records_name_the_entries_evictions_prefetch() {
    let cache = ShardedCacheBuilder::new(256).shards(1).build::<u64, u64>();
    for key in 0..1_000 {
        cache.insert(key, key);
    }
    let shard = cache.view(0);
    let writer = shard.lock();
    assert!(!writer.probation.is_empty());
    for probationary in &writer.probation {
        if let Some(slot) = shard.live_record(probationary.record) {
            let published = shard.bucket(slot).handles[slot % SLOTS].load(Ordering::Relaxed);
            assert_eq!(probationary.handle, published);
        }
    }
}

#[test]
fn a_full_shards_insert_prefetches_the_lines_its_eviction_writes() -> TestResult {
    // One shard at its limit with every key unread, so the next insert
    // evicts the probation front: its bucket loses the handle, and the
    // ghost remembers its hash. The new key lands in its home bucket
    // after the ghost is checked for it.
    let cache = ShardedCacheBuilder::new(256).shards(1).build::<u64, u64>();
    for key in 0..1_000 {
        cache.insert(key, key);
    }
    let shard = cache.view(0);
    // The next insert must evict the probation front. A missed key the
    // ghost's current generation seems to remember (one fill in 400)
    // grows the probation target and skips probation, so the insert
    // would evict from the main area; a relocated front key (one in 750)
    // leaves a stale record, which eviction skips; and a front key whose
    // counters other keys share may count above the main area's victims
    // and join them. Later keys restore all three.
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
    let fresh = cache.hash(&5_000_u64);
    let (victim, lines) = {
        let writer = shard.lock();
        let front = *writer.probation.front().ok_or("probation holds a key")?;
        let slot = shard
            .live_record(front.record)
            .ok_or("the front key is live")?;
        let ghost = |hash: u64| writer.filters.ghost_line(hash) as usize;
        let sketch = |hash: u64| std::ptr::from_ref(shard.state.sketch.line(hash)) as usize;
        (
            front.hash,
            [
                (
                    "the victim's bucket",
                    std::ptr::from_ref(shard.bucket(slot)) as usize,
                ),
                ("the victim's ghost line", ghost(u64::from(front.hash))),
                ("the new key's ghost line", ghost(fresh)),
                ("the new key's sketch line", sketch(fresh)),
                (
                    "the new key's home bucket",
                    std::ptr::from_ref(&shard.buckets[shard.home(fresh)]) as usize,
                ),
            ],
        )
    };
    PREFETCHED.with(|prefetched| prefetched.borrow_mut().clear());
    cache.insert(5_000, 5_000);
    let prefetched = PREFETCHED.with(std::cell::RefCell::take);
    for (name, line) in lines {
        assert!(prefetched.contains(&line), "{name} was not prefetched");
    }
    assert!(shard.lock().filters.admit(u64::from(victim), usize::MAX));
    Ok(())
}

/// The kernel's flags for the mapping that holds `address`.
#[cfg(all(target_os = "linux", not(miri)))]
fn mapping_flags(address: usize) -> Result<Vec<String>, Box<dyn Error>> {
    let smaps = std::fs::read_to_string("/proc/self/smaps")?;
    let mut inside = false;
    for line in smaps.lines() {
        let first = line.split(' ').next().unwrap_or_default();
        if let Some((start, end)) = first.split_once('-')
            && let (Ok(start), Ok(end)) = (
                usize::from_str_radix(start, 16),
                usize::from_str_radix(end, 16),
            )
        {
            inside = (start..end).contains(&address);
        } else if inside && let Some(flags) = line.strip_prefix("VmFlags:") {
            return Ok(flags.split_whitespace().map(str::to_owned).collect());
        }
    }
    Err(format!("no mapping holds {address:#x}").into())
}

#[test]
#[cfg(all(target_os = "linux", not(miri)))]
fn large_tables_and_slab_regions_ask_linux_for_huge_pages() -> TestResult {
    // Hosts that enable transparent huge pages only where asked, the
    // default on many distributions, backed a million-entry cache's 8 MB
    // table and its slab region with 4 KB pages.
    let cache = ShardedCacheBuilder::new(1_000_000).build::<u64, u64>();
    let table = cache.table.as_ptr() as usize + size_of_val(&*cache.table) / 2;
    let (region, length) = cache.slots.region_span();
    for (name, address) in [("table", table), ("slab region", region + length / 2)] {
        let flags = mapping_flags(address)?;
        assert!(
            flags.iter().any(|flag| flag == "hg"),
            "the {name} is not advised for huge pages: {flags:?}"
        );
    }
    Ok(())
}

#[test]
fn an_insert_prefetches_its_shards_lines_and_home_bucket_first() {
    // The lines a write's shard lock and lookup wait on, fetched before
    // it pins and fills its slot, load alongside that work.
    let cache = ShardedCacheBuilder::new(1_000).build::<u64, u64>();
    let hash = cache.hash(&7_u64);
    let shard = cache.shard(hash);
    let lock = std::ptr::from_ref(&shard.state.writer) as usize;
    let lines = vec![
        std::ptr::from_ref(&shard.state.limits) as usize,
        lock,
        lock + 64,
        std::ptr::from_ref(&shard.buckets[shard.home(hash)]) as usize,
    ];
    PREFETCHED.with(|prefetched| prefetched.borrow_mut().clear());
    assert!(cache.insert(7, 7));
    let prefetched = PREFETCHED.with(std::cell::RefCell::take);
    assert_eq!(prefetched, lines, "an empty cache prefetches nothing else");
    assert_eq!(cache.get(&7), Some(7));
}
