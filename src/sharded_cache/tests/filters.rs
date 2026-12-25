//! The filters of evicted keys.

use super::*;

#[test]
fn filters_size_probation_from_recent_evictions_and_forget_older_ones() {
    // A 1,024-entry shard: ghost generations, and the main filter, hold
    // 64 keys each.
    let mut filters = Filters::new(1_024, 8);
    let hash = |key: u64| BuildHasherDefault::<DefaultHasher>::default().hash_one(key);
    filters.remember_probationary(hash(1));
    filters.remember_main(hash(2));
    // Each filter answers only for its own keys.
    assert!(filters.admit(hash(1), 100));
    assert_eq!(filters.probation_target(), 8 + PROBATION_GROWTH);
    assert!(!filters.admit(hash(2), 100));
    assert_eq!(
        filters.probation_target(),
        8 + PROBATION_GROWTH - PROBATION_SHRINKAGE
    );
    assert!(!filters.admit(hash(3), 100));
    assert_eq!(filters.probation_target(), 7);
    // Once later evictions fill its generation, the ghost still admits
    // the key, but no longer counts it as recent.
    for key in 100..164 {
        filters.remember_probationary(hash(key));
    }
    assert!(filters.admit(hash(1), 100));
    assert_eq!(filters.probation_target(), 7);
    // Eight generations later it is forgotten.
    for key in 200..200 + 7 * 64 {
        filters.remember_probationary(hash(key));
    }
    assert!(!filters.admit(hash(1), 100));
    // The main filter forgets everything once it holds 64 keys.
    for key in 1_000..1_062 {
        filters.remember_main(hash(key));
    }
    assert!(!filters.admit(hash(2), 100));
    assert_eq!(filters.probation_target(), 5);
    filters.remember_main(hash(1_062));
    assert!(!filters.admit(hash(2), 100));
    assert_eq!(filters.probation_target(), 5);
}

#[test]
#[cfg_attr(miri, ignore = "thousands of remembers over 512 ghost lines")]
fn remembering_a_key_clears_a_bounded_number_of_ghost_lines() {
    // A 16,384-entry shard: 512 ghost lines, 1,024 keys a generation.
    // Rotating cleared the next generation's word in every line at
    // once, 25 µs under the shard lock for a 1,000,000-entry shard.
    let mut filters = Filters::new(16_384, 8);
    let lines = filters.main_start();
    assert_eq!(lines, 512);
    let hash = |key: u64| BuildHasherDefault::<DefaultHasher>::default().hash_one(key);
    for line in &mut filters.lines[..lines] {
        line.0 = [u64::MAX; GHOST_GENERATIONS];
    }
    let cleared = |filters: &Filters, generation: usize| {
        filters.lines[..lines]
            .iter()
            .filter(|line| line.0[generation] == 0)
            .count()
    };
    for key in 0..3 * 1_024 {
        let next = (filters.current() + 1) % GHOST_GENERATIONS;
        let before = cleared(&filters, next);
        filters.remember_probationary(hash(key));
        let after = cleared(&filters, next);
        assert!(
            after - before <= GHOST_CLEARED_LINES,
            "key {key} cleared {}",
            after - before
        );
        if filters.current() == next {
            // A new generation starts empty.
            assert_eq!(after, lines, "key {key} rotated into a remembered word");
        }
    }
}

#[test]
fn a_keys_ghost_words_fill_one_cache_line() {
    assert_eq!(std::mem::size_of::<FilterLine>(), 64);
    assert_eq!(std::mem::align_of::<FilterLine>(), 64);
}

#[test]
fn a_key_back_within_the_ghosts_current_generation_grows_probation() -> TestResult {
    // One 1,024-entry shard, whose ghost generations hold 64 keys each.
    let cache = ShardedCacheBuilder::new(1_024)
        .shards(1)
        .build::<u64, u64>();
    let target = || cache.view(0).lock().filters.probation_target();
    for key in 0..1_024 {
        cache.insert(key, key);
    }
    // The next insert evicts the first key from probation, and the
    // ghost's first generation starts with it.
    let mut key = 1_024;
    cache.insert(key, key);
    let evicted = (0..key)
        .find(|old| !cache.contains_key(old))
        .ok_or("a full shard evicts")?;
    // Forty more evictions keep it within that generation.
    for _ in 0..40 {
        key += 1;
        cache.insert(key, key);
    }
    let before = target();
    cache.insert(evicted, evicted);
    assert_eq!(target(), before + PROBATION_GROWTH);
    Ok(())
}
