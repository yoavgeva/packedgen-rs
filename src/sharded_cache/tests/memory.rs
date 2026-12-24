//! The memory a cache reports.

use super::*;

#[test]
fn memory_used_counts_the_table_the_slots_handed_out_and_the_policy() {
    let cache = ShardedCacheBuilder::new(1_000)
        .shards(2)
        .build::<u64, u64>();
    let empty = cache.memory_used();
    assert_eq!(empty.table, cache.table.len() * size_of::<Bucket>());
    assert_eq!(empty.entries, 0, "no slot handed out yet");
    // Each shard's frequency sketch holds four bytes per entry.
    let sketches = cache
        .shards
        .iter()
        .map(|shard| shard.sketch.lines() * size_of::<SketchLine>())
        .sum::<usize>();
    assert!(sketches >= 1_000 * SKETCH_COUNTERS_PER_ENTRY / 2);
    assert!(empty.policy > sketches);
    assert!(empty.bookkeeping > 0);
    assert_eq!(
        empty.total(),
        empty.table + empty.entries + empty.policy + empty.bookkeeping
    );
    for key in 0..500_u64 {
        cache.insert(key, key);
    }
    let filled = cache.memory_used();
    let slot = size_of::<Slot<(u64, u64)>>();
    assert!(
        filled.entries >= 500 * slot,
        "{} bytes for 500 entries",
        filled.entries
    );
    assert_eq!(filled.table, empty.table);
    // Removed slots are reused, so refilling takes no new ones.
    cache.clear();
    cache.maintain();
    for key in 1_000..1_500_u64 {
        cache.insert(key, key);
    }
    assert_eq!(cache.memory_used().entries, filled.entries);
}

#[test]
fn memory_used_counts_what_every_cache_has_whatever_its_capacity() {
    let cache = ShardedCacheBuilder::new(64).shards(1).build::<u64, u64>();
    // Three epochs of 64 reader counters and 64 retired-slot queues,
    // each counter and queue on its own 128-byte line.
    let fixed = (3 * 64 + 64) * 128;
    let memory = cache.memory_used();
    assert!(
        memory.total() >= fixed,
        "{} bytes reported, {fixed} in counters and queues alone",
        memory.total()
    );
}
