//! The table, the shards, and the lines a write touches.

use super::*;

#[test]
fn an_oversized_shard_count_is_capped_at_one_entry_per_shard() {
    let cache = ShardedCacheBuilder::new(64)
        .shards(usize::MAX)
        .build::<u64, u64>();
    assert_eq!(cache.shards.len(), 64);
    cache.insert(1, 1);
    assert_eq!(cache.get(&1), Some(1));
}

#[test]
fn the_table_holds_ten_slots_per_cache_line() {
    // Four-byte handles fit ten slots in a 64-byte bucket, where
    // eight-byte addresses fit six: 8 bytes of table per entry at 80%
    // load instead of 13.3.
    assert_eq!(std::mem::size_of::<Bucket>(), 64);
    assert_eq!(SLOTS, 10);
    // Small enough to stay quick under Miri.
    let cache = ShardedCacheBuilder::new(10_000)
        .shards(1)
        .build::<u64, u64>();
    let bytes = cache.table.len() * std::mem::size_of::<Bucket>();
    assert!(
        bytes <= 8 * 10_000 + 64,
        "{bytes} table bytes for 10,000 entries"
    );
}

#[test]
fn the_slab_region_spares_a_lone_writers_backlog_and_each_threads_stack() {
    // Advances over the reader shards in use keep a lone writer's
    // removed entries to about a hundred, so the spare past the entry
    // limit is 1,024 slots and 256 per available thread.
    let threads = std::thread::available_parallelism().map_or(1, usize::from);
    let cache = ShardedCacheBuilder::new(1_000).build::<u64, u64>();
    assert_eq!(cache.slots.region_slots(), 1_000 + 1_024 + 256 * threads);
}

#[test]
fn large_caches_split_into_more_shards_of_at_least_256_entries() {
    // Small caches keep four shards per thread, fewer when small.
    assert_eq!(default_shards(1_000, 16), 16);
    assert_eq!(default_shards(15_000, 16), 64);
    // Larger ones split further, so writers rarely meet on a shard lock.
    assert_eq!(default_shards(50_000, 16), 128);
    assert_eq!(default_shards(200_000, 16), 256);
    assert_eq!(default_shards(1_000_000, 16), 256);
    assert_eq!(default_shards(1_000_000, 64), 1_024);
    for entries in [32_768, 50_000, 65_536, 200_000, 1 << 20] {
        for parallelism in [1, 4, 16, 64] {
            let shards = default_shards(entries, parallelism);
            assert!(shards.is_power_of_two());
            assert!(
                shards <= (parallelism * 4).next_power_of_two() || entries / shards >= 256,
                "{shards} shards for {entries} entries on {parallelism} threads"
            );
        }
    }
}

#[test]
fn shards_share_one_bucket_table() {
    // A read finds its shard's buckets from the hash alone, without
    // loading the shard.
    let cache = ShardedCacheBuilder::new(10_000)
        .shards(8)
        .build::<u64, u64>();
    let per_shard = cache.shard_buckets;
    assert_eq!(cache.table.len(), 8 * per_shard);
    for index in 0..8 {
        let view = cache.view(index);
        assert_eq!(
            view.buckets.as_ptr(),
            cache.table[index * per_shard..].as_ptr()
        );
        assert_eq!(view.buckets.len(), per_shard);
    }
}

#[test]
fn a_writes_shard_state_spans_two_cache_lines() {
    // Writers' cores take turns holding a shard's lock, and each line of
    // shard state a write touches moves to its core while it holds the
    // lock. Replacing needs the lock word and the counts; an insert that
    // evicts from probation needs the probation queue, then the filters.
    let shard = Shard::<(u64, u64)>::new(64, 64, u64::MAX, DEFAULT_PROBATION_BPS);
    // Inserts read the limits and place keys in the sketch from one line.
    let limits = std::ptr::addr_of!(shard.limits) as usize;
    let sketch_end = std::ptr::addr_of!(shard.sketch) as usize + size_of::<FrequencySketch>();
    assert_eq!(
        limits / 64,
        (sketch_end - 1) / 64,
        "the sketch leaves the limits' line"
    );
    let base = std::ptr::addr_of!(shard.writer) as usize;
    let line = |field: usize, size: usize| {
        let first = (field - base) / 64;
        assert_eq!(first, (field + size - 1 - base) / 64, "a field spans lines");
        first
    };
    let lock = &shard.writer;
    assert_eq!(line(std::ptr::addr_of!(lock.len) as usize, 8), 0);
    assert_eq!(line(std::ptr::addr_of!(lock.weight) as usize, 8), 0);
    assert_eq!(line(std::ptr::addr_of!(lock.evictions) as usize, 8), 0);
    let mutex = std::ptr::addr_of!(lock.writer) as usize;
    let data = lock.writer.data_ptr() as usize;
    assert!(mutex < data, "the lock word precedes the state it guards");
    assert_eq!(line(mutex, data - mutex), 0);
    let writer = lock.writer.lock();
    let probation = std::ptr::addr_of!(writer.probation) as usize;
    assert_eq!(line(probation, std::mem::size_of_val(&writer.probation)), 0);
    let filters = std::ptr::addr_of!(writer.filters) as usize;
    assert_eq!(line(filters, std::mem::size_of_val(&writer.filters)), 1);
    let main = std::ptr::addr_of!(writer.main) as usize;
    assert_eq!(line(main, std::mem::size_of_val(&writer.main)), 1);
}
