//! Bytes per entry of `packedgen-bytes`, `ShardedCache`, and `quick_cache`,
//! each full and holding the same 24-byte keys and byte values.
//!
//! Usage: `byte_cache_memory [ENTRIES]` (default 200000)
//!
//! Each cache is filled with twice as many keys as fit, so all have evicted.
//! Bytes are what the caches requested and still hold. What an allocator adds
//! to each allocation is left out, which favors the two caches that allocate
//! every key and value.

#![allow(clippy::cast_possible_wrap, clippy::cast_precision_loss, missing_docs)]

use std::alloc::System;
use std::sync::Arc;

use packedgen::ShardedCache;
use packedgen_bytes::{ByteCacheBuilder, Options};
use quick_cache::sync::Cache as QuickCache;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};

#[global_allocator]
static ALLOCATOR: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

type General = ShardedCache<Box<[u8]>, Box<[u8]>>;
type Quick = QuickCache<Box<[u8]>, Arc<[u8]>>;

fn key(id: u64) -> [u8; 24] {
    let mut key = *b"user:-:-0123456789abcdef";
    key[8..16].copy_from_slice(&id.to_le_bytes());
    key[16..].copy_from_slice(&id.wrapping_mul(0x9e37_79b9_7f4a_7c15).to_le_bytes());
    key
}

/// Builds a cache, writes `keys` keys to it, and returns its bytes per entry.
fn per_entry<C>(
    keys: u64,
    build: impl Fn() -> C,
    write: impl Fn(&C, [u8; 24]),
    len: impl Fn(&C) -> usize,
) -> f64 {
    let region = Region::new(ALLOCATOR);
    let cache = build();
    for id in 0..keys {
        write(&cache, key(id));
    }
    let change = region.change();
    let bytes = change.bytes_allocated as isize - change.bytes_deallocated as isize;
    bytes as f64 / len(&cache) as f64
}

fn main() {
    let entries = std::env::args().nth(1);
    let entries = entries.map_or(200_000, |entries| entries.parse().expect("the entries"));
    let keys = 2 * entries as u64;
    println!("value    bytes  sharded    quick");
    for length in [16, 64, 256, 1_024] {
        let value = vec![7; length];
        let bytes = per_entry(
            keys,
            || {
                let entry = 24 + length + 26;
                ByteCacheBuilder::new(entries * entry)
                    .average_entry(24 + length)
                    .build()
                    .expect("room for the cache")
            },
            |cache, key| {
                cache.insert(&key, &value, Options::default());
            },
            packedgen_bytes::ByteCache::len,
        );
        let general = per_entry(
            keys,
            || General::new(entries),
            |cache, key| {
                cache.insert(key[..].into(), value[..].into());
            },
            ShardedCache::len,
        );
        let quick = per_entry(
            keys,
            || {
                // Without this its tables grow in steps, to up to twice the size.
                let cache = Quick::new(entries);
                cache.reserve(entries);
                cache
            },
            |cache, key| cache.insert(key[..].into(), value[..].into()),
            QuickCache::len,
        );
        println!("{length:5} {bytes:8.1} {general:8.1} {quick:8.1}");
    }
}
