# packedgen-bytes

A concurrent cache for byte keys and values, in a fixed amount of memory. It
is made for a store that keeps the truth elsewhere, on disk for example, and
wants its hot values in memory.

- Reads take no lock, unless writers keep changing the same few entries. Then
  a read waits for the shard's writer after 64 attempts, or fewer if the value
  is large.
- Entries lie side by side in one block of memory, with no allocation for
  each. An overwrite that fits reuses the entry's place.
- Eviction is S3-FIFO with TinyLFU's counts of how often each key comes back,
  so a scan of cold keys doesn't push out the hot ones. With the default
  number of shards this holds up to the largest entry, if the memory is at
  least 14 times as large.
- All of it is safe Rust. There is no background thread and no state outside
  the cache, so one process can own many of them.

## Use

```rust
use packedgen_bytes::{ByteCacheBuilder, Condition, Lookup, Options, Outcome};

fn main() -> Result<(), packedgen_bytes::OutOfMemory> {
    let cache = ByteCacheBuilder::new(64 << 20) // bytes, everything included
        .average_entry(200) // of a typical key and value together
        .largest_entry(64 << 10)
        .build()?;
    let now = 1_000; // your clock, in any unit
    let mut value = Vec::new();

    match cache.get(b"user:1", now, &mut value) {
        Lookup::Hit(_) => println!("{value:?}"),
        // Past its deadline: you decide whether to remove it.
        Lookup::Expired(old) => {
            cache.remove_if(b"user:1", old.version);
        }
        // Read it from disk, then fill. The fill fails if the key was written
        // or removed meanwhile, so it can't bring an old value back.
        Lookup::Miss(vacancy) => {
            let (from_disk, expires_at) = (b"Ada", now + 60_000);
            let condition = Condition::Vacant(vacancy);
            let fill = Options { expires_at, now, condition };
            if cache.insert(b"user:1", from_disk, fill) == Outcome::Changed {
                // Someone else was faster. The value read from disk is still
                // good for this request.
            }
        }
    }
    Ok(())
}
```

## What the store must do itself

- **Change the disk first, then the cache, for each write.** `insert`,
  `remove`, `expire`, and their conditional forms outdate every vacancy that a
  reader saw for the key before, even when they find no entry. A reader that
  misses after that finds the new value on disk.
- **Order the writers of one key.** If two threads write the same key, the
  cache keeps the value that reached it last, which may not be the one that
  reached the disk last. Hold one lock over both steps, or let writers only
  `remove` the key and leave the insert to the next reader's fill.
- **Remove the key after `Outcome::Changed`**, or after a `remove_if` or
  `expire_if` that returned false, if the disk changed already. The cache may
  hold what another writer or a late fill put there.
- **Keep what must not be lost.** Any entry can be evicted at any time. An
  index whose misses mean "no such key", or a value that isn't on disk yet,
  belongs in the store's own structures.
- **Handle `Outcome::TooLarge`.** The value was not kept, and the old one is
  gone, so the next read goes to disk.
- **Pass the time.** The cache never reads a clock. Expired entries are
  reported, not removed, and take up room until eviction comes to them;
  `scan` removes them in steps of bounded work.
- **Rebuild to resize.** The memory is fixed when the cache is built.
  Versions, vacancies, and cursors mean nothing to the new cache.

## Speed and memory

Million operations per second of eight threads on an Apple M4 Max, with a
million entries of 24-byte keys and 64-byte values, in Rust's default release
settings. The other two caches keep each key and value in its own allocation,
and every read copies its value out.

| | packedgen-bytes | `ShardedCache` | `quick_cache` 0.7 |
|---|---:|---:|---:|
| Reads that hit | 104 | 56 | 57 |
| Reads that miss | 463 | 462 | 111 |
| Overwrites | 54 | 21 | 20 |
| Nine hits per overwrite | 93 | 48 | 45 |
| New keys into a full cache | 26 | 16 | 20 |
| Zipf reads, an insert per miss | 70 | 46 | 38 |

- With `lto = "fat"` and one codegen unit, `ShardedCache` reads faster. The
  lead on hits is then 35%, and misses are 15% slower than there.
- With 1 KB values, hits are 18% slower than in `ShardedCache`, or 23% with
  those settings: a read copies word by word, which safe Rust requires here.
  Overwrites and inserts are still more than 50% faster.
- Linux in a virtual machine on this computer shows the same, except that
  inserts of new keys lead by 32%.

Bytes per entry of a full cache, everything it requested included. What the
allocator adds to each allocation of the other two is left out.

| Value | packedgen-bytes | `ShardedCache` | `quick_cache` 0.7 |
|---:|---:|---:|---:|
| 16 | 68 | 118 | 195 |
| 64 | 117 | 166 | 243 |
| 256 | 311 | 358 | 435 |
| 1,024 | 1,083 | 1,126 | 1,203 |

With room for the same number of entries, the hit rate on eight replays of the
OLTP, P3, DS1, and S3 traces is at most 1.4 points below `ShardedCache`'s, and
between 0.6 points below and 4.6 above `quick_cache`'s. In the same memory,
more entries fit.

To repeat it:

```text
cargo run --release -p packedgen-research --example byte_cache_compare -- 8 64 1000000
cargo run --release -p packedgen-research --example byte_cache_memory
cargo run --release -p packedgen-research --example hit_ratio_sim -- arc:OLTP.lis 2000 0 7 bytes sharded quick
```

## Limits

- Keys up to 65,535 bytes, values up to 16,777,215 bytes, and no entry larger
  than `largest_entry()`.
- A write holds its shard's lock while it copies the value and makes room for
  it. It moves at most 256 KiB of other entries, or eight times its own size,
  and evicts as many as it needs room for: tens of thousands if a megabyte
  replaces tiny ones, which takes about a millisecond.
- A few keys are evicted before the cache is full: about one in a million
  because both of its buckets in the hash table are full, and more where a
  shard holds only hundreds of entries, as some shards then fill up first. With
  1 KB values and the cache nine tenths full, that is one key in 10,000.
- 64-bit targets only.
- A read copies its value. `ValueBuffer` lets it copy straight into memory of
  yours, such as a runtime's binary.

## Tests

- `tests/model.rs` checks random operations against a plain map.
- `tests/store.rs` checks what a store relies on, one promise at a time.
- `tests/threads.rs` looks for torn, foreign, and outdated values under load.
- `tests/loom.rs` runs the shard's own source files through every interleaving
  of small cases, up to three preemptions.
