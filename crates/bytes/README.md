# packedgen-bytes

A concurrent cache for byte keys and values, in a fixed amount of memory. It
is made for a store that keeps the truth elsewhere, on disk for example, and
wants its hot values in memory.

- Reads take no lock, unless a writer keeps changing the same few entries, or
  takes longer than about a microsecond to write one of 16 KB or more. Then a
  read waits for the shard's writer after 64 attempts, or fewer if the value is
  large.
- Entries lie side by side in one block of memory, with no allocation for
  each. An overwrite of about the same size reuses the entry's place.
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

- **Change the disk first, then the cache, for each write.** The disk includes
  any index that a read goes through: it must show the write before the cache
  is told. `insert`, `remove`, `expire`, and their conditional forms outdate
  every vacancy that a reader saw for the key before, even when they find no
  entry; only a fill that fails doesn't.
- **Ask the index after the miss, not before.** A reader that misses then finds
  the new value on disk. An offset from before the miss can bring an old value
  back.
- **Order the writers of one key.** If two threads write the same key, the
  cache keeps the value that reached it last, which may not be the one that
  reached the disk last. Hold one lock over both steps, or let writers only
  `remove` the key and leave the insert to the next reader's fill.
- **Lock the fill too, if reads must never go back.** No read returns a value
  older than a write that finished before the read began. But while a write is
  between the disk and the cache, one read can return the new value and a later
  one the old. To rule that out, hold the key's lock over both steps of a write,
  and over a fill's read from disk and its insert.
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
  Versions, vacancies, and cursors mean nothing to the new cache. If the store
  swaps caches while in use, a writer must look up the current cache after it
  changed the disk, not before, or the new cache can keep an old value.

## Speed and memory

Million operations per second of eight threads on an Apple M4 Max, with a
million entries of 24-byte keys and 64-byte values, in Rust's default release
settings. The other two caches keep each key and value in its own allocation.
Every read copies its value out, and each cache is used through its fastest
calls: guards in `ShardedCache`, and overwrites in place through `entry` in
`quick_cache`.

| | packedgen-bytes | `ShardedCache` | `quick_cache` 0.7 |
|---|---:|---:|---:|
| Reads that hit | 118 | 86 | 64 |
| Reads that miss | 515 | 544 | 123 |
| Overwrites of the same size | 53 | 25 | 39 |
| Nine hits per overwrite | 96 | 66 | 57 |
| New keys into a full cache | 25 | 18 | 22 |
| Zipf reads, an insert per miss | 71 | 57 | 40 |

- With `lto = "fat"` and one codegen unit, hits lead `ShardedCache` by 30%
  instead of 37%, misses are 9% slower than there, and `quick_cache` overwrites
  nearly as fast.
- With 1 KB values, hits are about 25% slower than in `ShardedCache`: a read
  copies word by word, which safe Rust requires here. Nine hits per overwrite
  are 17 to 20% slower, overwrites 40 to 46% faster, and inserts of new keys
  about 35% faster.
- With one thread, inserts of new keys are as fast as in the other two.
- Overwrites that change the size are about half as fast as those of the same
  size, and cost a nearly full cache a few of its keys; see [Limits](#limits).

Bytes per entry of a full cache of 200,000 entries, everything it requested
included. What the allocator adds to each allocation of the other two is left
out. The tables of `quick_cache` are reserved up front; without that they take
up to twice their size.

| Value | packedgen-bytes | `ShardedCache` | `quick_cache` 0.7 |
|---:|---:|---:|---:|
| 16 | 68 | 102 | 141 |
| 64 | 117 | 150 | 189 |
| 256 | 312 | 342 | 381 |
| 1,024 | 1,086 | 1,110 | 1,149 |

Hit rates, with room for the same number of entries, on the traces of the ARC
paper:

- OLTP (2,000 and 20,000 entries), P3 (50,000 and 400,000), DS1 (1,000,000), and
  S3 (100,000, 400,000, and 800,000) served to tune the policy. There it is up
  to 1.5 points below `ShardedCache`, and between 0.9 below and 4.8 above
  `quick_cache`.
- On nine replays of P1, P6, P8, P12, S1, and S2 it is between 2.1 points below
  and 1.4 above `ShardedCache`, and between 2.2 below and 8.6 above
  `quick_cache`.

In the same memory more entries fit: 28% more than in `ShardedCache` with
64-byte values.

To repeat it:

```text
cargo run --release -p packedgen-research --example byte_cache_compare -- 8 64 1000000
cargo run --release -p packedgen-research --example byte_cache_memory
cargo run --release -p packedgen-research --example hit_ratio_sim -- arc:OLTP.lis 2000 0 7 bytes sharded quick-sync
```

## Limits

- Keys up to 65,535 bytes, values up to 16,777,215 bytes, and no entry larger
  than `largest_entry()`.
- A write holds its shard's lock while it copies the value and makes room for
  it. It moves at most 256 KiB of other entries, or eight times its own size,
  and one or two of them may go over that by their own size. It evicts as many
  as it needs room for: tens of thousands if a megabyte replaces tiny ones,
  which takes about a millisecond.
- A few keys are evicted before the cache is full. At nine tenths full it is
  about one in a million with small values. With 1 KB values it is one in 600 up
  to 128 MiB, where a shard holds only hundreds of entries and some fill up
  first. Closer to full it is more; at eight tenths there are none.
- An overwrite that doesn't fit the entry's place, or a removal, leaves a gap.
  A later entry can take it if it fills at least three quarters of it, and all
  but 2 KB of a large one. Once a sixteenth of the room is gaps, writes move
  other entries together to close them. Overwrites with lengths between half and
  one and a half times the average of 64 bytes evicted about 1% of the keys of a
  cache that was nine tenths full, and hardly any with 10% more memory. Larger
  values leave a shard with fewer entries, and gaps that fit less often: at nine
  tenths full, it was about 4% with an average of 1 KB, and 9% with 12 KB.
- An entry has no field for a version of your own. Append it to the value.
- 64-bit targets only.
- A read copies its value. `ValueBuffer` lets it copy straight into memory of
  yours, such as a runtime's binary.

## Tests

- `tests/model.rs` checks random operations against a plain map.
- `tests/store.rs` checks what a store relies on, one promise at a time.
- `tests/threads.rs` looks for torn, foreign, and outdated values under load.
- `tests/loom.rs` runs the shard's own source files through every interleaving
  of small cases, up to three preemptions.
