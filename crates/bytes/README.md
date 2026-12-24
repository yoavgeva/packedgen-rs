# packedgen-bytes

A concurrent cache for byte keys and values, in a fixed amount of memory. It
is made for a store that keeps the truth elsewhere, on disk for example, and
wants its hot values in memory.

- Reads take no lock and never wait for another read.
- Entries lie side by side in one block of memory, with no allocation for
  each. An overwrite that fits reuses the entry's place.
- Eviction is S3-FIFO, so a scan of cold keys doesn't push out the hot ones.
- All of it is safe Rust. There is no background thread and no state outside
  the cache, so one process can own many of them.

## Use

```rust
use packedgen_bytes::{ByteCacheBuilder, Condition, Lookup, Options, Outcome};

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
    // Read it from disk, then fill. The fill fails if the key was written or
    // removed meanwhile, so it can't bring an old value back.
    Lookup::Miss(vacancy) => {
        let from_disk = b"Ada";
        let fill = Options { now, condition: Condition::Vacant(vacancy), ..Options::default() };
        if cache.insert(b"user:1", from_disk, fill) == Outcome::Changed {
            // Someone else was faster. The value read from disk is still good
            // for this request.
        }
    }
}
# Ok::<(), packedgen_bytes::OutOfMemory>(())
```

## What the store must do itself

- **Change the disk first, then the cache.** `remove` and `insert` outdate
  every vacancy seen before them. A reader that misses after the cache changed
  must find the new value on disk.
- **Keep what must not be lost.** Any entry can be evicted at any time. An
  index whose misses mean "no such key", or a value that isn't on disk yet,
  belongs in the store's own structures.
- **Handle `Outcome::TooLarge`.** The value was not kept, and the old one is
  gone, so the next read goes to disk.
- **Pass the time.** The cache never reads a clock. Expired entries are
  reported, not removed; `scan` removes them in steps of bounded work.
- **Rebuild to resize.** The memory is fixed when the cache is built.

## Limits

- Keys up to 65,535 bytes, values up to 16 MiB, and no entry larger than
  `largest_entry()`.
- 64-bit targets only.
- A read copies its value. `ValueBuffer` lets it copy straight into memory of
  yours, such as a runtime's binary.

## Tests

`tests/model.rs` checks random operations against a plain map,
`tests/threads.rs` looks for torn, foreign, and outdated values under load, and
`tests/loom.rs` runs the shard's own source files through every interleaving of
small cases, up to three preemptions.
