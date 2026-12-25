//! How a cache's memory is divided.

use std::error::Error;
use std::fmt;

use crate::bucket::{Bucket, SLOTS};
use crate::entry::{FIXED_WORDS, MAX_KEY, MAX_VALUE};
use crate::ghost::Ghost;
use crate::history::History;
use crate::queue::Queue;
use crate::queues::Queues;
use crate::shard::Shard;
use crate::sketch::Sketch;
use crate::sync::zeroed;
use crate::writer::Writer;
use crate::{ByteCache, DefaultHashBuilder};

const DEFAULT_AVERAGE: usize = 128;
const DEFAULT_LARGEST: usize = 16 << 10;
const MIN_MEMORY: usize = 64 << 10;
const MAX_SHARDS: usize = 512;
/// How many of the largest entries a shard has room for by default, so that
/// one fits into its probation ring...
const LARGEST_PER_SHARD: usize = 14;
/// ...and at least: a shard takes entries up to a quarter of its main ring, and
/// its table takes up to a third of its memory if entries are tiny.
const LEAST_PER_SHARD: usize = 9;
/// The least memory of a shard. Its fixed parts take about 1.5 KiB.
const MIN_SHARD: usize = 8 << 10;
/// The bytes of an entry besides its key and value: its header, half a word
/// lost to rounding each of them, its share of the table, one byte of
/// fingerprints, and four of counters.
const OVERHEAD: usize = FIXED_WORDS * 8 + 7 + TABLE_BYTES + 1 + 4;
/// A 64-byte bucket for ten slots, four fifths of them used.
const TABLE_BYTES: usize = 8;
/// The most words that a slot's place can reach.
const MAX_WORDS: usize = (u32::MAX - 1) as usize;
/// The share of the entries' room that new entries wait in: one in this many,
/// or more where the largest entry needs it...
const PROBATION: usize = 20;
/// ...but at most one in this many.
const MOST_PROBATION: usize = 8;
/// The table remembers the fingerprint of one evicted key for this many
/// entries.
const GHOST: usize = 2;

/// The memory for a cache could not be allocated.
///
/// # Examples
///
/// ```
/// use packedgen_bytes::ByteCache;
///
/// assert!(ByteCache::new(usize::MAX >> 1).is_err());
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OutOfMemory;

impl fmt::Display for OutOfMemory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("not enough memory for the cache")
    }
}

impl Error for OutOfMemory {}

/// Configures a [`ByteCache`].
///
/// # Examples
///
/// ```
/// use packedgen_bytes::ByteCacheBuilder;
///
/// let cache = ByteCacheBuilder::new(64 << 20)
///     .average_entry(1_024)
///     .largest_entry(64 << 10)
///     .build()?;
/// assert!(cache.largest_entry() >= 64 << 10);
/// # Ok::<(), packedgen_bytes::OutOfMemory>(())
/// ```
#[derive(Clone, Debug)]
#[must_use = "a builder does nothing until it is built"]
pub struct ByteCacheBuilder<S = DefaultHashBuilder> {
    memory: usize,
    average: usize,
    largest: usize,
    shards: Option<usize>,
    hasher: S,
}

impl ByteCacheBuilder {
    /// Starts a cache of at most `memory` bytes, everything included. Less
    /// than 64 KiB counts as 64 KiB.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::ByteCacheBuilder;
    ///
    /// let cache = ByteCacheBuilder::new(1 << 20).build()?;
    /// assert!(cache.memory().total() <= 1 << 20);
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    pub fn new(memory: usize) -> Self {
        Self {
            memory: memory.max(MIN_MEMORY),
            average: DEFAULT_AVERAGE,
            largest: DEFAULT_LARGEST,
            shards: None,
            hasher: DefaultHashBuilder::default(),
        }
    }
}

impl<S> ByteCacheBuilder<S> {
    /// The bytes of a typical key and value together; 128 by default. This
    /// sizes the table. If entries turn out smaller, the table fills before
    /// the memory does; if larger, up to 13 bytes for each expected entry
    /// stay unused. When unsure, guess low.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::ByteCacheBuilder;
    ///
    /// let small = ByteCacheBuilder::new(1 << 20).average_entry(32).build()?;
    /// let large = ByteCacheBuilder::new(1 << 20).average_entry(1_024).build()?;
    /// assert!(small.memory().table > large.memory().table);
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    pub fn average_entry(mut self, bytes: usize) -> Self {
        self.average = bytes.max(1);
        self
    }

    /// The bytes of the largest key and value together that the cache must
    /// take; 16 KiB by default. It limits the number of shards, since each
    /// must have room for several of these. A cache with less memory than eight
    /// of them takes less, as does every cache for values of 16 MiB or more:
    /// [`ByteCache::largest_entry`] says how much.
    ///
    /// Storing an entry evicts as many small ones as its room takes, up to
    /// about a millisecond's work for each megabyte. Other writers of its
    /// shard wait meanwhile.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::{ByteCacheBuilder, Options, Outcome};
    ///
    /// let cache = ByteCacheBuilder::new(32 << 20).largest_entry(1 << 20).build()?;
    /// let outcome = cache.insert(b"big", &vec![1; 1_000_000], Options::default());
    /// assert!(matches!(outcome, Outcome::Stored(_)));
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    pub fn largest_entry(mut self, bytes: usize) -> Self {
        self.largest = bytes.max(1);
        self
    }

    /// The most shards, rounded up to a power of two. Each takes one writer at
    /// a time. The cache has fewer if they would be too small for the largest
    /// entry, or smaller than 8 KiB, and never more than 512. The default
    /// follows from the memory and the largest entry.
    ///
    /// An entry larger than [`largest_entry`](Self::largest_entry), or than
    /// about a twelfth of its shard, has no room to wait until it is read, so a
    /// scan of such entries pushes others out. The default leaves enough room
    /// if the memory is at least 14 times the largest entry.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::ByteCacheBuilder;
    ///
    /// let small_entries = ByteCacheBuilder::new(1 << 20).largest_entry(1_000);
    /// let one = small_entries.clone().shards(1).build()?;
    /// let eight = small_entries.shards(8).build()?;
    /// assert!(one.largest_entry() > eight.largest_entry());
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    pub fn shards(mut self, shards: usize) -> Self {
        self.shards = Some(shards);
        self
    }

    /// Hashes keys with `hasher` instead of a seeded foldhash.
    ///
    /// All 64 bits of its hashes must be well mixed. With a 32-bit hash such as
    /// CRC32, or integer keys used as their own hash, the cache still works, but
    /// keeps the wrong entries.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::hash::RandomState;
    /// use packedgen_bytes::ByteCacheBuilder;
    ///
    /// let cache = ByteCacheBuilder::new(1 << 20).hasher(RandomState::new()).build()?;
    /// assert!(cache.is_empty());
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    pub fn hasher<S2>(self, hasher: S2) -> ByteCacheBuilder<S2> {
        let Self {
            memory,
            average,
            largest,
            shards,
            ..
        } = self;
        ByteCacheBuilder {
            memory,
            average,
            largest,
            shards,
            hasher,
        }
    }

    /// Builds the cache.
    ///
    /// # Errors
    ///
    /// Returns [`OutOfMemory`] if the system refuses the memory.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::ByteCacheBuilder;
    ///
    /// let cache = ByteCacheBuilder::new(1 << 20).build()?;
    /// assert_eq!(cache.len(), 0);
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    pub fn build(self) -> Result<ByteCache<S>, OutOfMemory> {
        let plan = self.plan();
        let mut shards = Vec::new();
        shards
            .try_reserve_exact(plan.shards)
            .map_err(|_| OutOfMemory)?;
        for _ in 0..plan.shards {
            shards.push(plan.shard()?);
        }
        Ok(ByteCache::from_shards(
            shards.into_boxed_slice(),
            self.hasher,
        ))
    }

    fn plan(&self) -> Plan {
        let largest = self.largest.min(MAX_KEY + MAX_VALUE);
        let of = |shard: usize| power_of_two(parts(self.memory, shard));
        let default = of(largest.saturating_mul(LARGEST_PER_SHARD).max(MIN_MEMORY));
        let most = of(largest.saturating_mul(LEAST_PER_SHARD).max(MIN_SHARD));
        let shards = self
            .shards
            .map_or(default, |asked| asked.min(MAX_SHARDS).next_power_of_two())
            .min(most);
        let memory = parts(self.memory, shards).saturating_sub(size_of::<Shard>());
        let entries = parts(memory, self.average.saturating_add(OVERHEAD)).max(SLOTS);
        // Five slots for every four entries, in at least two buckets.
        let buckets = entries.saturating_mul(5).div_ceil(4 * SLOTS).max(2);
        let table = buckets.saturating_mul(size_of::<Bucket>());
        // As if the whole shard were words.
        let words = parts(memory, size_of::<u64>());
        let gaps = [words, words / MOST_PROBATION].map(Queue::bytes_for);
        let fixed = gaps
            .into_iter()
            .fold(table, usize::saturating_add)
            .saturating_add(Ghost::bytes_for(entries / GHOST))
            .saturating_add(Sketch::bytes_for(entries));
        let words = parts(memory.saturating_sub(fixed), size_of::<u64>()).min(MAX_WORDS);
        // Rounding the key and the value up, and the deadline, take one each.
        let largest = largest.div_ceil(8).saturating_add(FIXED_WORDS + 2);
        Plan {
            shards,
            buckets,
            words,
            probation: largest.clamp(words / PROBATION, words / MOST_PROBATION),
            entries,
        }
    }
}

/// How many parts of `part` bytes, at least one, `bytes` hold.
fn parts(bytes: usize, part: usize) -> usize {
    bytes.checked_div(part).unwrap_or(0)
}

/// The largest power of two up to `count`, between 1 and [`MAX_SHARDS`].
fn power_of_two(count: usize) -> usize {
    1 << count.clamp(1, MAX_SHARDS).ilog2()
}

/// The sizes of every shard.
struct Plan {
    shards: usize,
    buckets: usize,
    words: usize,
    /// The words that new entries wait in.
    probation: usize,
    /// The entries that the shard is meant to hold.
    entries: usize,
}

impl Plan {
    fn shard(&self) -> Result<Shard, OutOfMemory> {
        let mut buckets = Vec::new();
        buckets
            .try_reserve_exact(self.buckets)
            .map_err(|_| OutOfMemory)?;
        buckets.extend((0..self.buckets).map(|_| Bucket::new()));
        // Past nine tenths, more and more keys find both of their buckets full.
        let most = self.buckets.saturating_mul(SLOTS * 9) / 10;
        let ghost = Ghost::new(self.entries / GHOST).ok_or(OutOfMemory)?;
        let sketch = Sketch::new(self.entries).ok_or(OutOfMemory)?;
        let probation = Queue::new(0, self.probation).ok_or(OutOfMemory)?;
        let main = Queue::new(self.probation, self.words).ok_or(OutOfMemory)?;
        let writer = Writer::new(Queues::new(
            probation,
            main,
            most,
            History::new(ghost, sketch),
        ));
        Ok(Shard::new(
            buckets.into_boxed_slice(),
            zeroed(self.words).ok_or(OutOfMemory)?,
            writer,
        ))
    }
}
