//! How a cache's memory is divided.

use std::error::Error;
use std::fmt;

use crate::bucket::{Bucket, SLOTS};
use crate::entry::FIXED_WORDS;
use crate::queues::Queues;
use crate::shard::Shard;
use crate::sync::zeroed;
use crate::writer::Writer;
use crate::{ByteCache, DefaultHashBuilder};

const DEFAULT_AVERAGE: usize = 128;
const DEFAULT_LARGEST: usize = 16 << 10;
const MIN_MEMORY: usize = 64 << 10;
const MAX_SHARDS: usize = 512;
/// How many of the largest entries a shard has room for.
const LARGEST_PER_SHARD: usize = 8;
/// The bytes of an entry besides its key and value: its header, half a word
/// lost to rounding each of them, its share of the table, and its fingerprint.
const OVERHEAD: usize = FIXED_WORDS * 8 + 7 + TABLE_BYTES + 2;
/// A 64-byte bucket for ten slots, four fifths of them used.
const TABLE_BYTES: usize = 8;
/// The most words that a slot's place can reach.
const MAX_WORDS: usize = (u32::MAX - 1) as usize;
/// The share of the entries' room that new entries wait in: one in this many.
const PROBATION: usize = 10;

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
    /// the memory does; if larger, about ten bytes for each expected entry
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
    /// must have room for several of these. A cache too small for it takes
    /// what [`ByteCache::largest_entry`] says.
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

    /// The number of shards, rounded up to a power of two, at most 512. Each
    /// takes one writer at a time. The default follows from the memory and
    /// the largest entry.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::ByteCacheBuilder;
    ///
    /// let one = ByteCacheBuilder::new(1 << 20).shards(1).build()?;
    /// let eight = ByteCacheBuilder::new(1 << 20).shards(8).build()?;
    /// assert!(one.largest_entry() > eight.largest_entry());
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    pub fn shards(mut self, shards: usize) -> Self {
        self.shards = Some(shards);
        self
    }

    /// Hashes keys with `hasher` instead of a seeded foldhash.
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
        let by_size = self.memory
            / self
                .largest
                .saturating_mul(LARGEST_PER_SHARD)
                .max(MIN_MEMORY);
        // The largest power of two that leaves each shard that much room.
        let default = 1 << by_size.max(1).ilog2();
        let shards = self
            .shards
            .unwrap_or(default)
            .clamp(1, MAX_SHARDS)
            .next_power_of_two();
        let memory = (self.memory / shards).saturating_sub(size_of::<Shard>());
        let entries = (memory / self.average.saturating_add(OVERHEAD)).max(SLOTS);
        // Five slots for every four entries, in at least two buckets.
        let buckets = entries.saturating_mul(5).div_ceil(4 * SLOTS).max(2);
        let table = buckets.saturating_mul(size_of::<Bucket>());
        let fixed = table.saturating_add(entries.saturating_mul(2));
        let words = memory.saturating_sub(fixed) / size_of::<u64>();
        Plan {
            shards,
            buckets,
            words: words.min(MAX_WORDS),
            remembered: entries,
        }
    }
}

/// The sizes of every shard.
struct Plan {
    shards: usize,
    buckets: usize,
    words: usize,
    /// The fingerprints of evicted keys to keep.
    remembered: usize,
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
        let probation = self.words / PROBATION;
        let writer = Writer::new(Queues::new(self.words, probation, most, self.remembered));
        Ok(Shard::new(
            buckets.into_boxed_slice(),
            zeroed(self.words).ok_or(OutOfMemory)?,
            writer,
        ))
    }
}
