//! The cache.

use std::fmt;
use std::hash::BuildHasher;

use crate::entry::FIXED_WORDS;
use crate::shard::Shard;
use crate::{ByteCacheBuilder, DefaultHashBuilder, Memory, OutOfMemory, Stats};

/// A concurrent cache for byte keys and values, of a fixed size.
///
/// Every method takes `&self`; share the cache between threads with an `Arc`
/// or a reference. The [crate documentation](crate) says what it is for.
///
/// Times are the caller's: any `u64` that grows, milliseconds since the epoch
/// for example. A cache without deadlines passes zero.
///
/// # Examples
///
/// ```
/// use packedgen_bytes::{ByteCache, Options};
///
/// let cache = ByteCache::new(8 << 20)?;
/// std::thread::scope(|scope| {
///     for thread in 0..4_u8 {
///         let cache = &cache;
///         scope.spawn(move || cache.insert(&[thread], b"value", Options::default()));
///     }
/// });
/// assert_eq!(cache.len(), 4);
/// # Ok::<(), packedgen_bytes::OutOfMemory>(())
/// ```
pub struct ByteCache<S = DefaultHashBuilder> {
    pub(crate) shards: Box<[Shard]>,
    /// Shifts a hash down to a shard's index.
    shift: u32,
    memory: Memory,
    largest: usize,
    pub(crate) hasher: S,
}

impl ByteCache {
    /// Builds a cache of at most `memory` bytes, everything included, with
    /// the defaults of [`ByteCacheBuilder`].
    ///
    /// # Errors
    ///
    /// Returns [`OutOfMemory`] if the system refuses the memory.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::ByteCache;
    ///
    /// let cache = ByteCache::new(1 << 20)?;
    /// assert!(cache.is_empty());
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    pub fn new(memory: usize) -> Result<Self, OutOfMemory> {
        ByteCacheBuilder::new(memory).build()
    }
}

fn memory(shards: &[Shard]) -> Memory {
    shards.iter().fold(Memory::default(), |sum, shard| {
        let (table, entries) = shard.bytes();
        let (history, gaps) = shard.write(|writer, _| {
            let queues = &writer.queues;
            (queues.history_bytes(), queues.gap_bytes())
        });
        let fixed = size_of::<Shard>().saturating_add(gaps);
        Memory {
            entries: sum.entries.saturating_add(entries),
            table: sum.table.saturating_add(table),
            history: sum.history.saturating_add(history),
            fixed: sum.fixed.saturating_add(fixed),
        }
    })
}

/// The bytes of key and value that every entry the shard takes may have.
fn largest_entry(shard: &Shard) -> usize {
    let words = shard.write(|writer, _| writer.queues.max_words());
    // A header, a deadline, and a word lost to rounding.
    let words = words.saturating_sub(FIXED_WORDS + 2);
    words
        .saturating_mul(size_of::<u64>())
        .min(crate::entry::MAX_VALUE)
}

impl<S> ByteCache<S> {
    /// `shards` holds a power of two of them.
    pub(crate) fn from_shards(shards: Box<[Shard]>, hasher: S) -> Self {
        let shift = u64::BITS.wrapping_sub(shards.len().trailing_zeros());
        Self {
            memory: memory(&shards),
            largest: shards.first().map_or(0, largest_entry),
            shards,
            shift,
            hasher,
        }
    }

    /// The number of entries, expired ones included. Locks each shard in turn.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::{ByteCache, Options};
    ///
    /// let cache = ByteCache::new(1 << 20)?;
    /// cache.insert(b"k", b"v", Options::default());
    /// assert_eq!(cache.len(), 1);
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    #[must_use]
    pub fn len(&self) -> usize {
        self.stats().entries
    }

    /// Whether the cache holds no entry.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::ByteCache;
    ///
    /// assert!(ByteCache::new(1 << 20)?.is_empty());
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// What the cache holds and has evicted. Locks each shard in turn.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::{ByteCache, Options};
    ///
    /// let cache = ByteCache::new(1 << 20)?;
    /// for key in 0..100_000_u32 {
    ///     cache.insert(&key.to_le_bytes(), b"value", Options::default());
    /// }
    /// let stats = cache.stats();
    /// assert_eq!(stats.evictions + stats.entries as u64, 100_000);
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    #[must_use]
    pub fn stats(&self) -> Stats {
        self.shards.iter().fold(Stats::default(), |sum, shard| {
            shard.write(|writer, _| {
                let counts = writer.queues.counts();
                let live = writer.queues.live_words().saturating_mul(size_of::<u64>());
                Stats {
                    entries: sum.entries.saturating_add(writer.queues.entries()),
                    live_bytes: sum.live_bytes.saturating_add(live),
                    evictions: sum.evictions.wrapping_add(counts.evictions),
                    expirations: sum.expirations.wrapping_add(counts.expirations),
                }
            })
        })
    }

    /// The memory the cache was built with.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::ByteCache;
    ///
    /// let memory = ByteCache::new(4 << 20)?.memory();
    /// assert!(memory.entries > memory.table);
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    #[must_use]
    pub const fn memory(&self) -> Memory {
        self.memory
    }

    /// The bytes that a key and its value may have together for certain. An
    /// entry a few bytes larger may fit too; any other is
    /// [`Outcome::TooLarge`](crate::Outcome::TooLarge), as is a key of more than 65,535 bytes.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::{ByteCache, Options, Outcome};
    ///
    /// let cache = ByteCache::new(1 << 20)?;
    /// let value = vec![0; cache.largest_entry() - 1];
    /// assert!(matches!(cache.insert(b"k", &value, Options::default()), Outcome::Stored(_)));
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    #[must_use]
    pub const fn largest_entry(&self) -> usize {
        self.largest
    }

    /// Removes every entry, one shard at a time, and makes every
    /// [`Vacancy`](crate::Vacancy) seen before fail.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::{ByteCache, Options};
    ///
    /// let cache = ByteCache::new(1 << 20)?;
    /// cache.insert(b"k", b"v", Options::default());
    /// cache.clear();
    /// assert!(cache.is_empty());
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    pub fn clear(&self) {
        for shard in &self.shards {
            shard.write(crate::writer::Writer::clear);
        }
    }
}

impl<S: BuildHasher> ByteCache<S> {
    #[inline]
    pub(crate) fn shard(&self, hash: u64) -> Option<&Shard> {
        // Another multiply than the table's, so a shard's keys still spread
        // over its buckets. A lone shard's shift of 64 gives zero.
        let index = hash
            .wrapping_mul(0xd6e8_feb8_6659_fd93)
            .checked_shr(self.shift)
            .unwrap_or(0);
        self.shards.get(usize::try_from(index).ok()?)
    }
}

impl<S> fmt::Debug for ByteCache<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ByteCache")
            .field("stats", &self.stats())
            .field("memory", &self.memory())
            .finish_non_exhaustive()
    }
}
