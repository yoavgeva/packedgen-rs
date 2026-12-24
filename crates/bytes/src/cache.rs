//! The cache.

use std::fmt;
use std::hash::BuildHasher;

use crate::entry::{Entry, FIXED_WORDS};
use crate::queues::{Space, hash_of};
use crate::shard::Shard;
use crate::table::Search;
use crate::writer::Write;
use crate::{
    ByteCacheBuilder, DefaultHashBuilder, Info, Lookup, Memory, Options, OutOfMemory, Outcome,
    Stats, Vacancy, ValueBuffer, Version,
};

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

fn info(entry: Entry<'_>) -> Info {
    Info {
        version: Version(entry.version()),
        expires_at: entry.expires_at(),
        length: entry.value_length(),
    }
}

impl<S> ByteCache<S> {
    /// `shards` holds a power of two of them.
    pub(crate) fn from_shards(shards: Box<[Shard]>, hasher: S) -> Self {
        let shift = u64::BITS.wrapping_sub(shards.len().trailing_zeros());
        Self {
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
    pub fn memory(&self) -> Memory {
        self.shards.iter().fold(Memory::default(), |sum, shard| {
            let (table, entries) = shard.bytes();
            let history = shard.write(|writer, _| writer.queues.ghost_bytes());
            Memory {
                entries: sum.entries.saturating_add(entries),
                table: sum.table.saturating_add(table),
                history: sum.history.saturating_add(history),
                fixed: sum.fixed.saturating_add(size_of::<Shard>()),
            }
        })
    }

    /// The most bytes a key and its value may have together. A larger entry
    /// is [`Outcome::TooLarge`].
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
    pub fn largest_entry(&self) -> usize {
        let words = self
            .shards
            .first()
            .map_or(0, |shard| shard.write(|w, _| w.queues.max_words()));
        // A header, a deadline, and a word lost to rounding.
        let words = words.saturating_sub(FIXED_WORDS + 2);
        words
            .saturating_mul(size_of::<u64>())
            .min(crate::entry::MAX_VALUE)
    }

    /// Removes every entry, one shard at a time.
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
    fn shard(&self, hash: u64) -> Option<&Shard> {
        // Another multiply than the table's, so a shard's keys still spread
        // over its buckets. A lone shard's shift of 64 gives zero.
        let index = hash
            .wrapping_mul(0xd6e8_feb8_6659_fd93)
            .checked_shr(self.shift)
            .unwrap_or(0);
        self.shards.get(usize::try_from(index).ok()?)
    }

    /// Copies the value of `key` into `value`, if it is here and has not
    /// expired at `now`, and counts the entry as read.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::{ByteCache, Options};
    ///
    /// let cache = ByteCache::new(1 << 20)?;
    /// cache.insert(b"k", b"value", Options::default());
    /// let mut value = Vec::new();
    /// if cache.get(b"k", 0, &mut value).is_hit() {
    ///     assert_eq!(value, b"value");
    /// }
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    #[inline]
    pub fn get(&self, key: &[u8], now: u64, value: &mut impl ValueBuffer) -> Lookup {
        self.look_up(key, now, true, value)
    }

    /// Finds `key` without copying its value or counting it as read.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::{ByteCache, Options};
    ///
    /// let cache = ByteCache::new(1 << 20)?;
    /// cache.insert(b"k", b"value", Options::default());
    /// assert!(cache.info(b"k", 0).is_hit());
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    #[inline]
    pub fn info(&self, key: &[u8], now: u64) -> Lookup {
        self.look_up(key, now, false, &mut ())
    }

    #[inline]
    fn look_up(&self, key: &[u8], now: u64, mark: bool, value: &mut impl ValueBuffer) -> Lookup {
        let hash = hash_of(&self.hasher, key);
        let Some(shard) = self.shard(hash) else {
            return Lookup::Miss(Vacancy(u64::MAX));
        };
        let found = shard.search(hash, key, mark, |entry| {
            if entry.is_expired(now) {
                return Lookup::Expired(info(entry));
            }
            entry.copy_value(value);
            Lookup::Hit(info(entry))
        });
        match found {
            Search::Found(lookup) => lookup,
            Search::Absent(version) => Lookup::Miss(Vacancy(version)),
        }
    }

    /// Writes `key` and `value`. When this returns, every thread sees the new
    /// value or, if it was too large, none; never the one before.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::{ByteCache, Condition, Lookup, Options, Outcome};
    ///
    /// let cache = ByteCache::new(1 << 20)?;
    /// cache.insert(b"k", b"1", Options::default());
    /// let Lookup::Hit(seen) = cache.info(b"k", 0) else { return Ok(()) };
    ///
    /// // Only if nobody wrote it since:
    /// let update = Options { condition: Condition::Unchanged(seen.version), ..Options::default() };
    /// assert!(matches!(cache.insert(b"k", b"2", update), Outcome::Stored(_)));
    /// assert_eq!(cache.insert(b"k", b"3", update), Outcome::Changed);
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    pub fn insert(&self, key: &[u8], value: &[u8], options: Options) -> Outcome {
        let hash = hash_of(&self.hasher, key);
        let Some(shard) = self.shard(hash) else {
            return Outcome::TooLarge;
        };
        let write = Write {
            hash,
            key,
            value,
            options,
        };
        shard.write(|writer, table| {
            let space = Space {
                table: *table,
                hasher: &self.hasher,
                now: options.now,
            };
            writer.insert(&space, &write)
        })
    }

    /// Removes `key`, and makes every [`Vacancy`] seen for it fail. Returns
    /// whether it had an entry.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::{ByteCache, Options};
    ///
    /// let cache = ByteCache::new(1 << 20)?;
    /// cache.insert(b"k", b"v", Options::default());
    /// assert!(cache.remove(b"k"));
    /// assert!(!cache.remove(b"k"));
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    pub fn remove(&self, key: &[u8]) -> bool {
        self.remove_at(key, None)
    }

    /// Removes `key` if its entry is still the one that `version` names.
    /// Returns whether it was.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::{ByteCache, Lookup, Options};
    ///
    /// let cache = ByteCache::new(1 << 20)?;
    /// cache.insert(b"k", b"v", Options { expires_at: 5, ..Options::default() });
    /// if let Lookup::Expired(old) = cache.info(b"k", 6) {
    ///     assert!(cache.remove_if(b"k", old.version));
    /// }
    /// assert!(cache.is_empty());
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    pub fn remove_if(&self, key: &[u8], version: Version) -> bool {
        self.remove_at(key, Some(version))
    }

    fn remove_at(&self, key: &[u8], version: Option<Version>) -> bool {
        let hash = hash_of(&self.hasher, key);
        self.shard(hash).is_some_and(|shard| {
            shard.write(|writer, table| writer.remove(table, hash, key, version))
        })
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
