//! What a cache tells about itself.

/// What a cache holds and has evicted.
///
/// # Examples
///
/// ```
/// use packedgen_bytes::{ByteCache, Options};
///
/// let cache = ByteCache::new(1 << 20)?;
/// cache.insert(b"k", b"v", Options::default());
/// let stats = cache.stats();
/// assert_eq!((stats.entries, stats.evictions), (1, 0));
/// assert!(stats.live_bytes > 0);
/// # Ok::<(), packedgen_bytes::OutOfMemory>(())
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// The entries, expired ones included.
    pub entries: usize,
    /// The bytes those entries take, their headers and rounding included.
    pub live_bytes: usize,
    /// Entries evicted for room, since the cache was built.
    pub evictions: u64,
    /// Expired entries evicted, since the cache was built. `evictions` doesn't
    /// count them.
    pub expirations: u64,
}

/// The memory a cache was built with, in bytes. It doesn't grow.
///
/// # Examples
///
/// ```
/// use packedgen_bytes::ByteCache;
///
/// let cache = ByteCache::new(16 << 20)?;
/// assert!(cache.memory().total() <= 16 << 20);
/// # Ok::<(), packedgen_bytes::OutOfMemory>(())
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Memory {
    /// The room for entries. The system commits it as entries first reach it.
    pub entries: usize,
    /// The table that finds them.
    pub table: usize,
    /// What the eviction policy remembers of keys: how often each came, and
    /// which it evicted lately.
    pub history: usize,
    /// The shards' fixed state.
    pub fixed: usize,
}

impl Memory {
    /// All of it.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::Memory;
    ///
    /// let memory = Memory { entries: 80, table: 10, history: 5, fixed: 5 };
    /// assert_eq!(memory.total(), 100);
    /// ```
    #[must_use]
    pub const fn total(&self) -> usize {
        self.entries
            .saturating_add(self.table)
            .saturating_add(self.history)
            .saturating_add(self.fixed)
    }
}
