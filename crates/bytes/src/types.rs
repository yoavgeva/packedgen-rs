//! What callers pass to a cache and get back from it.

/// Where a lookup copies a value.
///
/// `Vec<u8>` implements it. A host with memory of its own, such as a native
/// extension that copies straight into a runtime's binary, can implement it
/// too.
///
/// # Examples
///
/// ```
/// use packedgen_bytes::{ByteCache, Options, ValueBuffer};
///
/// /// Takes the first four bytes of a value, whatever its length.
/// #[derive(Default)]
/// struct Start([u8; 4]);
///
/// impl ValueBuffer for Start {
///     fn room(&mut self, length: usize) -> &mut [u8] {
///         let length = length.min(self.0.len());
///         &mut self.0[..length]
///     }
/// }
///
/// let cache = ByteCache::new(1 << 20)?;
/// cache.insert(b"k", b"value", Options::default());
/// let mut start = Start::default();
/// assert!(cache.get(b"k", 0, &mut start).is_hit());
/// assert_eq!(&start.0, b"valu");
/// # Ok::<(), packedgen_bytes::OutOfMemory>(())
/// ```
pub trait ValueBuffer {
    /// The room for a value of `length` bytes. Less room gets only the start
    /// of the value; more is left as it is past the value's end.
    ///
    /// A lookup calls this again if a writer got in the way of its copy, with
    /// another length perhaps. The content counts only once the lookup
    /// returned [`Lookup::Hit`].
    fn room(&mut self, length: usize) -> &mut [u8];
}

impl ValueBuffer for Vec<u8> {
    #[inline]
    fn room(&mut self, length: usize) -> &mut [u8] {
        self.resize(length, 0);
        self
    }
}

/// Copies nothing: for lookups that only want an entry's [`Info`].
impl ValueBuffer for () {
    #[inline]
    fn room(&mut self, _length: usize) -> &mut [u8] {
        &mut []
    }
}

/// Names one write of a key. No later write of the same key has the same
/// version, not even after the key was removed.
///
/// # Examples
///
/// ```
/// use packedgen_bytes::{ByteCache, Options, Outcome};
///
/// let cache = ByteCache::new(1 << 20)?;
/// let Outcome::Stored(first) = cache.insert(b"k", b"1", Options::default()) else { return Ok(()) };
/// cache.insert(b"k", b"2", Options::default());
/// assert!(!cache.remove_if(b"k", first), "the key was written again");
/// # Ok::<(), packedgen_bytes::OutOfMemory>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Version(pub(crate) u64);

/// Names a moment at which a key was absent. See [`Condition::Vacant`].
///
/// # Examples
///
/// ```
/// use packedgen_bytes::{ByteCache, Condition, Lookup, Options, Outcome};
///
/// let cache = ByteCache::new(1 << 20)?;
/// let Lookup::Miss(vacancy) = cache.info(b"k", 0) else { return Ok(()) };
/// cache.remove(b"k");
/// let fill = Options { condition: Condition::Vacant(vacancy), ..Options::default() };
/// assert_eq!(cache.insert(b"k", b"old", fill), Outcome::Changed);
/// # Ok::<(), packedgen_bytes::OutOfMemory>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Vacancy(pub(crate) u64);

/// What a cache knows of an entry besides its value.
///
/// # Examples
///
/// ```
/// use packedgen_bytes::{ByteCache, Lookup, Options};
///
/// let cache = ByteCache::new(1 << 20)?;
/// cache.insert(b"k", b"value", Options { expires_at: 90, ..Options::default() });
/// let Lookup::Hit(info) = cache.info(b"k", 10) else { return Ok(()) };
/// assert_eq!((info.length, info.expires_at), (5, 90));
/// # Ok::<(), packedgen_bytes::OutOfMemory>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Info {
    /// The write that stored the entry.
    pub version: Version,
    /// When it expires, or zero if it never does.
    pub expires_at: u64,
    /// The value's length in bytes.
    pub length: usize,
}

/// What a lookup found.
///
/// # Examples
///
/// ```
/// use packedgen_bytes::{ByteCache, Lookup, Options};
///
/// let cache = ByteCache::new(1 << 20)?;
/// cache.insert(b"k", b"v", Options { expires_at: 90, ..Options::default() });
/// assert!(matches!(cache.info(b"k", 89), Lookup::Hit(_)));
/// assert!(matches!(cache.info(b"k", 90), Lookup::Expired(_)));
/// assert!(matches!(cache.info(b"other", 0), Lookup::Miss(_)));
/// # Ok::<(), packedgen_bytes::OutOfMemory>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use = "the buffer holds the value only after a hit"]
pub enum Lookup {
    /// The key's entry. The buffer holds its value.
    Hit(Info),
    /// The key's entry is past its deadline. It stays until it is removed,
    /// overwritten, or evicted; the caller decides.
    Expired(Info),
    /// The key is not in the cache.
    Miss(Vacancy),
}

impl Lookup {
    /// Whether the buffer now holds the key's value.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::ByteCache;
    ///
    /// let cache = ByteCache::new(1 << 20)?;
    /// assert!(!cache.info(b"k", 0).is_hit());
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    #[must_use]
    #[inline]
    pub const fn is_hit(&self) -> bool {
        matches!(self, Self::Hit(_))
    }
}

/// When a write takes effect.
///
/// # Examples
///
/// ```
/// use packedgen_bytes::{ByteCache, Condition, Options, Outcome};
///
/// let cache = ByteCache::new(1 << 20)?;
/// let absent = Options { condition: Condition::Absent, ..Options::default() };
/// assert!(matches!(cache.insert(b"k", b"1", absent), Outcome::Stored(_)));
/// assert_eq!(cache.insert(b"k", b"2", absent), Outcome::Changed);
/// # Ok::<(), packedgen_bytes::OutOfMemory>(())
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Condition {
    /// Always.
    #[default]
    Always,
    /// If the key has no entry. An expired entry is one.
    Absent,
    /// If the key's entry is still the one of this write.
    Unchanged(Version),
    /// If the key has no entry and none was written or removed since the
    /// lookup that returned this vacancy. A write or eviction of another key
    /// can, rarely, make it fail too: the caller then keeps the value it has
    /// and lets a later read fill the cache.
    Vacant(Vacancy),
}

/// How to write an entry.
///
/// # Examples
///
/// ```
/// use packedgen_bytes::{ByteCache, Options};
///
/// let cache = ByteCache::new(1 << 20)?;
/// let now = 1_000;
/// cache.insert(b"k", b"v", Options { now, expires_at: now + 60, ..Options::default() });
/// assert!(!cache.info(b"k", now + 60).is_hit());
/// # Ok::<(), packedgen_bytes::OutOfMemory>(())
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Options {
    /// When the entry expires, or zero if it never does.
    pub expires_at: u64,
    /// The time, so that eviction takes expired entries first. Zero, the
    /// default, treats none as expired.
    pub now: u64,
    /// When the write takes effect.
    pub condition: Condition,
}

/// What a write did.
///
/// # Examples
///
/// ```
/// use packedgen_bytes::{ByteCache, Options, Outcome};
///
/// let cache = ByteCache::new(1 << 20)?;
/// assert!(matches!(cache.insert(b"k", b"v", Options::default()), Outcome::Stored(_)));
/// let huge = vec![0; 1 << 20];
/// assert_eq!(cache.insert(b"k", &huge, Options::default()), Outcome::TooLarge);
/// assert!(!cache.info(b"k", 0).is_hit(), "the value it replaced is gone");
/// # Ok::<(), packedgen_bytes::OutOfMemory>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The entry is in the cache.
    Stored(Version),
    /// The condition didn't hold, and nothing changed.
    Changed,
    /// The entry is larger than the cache takes, so the key now has none.
    TooLarge,
}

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
    /// Expired entries evicted, since the cache was built.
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
    /// The eviction policy's memory of evicted keys.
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
