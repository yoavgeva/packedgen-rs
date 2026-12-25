//! Writes, removals, and changes of a deadline.

use std::hash::BuildHasher;

use crate::space::{Space, hash_of};
use crate::writer::Write;
use crate::{ByteCache, Options, Outcome, Version};

impl<S: BuildHasher> ByteCache<S> {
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

    /// Changes when the entry of `key` expires, or with zero that it does at
    /// all. Its value and version stay, and this doesn't count as a read.
    /// Returns false if the key has no entry.
    ///
    /// An entry that was written without a deadline may have to move to make
    /// room for one, which copies its value through a temporary allocation of
    /// the same size.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::{ByteCache, Lookup, Options};
    ///
    /// let cache = ByteCache::new(1 << 20)?;
    /// cache.insert(b"k", b"v", Options::default());
    /// assert!(cache.expire(b"k", 90));
    /// assert!(matches!(cache.info(b"k", 90), Lookup::Expired(_)));
    /// assert!(cache.expire(b"k", 0));
    /// assert!(cache.info(b"k", 90).is_hit());
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    pub fn expire(&self, key: &[u8], expires_at: u64) -> bool {
        self.expire_at(key, expires_at, None)
    }

    /// As [`ByteCache::expire`], if the entry is still the one that `version`
    /// names. Returns whether it was.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::{ByteCache, Lookup, Options};
    ///
    /// let cache = ByteCache::new(1 << 20)?;
    /// cache.insert(b"session", b"Ada", Options { expires_at: 60, ..Options::default() });
    ///
    /// // Each read keeps the session for another minute.
    /// let now = 50;
    /// if let Lookup::Hit(seen) = cache.info(b"session", now) {
    ///     assert!(cache.expire_if(b"session", now + 60, seen.version));
    /// }
    /// assert!(cache.info(b"session", 100).is_hit());
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    pub fn expire_if(&self, key: &[u8], expires_at: u64, version: Version) -> bool {
        self.expire_at(key, expires_at, Some(version))
    }

    fn expire_at(&self, key: &[u8], expires_at: u64, version: Option<Version>) -> bool {
        let hash = hash_of(&self.hasher, key);
        self.shard(hash).is_some_and(|shard| {
            shard.write(|writer, table| {
                let space = Space {
                    table: *table,
                    hasher: &self.hasher,
                    now: 0,
                };
                writer.expire(&space, hash, key, expires_at, version)
            })
        })
    }

    /// Removes `key`, and makes every [`Vacancy`](crate::Vacancy) seen for it
    /// fail. Returns whether it had an entry.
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
