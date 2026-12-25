//! Lookups.

use std::hash::BuildHasher;

use crate::entry::Entry;
use crate::space::hash_of;
use crate::table::Search;
use crate::{ByteCache, Info, Lookup, Vacancy, ValueBuffer, Version};

fn info(entry: Entry<'_>) -> Info {
    Info {
        version: Version(entry.version()),
        expires_at: entry.expires_at(),
        length: entry.value_length(),
    }
}

impl<S: BuildHasher> ByteCache<S> {
    /// Copies the value of `key` into `value`, if it is here and has not
    /// expired at `now`, and counts the entry as read.
    ///
    /// This takes no lock, unless a writer keeps changing the same few entries,
    /// or takes longer than about a microsecond to write one of 16 KB or more.
    /// After 64 attempts, or 256 KiB copied in vain, it waits for the shard's
    /// writer.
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

    /// As [`ByteCache::get`], without counting the entry as read: for a pass
    /// over many entries that says nothing about which ones are in use.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::{ByteCache, Options};
    ///
    /// let cache = ByteCache::new(1 << 20)?;
    /// cache.insert(b"k", b"value", Options::default());
    /// let mut value = Vec::new();
    /// assert!(cache.peek(b"k", 0, &mut value).is_hit());
    /// assert_eq!(value, b"value");
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    #[inline]
    pub fn peek(&self, key: &[u8], now: u64, value: &mut impl ValueBuffer) -> Lookup {
        self.look_up(key, now, false, value)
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
}
