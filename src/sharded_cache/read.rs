//! Reads: lock-free lookups that copy a value out.

use std::borrow::Borrow;
use std::hash::{BuildHasher, Hash, Hasher};

use crate::sharded_arena::EpochPin;

use super::ShardedCache;
use super::entry::{Entry, entry};
use super::listener::RemovalListener;
use super::search::Overflowed;
use super::weighter::Weighter;

impl<K, V, W, S, L> ShardedCache<K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    /// Returns a clone of the value cached for `key`.
    pub fn get<Q>(&self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
        V: Clone,
    {
        // Hashed before pinning: the pin's atomics hold back the loads after
        // them, so hashing first overlaps it with the previous read's end.
        let hash = self.hash(key);
        let pin = self.epochs.pin();
        let value = self.lookup(&pin, key, hash).cloned();
        self.count(value.is_some());
        value
    }

    /// Like [`Self::get`], but neither marks the entry as read for eviction
    /// nor counts in the statistics.
    pub fn peek<Q>(&self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
        V: Clone,
    {
        let hash = self.hash(key);
        let pin = self.epochs.pin();
        self.live_entry(&pin, key, hash)
            .map(|entry| entry.value().1.clone())
    }

    /// Whether `key` has a live value; like [`Self::peek`], not a read.
    pub fn contains_key<Q>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let hash = self.hash(key);
        let pin = self.epochs.pin();
        self.live_entry(&pin, key, hash).is_some()
    }

    /// Finds `key`'s live value and marks it read. Always inlined: in a
    /// program that also loads through the cache, the compiler kept it out
    /// of line, and `get` called it.
    #[allow(
        clippy::inline_always,
        reason = "out of line once loaders call it too, it left `get` a call"
    )]
    #[inline(always)]
    pub(super) fn lookup<'pin, Q>(
        &self,
        pin: &'pin EpochPin<'_>,
        key: &Q,
        hash: u64,
    ) -> Option<&'pin V>
    where
        K: Borrow<Q> + 'pin,
        V: 'pin,
        Q: Hash + Eq + ?Sized,
    {
        let entry = self.find_entry(pin, key, hash)?;
        // Entries without a deadline never read the clock.
        entry
            .mark_accessed_if_live(|| self.read_tick(entry))
            .then(|| &entry.value().1)
    }

    /// Finds `key`'s live entry without marking it read; always inlined, as
    /// [`Self::lookup`], for `peek` and `contains_key`.
    #[allow(
        clippy::inline_always,
        reason = "out of line once loaders call the lookup too, it left `peek` a call"
    )]
    #[inline(always)]
    pub(super) fn live_entry<'pin, Q>(
        &self,
        pin: &'pin EpochPin<'_>,
        key: &Q,
        hash: u64,
    ) -> Option<Entry<'pin, (K, V)>>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let entry = self.find_entry(pin, key, hash)?;
        (!self.expired(entry, &mut None)).then_some(entry)
    }

    /// The lookup every read shares; always inlined, as [`Self::lookup`].
    #[allow(
        unsafe_code,
        reason = "dereferences handles the table publishes under the caller's pin"
    )]
    #[allow(
        clippy::inline_always,
        reason = "out of line once loaders call it too, it left `get` a call"
    )]
    #[inline(always)]
    fn find_entry<'pin, Q>(
        &self,
        pin: &'pin EpochPin<'_>,
        key: &Q,
        hash: u64,
    ) -> Option<Entry<'pin, (K, V)>>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let found = self.shard(hash).find_in_region(hash, |handle| {
            // SAFETY: `find_in_region` passes handles published in this
            // cache's table while `pin` was held.
            unsafe { entry(pin, handle) }.value().0.borrow() == key
        });
        match found {
            // SAFETY: as above.
            Ok(found) => found.map(|(_, handle)| unsafe { entry(pin, handle) }),
            Err(Overflowed) => self.find_entry_decoding(pin, key, hash),
        }
    }

    /// [`Self::find_entry`] for a key whose lookup met an overflow handle.
    #[allow(
        unsafe_code,
        reason = "dereferences handles the table publishes under the caller's pin"
    )]
    #[cold]
    #[inline(never)]
    fn find_entry_decoding<'pin, Q>(
        &self,
        pin: &'pin EpochPin<'_>,
        key: &Q,
        hash: u64,
    ) -> Option<Entry<'pin, (K, V)>>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let (_, handle) = self.shard(hash).find(hash, |handle| {
            // SAFETY: `find` passes handles published in this cache's table
            // while `pin` was held.
            unsafe { entry(pin, handle) }.value().0.borrow() == key
        })?;
        // SAFETY: as above.
        Some(unsafe { entry(pin, handle) })
    }

    /// Hashes `key` with the cache's hasher, its steps written out:
    /// `BuildHasher::hash_one` is a generic default method the compiler may
    /// keep out of line, and built with one codegen unit it did, costing
    /// resident hits 23% on Apple Silicon.
    #[allow(
        clippy::inline_always,
        clippy::manual_hash_one,
        reason = "`hash_one` and a hinted helper alike can stay out of line"
    )]
    #[inline(always)]
    pub(super) fn hash<Q: Hash + ?Sized>(&self, key: &Q) -> u64 {
        let mut state = self.hash_builder.build_hasher();
        key.hash(&mut state);
        state.finish()
    }
}
