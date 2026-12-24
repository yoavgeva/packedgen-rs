//! Pinned read sessions, which borrow values.

use std::borrow::Borrow;
use std::hash::{BuildHasher, Hash};

use crate::DefaultHashBuilder;
use crate::sharded_arena::EpochPin;

use super::ShardedCache;
use super::entry::entry;
use super::iterate::Walk;
use super::listener::{NoListener, RemovalListener};
use super::weighter::{UnitWeighter, Weighter};

impl<K, V, W, S, L> ShardedCache<K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    /// Pins the cache for a run of borrowed reads.
    ///
    /// Values a guard returns stay valid until it is refreshed or dropped,
    /// even if they are replaced or evicted meanwhile. Entries retired while
    /// a guard is held are not reclaimed until it refreshes, so long-lived
    /// guards should call [`ShardedCacheGuard::refresh`] periodically.
    #[must_use]
    pub fn pin(&self) -> ShardedCacheGuard<'_, K, V, W, S, L> {
        ShardedCacheGuard {
            cache: self,
            pin: self.epochs.pin(),
        }
    }
}

/// A pinned read session over a [`ShardedCache`]; see [`ShardedCache::pin`].
pub struct ShardedCacheGuard<'cache, K, V, W = UnitWeighter, S = DefaultHashBuilder, L = NoListener>
{
    pub(super) cache: &'cache ShardedCache<K, V, W, S, L>,
    pub(super) pin: EpochPin<'cache>,
}

impl<K, V, W, S, L> ShardedCacheGuard<'_, K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    /// Borrows the value cached for `key` until this guard refreshes.
    pub fn get<Q>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let value = self.cache.lookup(&self.pin, key, self.cache.hash(key));
        self.cache.count(value.is_some());
        value
    }

    /// Iterates over the live entries, borrowed until this guard refreshes,
    /// shard by shard; see [`ShardedCache::iter`] for what it visits.
    pub fn iter(&self) -> impl Iterator<Item = (&K, &V)> + '_ {
        GuardIter {
            cache: self.cache,
            pin: &self.pin,
            walk: Walk::default(),
        }
    }

    /// Lets entries retired since the guard pinned be reclaimed.
    pub fn refresh(&mut self) {
        self.pin.refresh();
    }
}

/// Yields the live entries, borrowed; see [`ShardedCacheGuard::iter`].
struct GuardIter<'guard, K, V, W, S, L> {
    cache: &'guard ShardedCache<K, V, W, S, L>,
    pin: &'guard EpochPin<'guard>,
    walk: Walk,
}

impl<'guard, K, V, W, S, L> Iterator for GuardIter<'guard, K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    type Item = (&'guard K, &'guard V);

    #[allow(
        unsafe_code,
        reason = "reads entries copied from the table under the guard's pin"
    )]
    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let Some(raw) = self.walk.handles.pop() else {
                self.cache.walk_on(&mut self.walk)?;
                continue;
            };
            // SAFETY: copied from the table, under its shard's lock,
            // while `pin` was held; the borrow of the guard keeps it
            // from refreshing.
            let entry = unsafe { entry(self.pin, self.cache.published(raw)) };
            if !self.cache.expired(entry, &mut self.walk.now) {
                let (key, value) = entry.value();
                return Some((key, value));
            }
        }
    }
}

impl<K, V, W, S, L> std::fmt::Debug for ShardedCacheGuard<'_, K, V, W, S, L> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardedCacheGuard").finish_non_exhaustive()
    }
}
