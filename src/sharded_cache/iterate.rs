//! Iterating over the live entries, a shard's copy at a time.

use std::hash::{BuildHasher, Hash};
use std::sync::atomic::Ordering;

use crate::sharded_arena::EpochPin;

use super::ShardedCache;
#[cfg(doc)]
use super::ShardedCacheGuard;
use super::entry::{Handle, entry};
use super::listener::RemovalListener;
use super::shard::ShardView;
use super::weighter::Weighter;

/// How far an iteration came: the handles it copied from the shard it is in
/// and has not yielded, and the shard it copies next.
#[derive(Default)]
pub(super) struct Walk {
    pub(super) handles: Vec<u32>,
    next_shard: usize,
    /// The clock as read for the shard it is in, once an entry with a
    /// deadline needed it.
    pub(super) now: Option<u64>,
}

/// Yields clones of the live entries; see [`ShardedCache::iter`].
struct Iter<'cache, K, V, W, S, L> {
    cache: &'cache ShardedCache<K, V, W, S, L>,
    pin: EpochPin<'cache>,
    walk: Walk,
}

impl<K, V, W, S, L> Iterator for Iter<'_, K, V, W, S, L>
where
    K: Hash + Eq + Clone,
    V: Clone,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    type Item = (K, V);

    #[allow(
        unsafe_code,
        reason = "reads entries copied from the table under the iterator's pin"
    )]
    fn next(&mut self) -> Option<(K, V)> {
        loop {
            let Some(raw) = self.walk.handles.pop() else {
                // The previous shard's entries were cloned already.
                self.pin.refresh();
                self.cache.walk_on(&mut self.walk)?;
                continue;
            };
            // SAFETY: copied from the table, under its shard's lock,
            // while `pin` was held, and `pin` has not refreshed since.
            let entry = unsafe { entry(&self.pin, self.cache.published(raw)) };
            if !self.cache.expired(entry, &mut self.walk.now) {
                let (key, value) = entry.value();
                return Some((key.clone(), value.clone()));
            }
        }
    }
}

impl<T> ShardView<'_, T> {
    /// Copies the handles the shard publishes to `handles`. Requires the
    /// shard lock.
    pub(super) fn copy_handles(&self, handles: &mut Vec<u32>) {
        handles.extend(
            self.buckets
                .iter()
                .flat_map(|bucket| &bucket.handles)
                .map(|handle| handle.load(Ordering::Relaxed))
                .filter(|raw| *raw != 0),
        );
    }
}

impl<K, V, W, S, L> ShardedCache<K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    /// Iterates over clones of the live entries, shard by shard.
    ///
    /// A shard's entries are those it held at one moment while the
    /// iteration reached it, so an entry written meanwhile may or may not
    /// appear, and none appears twice. Whether an entry has expired is
    /// decided by one reading of the clock per shard, so entries that expire
    /// before the iteration reaches their shard are skipped, and one that
    /// expires while its shard is visited may still appear.
    ///
    /// Iterating is not reading: entries are neither marked as read nor
    /// counted in the statistics. The iterator pins the cache, refreshing
    /// the pin between shards; see [`ShardedCacheGuard::iter`] to borrow
    /// the entries instead.
    pub fn iter(&self) -> impl Iterator<Item = (K, V)> + '_
    where
        K: Clone,
        V: Clone,
    {
        Iter {
            cache: self,
            pin: self.epochs.pin(),
            walk: Walk::default(),
        }
    }

    /// Copies the next shard's handles into `walk`, whose last shard's were
    /// all yielded, or returns `None` past the last shard.
    pub(super) fn walk_on(&self, walk: &mut Walk) -> Option<()> {
        if walk.next_shard == self.shards.len() {
            return None;
        }
        self.copy_shard(walk.next_shard, &mut walk.handles);
        walk.next_shard += 1;
        // The caller may have taken long over the last shard.
        walk.now = None;
        Some(())
    }

    /// Copies the handles shard `index` publishes to `handles`, under its
    /// lock. Copied while a pin is held, each names an entry readable for
    /// that pin's life.
    fn copy_shard(&self, index: usize, handles: &mut Vec<u32>) {
        let shard = self.view(index);
        let _writer = shard.lock();
        shard.copy_handles(handles);
    }

    /// The handle `raw`, published in this cache's table.
    #[inline]
    pub(super) fn published(&self, raw: u32) -> Handle<(K, V)> {
        Handle {
            raw,
            slot: self.slots.slot(raw),
        }
    }
}
