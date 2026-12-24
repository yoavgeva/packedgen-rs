//! Emptying the cache, at once or as an iterator.

use std::hash::{BuildHasher, Hash};
use std::sync::atomic::Ordering;

use crate::sharded_arena::EpochPin;

use super::ShardedCache;
use super::bucket::{META_GENERATIONS, SLOTS};
use super::entry::entry;
use super::listener::{RemovalCause, RemovalListener};
use super::retire::Removed;
use super::weighter::Weighter;
use super::writer::PendingCounts;

impl<K, V, W, S, L> ShardedCache<K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    /// Removes every entry. Inserts racing the sweep may survive it. Later
    /// writes, or [`Self::maintain`], drop the values.
    pub fn clear(&self) {
        for index in 0..self.shards.len() {
            let pin = self.epochs.pin();
            let mut removed = Removed::new();
            self.empty_shard(index, &pin, &mut removed, false);
            self.after_write(&removed, pin);
        }
    }

    /// Removes the entries shard by shard, and yields clones of the live
    /// ones.
    ///
    /// The drain empties each shard under its lock when it reaches it, then
    /// yields that shard's live entries; expired ones leave without being
    /// yielded. So the loop body may write to the cache, entries written to
    /// shards already emptied stay, and dropping the iterator stops the
    /// drain once the shard it reached is emptied. The removal listener
    /// hears [`RemovalCause::Explicit`] for each drained entry.
    pub fn drain(&self) -> impl Iterator<Item = (K, V)> + '_
    where
        K: Clone,
        V: Clone,
    {
        Drain {
            cache: self,
            pin: self.epochs.pin(),
            removed: Removed::new(),
            yielded: 0,
            next_shard: 0,
        }
    }

    /// Unpublishes every entry of shard `index` under its lock and resets
    /// its policy state, pushing each entry to `removed` as `Explicit`, or,
    /// with `expiring`, as `Expired` if it has expired. Requires `pin` to
    /// be held until `removed` is retired.
    #[allow(
        unsafe_code,
        reason = "reads entries unpublished under the shard lock while `pin` is held"
    )]
    fn empty_shard(
        &self,
        index: usize,
        pin: &EpochPin<'_>,
        removed: &mut Removed<(K, V)>,
        expiring: bool,
    ) {
        let shard = self.view(index);
        let mut now = None;
        let mut writer = shard.lock();
        if writer.loads() != 0 {
            self.unlist_loads(index, |_| true);
        }
        for bucket in shard.buckets {
            let meta = bucket.meta.load(Ordering::Relaxed);
            if bucket.tags.load(Ordering::Relaxed) == 0 && meta & !META_GENERATIONS == 0 {
                continue;
            }
            // Tags first, as `ShardView::clear` does, then the handles.
            bucket.tags.store(0, Ordering::Release);
            bucket
                .meta
                .store(meta & META_GENERATIONS, Ordering::Release);
            let taken = (0..SLOTS).map(|slot| bucket.exchange(slot, 0));
            for raw in taken.filter(|raw| *raw != 0) {
                let handle = shard.handle(raw);
                // SAFETY: the exchange unpublished `handle` while `pin`
                // is held.
                let expired = expiring && self.expired(unsafe { entry(pin, handle) }, &mut now);
                removed.push(handle, writer.left_as(expired, RemovalCause::Explicit));
            }
        }
        writer.set_len(0);
        writer.set_weight(0);
        writer.hand = 0;
        writer.probation.clear();
        writer.main.clear();
        writer.filters.clear();
        // Both were taken in the sketch cleared below.
        writer.victim_counts = 0;
        writer.pending = PendingCounts::default();
        shard.state.sketch.clear();
    }
}

/// Empties a cache shard by shard; see [`ShardedCache::drain`].
struct Drain<'cache, K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    cache: &'cache ShardedCache<K, V, W, S, L>,
    pin: EpochPin<'cache>,
    /// The entries the shard last reached held, unpublished under `pin`.
    removed: Removed<(K, V)>,
    /// How many of them the drain has passed.
    yielded: usize,
    next_shard: usize,
}

impl<K, V, W, S, L> Drain<'_, K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    /// Retires the shard's entries, telling the listener, and refreshes the
    /// pin: the drain has cloned every one it yields.
    fn finish_shard(&mut self) {
        let removed = std::mem::replace(&mut self.removed, Removed::new());
        let advance = self.cache.retire_removed(&removed, &self.pin);
        self.pin.refresh();
        if advance {
            self.cache.epochs.try_advance();
        }
    }

    /// Finishes the shard whose entries were all passed and empties the
    /// next, or returns `None` past the last.
    fn empty_next(&mut self) -> Option<()> {
        self.finish_shard();
        if self.next_shard == self.cache.shards.len() {
            return None;
        }
        self.cache
            .empty_shard(self.next_shard, &self.pin, &mut self.removed, true);
        self.next_shard += 1;
        self.yielded = 0;
        Some(())
    }
}

impl<K, V, W, S, L> Iterator for Drain<'_, K, V, W, S, L>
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
        reason = "reads entries the drain unpublished under its pin"
    )]
    fn next(&mut self) -> Option<(K, V)> {
        loop {
            let Some((handle, cause)) = self.removed.get(self.yielded) else {
                self.empty_next()?;
                continue;
            };
            self.yielded += 1;
            if cause == RemovalCause::Explicit {
                // SAFETY: unpublished by `empty_shard` while `pin` was
                // held, and `pin` has not refreshed since.
                let (key, value) = unsafe { entry(&self.pin, handle) }.value();
                return Some((key.clone(), value.clone()));
            }
        }
    }
}

impl<K, V, W, S, L> Drop for Drain<'_, K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    fn drop(&mut self) {
        self.finish_shard();
    }
}
