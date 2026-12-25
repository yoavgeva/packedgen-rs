//! The cache's limits, and changing them while it runs.

use std::hash::{BuildHasher, Hash};
use std::sync::atomic::Ordering;

use super::ShardedCache;
use super::filters::Filters;
use super::listener::RemovalListener;
use super::retire::Removed;
use super::shard::{share, weight_share};
use super::weighter::Weighter;
use super::writer::PendingCounts;
#[cfg(doc)]
use super::{RemovalCause, ShardedCacheBuilder};

/// The cache's limits as one resize left them, and which resize it was,
/// counted from one.
#[derive(Clone, Copy)]
struct Limits {
    resize: u64,
    capacity: usize,
    max_weight: u64,
}

impl<K, V, W, S, L> ShardedCache<K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    /// The entry limit.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.capacity.load(Ordering::Relaxed)
    }

    /// The most entries [`Self::set_capacity`] allows: the builder's
    /// [`max_capacity`](ShardedCacheBuilder::max_capacity), or else the
    /// capacity the cache was built with.
    #[must_use]
    pub fn max_capacity(&self) -> usize {
        self.max_capacity
    }

    /// The weight limit; `u64::MAX` when weight is unlimited.
    #[must_use]
    pub fn max_weight(&self) -> u64 {
        self.max_weight.load(Ordering::Relaxed)
    }

    /// Sets the entry limit, and returns the limit set: `max_entries`,
    /// raised to one entry per shard or lowered to [`Self::max_capacity`].
    ///
    /// Each shard over its new share evicts down to it before this returns,
    /// as inserts would evict, and the removal listener hears
    /// [`RemovalCause::Size`] for each. A shard whose share changes starts
    /// its filters of evicted keys and its frequency sketch afresh, sized
    /// for the new share.
    ///
    /// Threads may set limits at once, and the listener may set them while
    /// it hears of a resize's own evictions: each shard ends with the limits
    /// set last, and a call returns once every shard has its limits or later
    /// ones.
    pub fn set_capacity(&self, max_entries: usize) -> usize {
        let max_entries = max_entries.clamp(self.shards.len(), self.max_capacity);
        self.resize(|| self.capacity.store(max_entries, Ordering::Relaxed));
        max_entries
    }

    /// Sets the weight limit; `u64::MAX` removes it. Each shard over its new
    /// share evicts down to it before this returns, as for
    /// [`Self::set_capacity`]; values heavier than a shard's share are
    /// refused from then on.
    pub fn set_max_weight(&self, max_weight: u64) {
        self.resize(|| self.max_weight.store(max_weight, Ordering::Relaxed));
    }

    /// Changes the cache's limits with `change`, gives each shard its share
    /// of them, under its lock, and evicts from it until it is within them.
    ///
    /// No lock is held across the shards, as the listener runs after each
    /// and may resize the cache itself. So resizes can pass each other, and
    /// a shard keeps the limits of the later one.
    fn resize(&self, change: impl FnOnce()) {
        let limits = {
            let mut resizes = self.resizes.lock();
            change();
            *resizes += 1;
            Limits {
                resize: *resizes,
                capacity: self.capacity.load(Ordering::Relaxed),
                max_weight: self.max_weight.load(Ordering::Relaxed),
            }
        };
        for index in 0..self.shards.len() {
            self.limit_shard(index, limits);
        }
    }

    /// Limits shard `index` to its share of `limits`, under its lock, and
    /// evicts from it until it is within them, unless a later resize has
    /// done so with its own.
    fn limit_shard(&self, index: usize, limits: Limits) {
        let shards = self.shards.len();
        let capacity = share(limits.capacity, shards, index);
        let max_weight = weight_share(limits.max_weight, shards, index);
        let shard = self.view(index);
        let pin = self.epochs.pin();
        let mut removed = Removed::new();
        let mut now = None;
        let mut writer = shard.lock();
        if !shard.limits.take_from(limits.resize) {
            return;
        }
        if capacity != shard.limits.capacity() {
            shard.limits.set_capacity(capacity);
            writer.main.grow(shard.limits.main_limit() + 1);
            let target = writer
                .filters
                .probation_target()
                .clamp(1, shard.limits.probation_max());
            writer.filters = Filters::new(capacity, target);
            shard.state.sketch.resize(capacity);
            // The victims' average and the pending counts were
            // taken in the old sketch.
            writer.victim_counts = 0;
            writer.pending = PendingCounts::default();
        }
        shard.limits.weight.store(max_weight, Ordering::Relaxed);
        while writer.len() > capacity || writer.weight() > shard.limits.weight() {
            let Some((victim, cause)) = self.evict(shard, &mut writer, &pin, None, &mut now) else {
                break;
            };
            removed.push(victim, cause);
        }
        drop(writer);
        self.after_write(&removed, pin);
    }
}
