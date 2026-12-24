//! Inserts: publishing an entry under its shard's lock.

use std::hash::{BuildHasher, Hash};
use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::sharded_arena::{EpochPin, MAX_WEIGHT, drop_value, fill};

use super::ShardedCache;
#[cfg(doc)]
use super::ShardedCacheBuilder;
use super::bucket::SLOTS;
use super::entry::{Handle, entry};
use super::expiry::NEVER_EXPIRES;
use super::flight::Flight;
use super::listener::{RemovalCause, RemovalListener};
#[cfg(test)]
use super::probes::{RELOCATIONS, WINDOW_EVICTIONS};
use super::retire::Removed;
use super::shard::ShardView;
use super::weighter::Weighter;
use super::writer::LockedShard;

/// Where an inserted value comes from.
pub(super) enum Origin<'flight, K, V> {
    /// A caller's write, expiring after this time to live if any.
    Write(Option<Duration>),
    /// A load's value, with the builder's time to live, cached unless a
    /// write superseded the load.
    Load(&'flight Flight<K, V>),
}

impl<K, V> Clone for Origin<'_, K, V> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<K, V> Copy for Origin<'_, K, V> {}

/// An entry an insert is about to publish: its key's hash, its handle, and
/// its weight.
struct Arrival<T> {
    hash: u64,
    handle: Handle<T>,
    weight: u64,
}

impl<K, V, W, S, L> ShardedCache<K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    /// Inserts or replaces the value for `key`, evicting from the key's shard
    /// while it is over its limits. The entry expires after the builder's
    /// [`time_to_live`](ShardedCacheBuilder::time_to_live) or
    /// [`time_to_idle`](ShardedCacheBuilder::time_to_idle), if either.
    ///
    /// A value heavier than its shard's share of the weight limit, or than
    /// `u32::MAX >> 1`, is not cached; any previous value for `key` is then
    /// removed, so a reader never sees a value the caller replaced. Returns
    /// whether the value was cached.
    ///
    /// # Panics
    ///
    /// Only on a bug: a placement that fails after freeing one of the key's
    /// two buckets.
    pub fn insert(&self, key: K, value: V) -> bool {
        self.insert_expiring(key, value, self.lifetime())
    }

    /// Like [`Self::insert`], with an entry that expires after `ttl` instead
    /// of the builder's time to live. A zero `ttl` is never readable. With a
    /// time to idle, reads can extend the entry past `ttl`; see
    /// [`ShardedCacheBuilder::time_to_idle`].
    ///
    /// # Panics
    ///
    /// As for [`Self::insert`].
    pub fn insert_with_ttl(&self, key: K, value: V, ttl: Duration) -> bool {
        self.insert_expiring(key, value, Some(ttl))
    }

    fn insert_expiring(&self, key: K, value: V, ttl: Option<Duration>) -> bool {
        let hash = self.hash(&key);
        let shard = self.shard(hash);
        shard.prefetch_for_insert(hash);
        let pin = self.epochs.pin();
        let mut removed = Removed::new();
        let inserted = self.insert_pinned(
            (key, value),
            Origin::Write(ttl),
            hash,
            shard,
            &pin,
            &mut removed,
        );
        self.after_write(&removed, pin);
        inserted
    }

    /// Inserts the value `flight` loaded, as [`Self::insert`] would, unless
    /// a write to the key superseded the load. Returns whether it was
    /// cached.
    pub(super) fn insert_loaded(&self, flight: &Flight<K, V>, key: K, value: V) -> bool {
        let pin = self.epochs.pin();
        let mut removed = Removed::new();
        let inserted = self.insert_pinned(
            (key, value),
            Origin::Load(flight),
            flight.hash,
            self.shard(flight.hash),
            &pin,
            &mut removed,
        );
        self.after_write(&removed, pin);
        inserted
    }

    /// Inserts under `pin` into `shard`, `hash`'s, pushing what the insert
    /// unpublished to `removed` for the caller to retire while still pinned.
    /// Callers find the shard before pinning: after the pin's fence it was
    /// found again, 14 more instructions per insert.
    #[allow(
        clippy::inline_always,
        reason = "`insert`'s body; out of line, the key and value passed through memory"
    )]
    #[allow(
        unsafe_code,
        reason = "fills, publishes, and unpublishes slab slots under the shard lock"
    )]
    #[inline(always)]
    pub(super) fn insert_pinned(
        &self,
        (key, value): (K, V),
        origin: Origin<'_, K, V>,
        hash: u64,
        shard: ShardView<'_, (K, V)>,
        pin: &EpochPin<'_>,
        removed: &mut Removed<(K, V)>,
    ) -> bool {
        let (ttl, landing) = match origin {
            Origin::Write(ttl) => (ttl, None),
            Origin::Load(flight) => (self.lifetime(), Some(flight)),
        };
        let weight = self.weighter.weight(&key, &value);
        let Some(compact_weight) = u32::try_from(weight)
            .ok()
            .filter(|weight| *weight <= MAX_WEIGHT && u64::from(*weight) <= shard.limits.weight())
        else {
            // A load has no value it replaces: one written since it began
            // superseded it.
            if landing.is_none() {
                self.remove_as(&key, RemovalCause::Replaced);
            }
            return false;
        };
        let expires_at = ttl.map_or(NEVER_EXPIRES, |ttl| self.deadline(ttl));
        let (slot, raw) = self.slots.take();
        // SAFETY: `take` handed this vacant slot to this caller alone, and
        // nothing can reach it before it is published below.
        unsafe { fill(slot, (key, value), compact_weight, expires_at) };
        let handle = Handle { raw, slot };
        // SAFETY: the caller's own filled slot, published below or never.
        let key = &unsafe { entry(pin, handle) }.value().0;
        let mut writer = shard.lock();
        // Checked again under the lock, as a resize may have lowered the
        // limit since: no eviction would make room for a heavier value.
        let fits = weight <= shard.limits.weight();
        if !fits && landing.is_none() {
            self.remove_outweighed(shard, &mut writer, hash, key, pin, removed);
        }
        if !fits || !self.supersede_for_write(writer.loads(), hash, key, landing) {
            drop(writer);
            // SAFETY: the caller's own slot, filled above and never
            // published.
            unsafe { drop_value(slot) };
            self.slots.give(&[slot]);
            return false;
        }
        let found = shard.find(hash, |current| {
            // SAFETY: published in this table while `pin` is held.
            unsafe { entry(pin, current) }.value().0 == *key
        });
        let arrival = Arrival {
            hash,
            handle,
            weight,
        };
        if let Some((index, _)) = found {
            self.take_over(shard, &mut writer, index, arrival, pin, removed);
        } else {
            self.enter(shard, &mut writer, arrival, pin, removed);
        }
        true
    }

    /// Publishes `arrival` in slot `index` in place of its key's previous
    /// entry, and evicts others until the shard is within its weight limit.
    #[allow(
        clippy::inline_always,
        reason = "part of the insert body, which inlines into each caller"
    )]
    #[allow(
        unsafe_code,
        reason = "reads the entry it unpublishes under the shard lock"
    )]
    #[inline(always)]
    fn take_over(
        &self,
        shard: ShardView<'_, (K, V)>,
        writer: &mut LockedShard<'_>,
        index: usize,
        Arrival { handle, weight, .. }: Arrival<(K, V)>,
        pin: &EpochPin<'_>,
        removed: &mut Removed<(K, V)>,
    ) {
        let mut now = None;
        let previous = shard.handle(shard.bucket(index).exchange(index % SLOTS, handle.raw));
        // SAFETY: the exchange unpublished `previous` while `pin` is
        // held.
        let previous_entry = unsafe { entry(pin, previous) };
        let reweighed = writer.weight() - previous_entry.weight() + weight;
        writer.set_weight(reweighed);
        let expired = self.expired(previous_entry, &mut now);
        removed.push(previous, writer.left_as(expired, RemovalCause::Replaced));
        while writer.weight() > shard.limits.weight() {
            let Some((victim, cause)) = self.evict(shard, writer, pin, Some(handle), &mut now)
            else {
                break;
            };
            removed.push(victim, cause);
        }
    }

    /// Publishes `arrival`, whose key the shard does not hold, evicting to
    /// make room for it.
    #[allow(
        clippy::inline_always,
        reason = "part of the insert body, which inlines into each caller"
    )]
    #[inline(always)]
    fn enter(
        &self,
        shard: ShardView<'_, (K, V)>,
        writer: &mut LockedShard<'_>,
        Arrival {
            hash,
            handle,
            weight,
        }: Arrival<(K, V)>,
        pin: &EpochPin<'_>,
        removed: &mut Removed<(K, V)>,
    ) {
        let mut now = None;
        let counters = shard.state.sketch.counters(hash);
        if writer.over_limit(weight) {
            shard.prefetch_eviction(writer, hash, counters);
        }
        while writer.over_limit(weight) {
            let Some((victim, cause)) = self.evict(shard, writer, pin, None, &mut now) else {
                break;
            };
            removed.push(victim, cause);
        }
        let index = if let Some(index) = shard.place(hash, handle) {
            index
        } else {
            // Both candidate buckets are full: move a resident key to
            // its other bucket, or else evict one of them.
            if shard.relocate_candidate(writer, hash) {
                #[cfg(test)]
                RELOCATIONS.with(|count| count.set(count.get() + 1));
            } else {
                #[cfg(test)]
                WINDOW_EVICTIONS.with(|count| count.set(count.get() + 1));
                let (victim, cause) = self.evict_candidate(shard, writer, pin, hash, &mut now);
                removed.push(victim, cause);
            }
            let placed = shard.place(hash, handle);
            assert!(
                placed.is_some(),
                "relocation or eviction frees a candidate slot"
            );
            placed.unwrap_or_default()
        };
        writer.entered(weight);
        let count = shard.state.sketch.count(counters);
        // Remembered from a recent eviction and missed often enough,
        // it skips probation.
        let main = writer.filters.admit(hash, shard.limits.probation_max())
            && writer.admits_remembered(count);
        writer.enroll(shard, hash, shard.record(index), handle.raw, main, count);
    }

    /// Supersedes the loads of `key`, which a write is about to store under
    /// the shard lock, given the `loads` the shard lists. Returns false if
    /// the write lands `landing`'s load and a write superseded it first.
    #[allow(
        clippy::inline_always,
        reason = "part of the insert body, which inlines into each caller"
    )]
    #[inline(always)]
    fn supersede_for_write(
        &self,
        loads: usize,
        hash: u64,
        key: &K,
        landing: Option<&Flight<K, V>>,
    ) -> bool {
        if let Some(flight) = landing {
            // Unlisted before its own insert: a write superseded it.
            if flight.unlisted.load(Ordering::Relaxed) {
                return false;
            }
            self.supersede_loads(hash, key);
        } else if loads != 0 {
            self.supersede_loads(hash, key);
        }
        true
    }
}
