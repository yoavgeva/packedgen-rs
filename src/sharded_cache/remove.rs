//! Removing one key, or the entries a predicate rejects.

use std::borrow::Borrow;
use std::hash::{BuildHasher, Hash};

use crate::sharded_arena::EpochPin;

use super::ShardedCache;
use super::entry::entry;
use super::listener::{RemovalCause, RemovalListener};
use super::retire::Removed;
use super::shard::ShardView;
use super::weighter::Weighter;
use super::writer::LockedShard;

impl<K, V, W, S, L> ShardedCache<K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    /// Removes `key`, returning whether it held a live value. An expired
    /// entry is removed too, but reported absent.
    ///
    /// Later writes drop the value once no reader can reach it, or
    /// [`Self::maintain`] does.
    pub fn remove<Q>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.remove_as(key, RemovalCause::Explicit)
    }

    /// Removes `key` as [`Self::remove`] does, telling the listener `cause`
    /// for a live value. One body out of line, as `remove`'s was, which
    /// `remove` and writes too heavy to cache share.
    pub(super) fn remove_as<Q>(&self, key: &Q, cause: RemovalCause) -> bool
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let hash = self.hash(key);
        let shard = self.shard(hash);
        let pin = self.epochs.pin();
        let mut removed = Removed::new();
        let mut writer = shard.lock();
        let live = self.remove_locked(shard, &mut writer, (hash, key, cause), &pin, &mut removed);
        drop(writer);
        self.after_write(&removed, pin);
        live
    }

    /// Removes the entry that a write of `key` was to replace: the shard's
    /// weight limit fell below the new value's weight after the write
    /// checked it. As for a value found too heavy at that check, a reader
    /// then never sees the one the caller replaced. Requires the shard lock.
    #[cold]
    #[inline(never)]
    pub(super) fn remove_outweighed(
        &self,
        shard: ShardView<'_, (K, V)>,
        writer: &mut LockedShard<'_>,
        hash: u64,
        key: &K,
        pin: &EpochPin<'_>,
        removed: &mut Removed<(K, V)>,
    ) {
        self.remove_locked(
            shard,
            writer,
            (hash, key, RemovalCause::Replaced),
            pin,
            removed,
        );
    }

    /// Unpublishes the entry of `key`, whose hash is `hash`, under the shard
    /// lock, pushing it to `removed` with `cause` if it is live, and
    /// supersedes the key's loads. Returns whether it was live.
    #[allow(
        clippy::inline_always,
        reason = "the body of a removal, which `remove_as` keeps in one piece"
    )]
    #[allow(
        unsafe_code,
        reason = "dereferences handles unpublished under the shard lock"
    )]
    #[inline(always)]
    fn remove_locked<Q>(
        &self,
        shard: ShardView<'_, (K, V)>,
        writer: &mut LockedShard<'_>,
        (hash, key, cause): (u64, &Q, RemovalCause),
        pin: &EpochPin<'_>,
        removed: &mut Removed<(K, V)>,
    ) -> bool
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        if writer.loads() != 0 {
            self.supersede_loads(hash, key);
        }
        let found = shard.find(hash, |handle| {
            // SAFETY: published in this table while `pin` is held.
            unsafe { entry(pin, handle) }.value().0.borrow() == key
        });
        let Some((index, _)) = found else {
            return false;
        };
        let handle = shard.clear(index);
        // SAFETY: the clear unpublished `handle` while `pin` is held.
        let removed_entry = unsafe { entry(pin, handle) };
        writer.left(removed_entry.weight());
        let live = !self.expired(removed_entry, &mut None);
        removed.push(handle, writer.left_as(!live, cause));
        live
    }

    /// Removes `key` if `remove` returns true for its live value, deciding
    /// and removing under the shard lock, so no write to the key lands in
    /// between. Returns whether it removed a value. An expired entry is
    /// removed without being offered, as [`Self::remove`] removes it.
    ///
    /// Whatever it finds, it supersedes a load of `key` in progress, whose
    /// value it could not offer: a value read before an invalidation is not
    /// cached after it.
    ///
    /// `remove` runs under the shard lock, so it must not call anything that
    /// locks a shard, or it deadlocks: no write, loader, iteration,
    /// [`Self::retain`], resize, or [`Self::memory_used`]. Plain reads, such
    /// as [`Self::get`], take no lock.
    #[allow(
        unsafe_code,
        reason = "dereferences handles published, then unpublished, under the shard lock"
    )]
    pub fn remove_if<Q>(&self, key: &Q, remove: impl FnOnce(&V) -> bool) -> bool
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let hash = self.hash(key);
        let shard = self.shard(hash);
        let pin = self.epochs.pin();
        let mut removed = Removed::new();
        let mut writer = shard.lock();
        if writer.loads() != 0 {
            self.supersede_loads(hash, key);
        }
        let found = shard.find(hash, |handle| {
            // SAFETY: published in this table while `pin` is held.
            unsafe { entry(&pin, handle) }.value().0.borrow() == key
        });
        let Some((index, handle)) = found else {
            return false;
        };
        // SAFETY: as above; the lock keeps it published until the
        // clear below, which `pin` outlives.
        let current = unsafe { entry(&pin, handle) };
        let expired = self.expired(current, &mut None);
        if !expired && !remove(&current.value().1) {
            return false;
        }
        let handle = shard.clear(index);
        writer.left(current.weight());
        removed.push(handle, writer.left_as(expired, RemovalCause::Explicit));
        drop(writer);
        self.after_write(&removed, pin);
        !expired
    }

    /// Keeps only the entries for which `keep` returns true, and removes
    /// expired entries without offering them. Supersedes every load in
    /// progress when it reaches the load's shard, as it can't offer a value
    /// still loading.
    ///
    /// Each shard's entries are copied under its lock and offered after it
    /// is released, so `keep` may use the cache, writes included. An entry
    /// replaced or removed after it was offered is left alone, and entries
    /// written meanwhile may or may not be offered. The removal listener
    /// hears [`RemovalCause::Explicit`] for each rejected entry.
    #[allow(
        unsafe_code,
        reason = "reads entries copied from the table under the call's pin"
    )]
    pub fn retain(&self, mut keep: impl FnMut(&K, &V) -> bool) {
        let mut handles = Vec::new();
        let mut doomed = Vec::new();
        for index in 0..self.shards.len() {
            let pin = self.epochs.pin();
            let shard = self.view(index);
            let writer = shard.lock();
            if writer.loads() != 0 {
                self.unlist_loads(index, |_| true);
            }
            shard.copy_handles(&mut handles);
            drop(writer);
            let mut now = None;
            doomed.extend(handles.drain(..).filter_map(|raw| {
                // SAFETY: copied from the table, under its shard's lock,
                // while `pin` was held.
                let entry = unsafe { entry(&pin, self.published(raw)) };
                let (key, value) = entry.value();
                (self.expired(entry, &mut now) || !keep(key, value)).then(|| (self.hash(key), raw))
            }));
            if !doomed.is_empty() {
                self.remove_copied(index, &mut doomed, pin, now);
            }
        }
    }

    /// Removes the entries that `doomed` names by hash and handle, as
    /// copied from shard `index` under `pin`, unless they left since.
    #[allow(
        unsafe_code,
        reason = "reads entries unpublished under the shard lock while `pin` is held"
    )]
    fn remove_copied(
        &self,
        index: usize,
        doomed: &mut Vec<(u64, u32)>,
        pin: EpochPin<'_>,
        mut now: Option<u64>,
    ) {
        let shard = self.view(index);
        let mut removed = Removed::new();
        let mut writer = shard.lock();
        for (hash, raw) in doomed.drain(..) {
            // Still published, though perhaps moved to its other
            // bucket; `pin` keeps its handle from naming another
            // entry meanwhile.
            let Some((slot, _)) = shard.find(hash, |current| current.raw == raw) else {
                continue;
            };
            let handle = shard.clear(slot);
            // SAFETY: the clear unpublished `handle` while `pin` is
            // held.
            let removed_entry = unsafe { entry(&pin, handle) };
            writer.left(removed_entry.weight());
            let expired = self.expired(removed_entry, &mut now);
            removed.push(handle, writer.left_as(expired, RemovalCause::Explicit));
        }
        drop(writer);
        self.after_write(&removed, pin);
    }
}
