//! What becomes of the entries a write unpublished: queued for reclamation,
//! told to the listener, and dropped once no reader can reach them.

use std::hash::{BuildHasher, Hash};

use crate::sharded_arena::{EpochPin, Reclaimed};

use super::ShardedCache;
#[cfg(doc)]
use super::ShardedCacheGuard;
use super::entry::{Handle, entry};
use super::listener::{RemovalCause, RemovalListener};
#[cfg(test)]
use super::probes::LOOPED_RETIREMENTS;
use super::weighter::Weighter;

/// Entries one operation unpublished under a shard lock, with why each left.
/// They are queued for reclamation under that lock, and the removal listener
/// hears about them after it is released, while the operation's pin keeps
/// them readable.
pub(super) struct Removed<T> {
    first: [Option<(Handle<T>, RemovalCause)>; 4],
    pub(super) len: usize,
    more: Vec<(Handle<T>, RemovalCause)>,
}

impl<T> Removed<T> {
    pub(super) const fn new() -> Self {
        Self {
            first: [None; 4],
            len: 0,
            more: Vec::new(),
        }
    }

    pub(super) fn push(&mut self, handle: Handle<T>, cause: RemovalCause) {
        if self.len < self.first.len() {
            self.first[self.len] = Some((handle, cause));
            self.len += 1;
        } else {
            self.more.push((handle, cause));
        }
    }

    /// The `index`th entry pushed.
    pub(super) fn get(&self, index: usize) -> Option<(Handle<T>, RemovalCause)> {
        if index < self.first.len() {
            self.first[index]
        } else {
            self.more.get(index - self.first.len()).copied()
        }
    }

    fn iter(&self) -> impl Iterator<Item = (Handle<T>, RemovalCause)> + '_ {
        self.first[..self.len]
            .iter()
            .flatten()
            .copied()
            .chain(self.more.iter().copied())
    }
}

impl<K, V> Removed<(K, V)> {
    /// Tells `listener` about each entry.
    #[allow(
        unsafe_code,
        reason = "reads entries this operation unpublished while `pin` was held"
    )]
    fn notify(&self, listener: &impl RemovalListener<K, V>, pin: &EpochPin<'_>) {
        // A loop per slice: with a listener that does nothing, the compiler
        // proves each finite and drops it, as it did not one loop over the
        // chain of both.
        let tell = |&(handle, cause): &(Handle<(K, V)>, RemovalCause)| {
            // SAFETY: unpublished while `pin` was held, and `pin` still
            // blocks the reclamation of every entry retired since.
            let (key, value) = unsafe { entry(pin, handle) }.value();
            listener.on_removal(key, value, cause);
        };
        for removed in self.first[..self.len].iter().flatten() {
            tell(removed);
        }
        for removed in &self.more {
            tell(removed);
        }
    }
}

impl<K, V, W, S, L> ShardedCache<K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    /// Ends a write after its shard lock, still pinned: retires what it
    /// removed, unpins, and advances the epoch generation if enough
    /// retirements are pending.
    pub(super) fn after_write(&self, removed: &Removed<(K, V)>, pin: EpochPin<'_>) {
        let advance = self.retire_removed(removed, &pin);
        pin.unpin();
        if advance {
            self.epochs.try_advance();
        }
    }

    /// Queues the unpublished entries for reclamation, drops the values of
    /// entries aged enough to reclaim, and then tells the listener what
    /// left, so a panicking listener leaves nothing unqueued. Requires the
    /// pin taken before the entries were unpublished, which keeps them until
    /// the listener is done. Returns whether enough retirements are pending
    /// to try advancing.
    #[allow(
        clippy::inline_always,
        reason = "with `insert_many` as a second caller of the insert body, it stayed out of line"
    )]
    #[inline(always)]
    pub(super) fn retire_removed(&self, removed: &Removed<(K, V)>, pin: &EpochPin<'_>) -> bool {
        if removed.len == 0 {
            return false;
        }
        let mut reclaimed = Reclaimed::new();
        // Most writes remove one entry. Retiring it through a one-slot
        // iterator lets the compiler fold away `retire`'s loops, which the
        // chain over every removed entry kept: single-thread upserts of
        // `u64`s ran 7 to 13% faster.
        let advance = if removed.len == 1 {
            let slot = removed.first[0].map(|(handle, _)| handle.slot);
            self.retired
                .retire(pin, slot.into_iter(), &mut reclaimed, &self.slots)
        } else {
            #[cfg(test)]
            LOOPED_RETIREMENTS.with(|count| count.set(count.get() + 1));
            self.retired.retire_many(
                pin,
                removed.iter().map(|(handle, _)| handle.slot),
                &mut reclaimed,
                &self.slots,
            )
        };
        reclaimed.finish(&self.slots);
        removed.notify(&self.listener, pin);
        advance
    }

    /// Drops the values of removed entries that no reader can still reach.
    ///
    /// A write drops about as many removed values as it removes, from those
    /// its thread removed earlier, so after a burst of writes some removed
    /// values wait for later writes on their threads. Call this to drop them
    /// promptly. Readers holding a [`ShardedCacheGuard`] or a racing
    /// operation's pin can delay it.
    pub fn maintain(&self) {
        // Three advances age every entry removed before this call.
        for _ in 0..3 {
            self.epochs.try_advance();
        }
        self.retired
            .reclaim_all(self.epochs.generation(), &self.slots);
    }
}
