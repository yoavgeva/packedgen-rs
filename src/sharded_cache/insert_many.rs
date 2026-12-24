//! Inserting a batch under one pin at a time.

use std::hash::{BuildHasher, Hash};

use crate::sharded_arena::{EpochPin, RECLAIM_BATCH, prefetch};

use super::ShardedCache;
use super::insert::Origin;
use super::listener::RemovalListener;
use super::retire::Removed;
use super::weighter::Weighter;

/// Inserts an `insert_many` batch prefetches for and runs under one pin.
pub(super) const INSERT_MANY_CHUNK: usize = 32;

impl<K, V, W, S, L> ShardedCache<K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    /// Inserts each pair in order, as [`Self::insert`] would one at a time,
    /// and returns how many values were cached. A batch takes one epoch pin,
    /// refreshed between chunks of inserts, instead of one per insert, and
    /// starts loading every key's home bucket before inserting the chunk.
    ///
    /// # Panics
    ///
    /// As for [`Self::insert`].
    pub fn insert_many<I>(&self, entries: I) -> usize
    where
        I: IntoIterator<Item = (K, V)>,
    {
        let mut entries = entries.into_iter();
        let Some(first) = entries.next() else {
            return 0;
        };
        let Some(second) = entries.next() else {
            // Nothing to share: a chunk's buffer and pin refresh would cost
            // a lone insert more than they save.
            let (key, value) = first;
            return usize::from(self.insert(key, value));
        };
        let mut entries = [first, second].into_iter().chain(entries).peekable();
        let mut chunk = Vec::with_capacity(INSERT_MANY_CHUNK);
        let mut cached = 0;
        let mut pinned: Option<EpochPin<'_>> = None;
        while entries.peek().is_some() {
            chunk.extend(
                entries
                    .by_ref()
                    .take(INSERT_MANY_CHUNK)
                    .map(|(key, value)| (self.hash(&key), key, value)),
            );
            for &(hash, ..) in &chunk {
                let shard = self.shard(hash);
                prefetch(&raw const shard.buckets[shard.home(hash)]);
            }
            // The first chunk hashes before pinning, as an insert does. A
            // pin held past two advances would hold back every removal
            // since, the batch's own included, so later chunks refresh it.
            let pin = if let Some(pin) = &mut pinned {
                pin.refresh();
                pin
            } else {
                pinned.insert(self.epochs.pin())
            };
            cached += self.insert_chunk(&mut chunk, pin);
        }
        cached
    }

    /// Inserts the hashed pairs of `chunk` under `pin`, emptying it, and
    /// returns how many values were cached.
    fn insert_chunk(&self, chunk: &mut Vec<(u64, K, V)>, pin: &EpochPin<'_>) -> usize {
        let mut cached = 0;
        let mut advance = false;
        let mut removed = Removed::new();
        for (hash, key, value) in chunk.drain(..) {
            cached += usize::from(self.insert_pinned(
                (key, value),
                Origin::Write(self.lifetime()),
                hash,
                self.shard(hash),
                pin,
                &mut removed,
            ));
            // While a backlog is due, a retirement reclaims twice what it
            // queues, within one reclamation batch: retiring more at
            // once would leave the backlog for good.
            if removed.len >= RECLAIM_BATCH / 2 {
                advance |= self.retire_removed(&removed, pin);
                removed = Removed::new();
            }
        }
        if self.retire_removed(&removed, pin) || advance {
            self.epochs.try_advance();
        }
        cached
    }
}
