//! Replacing the value of a key that has one.

use std::hash::{BuildHasher, Hash};

use crate::sharded_arena::{MAX_WEIGHT, fill};

use super::ShardedCache;
use super::bucket::SLOTS;
use super::entry::{Handle, entry};
use super::expiry::NEVER_EXPIRES;
use super::listener::{RemovalCause, RemovalListener};
use super::retire::Removed;
use super::weighter::Weighter;

impl<K, V, W, S, L> ShardedCache<K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    /// Replaces the value of `key` if it holds a live one, as
    /// [`Self::insert`] would, and returns the pair otherwise, leaving the
    /// cache as it was. The new entry expires after the builder's time to
    /// live or time to idle, if either.
    ///
    /// # Errors
    ///
    /// Returns the pair if `key` holds no live value, or if the value is
    /// too heavy to cache; the latter removes the old value, as
    /// [`Self::insert`] does.
    #[allow(
        unsafe_code,
        reason = "fills a slot it owns, and swaps handles, under the shard lock"
    )]
    pub fn replace(&self, key: K, value: V) -> Result<(), (K, V)> {
        let hash = self.hash(&key);
        let shard = self.shard(hash);
        let weight = self.weighter.weight(&key, &value);
        let Some(compact_weight) = u32::try_from(weight)
            .ok()
            .filter(|weight| *weight <= MAX_WEIGHT && u64::from(*weight) <= shard.limits.weight())
        else {
            self.remove_as(&key, RemovalCause::Replaced);
            return Err((key, value));
        };
        let expires_at = self
            .lifetime()
            .map_or(NEVER_EXPIRES, |ttl| self.deadline(ttl));
        let pin = self.epochs.pin();
        let mut removed = Removed::new();
        let mut now = None;
        // Taken before locking, as inserts take theirs; filled only once a
        // live value is found, and otherwise given back unwritten.
        let (slot, raw) = self.slots.take();
        let mut writer = shard.lock();
        if weight > shard.limits.weight() {
            // A resize lowered the limit since the check above.
            self.remove_outweighed(shard, &mut writer, hash, &key, &pin, &mut removed);
            drop(writer);
            self.slots.give(&[slot]);
            self.after_write(&removed, pin);
            return Err((key, value));
        }
        let found = shard.find(hash, |current| {
            // SAFETY: published in this table while `pin` is held.
            unsafe { entry(&pin, current) }.value().0 == key
        });
        let Some((index, _)) = found.filter(|(_, current)| {
            // SAFETY: as above.
            !self.expired(unsafe { entry(&pin, *current) }, &mut now)
        }) else {
            drop(writer);
            self.slots.give(&[slot]);
            return Err((key, value));
        };
        // Loads list only keys without a live value, but a read of an entry
        // that expires by time to idle checks its deadline before it moves
        // it. One that stalls in between revives an entry that expired, and
        // may be loading, meanwhile.
        if writer.loads() != 0 {
            self.supersede_loads(hash, &key);
        }
        // SAFETY: `take` handed this vacant slot to this caller alone,
        // and nothing reaches it before the exchange publishes it.
        unsafe { fill(slot, (key, value), compact_weight, expires_at) };
        let handle = Handle { raw, slot };
        let previous = shard.handle(shard.bucket(index).exchange(index % SLOTS, raw));
        // SAFETY: the exchange unpublished `previous` while `pin` is held.
        let previous_entry = unsafe { entry(&pin, previous) };
        writer.set_weight(writer.weight() - previous_entry.weight() + weight);
        removed.push(previous, RemovalCause::Replaced);
        while writer.weight() > shard.limits.weight() {
            let Some((victim, cause)) =
                self.evict(shard, &mut writer, &pin, Some(handle), &mut now)
            else {
                break;
            };
            removed.push(victim, cause);
        }
        drop(writer);
        self.after_write(&removed, pin);
        Ok(())
    }
}
