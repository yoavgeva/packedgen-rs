//! Choosing and removing the entries that leave a full shard.

use std::hash::{BuildHasher, Hash};
use std::sync::atomic::Ordering;

use crate::sharded_arena::EpochPin;

use super::ShardedCache;
use super::bucket::SLOTS;
use super::entry::{Handle, entry};
use super::listener::{RemovalCause, RemovalListener};
use super::shard::ShardView;
use super::weighter::Weighter;
use super::writer::{LockedShard, Probationary};

impl<K, V, W, S, L> ShardedCache<K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    /// Sweeps the main area, a CLOCK in the order keys entered it, to its
    /// next victim: records of keys since removed drop out, and a read key
    /// loses one access mark, which the sketch counts, and goes to the back.
    /// Leaves the victim's record at the front and returns its slot and
    /// handle, or `None` if the queue is empty or readers kept marking
    /// every key it holds.
    #[allow(
        unsafe_code,
        reason = "dereferences handles published in this shard while `pin` is held"
    )]
    fn main_victim(
        &self,
        shard: ShardView<'_, (K, V)>,
        writer: &mut LockedShard<'_>,
        pin: &EpochPin<'_>,
        protected: Option<Handle<(K, V)>>,
        now: &mut Option<u64>,
    ) -> Option<(usize, u32)> {
        let mut budget = 3 * writer.main.len();
        while budget > 0 {
            budget -= 1;
            let record = writer.main.front()?;
            let Some(slot) = shard.live_record(record) else {
                writer.main.pop_front();
                continue;
            };
            let raw = shard.bucket(slot).handles[slot % SLOTS].load(Ordering::Relaxed);
            if protected.is_some_and(|protected| protected.raw == raw) {
                writer.main.pop_front();
                writer.main.push_back(record);
                continue;
            }
            // SAFETY: the shard lock keeps this published handle in the table.
            let entry = unsafe { entry(pin, shard.handle(raw)) };
            if !self.expired(entry, now) && entry.take_accessed() {
                writer.harvest(self.hash(&entry.value().0));
                writer.main.pop_front();
                writer.main.push_back(record);
                continue;
            }
            return Some((slot, raw));
        }
        None
    }

    /// Removes one entry from a shard over its limits: an unread or expired
    /// probationary key first, unless the sketch counts it well above the
    /// keys the main area evicts, when it joins them instead; otherwise the
    /// next unread or expired key under the CLOCK. Never removes `protected`.
    #[allow(
        unsafe_code,
        reason = "dereferences handles published in this shard while `pin` is held"
    )]
    pub(super) fn evict(
        &self,
        shard: ShardView<'_, (K, V)>,
        writer: &mut LockedShard<'_>,
        pin: &EpochPin<'_>,
        protected: Option<Handle<(K, V)>>,
        now: &mut Option<u64>,
    ) -> Option<(Handle<(K, V)>, RemovalCause)> {
        while writer.probation.len() > writer.filters.probation_target() {
            let Probationary {
                record,
                hash,
                count,
                ..
            } = writer
                .probation
                .pop_front()
                .expect("probation is above its target");
            let Some(slot) = shard.live_record(record) else {
                // Removed, or moved to its other bucket, since enrolling.
                continue;
            };
            let raw = shard.bucket(slot).handles[slot % SLOTS].load(Ordering::Relaxed);
            if protected.is_some_and(|protected| protected.raw == raw) {
                // The entry being written keeps its only record: it joins
                // the main area, as the main area keeps it below.
                writer.enter_main(shard, record);
                continue;
            }
            // SAFETY: the shard lock keeps this published handle in the table.
            let entry = unsafe { entry(pin, shard.handle(raw)) };
            let expired = self.expired(entry, now);
            if !expired && entry.take_accessed() {
                // Read during probation: it joins the main area.
                writer.enter_main(shard, record);
                continue;
            }
            if !expired && writer.outcounts_victims(count) {
                // Missed more often than the keys the main area evicts, it
                // joins them, and the main area evicts in its place.
                writer.enter_main(shard, record);
                continue;
            }
            let removed = shard.clear(slot);
            if !expired {
                writer.filters.remember_probationary(u64::from(hash));
            }
            return Some((removed, writer.evicted(entry.weight(), expired)));
        }
        writer.settle_counts();
        if let Some((slot, raw)) = self.main_victim(shard, writer, pin, protected, now) {
            writer.main.pop_front();
            // SAFETY: the shard lock keeps this published handle in the table.
            let entry = unsafe { entry(pin, shard.handle(raw)) };
            let expired = self.expired(entry, now);
            let hash = self.hash(&entry.value().0);
            writer.leave_victim(hash);
            let removed = shard.clear(slot);
            if !expired {
                writer.filters.remember_main(hash);
            }
            return Some((removed, writer.evicted(entry.weight(), expired)));
        }
        // Keys the queue does not hold, or readers re-marking every queued
        // key, fall back to a CLOCK over the table's slots.
        let slots = shard.buckets.len() * SLOTS;
        // Each pass takes one access mark from every entry, and entries hold
        // at most two, so the third pass finds an unread victim unless
        // readers keep marking; it then evicts regardless.
        for step in 0..3 * slots {
            let slot = writer.hand;
            writer.hand = if slot + 1 == slots { 0 } else { slot + 1 };
            let raw = shard.bucket(slot).handles[slot % SLOTS].load(Ordering::Relaxed);
            if raw == 0 || protected.is_some_and(|protected| protected.raw == raw) {
                continue;
            }
            // SAFETY: the shard lock keeps this published handle in the table.
            let entry = unsafe { entry(pin, shard.handle(raw)) };
            let expired = self.expired(entry, now);
            if !expired && entry.take_accessed() && step < 2 * slots {
                continue;
            }
            let hash = self.hash(&entry.value().0);
            let removed = shard.clear(slot);
            if !expired {
                writer.filters.remember_main(hash);
            }
            return Some((removed, writer.evicted(entry.weight(), expired)));
        }
        None
    }

    /// Removes an expired entry, or else the first unread one, sweeping
    /// access marks, from the two buckets `hash` may occupy. Used only when
    /// both are full.
    #[allow(
        unsafe_code,
        reason = "dereferences handles published in this shard while `pin` is held"
    )]
    pub(super) fn evict_candidate(
        &self,
        shard: ShardView<'_, (K, V)>,
        writer: &mut LockedShard<'_>,
        pin: &EpochPin<'_>,
        hash: u64,
        now: &mut Option<u64>,
    ) -> (Handle<(K, V)>, RemovalCause) {
        let (home, alternate) = shard.candidates(hash);
        let slots = [home, alternate].map(|bucket| bucket * SLOTS);
        // The first pass takes an expired entry. Entries hold at most two
        // access marks, so the next two passes find an unread one unless
        // readers keep marking; the last then takes the first entry.
        for pass in 0..4 {
            for slot in slots.iter().flat_map(|first| *first..*first + SLOTS) {
                let raw = shard.bucket(slot).handles[slot % SLOTS].load(Ordering::Relaxed);
                debug_assert_ne!(raw, 0, "both candidate buckets are full");
                // SAFETY: the shard lock keeps this published handle in the table.
                let entry = unsafe { entry(pin, shard.handle(raw)) };
                let expired = self.expired(entry, now);
                let keep = match pass {
                    0 => !expired,
                    1 | 2 => entry.take_accessed(),
                    _ => false,
                };
                if keep {
                    continue;
                }
                let cause = writer.evicted(entry.weight(), expired);
                return (shard.clear(slot), cause);
            }
        }
        unreachable!("the last pass evicts its first slot")
    }
}
