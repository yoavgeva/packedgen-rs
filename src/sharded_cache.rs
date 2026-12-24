//! A sharded concurrent cache with lock-free reads.
//!
//! Each shard is a fixed table of 64-byte buckets. A bucket holds ten slots:
//! a tag byte per slot and an overflow count in two words, and ten atomic
//! four-byte handles to entries in the cache's epoch-reclaimed slab (see
//! `sharded_arena`). Keys live in the entries, not in the table, and an entry
//! never changes after publication, so a reader compares keys only in memory
//! that its epoch pin keeps alive. Writers can therefore reuse a freed table
//! slot immediately: a reader racing the reuse sees an old or a new handle,
//! both live for its epoch, and checks the key in that entry. Tables are sized
//! once for the shard's capacity and never rebuilt.
//!
//! Writers take their shard's mutex. A shard at its limit evicts in the
//! S3-FIFO style: new keys wait in a small probationary FIFO and leave unless
//! read; keys the ghost filter remembers go straight to the main area, a
//! CLOCK queue in the order keys entered it. Each shard sizes its probation
//! to the keys it sees return, and counts its keys' misses and the main
//! area's reads in a frequency sketch: a key counted more often than the
//! main area's recent victims joins it from probation, and a remembered key
//! counted too rarely waits in probation. Expired entries leave first
//! wherever eviction meets them.

mod bucket;
mod builder;
mod clear;
mod entry;
mod evict;
mod expiry;
mod filters;
mod flight;
mod guard;
mod insert;
mod insert_many;
mod iterate;
mod listener;
mod loading;
mod main_queue;
mod place;
mod placeholder;
#[cfg(test)]
mod probes;
mod read;
mod remove;
mod replace;
mod resize;
mod retire;
mod search;
mod shard;
mod sketch;
mod stats;
mod weighter;
mod writer;
mod zeroed;

#[cfg(test)]
mod model_check;
#[cfg(test)]
mod tests;

pub use builder::ShardedCacheBuilder;
pub use guard::ShardedCacheGuard;
pub use listener::{NoListener, RemovalCause, RemovalListener};
pub use placeholder::{GuardResult, PlaceholderGuard};
pub use stats::{ShardedCacheMemory, ShardedCacheStats};
pub use weighter::{UnitWeighter, Weighter};

use std::hash::{BuildHasher, Hash};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::DefaultHashBuilder;
use crate::sharded_arena::{Epochs, RetiredSlots, SlotStore, drop_value};
use bucket::Bucket;
use flight::FlightLane;
use shard::{Shard, ShardView};
use stats::StatStripe;

/// A bounded concurrent cache with lock-free reads and sharded writers.
///
/// `get` clones the value, so `V` is typically small or an `Arc`; [`Self::pin`]
/// borrows values instead. Limits apply per shard: each holds its share of
/// the entry and weight limits, as in other sharded caches, so a cache can
/// evict a little before it is full overall.
///
/// Keys and values must support concurrent sharing to share the cache:
///
/// ```compile_fail
/// fn assert_sync<T: Sync>() {}
/// assert_sync::<packedgen::ShardedCache<u64, std::cell::Cell<u8>>>();
/// ```
///
/// They must also support transfer between threads:
///
/// ```compile_fail
/// fn assert_send<T: Send>() {}
/// assert_send::<packedgen::ShardedCache<u64, std::rc::Rc<u8>>>();
/// ```
///
/// Such a cache is both:
///
/// ```
/// fn assert_send_sync<T: Send + Sync>() {}
/// assert_send_sync::<packedgen::ShardedCache<u64, String>>();
/// ```
///
/// A pin stays on the thread that took it:
///
/// ```compile_fail
/// fn assert_send<T: Send>(_: &T) {}
/// let cache: packedgen::ShardedCache<u64, u64> = packedgen::ShardedCache::new(10);
/// assert_send(&cache.pin());
/// ```
pub struct ShardedCache<K, V, W = UnitWeighter, S = DefaultHashBuilder, L = NoListener> {
    shards: Box<[Shard<(K, V)>]>,
    /// Every shard's buckets, `shard_buckets` per shard in shard order.
    table: Box<[Bucket]>,
    shard_buckets: usize,
    shard_shift: u32,
    epochs: Epochs,
    /// Unpublished entries awaiting reclamation. Declared before `slots`:
    /// it drops the queued values, and `slots` then frees the chunks.
    retired: RetiredSlots<(K, V)>,
    slots: SlotStore<(K, V)>,
    weighter: W,
    hash_builder: S,
    listener: L,
    /// Loads in progress for `get_or_try_insert_with`, a lane per shard.
    flights: Box<[FlightLane<K, V>]>,
    stats: Option<Box<[StatStripe]>>,
    started: Instant,
    time_to_live: Option<Duration>,
    time_to_idle: Option<Duration>,
    capacity: AtomicUsize,
    /// The most `set_capacity` allows; tables are sized for it.
    max_capacity: usize,
    max_weight: AtomicU64,
    /// Held by `set_capacity` and `set_max_weight`, so each leaves every
    /// shard with its own shares.
    resizing: Mutex<()>,
    #[cfg(test)]
    clock_skew_nanos: AtomicU64,
}

/// Prints the cache's counts and limits, not its entries, so a type holding
/// a cache can derive `Debug` whatever its keys and values are.
impl<K, V, W, S, L> std::fmt::Debug for ShardedCache<K, V, W, S, L> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let max_weight = self.max_weight.load(Ordering::Relaxed);
        f.debug_struct("ShardedCache")
            .field(
                "len",
                &self
                    .shards
                    .iter()
                    .map(|shard| shard.writer.len.load(Ordering::Relaxed))
                    .sum::<usize>(),
            )
            .field(
                "weight",
                &self
                    .shards
                    .iter()
                    .map(|shard| shard.writer.weight.load(Ordering::Relaxed))
                    .sum::<u64>(),
            )
            .field("capacity", &self.capacity.load(Ordering::Relaxed))
            .field(
                "max_weight",
                &(max_weight != u64::MAX).then_some(max_weight),
            )
            .field("shards", &self.shards.len())
            .finish_non_exhaustive()
    }
}

impl<K: Hash + Eq, V> ShardedCache<K, V> {
    /// Creates a cache holding at most `max_entries` entries.
    #[must_use]
    pub fn new(max_entries: usize) -> Self {
        ShardedCacheBuilder::new(max_entries).build()
    }
}

impl<K, V, W, S, L> ShardedCache<K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    /// A multiply spreads every hash bit into the top bits that pick the
    /// shard. Under some seeds the fast hasher's hashes of consecutive
    /// integer keys share their top bits, which then took them all to one
    /// shard. The constant differs from `home`'s, so a shard's keys still
    /// spread over its buckets.
    fn shard_index(&self, hash: u64) -> usize {
        let spread = hash.wrapping_mul(0xd6e8_feb8_6659_fd93);
        // `checked_shr` keeps the single-shard shift of 64 in range.
        let shard = spread.checked_shr(self.shard_shift).unwrap_or(0);
        usize::try_from(shard).expect("a shard index fits usize")
    }

    /// The key's shard, found from the hash without loading the shard.
    #[inline]
    fn shard(&self, hash: u64) -> ShardView<'_, (K, V)> {
        self.view(self.shard_index(hash))
    }

    #[inline]
    fn view(&self, index: usize) -> ShardView<'_, (K, V)> {
        let first = index * self.shard_buckets;
        ShardView {
            state: &self.shards[index],
            buckets: &self.table[first..first + self.shard_buckets],
            slots: self.slots.decoder(),
        }
    }
}

impl<K, V, W, S, L> Drop for ShardedCache<K, V, W, S, L> {
    #[allow(
        unsafe_code,
        reason = "exclusive drop destroys every value still published in the tables"
    )]
    fn drop(&mut self) {
        // Exclusive access: no pin exists, so every published value can be
        // dropped now; the retired queues drop theirs, and the slot store
        // frees the chunks, when their fields drop.
        for bucket in &self.table {
            for handle in &bucket.handles {
                let raw = handle.load(Ordering::Relaxed);
                if raw != 0 {
                    // SAFETY: a published slot holds an initialized value,
                    // each slot is published once, and nothing reaches it
                    // after this exclusive drop.
                    unsafe { drop_value(self.slots.slot(raw)) };
                }
            }
        }
    }
}
