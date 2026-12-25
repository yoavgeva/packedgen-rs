//! A shard: its limits, its lock with the counts kept beside it, and the view
//! of it that carries its buckets.

use std::collections::VecDeque;
use std::marker::PhantomData;
use std::ops::Deref;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use parking_lot::Mutex;

use crate::sharded_arena::SlotDecoder;

use super::bucket::Bucket;
use super::filters::Filters;
use super::main_queue::MainQueue;
#[cfg(test)]
use super::probes::{BEFORE_SHARD_LOCK, SHARD_LOCKS};
use super::sketch::FrequencySketch;
use super::writer::{LockedShard, PendingCounts, ShardWriter};

/// Probation never takes more than this share of its shard, in basis points.
const MAX_PROBATION_BPS: usize = 2_500;

/// A shard's writer state. Its buckets are its stretch of the cache's table,
/// which readers find from the hash without loading the shard. The limits
/// change only when the cache is resized, so their line stays in every
/// core's cache; the writer lock and the state it guards change on every
/// write, so they sit on cache lines of their own.
#[repr(C)]
pub(super) struct Shard<T> {
    pub(super) limits: ShardLimits,
    /// Read-only but for its counters, so it shares the limits' line.
    pub(super) sketch: FrequencySketch,
    pub(super) writer: ShardLock,
    /// Tables publish handles to `Slot<T>`s; the cache's `RetiredSlots` and
    /// `SlotStore` carry the ownership bounds.
    _entries: PhantomData<fn() -> T>,
}

impl<T> Shard<T> {
    /// A shard holding `capacity` entries, with room to grow to `reserve`.
    pub(super) fn new(
        capacity: usize,
        reserve: usize,
        weight_limit: u64,
        probation_bps: u16,
    ) -> Self {
        let limits = ShardLimits::new(capacity, weight_limit);
        let probation_target =
            (capacity * usize::from(probation_bps) / 10_000).clamp(1, limits.probation_max());
        let main = MainQueue::with_capacity(limits.main_limit() + 1);
        Self {
            limits,
            sketch: FrequencySketch::new(capacity, reserve),
            writer: ShardLock {
                len: AtomicUsize::new(0),
                weight: AtomicU64::new(0),
                evictions: AtomicU64::new(0),
                writer: Mutex::new(ShardWriter {
                    probation: VecDeque::new(),
                    filters: Filters::new(capacity, probation_target),
                    main,
                    hand: 0,
                    victim_counts: 0,
                    pending: PendingCounts::default(),
                }),
                expirations: AtomicU64::new(0),
            },
            _entries: PhantomData,
        }
    }

    #[inline]
    pub(super) fn lock(&self) -> LockedShard<'_> {
        self.writer.lock(&self.limits, &self.sketch)
    }
}

/// A shard's limits. Resizes store them under the shard lock, where writers
/// read them; atomics so that resizes can store them through a shared shard.
/// A write also reads the weight limit before it locks, to refuse a heavy
/// value early, so it checks that limit again under the lock.
pub(super) struct ShardLimits {
    capacity: AtomicUsize,
    pub(super) weight: AtomicU64,
    /// The largest probation target the shard adapts to.
    probation_max: AtomicUsize,
    /// The loads listed in the shard's flight lane. Every write reads it
    /// under the shard lock, to supersede its key's load if one is listed,
    /// so it sits on this line, which inserts read anyway and which
    /// changes only as a resize or a load starts or ends.
    loads: AtomicUsize,
    /// Which resize these limits come from: the count of resizes when it
    /// set them. A resize leaves alone a shard that has a later one's.
    resize: AtomicU64,
}

impl ShardLimits {
    fn new(capacity: usize, weight: u64) -> Self {
        let limits = Self {
            capacity: AtomicUsize::new(0),
            weight: AtomicU64::new(weight),
            probation_max: AtomicUsize::new(0),
            loads: AtomicUsize::new(0),
            resize: AtomicU64::new(0),
        };
        limits.set_capacity(capacity);
        limits
    }

    #[inline]
    pub(super) fn capacity(&self) -> usize {
        self.capacity.load(Ordering::Relaxed)
    }

    #[inline]
    pub(super) fn weight(&self) -> u64 {
        self.weight.load(Ordering::Relaxed)
    }

    #[inline]
    pub(super) fn probation_max(&self) -> usize {
        self.probation_max.load(Ordering::Relaxed)
    }

    /// Requires the shard lock.
    #[inline]
    pub(super) fn loads(&self) -> usize {
        self.loads.load(Ordering::Relaxed)
    }

    /// Requires the shard lock.
    pub(super) fn set_loads(&self, loads: usize) {
        self.loads.store(loads, Ordering::Relaxed);
    }

    /// Notes that `resize` sets the limits, unless a later resize has.
    /// Returns whether it does. Requires the shard lock.
    pub(super) fn take_from(&self, resize: u64) -> bool {
        let takes = resize > self.resize.load(Ordering::Relaxed);
        if takes {
            self.resize.store(resize, Ordering::Relaxed);
        }
        takes
    }

    pub(super) fn set_capacity(&self, capacity: usize) {
        self.capacity.store(capacity, Ordering::Relaxed);
        self.probation_max.store(
            (capacity * MAX_PROBATION_BPS / 10_000).max(1),
            Ordering::Relaxed,
        );
    }

    #[inline]
    pub(super) fn main_limit(&self) -> usize {
        let capacity = self.capacity();
        capacity + capacity / 4 + 16
    }
}

/// The writer lock, between the counts writers keep under it. The counts are
/// atomics so that `len`, `weight`, and `stats` read them without the lock.
///
/// Writers' cores take turns with a shard, and each line of its state a write
/// touches moves to the writer's core while it holds the lock. So the counts
/// every write changes share the lock word's line with the probation queue,
/// and the filters and the main queue fill the next line.
#[repr(C, align(128))]
pub(super) struct ShardLock {
    pub(super) len: AtomicUsize,
    pub(super) weight: AtomicU64,
    pub(super) evictions: AtomicU64,
    pub(super) writer: Mutex<ShardWriter>,
    pub(super) expirations: AtomicU64,
}

impl ShardLock {
    #[inline]
    fn lock<'shard>(
        &'shard self,
        limits: &'shard ShardLimits,
        sketch: &'shard FrequencySketch,
    ) -> LockedShard<'shard> {
        #[cfg(test)]
        {
            SHARD_LOCKS.with(|count| count.set(count.get() + 1));
            if let Some(before) = BEFORE_SHARD_LOCK.take() {
                before();
            }
        }
        LockedShard {
            counts: self,
            limits,
            sketch,
            writer: self.writer.lock(),
        }
    }
}

/// A shard with its buckets: everything a write to it touches.
pub(super) struct ShardView<'cache, T> {
    pub(super) state: &'cache Shard<T>,
    pub(super) buckets: &'cache [Bucket],
    pub(super) slots: SlotDecoder<'cache, T>,
}

impl<T> Clone for ShardView<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for ShardView<'_, T> {}

impl<T> Deref for ShardView<'_, T> {
    type Target = Shard<T>;

    #[inline]
    fn deref(&self) -> &Shard<T> {
        self.state
    }
}

/// Shard `index`'s share of `total` over `shards` shards; the first shards
/// take the remainder.
pub(super) fn share(total: usize, shards: usize, index: usize) -> usize {
    total / shards + usize::from(index < total % shards)
}

/// Shard `index`'s share of the weight limit `total`; `u64::MAX`, no limit,
/// for each shard when there is none.
pub(super) fn weight_share(total: u64, shards: usize, index: usize) -> u64 {
    if total == u64::MAX {
        return u64::MAX;
    }
    let (shards, index) = (shards as u64, index as u64);
    total / shards + u64::from(index < total % shards)
}
