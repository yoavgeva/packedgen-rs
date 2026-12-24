//! What a cache counts and the memory it takes.

use std::hash::{BuildHasher, Hash};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::thread_index::thread_index;

use super::ShardedCache;
#[cfg(doc)]
use super::ShardedCacheBuilder;
use super::bucket::Bucket;
use super::filters::FilterLine;
use super::flight::Flight;
use super::listener::RemovalListener;
use super::sketch::SketchLine;
use super::weighter::Weighter;
use super::writer::Probationary;

/// Hit and miss counts spread over this many cache lines, by thread.
pub(super) const STAT_STRIPES: usize = 32;

/// Counts since a [`ShardedCache`] was built; see [`ShardedCache::stats`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ShardedCacheStats {
    /// Reads that found a live value. Counted only with
    /// [`ShardedCacheBuilder::record_stats`].
    pub hits: u64,
    /// Reads that found none. Counted only with
    /// [`ShardedCacheBuilder::record_stats`].
    pub misses: u64,
    /// Entries evicted to stay within the limits.
    pub evictions: u64,
    /// Expired entries removed from the table.
    pub expirations: u64,
}

/// Bytes a [`ShardedCache`]'s own structures use; see
/// [`ShardedCache::memory_used`]. Memory the keys and values own elsewhere,
/// such as a `String`'s buffer, is not counted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ShardedCacheMemory {
    /// The bucket table, allocated in full when the cache is built.
    pub table: usize,
    /// Entry slots handed out so far, holding live entries, removed ones
    /// awaiting reclamation, or nothing while they wait for reuse. Slots
    /// never handed out are not counted: a large slab region's untouched
    /// pages take no memory.
    pub entries: usize,
    /// Each shard's policy state: its filters of evicted keys, the lines of
    /// its frequency sketch its capacity uses, its main queue's ring, and
    /// its probation queue.
    pub policy: usize,
    /// Everything else: the epochs' reader counters, the queues of removed
    /// entries awaiting reclamation, the shards' locks and counters, and the
    /// lanes of loads in progress. The counters and queues take about 33 KB
    /// whatever the capacity (41 KB on Linux, which adds announcement
    /// lines), and each shard about half a kilobyte more.
    pub bookkeeping: usize,
}

impl ShardedCacheMemory {
    /// The sum of the parts.
    #[must_use]
    pub fn total(&self) -> usize {
        self.table + self.entries + self.policy + self.bookkeeping
    }
}

#[derive(Default)]
#[repr(align(128))]
pub(super) struct StatStripe {
    pub(super) hits: AtomicU64,
    pub(super) misses: AtomicU64,
}

/// Counts a read on the calling thread's stripe. Out of line, so caches that
/// do not record statistics keep one predictable branch on their read path.
#[cold]
#[inline(never)]
fn count_read(stripes: &[StatStripe], hit: bool) {
    let stripe = &stripes[thread_index() & (STAT_STRIPES - 1)];
    if hit {
        stripe.hits.fetch_add(1, Ordering::Relaxed);
    } else {
        stripe.misses.fetch_add(1, Ordering::Relaxed);
    }
}

impl<K, V, W, S, L> ShardedCache<K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    /// The number of resident entries, including expired entries eviction
    /// has not reached yet; a weak snapshot under concurrency.
    #[must_use]
    pub fn len(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.writer.len.load(Ordering::Relaxed))
            .sum()
    }

    /// The summed weight of resident entries; a weak snapshot.
    #[must_use]
    pub fn weight(&self) -> u64 {
        self.shards
            .iter()
            .map(|shard| shard.writer.weight.load(Ordering::Relaxed))
            .sum()
    }

    /// Whether the cache holds no entries.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Counts since the cache was built; weak snapshots under concurrency.
    #[must_use]
    pub fn stats(&self) -> ShardedCacheStats {
        let mut stats = ShardedCacheStats::default();
        for stripe in self.stats.iter().flat_map(|stripes| stripes.iter()) {
            stats.hits += stripe.hits.load(Ordering::Relaxed);
            stats.misses += stripe.misses.load(Ordering::Relaxed);
        }
        for shard in &self.shards {
            stats.evictions += shard.writer.evictions.load(Ordering::Relaxed);
            stats.expirations += shard.writer.expirations.load(Ordering::Relaxed);
        }
        stats
    }

    pub(super) fn count(&self, hit: bool) {
        if let Some(stripes) = &self.stats {
            count_read(stripes, hit);
        }
    }

    /// Bytes the cache's own structures use: the table, the entry slots
    /// handed out so far, the shards' policy state, and the bookkeeping
    /// around them. Memory the keys and values own elsewhere is not
    /// counted. Takes each shard's lock, each retired queue's, and each load
    /// lane's in turn.
    pub fn memory_used(&self) -> ShardedCacheMemory {
        let policy = self
            .shards
            .iter()
            .map(|shard| {
                let writer = shard.lock();
                writer.filters.lines.len() * size_of::<FilterLine>()
                    + writer.main.records.len() * size_of::<u32>()
                    + writer.probation.capacity() * size_of::<Probationary>()
                    + shard.sketch.in_use() * size_of::<SketchLine>()
            })
            .sum();
        let flights = self
            .flights
            .iter()
            .map(|lane| lane.0.lock().capacity() * size_of::<Arc<Flight<K, V>>>())
            .sum::<usize>();
        ShardedCacheMemory {
            table: self.table.len() * size_of::<Bucket>(),
            entries: self.slots.bytes_used(),
            policy,
            bookkeeping: size_of_val(&*self.shards)
                + self.epochs.bytes_used()
                + self.retired.bytes_used()
                + size_of_val(&*self.flights)
                + flights
                + self.stats.as_deref().map_or(0, size_of_val),
        }
    }
}
