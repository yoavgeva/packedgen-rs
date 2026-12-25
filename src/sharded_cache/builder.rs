//! Configures a cache and sizes its shards, tables, and slab region.

use std::hash::{BuildHasher, Hash};
use std::sync::atomic::{AtomicU64, AtomicUsize};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::DefaultHashBuilder;
use crate::sharded_arena::{Epochs, RetiredSlots, SlotStore};

use super::ShardedCache;
#[cfg(doc)]
use super::ShardedCacheGuard;
use super::bucket::{SLOTS, empty_table};
#[cfg(doc)]
use super::filters::Filters;
use super::flight::FlightLane;
use super::listener::{NoListener, RemovalListener};
use super::shard::{Shard, share, weight_share};
use super::stats::{STAT_STRIPES, StatStripe};
use super::weighter::{UnitWeighter, Weighter};

/// Table slots per entry of capacity: about 80% load when the shard is full.
const SLOTS_PER_ENTRY_NUMERATOR: usize = 5;
const SLOTS_PER_ENTRY_DENOMINATOR: usize = 4;
/// Shards hold at least this many entries, so small caches use fewer shards.
const MIN_SHARD_CAPACITY: usize = 64;
/// Shards past four per thread hold at least this many entries, enough that
/// splitting the cache further leaves hit ratios unchanged.
const WIDE_SHARD_CAPACITY: usize = 256;
/// Main-queue records encode a slot in 24 bits.
pub(super) const MAX_SHARD_SLOTS: usize = 1 << 24;
/// Slab region slots beyond the entry limit, for entries removed but not
/// yet reclaimed: well past what reclamation trails by on one thread, about
/// a hundred while few threads have claimed reader shards.
const REGION_SPARE: usize = 1_024;
/// More region slots per available thread, for each thread's stack of
/// vacant slots and its share of the reclamation backlog.
const REGION_SPARE_PER_THREAD: usize = 256;

/// Probation's default starting share of each shard, in basis points. Each
/// shard then adapts it (see [`Filters`]).
pub(super) const DEFAULT_PROBATION_BPS: u16 = 25;

/// Configures a [`ShardedCache`].
///
/// ```
/// use packedgen::{ShardedCache, ShardedCacheBuilder};
///
/// let cache: ShardedCache<u64, String> = ShardedCache::new(10_000);
/// cache.insert(1, "one".to_owned());
/// assert_eq!(cache.get(&1).as_deref(), Some("one"));
///
/// // Weighted limits, and borrowed reads that pin once for many lookups.
/// let weighted = ShardedCacheBuilder::new(10_000)
///     .max_weight(1 << 20)
///     .weighter(|_key: &u64, value: &String| value.len() as u64)
///     .build();
/// weighted.insert(2, "two".to_owned());
/// let guard = weighted.pin();
/// assert_eq!(guard.get(&2).map(String::as_str), Some("two"));
///
/// // Expiring entries, loaded once however many callers miss together.
/// let sessions: ShardedCache<u64, String> = ShardedCacheBuilder::new(10_000)
///     .time_to_live(std::time::Duration::from_secs(60))
///     .record_stats()
///     .build();
/// let name = sessions.get_or_insert_with(&3, || "three".to_owned());
/// assert_eq!(name, "three");
/// assert_eq!(sessions.stats().misses, 1);
/// ```
#[derive(Clone, Debug)]
pub struct ShardedCacheBuilder<W = UnitWeighter, S = DefaultHashBuilder, L = NoListener> {
    max_entries: usize,
    max_capacity: Option<usize>,
    max_weight: Option<u64>,
    probation_bps: u16,
    shards: Option<usize>,
    time_to_live: Option<Duration>,
    time_to_idle: Option<Duration>,
    record_stats: bool,
    weighter: W,
    hash_builder: S,
    listener: L,
}

impl ShardedCacheBuilder {
    /// Starts a cache holding at most `max_entries` entries. Its table is
    /// allocated when the cache is built, about 8 bytes per entry, so a
    /// limit no allocation can hold aborts the process as any failed
    /// allocation does; there is no unbounded setting.
    ///
    /// The entries take slots of one region, which takes memory as they fill
    /// it and spans at most 16 GiB. A cache whose slots need more keeps the
    /// rest in small chunks allocated as needed, which reads reach more
    /// slowly.
    #[must_use]
    pub fn new(max_entries: usize) -> Self {
        Self {
            max_entries,
            max_capacity: None,
            max_weight: None,
            probation_bps: DEFAULT_PROBATION_BPS,
            shards: None,
            time_to_live: None,
            time_to_idle: None,
            record_stats: false,
            weighter: UnitWeighter,
            hash_builder: DefaultHashBuilder::default(),
            listener: NoListener,
        }
    }
}

impl<W, S, L> ShardedCacheBuilder<W, S, L> {
    /// Also limits the summed weight of the entries; see [`Self::weighter`].
    ///
    /// Each shard holds an equal share of the limit, so a value heavier than
    /// `max_weight` divided by the shard count is never cached: with 256
    /// shards and a 1-GiB limit, one over 4 MiB. Fewer shards, set with
    /// [`Self::shards`], let heavier values in.
    #[must_use]
    pub fn max_weight(mut self, max_weight: u64) -> Self {
        self.max_weight = Some(max_weight);
        self
    }

    /// Lets [`ShardedCache::set_capacity`] raise the entry limit up to
    /// `max_capacity`. Tables are never rebuilt, so the table, the slab
    /// region, the frequency sketches, and the shard count are sized for
    /// `max_capacity` from the start: about 8 bytes of table per reserved
    /// entry beyond the entry limit. The slab region and the sketches take
    /// memory only as the capacity grows into them. Without it, a cache can
    /// shrink and grow back up to the capacity it was built with.
    #[must_use]
    pub fn max_capacity(mut self, max_capacity: usize) -> Self {
        self.max_capacity = Some(max_capacity);
        self
    }

    /// Sets the probationary FIFO's starting share of each shard in basis
    /// points (default 25). Each shard then adapts the share, between one
    /// entry and a quarter of the shard, to the keys it sees return.
    #[must_use]
    pub fn probation_bps(mut self, probation_bps: u16) -> Self {
        self.probation_bps = probation_bps;
        self
    }

    /// Sets the shard count, rounded up to a power of two and capped so each
    /// shard of the [`max_capacity`](Self::max_capacity) holds at least one
    /// entry; an entry limit below the count is raised to it. By default it
    /// is four per available thread, fewer for small caches, and up to
    /// sixteen per thread for caches large enough to give each shard at
    /// least 256 entries, sized for the `max_capacity` but no more than the
    /// entry limit.
    #[must_use]
    pub fn shards(mut self, shards: usize) -> Self {
        // Above the largest power of two, `build` caps the count anyway.
        self.shards = Some(
            shards
                .max(1)
                .checked_next_power_of_two()
                .unwrap_or(1 << (usize::BITS - 1)),
        );
        self
    }

    /// Expires entries `time_to_live` after [`ShardedCache::insert`] stores
    /// them. Deadlines are kept in 100 ms ticks, so an entry stays readable
    /// for its time to live and at most one tick more. The tick clock spans
    /// about 6.8 years from the cache's construction; after that, every
    /// entry with a deadline reads as expired.
    #[must_use]
    pub fn time_to_live(mut self, time_to_live: Duration) -> Self {
        self.time_to_live = Some(time_to_live);
        self
    }

    /// Expires entries `time_to_idle` after they were last written or read.
    ///
    /// Reads that mark entries, such as [`ShardedCache::get`] and
    /// [`ShardedCacheGuard::get`], move a live entry's deadline later, to
    /// `time_to_idle` after the read; [`ShardedCache::peek`],
    /// [`ShardedCache::contains_key`], and iteration do not. A read never
    /// moves a deadline earlier, so an entry inserted with
    /// [`ShardedCache::insert_with_ttl`] expires at the later of its own
    /// deadline and `time_to_idle` after its last read. Deadlines are kept
    /// in 100 ms ticks, as for [`Self::time_to_live`].
    #[must_use]
    pub fn time_to_idle(mut self, time_to_idle: Duration) -> Self {
        self.time_to_idle = Some(time_to_idle);
        self
    }

    /// Counts hits and misses for [`ShardedCache::stats`]. Each counted read
    /// adds an uncontended atomic increment. [`ShardedCache::get`],
    /// [`ShardedCacheGuard::get`], and each call of the `get_or_insert` and
    /// `get_value_or_guard` families count one read; [`ShardedCache::peek`],
    /// [`ShardedCache::contains_key`], and iteration do not.
    #[must_use]
    pub fn record_stats(mut self) -> Self {
        self.record_stats = true;
        self
    }

    /// Weighs entries with `weighter`.
    #[must_use]
    pub fn weighter<W2>(self, weighter: W2) -> ShardedCacheBuilder<W2, S, L> {
        ShardedCacheBuilder {
            max_entries: self.max_entries,
            max_capacity: self.max_capacity,
            max_weight: self.max_weight,
            probation_bps: self.probation_bps,
            shards: self.shards,
            time_to_live: self.time_to_live,
            time_to_idle: self.time_to_idle,
            record_stats: self.record_stats,
            weighter,
            hash_builder: self.hash_builder,
            listener: self.listener,
        }
    }

    /// Hashes keys with `hash_builder`.
    ///
    /// The hashes must vary in bits 32 to 39, which lookups compare before
    /// any key. With a hasher that leaves them alike for all keys, such as
    /// one whose hashes have 32 bits, the cache stays correct, but each
    /// lookup compares the key with every one in its buckets.
    #[must_use]
    pub fn hasher<S2>(self, hash_builder: S2) -> ShardedCacheBuilder<W, S2, L> {
        ShardedCacheBuilder {
            max_entries: self.max_entries,
            max_capacity: self.max_capacity,
            max_weight: self.max_weight,
            probation_bps: self.probation_bps,
            shards: self.shards,
            time_to_live: self.time_to_live,
            time_to_idle: self.time_to_idle,
            record_stats: self.record_stats,
            weighter: self.weighter,
            hash_builder,
            listener: self.listener,
        }
    }

    /// Calls `listener` for every entry that leaves the cache; see
    /// [`RemovalListener`].
    #[must_use]
    pub fn removal_listener<L2>(self, listener: L2) -> ShardedCacheBuilder<W, S, L2> {
        ShardedCacheBuilder {
            max_entries: self.max_entries,
            max_capacity: self.max_capacity,
            max_weight: self.max_weight,
            probation_bps: self.probation_bps,
            shards: self.shards,
            time_to_live: self.time_to_live,
            time_to_idle: self.time_to_idle,
            record_stats: self.record_stats,
            weighter: self.weighter,
            hash_builder: self.hash_builder,
            listener,
        }
    }

    /// Builds the cache.
    ///
    /// # Panics
    ///
    /// Panics if one shard would need 2^32 or more table slots, or if both
    /// a time to live and a time to idle are set: an entry keeps one
    /// deadline.
    #[must_use]
    pub fn build<K, V>(self) -> ShardedCache<K, V, W, S, L>
    where
        K: Hash + Eq,
        W: Weighter<K, V>,
        S: BuildHasher,
        L: RemovalListener<K, V>,
    {
        assert!(
            self.time_to_live.is_none() || self.time_to_idle.is_none(),
            "a cache expires entries after a time to live or a time to idle, not both"
        );
        let max_entries = self.max_entries.max(1);
        // Tables, the region, and the shard count are sized for the reserve.
        let reserve = self.max_capacity.unwrap_or(0).max(max_entries);
        let parallelism = std::thread::available_parallelism().map_or(1, usize::from);
        // The default count, sized for the reserve, keeps the entry limit:
        // each shard holds at least one entry.
        let shards = self
            .shards
            .unwrap_or_else(|| default_shards(reserve, parallelism).min(1 << max_entries.ilog2()));
        // Every shard holds an entry: a shard with none would admit one.
        let most = 1 << reserve.ilog2();
        // Main-queue records hold a slot in 24 bits.
        let mut shards = shards.min(most);
        while (reserve / shards).saturating_mul(SLOTS_PER_ENTRY_NUMERATOR)
            / SLOTS_PER_ENTRY_DENOMINATOR
            >= MAX_SHARD_SLOTS - SLOTS
        {
            shards *= 2;
        }
        let max_entries = max_entries.max(shards);
        let max_weight = self.max_weight.unwrap_or(u64::MAX);
        let shard_reserve = reserve.div_ceil(shards);
        // Shards share one bucket count, sized for the largest share.
        let shard_slots = (shard_reserve * SLOTS_PER_ENTRY_NUMERATOR)
            .div_ceil(SLOTS_PER_ENTRY_DENOMINATOR)
            .max(SLOTS * 2);
        let shard_buckets = shard_slots.div_ceil(SLOTS);
        assert!(
            u32::try_from(shard_buckets * SLOTS).is_ok(),
            "a shard holds fewer than 2^32 slots"
        );
        ShardedCache {
            shards: (0..shards)
                .map(|index| {
                    Shard::new(
                        share(max_entries, shards, index),
                        shard_reserve,
                        weight_share(max_weight, shards, index),
                        self.probation_bps,
                    )
                })
                .collect(),
            table: empty_table(shards * shard_buckets),
            shard_buckets,
            shard_shift: u64::BITS - shards.trailing_zeros(),
            epochs: Epochs::new(),
            retired: RetiredSlots::new(),
            slots: SlotStore::new(
                reserve
                    .saturating_add(REGION_SPARE)
                    .saturating_add(REGION_SPARE_PER_THREAD.saturating_mul(parallelism)),
            ),
            weighter: self.weighter,
            hash_builder: self.hash_builder,
            listener: self.listener,
            flights: (0..shards)
                .map(|_| FlightLane(Mutex::new(Vec::new())))
                .collect(),
            stats: self
                .record_stats
                .then(|| (0..STAT_STRIPES).map(|_| StatStripe::default()).collect()),
            started: Instant::now(),
            time_to_live: self.time_to_live,
            time_to_idle: self.time_to_idle,
            capacity: AtomicUsize::new(max_entries),
            max_capacity: reserve,
            max_weight: AtomicU64::new(max_weight),
            resizes: Mutex::new(0),
            #[cfg(test)]
            clock_skew_nanos: AtomicU64::new(0),
        }
    }
}

/// The default shard count for `max_entries` on `parallelism` threads: four
/// shards per thread, fewer for small caches, and up to sixteen per thread
/// for caches large enough to give each at least `WIDE_SHARD_CAPACITY`
/// entries. Writers of different keys then rarely wait on one shard's lock.
pub(super) fn default_shards(max_entries: usize, parallelism: usize) -> usize {
    let narrow = (parallelism * 4).next_power_of_two().min(
        (max_entries / MIN_SHARD_CAPACITY)
            .max(1)
            .next_power_of_two(),
    );
    let wide_limit = max_entries / WIDE_SHARD_CAPACITY;
    if wide_limit == 0 {
        return narrow;
    }
    let wide = (parallelism * 16)
        .next_power_of_two()
        .min(1 << wide_limit.ilog2());
    narrow.max(wide)
}
