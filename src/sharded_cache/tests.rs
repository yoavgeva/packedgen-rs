//! Tests of the cache's behaviour and of the structures it is built from.
//! This file holds what several of them share.

mod async_loading;
mod eviction;
mod expiry;
mod filters;
mod hashing;
mod insert_many;
mod iteration;
mod listener;
mod loading;
mod main_queue;
mod memory;
mod operations;
mod panics;
mod placeholder;
mod placement;
mod prefetching;
mod races;
mod reclamation;
mod remove;
mod replace;
mod resize;
mod retain;
mod shape;
mod sketch;
mod supersede;

use std::collections::VecDeque;
use std::collections::hash_map::DefaultHasher;
use std::convert::Infallible;
use std::error::Error;
use std::hash::{BuildHasher, BuildHasherDefault, Hash, Hasher};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::DefaultHashBuilder;
use crate::sharded_arena::{OVERFLOW_HANDLE, PREFETCHED, STACK_BORROWS, STACK_SEARCHES, Slot};

use super::bucket::{Bucket, META_TAG_HIGH_BITS, SLOTS, WORD_SLOTS, overflow, zero_tag_bytes};
use super::builder::{DEFAULT_PROBATION_BPS, default_shards};
use super::entry::{Handle, entry};
use super::filters::{
    FilterLine, Filters, GHOST_CLEARED_LINES, GHOST_GENERATIONS, PROBATION_GROWTH,
    PROBATION_SHRINKAGE,
};
use super::insert_many::INSERT_MANY_CHUNK;
use super::main_queue::MainQueue;
use super::probes::*;
use super::shard::{Shard, share, weight_share};
use super::sketch::{
    FrequencySketch, SKETCH_AGING_PER_ENTRY, SKETCH_COUNTERS_PER_ENTRY, SketchLine,
};
use super::writer::{MAIN_CLEANUP_CHUNK, REMEMBERED_ADMISSION, ghost_half};
use super::{
    GuardResult, PlaceholderGuard, RemovalCause, RemovalListener, ShardedCache,
    ShardedCacheBuilder, UnitWeighter, Weighter,
};

/// What a test that can fail to set up returns.
type TestResult = Result<(), Box<dyn Error>>;

/// Interpreted and sanitized runs keep the same races, fewer of them.
const STRESS_ROUNDS: u64 = if cfg!(miri) { 300 } else { 40_000 };
/// Miri takes tens of milliseconds per insert, so interpreted runs churn
/// a few capacities' worth of keys instead of many.
const CHURN_SCALE: u64 = if cfg!(miri) { 1 } else { 10 };
/// Times to live are hours long, so even interpreted runs, whose clocks
/// advance with the work they do, expire entries only when a test moves
/// the clock.
const HOUR: Duration = Duration::from_secs(3_600);
const MINUTE: Duration = Duration::from_secs(60);

/// A hasher that sends every key to one shard and one home bucket, so
/// keys chain through overflow.
#[derive(Clone, Default)]
struct Colliding;

struct CollidingHasher(u64);

impl Hasher for CollidingHasher {
    fn finish(&self) -> u64 {
        // Same shard, home bucket and tag for every key.
        0
    }
    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 = self.0.rotate_left(5) ^ u64::from(*byte);
        }
    }
}

impl BuildHasher for Colliding {
    type Hasher = CollidingHasher;
    fn build_hasher(&self) -> CollidingHasher {
        CollidingHasher(0)
    }
}

/// A hasher whose hash is the `u64` key itself, so tests can choose keys
/// by their candidate buckets.
#[derive(Clone, Default)]
struct Identity;

struct IdentityHasher(u64);

impl Hasher for IdentityHasher {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        assert!(bytes.is_empty(), "only `u64` keys");
    }
    fn write_u64(&mut self, key: u64) {
        self.0 = key;
    }
}

impl BuildHasher for Identity {
    type Hasher = IdentityHasher;
    fn build_hasher(&self) -> IdentityHasher {
        IdentityHasher(0)
    }
}

impl<K, V, W, S: BuildHasher, L> ShardedCache<K, V, W, S, L> {
    /// Moves this cache's expiry clock forward.
    fn advance_clock(&self, by: Duration) {
        self.clock_skew_nanos.fetch_add(
            u64::try_from(by.as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }
}

/// Whether `key`'s entry carries an access mark.
fn is_marked(cache: &ShardedCache<u64, u64>, key: u64) -> bool {
    let pin = cache.epochs.pin();
    cache
        .live_entry(&pin, &key, cache.hash(&key))
        .is_some_and(|entry| entry.slot.accessed())
}

/// Waits until exactly `waiters` callers besides the leader wait on the
/// load of `key`.
fn wait_for_waiters(
    cache: &ShardedCache<u64, u64>,
    key: u64,
    waiters: usize,
) -> Result<(), String> {
    let lane = &cache.flights[cache.shard_index(cache.hash(&key))];
    for _ in 0..10_000 {
        let joined = lane
            .0
            .lock()
            .iter()
            .find(|flight| flight.key == key)
            .map(|flight| Arc::strong_count(flight) - 2);
        if joined == Some(waiters) {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(1));
    }
    Err(format!("{waiters} callers never waited on key {key}"))
}

/// Runs `future` on this thread, parking it while the future waits.
fn block_on<F: Future>(future: F) -> F::Output {
    struct Unpark(thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let mut context = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
        thread::park();
    }
}

/// A waker that records being woken.
#[derive(Default)]
struct WakeFlag(std::sync::atomic::AtomicBool);

impl Wake for WakeFlag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

impl WakeFlag {
    fn take(&self) -> bool {
        self.0.swap(false, Ordering::Relaxed)
    }
}

/// Each removal a listener heard, with its cause.
type Heard = Arc<Mutex<Vec<(u64, RemovalCause)>>>;

/// A cache whose removal listener records each key and cause.
fn heard_cache(
    capacity: usize,
) -> (
    ShardedCache<u64, u64, UnitWeighter, DefaultHashBuilder, impl RemovalListener<u64, u64>>,
    Heard,
) {
    let heard = Arc::new(Mutex::new(Vec::new()));
    let cache = ShardedCacheBuilder::new(capacity)
        .removal_listener({
            let heard = Arc::clone(&heard);
            move |key: &u64, _: &u64, cause| heard.lock().push((*key, cause))
        })
        .build::<u64, u64>();
    (cache, heard)
}
