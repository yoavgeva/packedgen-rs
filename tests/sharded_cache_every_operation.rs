//! Every `ShardedCache` operation from eight threads at once: writes,
//! batches, replacements, removals, the three loaders, placeholder guards,
//! pinned and cloned reads, iteration, `retain`, partial drains, clears,
//! resizes, and `maintain`. Each value names its key, and each read checks
//! it; afterwards the entry and weight bounds hold, the live values are the
//! resident ones, and a clear leaves none.
//!
//! It runs for `PACKEDGEN_EVERY_OPERATION_SECONDS` per seed, one second by
//! default. Keep a single test in this binary: it counts every live value.

use std::error::Error;
use std::future::Future;
use std::num::TryFromIntError;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::{Duration, Instant};

use packedgen::{
    GuardResult, RemovalCause, RemovalListener, ShardedCache, ShardedCacheBuilder, Weighter,
};

static LIVE: AtomicU64 = AtomicU64::new(0);

/// A value that names its key and counts itself among the live values.
struct Tracked {
    key: u64,
    id: u64,
}

impl Tracked {
    fn new(key: u64, id: u64) -> Self {
        LIVE.fetch_add(1, Ordering::Relaxed);
        Self { key, id }
    }
}

impl Clone for Tracked {
    fn clone(&self) -> Self {
        Self::new(self.key, self.id)
    }
}

impl Drop for Tracked {
    fn drop(&mut self) {
        LIVE.fetch_sub(1, Ordering::Relaxed);
    }
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }
}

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
        thread::park_timeout(Duration::from_millis(1));
    }
}

const KEYS: u64 = 3_000;

/// One thread of a run, which performs one random operation at a time and
/// checks every value it reads.
struct Worker<'run, W, L> {
    cache: &'run Cache<W, L>,
    next_id: &'run AtomicU64,
    misplaced: &'run AtomicBool,
    rng: Rng,
}

type Cache<W, L> = ShardedCache<u64, Tracked, W, packedgen::DefaultHashBuilder, L>;

impl<W, L> Worker<'_, W, L>
where
    W: Weighter<u64, Tracked>,
    L: RemovalListener<u64, Tracked>,
{
    fn check(&self, key: u64, value: &Tracked) {
        if value.key != key {
            self.misplaced.store(true, Ordering::Relaxed);
        }
    }

    fn run(&mut self, until: Instant) -> Result<(), TryFromIntError> {
        while Instant::now() < until {
            for _ in 0..64 {
                self.step()?;
            }
        }
        Ok(())
    }

    fn step(&mut self) -> Result<(), TryFromIntError> {
        let key = self.rng.below(KEYS);
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        match self.rng.below(100) {
            operation @ 0..=39 => self.write(operation, key, id),
            operation @ 40..=64 => self.read(operation, key),
            operation @ 65..=85 => self.load(operation, key, id),
            operation @ 86..=94 => self.scan(operation, key),
            operation => self.manage(operation)?,
        }
        Ok(())
    }

    fn write(&mut self, operation: u64, key: u64, id: u64) {
        let cache = self.cache;
        match operation {
            0..=19 => {
                cache.insert(key, Tracked::new(key, id));
            }
            20..=22 => {
                let ttl = Duration::from_millis(self.rng.below(3));
                cache.insert_with_ttl(key, Tracked::new(key, id), ttl);
            }
            23..=25 => {
                cache.insert_many((0..4).map(|step| {
                    let key = (key + step * 7) % KEYS;
                    (key, Tracked::new(key, id))
                }));
            }
            26..=30 => {
                if let Err((absent, value)) = cache.replace(key, Tracked::new(key, id)) {
                    self.check(absent, &value);
                }
            }
            31..=36 => {
                cache.remove(&key);
            }
            _ => {
                cache.remove_if(&key, |value| value.id % 2 == 0);
            }
        }
    }

    fn read(&self, operation: u64, key: u64) {
        if operation <= 59 {
            if let Some(value) = self.cache.get(&key) {
                self.check(key, &value);
            }
            return;
        }
        if let Some(value) = self.cache.peek(&key) {
            self.check(key, &value);
        }
        self.cache.contains_key(&key);
    }

    fn load(&self, operation: u64, key: u64, id: u64) {
        let cache = self.cache;
        match operation {
            65..=72 => {
                let value = cache.get_or_insert_with(&key, || Tracked::new(key, id));
                self.check(key, &value);
            }
            73..=74 => {
                let load = || match id % 2 {
                    0 => Ok(Tracked::new(key, id)),
                    _ => Err(()),
                };
                if let Ok(value) = cache.get_or_try_insert_with(&key, load) {
                    self.check(key, &value);
                }
            }
            75..=79 => match cache.get_value_or_guard(&key, Some(Duration::from_micros(200))) {
                GuardResult::Value(value) => self.check(key, &value),
                GuardResult::Guard(guard) if !id.is_multiple_of(3) => {
                    guard.insert(Tracked::new(key, id));
                }
                GuardResult::Guard(_) | GuardResult::Timeout => {}
            },
            80..=83 => {
                let load = cache.get_or_insert_async(&key, async { Tracked::new(key, id) });
                self.check(key, &block_on(load));
            }
            _ => match block_on(cache.get_value_or_guard_async(&key)) {
                Ok(value) => self.check(key, &value),
                Err(guard) => {
                    guard.insert(Tracked::new(key, id));
                }
            },
        }
    }

    fn scan(&self, operation: u64, key: u64) {
        match operation {
            86..=89 => {
                let guard = self.cache.pin();
                if let Some(value) = guard.get(&key) {
                    self.check(key, value);
                }
                for (key, value) in guard.iter().take(8) {
                    self.check(*key, value);
                }
            }
            90..=92 => {
                for (key, value) in self.cache.iter().take(16) {
                    self.check(key, &value);
                }
            }
            93 => self.cache.retain(|key, value| {
                self.check(*key, value);
                value.id % 5 != 0
            }),
            _ => {
                for (key, value) in self.cache.drain().take(3) {
                    self.check(key, &value);
                }
            }
        }
    }

    fn manage(&mut self, operation: u64) -> Result<(), TryFromIntError> {
        match operation {
            95 => {
                if self.rng.below(20) == 0 {
                    self.cache.clear();
                }
            }
            96 => {
                if self.rng.below(10) == 0 {
                    let capacity = 64 + self.rng.below(1_984);
                    self.cache.set_capacity(usize::try_from(capacity)?);
                }
            }
            97 => {
                if self.rng.below(10) == 0 {
                    self.cache.set_max_weight(200 + self.rng.below(3_000));
                }
            }
            _ => self.cache.maintain(),
        }
        Ok(())
    }
}

fn run(seed: u64, duration: Duration) -> Result<(), Box<dyn Error>> {
    let misplaced = Arc::new(AtomicBool::new(false));
    let cache = {
        let misplaced = Arc::clone(&misplaced);
        ShardedCacheBuilder::new(512)
            .max_capacity(2_048)
            .shards(8)
            .weighter(|_key: &u64, value: &Tracked| 1 + value.id % 3)
            .max_weight(1_500)
            .removal_listener(move |key: &u64, value: &Tracked, _cause: RemovalCause| {
                if *key != value.key {
                    misplaced.store(true, Ordering::Relaxed);
                }
            })
            .build::<u64, Tracked>()
    };
    let next_id = AtomicU64::new(1);
    let until = Instant::now() + duration;
    thread::scope(|scope| {
        let workers: Vec<_> = (0..8_u64)
            .map(|worker| {
                let mut worker = Worker {
                    cache: &cache,
                    next_id: &next_id,
                    misplaced: &misplaced,
                    rng: Rng(seed.wrapping_mul(0x9e37_79b9) ^ ((worker + 1) * 0x1234_5677)),
                };
                scope.spawn(move || worker.run(until))
            })
            .collect();
        for worker in workers {
            worker.join().map_err(|_| "a worker panicked")??;
        }
        Ok::<_, Box<dyn Error>>(())
    })?;
    assert!(
        !misplaced.load(Ordering::Relaxed),
        "a value under another key (seed {seed})"
    );
    assert!(cache.len() <= cache.capacity());
    assert!(cache.weight() <= cache.max_weight());
    cache.maintain();
    let resident = u64::try_from(cache.len())?;
    assert_eq!(
        LIVE.load(Ordering::Relaxed),
        resident,
        "live values beyond the resident ones (seed {seed})"
    );
    cache.clear();
    cache.maintain();
    assert_eq!(
        LIVE.load(Ordering::Relaxed),
        0,
        "values outlived a clear (seed {seed})"
    );
    Ok(())
}

#[test]
#[cfg_attr(miri, ignore = "eight threads for a second each seed")]
fn every_operation_from_eight_threads_keeps_values_whole_and_dropped_once()
-> Result<(), Box<dyn Error>> {
    let seconds = std::env::var("PACKEDGEN_EVERY_OPERATION_SECONDS")
        .ok()
        .and_then(|seconds| seconds.parse().ok())
        .unwrap_or(1);
    for seed in 1..=2 {
        run(seed, Duration::from_secs(seconds))?;
    }
    Ok(())
}
