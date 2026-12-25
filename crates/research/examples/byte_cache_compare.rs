//! Speed of `packedgen-bytes`, `ShardedCache`, and `quick_cache` as a store
//! would use them: 24-byte keys, byte values, and every read copies its value
//! into the caller's buffer. Each cache is used through its fastest calls: reads
//! that borrow the value where they can, and overwrites in place.
//!
//! Usage: `byte_cache_compare THREADS VALUE_BYTES ENTRIES [WORKLOAD...]`
//!
//! All three have room for the same number of entries. Each repetition builds
//! and fills every cache anew, one after the other, and measures it for 600
//! ms. The table shows the median of five repetitions, in million operations
//! per second.
//!
//! - `hit`, `miss`: reads of keys that are all present, or all absent.
//! - `upsert`: overwrites of keys that are present, with values of one size.
//! - `mixed`: nine reads that hit for each overwrite.
//! - `churn`: inserts of new keys into a full cache.
//! - `zipf`: reads that follow a Zipf distribution over ten times as many keys
//!   as fit, with an insert after each miss.

#![allow(
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    missing_docs
)]

use std::hint::black_box;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use packedgen::ShardedCache;
use packedgen_bytes::{ByteCache, ByteCacheBuilder, Options};
use quick_cache::sync::{Cache as QuickCache, EntryAction, EntryResult};

/// The caches that keep each key and value in an allocation of its own get
/// one of the fastest allocators.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

const WORKLOADS: [&str; 6] = ["hit", "miss", "upsert", "mixed", "churn", "zipf"];
const REPETITIONS: usize = 5;
const PERIOD: Duration = Duration::from_millis(600);
const ABSENT: u64 = 1 << 50;
const FRESH: u64 = 1 << 40;

type Key = [u8; 24];
type General = ShardedCache<Box<[u8]>, Box<[u8]>>;
type Quick = QuickCache<Vec<u8>, Arc<[u8]>>;

trait Store: Sync {
    fn read(&self, key: &Key, out: &mut Vec<u8>) -> bool;
    /// Writes a key that is probably absent.
    fn write(&self, key: &Key, value: &[u8]);
    /// Writes a key that is probably present.
    fn overwrite(&self, key: &Key, value: &[u8]) {
        self.write(key, value);
    }
}

impl Store for ByteCache {
    fn read(&self, key: &Key, out: &mut Vec<u8>) -> bool {
        self.get(key, 0, out).is_hit()
    }

    fn write(&self, key: &Key, value: &[u8]) {
        black_box(self.insert(key, value, Options::default()));
    }
}

fn copied(value: Option<&[u8]>, out: &mut Vec<u8>) -> bool {
    value.is_some_and(|value| {
        out.clear();
        out.extend_from_slice(value);
        true
    })
}

impl Store for General {
    /// Borrows the value from a guard, which is faster than counting it.
    fn read(&self, key: &Key, out: &mut Vec<u8>) -> bool {
        copied(self.pin().get(&key[..]).map(|value| &value[..]), out)
    }

    fn write(&self, key: &Key, value: &[u8]) {
        self.insert(key[..].into(), value.into());
    }
}

impl Store for Quick {
    fn read(&self, key: &Key, out: &mut Vec<u8>) -> bool {
        copied(self.get(&key[..]).as_deref(), out)
    }

    fn write(&self, key: &Key, value: &[u8]) {
        self.insert(key[..].into(), value.into());
    }

    /// Copies into the old value, which allocates nothing.
    fn overwrite(&self, key: &Key, value: &[u8]) {
        let found = self.entry(&key[..], None, |_, old| {
            match Arc::get_mut(old) {
                Some(old) if old.len() == value.len() => old.copy_from_slice(value),
                _ => *old = value.into(),
            }
            EntryAction::Retain(())
        });
        if let EntryResult::Vacant(guard) = found {
            drop(guard.insert(value.into()));
        }
    }
}

/// A byte cache with room for `entries` of the entries that this compares.
fn byte_cache(entries: usize, value: usize) -> ByteCache {
    let entry = 24 + value.next_multiple_of(8) + 26;
    ByteCacheBuilder::new(entries * entry * 103 / 100)
        .average_entry(24 + value)
        .build()
        .expect("room for the cache")
}

fn key(id: u64) -> Key {
    let mut key = *b"user:-:-0123456789abcdef";
    key[8..16].copy_from_slice(&id.to_le_bytes());
    key[16..].copy_from_slice(&id.wrapping_mul(0x9e37_79b9_7f4a_7c15).to_le_bytes());
    key
}

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mixed = (self.0 ^ self.0 >> 30).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let mixed = (mixed ^ mixed >> 27).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ mixed >> 31
    }
}

/// Four million keys of a Zipf distribution with exponent 0.99, in an order
/// that has nothing to do with their rank.
fn zipf(keys: usize) -> Vec<u32> {
    let mut total = 0.0;
    let mut sums = Vec::with_capacity(keys);
    for rank in 1..=keys {
        total += (rank as f64).powf(-0.99);
        sums.push(total);
    }
    let mut random = Random(9);
    let mut draw = || {
        let point = (random.next() >> 11) as f64 / (1_u64 << 53) as f64 * total;
        let rank = sums.partition_point(|sum| *sum < point) as u64;
        (rank.wrapping_mul(0x9e37_79b9_7f4a_7c15) % keys as u64) as u32
    };
    (0..1 << 22).map(|_| draw()).collect()
}

struct Case<'a> {
    workload: &'a str,
    entries: usize,
    threads: usize,
    value: Vec<u8>,
    trace: Vec<u32>,
}

impl Case<'_> {
    fn fill(&self, store: &impl Store) {
        let full = matches!(self.workload, "churn" | "zipf");
        let keys = if full {
            self.entries * 5 / 4
        } else {
            self.present()
        };
        for id in 0..keys as u64 {
            store.write(&key(id), &self.value);
        }
    }

    /// The keys that are written and read, few enough that nearly all stay. A
    /// shard that gets more keys than the others fills up first.
    fn present(&self) -> usize {
        self.entries * 9 / 10
    }

    fn check(&self, store: &impl Store) {
        let mut out = Vec::new();
        let keys = 0..self.present() as u64;
        let absent = keys.filter(|id| !store.read(&key(*id), &mut out)).count();
        let all = matches!(self.workload, "churn" | "zipf") || absent * 1_000 < self.present();
        assert!(all, "{absent} of the keys are absent");
    }

    /// Runs the workload until the time is up, and returns its operations.
    fn run(&self, store: &impl Store, thread: usize, start: &Barrier) -> usize {
        let mut random = Random(77 + thread as u64 * 7_919);
        let mut out = Vec::with_capacity(self.value.len() + 8);
        let mut trace = self.trace.iter().cycle();
        for _ in 0..random.next() as usize % self.trace.len().max(1) {
            trace.next();
        }
        let present = self.present() as u64;
        let first = FRESH | (thread as u64) << 32;
        let mut done = 0;
        start.wait();
        let began = Instant::now();
        while began.elapsed() < PERIOD {
            for step in done..done + 256 {
                let any = random.next() % present;
                match self.workload {
                    "hit" => _ = black_box(store.read(&key(any), &mut out)),
                    "miss" => _ = black_box(store.read(&key(ABSENT | any), &mut out)),
                    "mixed" if step % 10 != 0 => _ = black_box(store.read(&key(any), &mut out)),
                    "upsert" | "mixed" => store.overwrite(&key(any), &self.value),
                    "churn" => store.write(&key(first + step as u64), &self.value),
                    _ => {
                        let key = key(trace.next().map_or(0, |id| u64::from(*id)));
                        if !store.read(&key, &mut out) {
                            store.write(&key, &self.value);
                        }
                    }
                }
                black_box(&out);
            }
            done += 256;
        }
        done
    }

    /// Million operations per second of all threads together.
    fn measure(&self, store: &impl Store) -> f64 {
        self.fill(store);
        self.check(store);
        let start = Barrier::new(self.threads);
        let done: usize = thread::scope(|scope| {
            let start = &start;
            let run = |thread| scope.spawn(move || self.run(store, thread, start));
            let threads: Vec<_> = (0..self.threads).map(run).collect();
            let done = threads.into_iter().map(thread::ScopedJoinHandle::join);
            done.map(|done| done.expect("a thread's operations")).sum()
        });
        done as f64 / PERIOD.as_secs_f64() / 1e6
    }

    fn compare(&self) {
        let mut speeds = [const { Vec::new() }; 3];
        for _ in 0..REPETITIONS {
            speeds[0].push(self.measure(&byte_cache(self.entries, self.value.len())));
            speeds[1].push(self.measure(&General::new(self.entries)));
            speeds[2].push(self.measure(&Quick::new(self.entries)));
        }
        let [bytes, general, quick] = speeds.map(|mut speeds| {
            speeds.sort_by(f64::total_cmp);
            speeds[REPETITIONS / 2]
        });
        println!(
            "{:8} {bytes:8.1} {general:8.1} {quick:8.1} {:+7.0}% {:+7.0}%",
            self.workload,
            (bytes / general - 1.0) * 100.0,
            (bytes / quick - 1.0) * 100.0,
        );
    }
}

fn main() {
    let mut arguments = std::env::args().skip(1);
    let mut number = |name: &str| -> usize {
        let argument = arguments.next().expect(name);
        argument.parse().expect(name)
    };
    let threads = number("the threads");
    let value = number("the bytes of a value");
    let entries = number("the entries");
    let chosen: Vec<_> = arguments.collect();
    println!("{threads} threads, {value}-byte values, {entries} entries");
    println!("workload    bytes  sharded    quick  vs sharded, quick");
    for workload in WORKLOADS {
        if !chosen.is_empty() && !chosen.iter().any(|name| name == workload) {
            continue;
        }
        let trace = if workload == "zipf" {
            zipf(entries * 10)
        } else {
            Vec::new()
        };
        let value = vec![7; value];
        let case = Case {
            workload,
            entries,
            threads,
            value,
            trace,
        };
        case.compare();
    }
}
