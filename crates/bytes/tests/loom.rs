//! Loom models of the read protocol: every interleaving, up to a bound on
//! preemptions, of readers without a lock and writers with one. They build
//! the shard's own source files over Loom's atomics.

#![allow(dead_code, reason = "the models use only a part of the source files")]

#[path = "../src/batch.rs"]
mod batch;
#[path = "../src/bucket.rs"]
mod bucket;
#[path = "../src/entry.rs"]
mod entry;
#[path = "../src/gaps.rs"]
mod gaps;
#[path = "../src/ghost.rs"]
mod ghost;
#[path = "../src/history.rs"]
mod history;
#[path = "../src/queue.rs"]
mod queue;
#[path = "../src/queues.rs"]
mod queues;
#[path = "../src/ring.rs"]
mod ring;
#[path = "../src/shard.rs"]
mod shard;
#[path = "../src/sketch.rs"]
mod sketch;
#[path = "../src/space.rs"]
mod space;
#[path = "../src/table.rs"]
mod table;
#[path = "../src/types.rs"]
mod types;
#[path = "../src/words.rs"]
mod words;
#[path = "../src/writer.rs"]
mod writer;

/// Loom's atomics and lock, in the place of `src/sync.rs`.
///
/// Loom tries another order of two accesses only if the first is the last one
/// that the atomic has seen. A writer loads most words before it stores to
/// them, and its own load would hide a reader's from Loom. So the thread that
/// holds the lock loads from a copy that Loom doesn't watch. The lock makes
/// that the value it would see anyway.
mod sync {
    use std::cell::Cell;
    use std::ops::{Deref, DerefMut};
    use std::sync::PoisonError;
    use std::sync::atomic::Ordering::{self, Relaxed};

    use loom::thread::{self, ThreadId};

    pub(crate) use loom::sync::atomic::fence;

    /// Enough to retry once and then take the lock.
    pub(crate) const ATTEMPTS: usize = 2;

    pub(crate) fn pause() {
        thread::yield_now();
    }

    thread_local! {
        /// The modeled thread that holds the lock. All of a model's threads
        /// run on one real thread, one at a time.
        static HOLDER: Cell<Option<ThreadId>> = const { Cell::new(None) };
    }

    fn holds_the_lock() -> bool {
        HOLDER.get() == Some(thread::current().id())
    }

    macro_rules! atomic {
        ($name:ident, $value:ty) => {
            pub(crate) struct $name {
                modeled: loom::sync::atomic::$name,
                latest: std::sync::atomic::$name,
            }

            impl $name {
                pub(crate) fn new(value: $value) -> Self {
                    Self {
                        modeled: loom::sync::atomic::$name::new(value),
                        latest: std::sync::atomic::$name::new(value),
                    }
                }

                pub(crate) fn load(&self, ordering: Ordering) -> $value {
                    if holds_the_lock() {
                        return self.latest.load(Relaxed);
                    }
                    self.modeled.load(ordering)
                }

                pub(crate) fn store(&self, value: $value, ordering: Ordering) {
                    self.modeled.store(value, ordering);
                    self.latest.store(value, Relaxed);
                }

                pub(crate) fn fetch_or(&self, value: $value, ordering: Ordering) -> $value {
                    self.latest.fetch_or(value, Relaxed);
                    self.modeled.fetch_or(value, ordering)
                }

                pub(crate) fn fetch_and(&self, value: $value, ordering: Ordering) -> $value {
                    self.latest.fetch_and(value, Relaxed);
                    self.modeled.fetch_and(value, ordering)
                }
            }
        };
    }

    atomic!(AtomicU32, u32);
    atomic!(AtomicU64, u64);

    pub(crate) struct Mutex<T>(loom::sync::Mutex<T>);

    pub(crate) struct Guard<'a, T>(loom::sync::MutexGuard<'a, T>);

    impl<T> Mutex<T> {
        pub(crate) fn new(value: T) -> Self {
            Self(loom::sync::Mutex::new(value))
        }

        pub(crate) fn lock(&self) -> Guard<'_, T> {
            let guard = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            HOLDER.set(Some(thread::current().id()));
            Guard(guard)
        }
    }

    impl<T> Deref for Guard<'_, T> {
        type Target = T;

        fn deref(&self) -> &T {
            &self.0
        }
    }

    impl<T> DerefMut for Guard<'_, T> {
        fn deref_mut(&mut self) -> &mut T {
            &mut self.0
        }
    }

    impl<T> Drop for Guard<'_, T> {
        fn drop(&mut self) {
            HOLDER.set(None);
        }
    }
}

use std::hash::{BuildHasherDefault, Hasher};

use loom::sync::Arc;
use loom::thread::{self, JoinHandle};

use bucket::Bucket;
use entry::{Entry, Header};
use ghost::Ghost;
use history::History;
use queue::Queue;
use queues::Queues;
use shard::Shard;
use sketch::Sketch;
use space::Space;
use sync::AtomicU64;
use table::{Search, Table};
pub(crate) use types::{Condition, Options, Outcome, Vacancy, ValueBuffer, Version};
use writer::{Write, Writer};

/// Takes a key's bytes as its hash, so a model can choose buckets.
#[derive(Default)]
struct Same(u64);

impl Hasher for Same {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for (at, byte) in bytes.iter().enumerate().take(8) {
            self.0 |= u64::from(*byte) << (at * 8);
        }
    }
}

/// Runs every interleaving with at most three preemptions.
fn check(model: impl Fn() + Send + Sync + 'static) {
    check_up_to(3, model);
}

fn check_up_to(preemptions: usize, model: impl Fn() + Send + Sync + 'static) {
    let mut builder = loom::model::Builder::new();
    builder.max_branches = 20_000;
    if builder.preemption_bound.is_none() {
        builder.preemption_bound = Some(preemptions);
    }
    builder.check(model);
}

fn parts(buckets: usize, words: usize) -> (Box<[Bucket]>, Box<[AtomicU64]>) {
    let buckets = (0..buckets).map(|_| Bucket::new()).collect();
    (buckets, (0..words).map(|_| AtomicU64::new(0)).collect())
}

/// A writer whose main ring has `main` words, and no probation.
fn writer(main: usize) -> Writer {
    writer_of(0, main)
}

/// A writer whose rings have this many words, probation first.
fn writer_of(probation: usize, main: usize) -> Writer {
    // Out of memory, as an allocation of the standard library would do.
    let queue = |start, end| Queue::new(start, end).unwrap_or_else(|| std::process::abort());
    Writer::new(Queues::new(
        queue(0, probation),
        queue(probation, probation + main),
        30,
        History::new(Ghost::default(), Sketch::default()),
    ))
}

/// A shard of two buckets whose main ring has `main` words.
fn shard(main: usize) -> Arc<Shard> {
    let (buckets, region) = parts(2, main);
    Arc::new(Shard::new(buckets, region, writer(main)))
}

fn insert(shard: &Shard, key: u64, value: &[u64], condition: Condition) -> Outcome {
    let value: Vec<u8> = value.iter().flat_map(|word| word.to_le_bytes()).collect();
    shard.write(|writer, table| {
        let space = Space {
            table: *table,
            hasher: &BuildHasherDefault::<Same>::default(),
            now: 0,
        };
        let options = Options {
            condition,
            ..Options::default()
        };
        writer.insert(
            &space,
            &Write {
                hash: key,
                key: &key.to_le_bytes(),
                value: &value,
                options,
            },
        )
    })
}

fn set(shard: &Shard, key: u64, value: &[u64]) {
    let outcome = insert(shard, key, value, Condition::Always);
    assert!(matches!(outcome, Outcome::Stored(_)));
}

fn remove(shard: &Shard, key: u64) -> bool {
    shard.write(|writer, table| writer.remove(table, key, &key.to_le_bytes(), None))
}

/// What a lookup copied: the value's words and the entry's version.
type Copied = Search<(Vec<u64>, u64)>;

fn copied(entry: Entry<'_>) -> (Vec<u64>, u64) {
    let mut bytes = Vec::new();
    entry.copy_value(&mut bytes);
    let (words, _) = bytes.as_chunks::<8>();
    let words = words.iter().map(|word| u64::from_le_bytes(*word));
    (words.collect(), entry.version())
}

fn get(shard: &Shard, key: u64) -> Copied {
    shard.search(key, &key.to_le_bytes(), true, copied)
}

fn value(shard: &Shard, key: u64) -> Option<Vec<u64>> {
    match get(shard, key) {
        Search::Found((value, _)) => Some(value),
        Search::Absent(_) => None,
    }
}

fn spawn(shard: &Arc<Shard>, body: impl FnOnce(&Shard) + 'static) -> JoinHandle<()> {
    let shard = Arc::clone(shard);
    thread::spawn(move || body(&shard))
}

fn join(thread: JoinHandle<()>) {
    assert!(thread.join().is_ok(), "a modeled thread panicked");
}

/// A reader of a key that is overwritten in place sees the old value or the
/// new one, with the version that belongs to it, and never goes back.
#[test]
fn an_overwrite_is_seen_whole() {
    check(|| {
        let shard = shard(24);
        set(&shard, 1, &[10, 10]);
        let writer = spawn(&shard, |shard| set(shard, 1, &[20, 20]));
        // The version of a whole value, or zero.
        let [first, second] = [(); 2].map(|()| match get(&shard, 1) {
            Search::Found((value, version)) if value == [version * 10; 2] => version,
            _ => 0,
        });
        assert!(1 <= first && first <= second, "{first}, then {second}");
        join(writer);
        assert_eq!(value(&shard, 1), Some(vec![20, 20]));
    });
}

/// One writer empties the shard, and another writes a new key over the words
/// of the old one. A reader of the old key sees its value or nothing.
#[test]
fn reused_words_are_not_taken_for_the_old_entry() {
    check_up_to(2, || {
        let shard = shard(24);
        set(&shard, 1, &[10, 10]);
        let clears = spawn(&shard, |shard| shard.write(Writer::clear));
        let writes = spawn(&shard, |shard| set(shard, 2, &[20, 20]));
        assert!(value(&shard, 1).is_none_or(|value| value == [10, 10]));
        assert!(value(&shard, 2).is_none_or(|value| value == [20, 20]));
        join(clears);
        join(writes);
        assert_eq!(value(&shard, 1), None);
    });
}

/// The hand of the clock moves an entry that was read to words that overlap
/// its own, and a new entry takes what it left. A reader always finds it.
#[test]
fn a_moved_entry_is_always_found_whole() {
    check(|| {
        // Entries of 4, 5, 5, and 5 words in 20: the fifth needs the room of
        // the first three, and the second stays because it was read.
        let shard = shard(20);
        set(&shard, 1, &[10]);
        for key in 2..=4 {
            set(&shard, key, &[key * 10; 2]);
        }
        assert_eq!(value(&shard, 2), Some(vec![20, 20]));
        let writer = spawn(&shard, |shard| set(shard, 5, &[50, 50]));
        assert_eq!(value(&shard, 2), Some(vec![20, 20]));
        assert!(value(&shard, 5).is_none_or(|value| value == [50, 50]));
        join(writer);
        assert_eq!(value(&shard, 1), None);
        assert_eq!(value(&shard, 2), Some(vec![20, 20]));
        assert_eq!(value(&shard, 5), Some(vec![50, 50]));
    });
}

/// The oldest entry is evicted, unless the reader came first, and a new one
/// takes its words. A reader of the old key sees its value or nothing.
#[test]
fn an_evicted_entry_is_seen_whole_or_not_at_all() {
    check(|| {
        let shard = shard(20);
        for key in 1..=4 {
            set(&shard, key, &[key * 10; 2]);
        }
        let writer = spawn(&shard, |shard| set(shard, 5, &[50, 50]));
        assert!(value(&shard, 1).is_none_or(|value| value == [10, 10]));
        join(writer);
        assert!(value(&shard, 1).is_none_or(|value| value == [10, 10]));
        assert_eq!(value(&shard, 5), Some(vec![50, 50]));
    });
}

fn place(shard: &Shard, key: u64) -> Option<usize> {
    shard.write(|_, table| {
        let slot = table.find(key, &key.to_le_bytes())?;
        table.entry(slot).map(|(place, _)| place)
    })
}

/// An entry that grows leaves a gap, and then the entry of another key, which
/// grows too, takes it. A reader sees whole values of the key it asked for.
#[test]
fn an_entry_in_a_gap_is_not_taken_for_the_one_before() {
    check_up_to(2, || {
        let shard = shard(24);
        set(&shard, 1, &[10, 10]);
        set(&shard, 2, &[20]);
        let gap = place(&shard, 1);
        let writer = spawn(&shard, |shard| {
            set(shard, 1, &[11, 11, 11]);
            set(shard, 2, &[21, 21]);
        });
        let first = value(&shard, 1);
        assert!(first.is_none_or(|value| value == [10, 10] || value == [11, 11, 11]));
        let second = value(&shard, 2);
        assert!(second.is_none_or(|value| value == [20] || value == [21, 21]));
        join(writer);
        assert_eq!(place(&shard, 2), gap);
        assert_eq!(value(&shard, 1), Some(vec![11, 11, 11]));
        assert_eq!(value(&shard, 2), Some(vec![21, 21]));
    });
}

/// Two writers change the links of a gap that a reader still takes for an
/// entry. Its version is where the links go, so the reader checks that too.
#[test]
fn links_are_not_taken_for_a_version() {
    check_up_to(2, || {
        let shard = shard(24);
        for key in 1..=3 {
            set(&shard, key, &[key * 10; 2]);
        }
        let removes = spawn(&shard, |shard| {
            remove(shard, 1);
            remove(shard, 2);
        });
        let writes = spawn(&shard, |shard| set(shard, 4, &[40, 40]));
        if let Search::Found(found) = get(&shard, 1) {
            assert_eq!(found, (vec![10, 10], 1));
        }
        join(removes);
        join(writes);
    });
}

/// An entry that was read while it waited moves into the gap that a removed
/// one left. A reader always finds it, and sees the removed one whole or not
/// at all.
#[test]
fn an_entry_that_moves_into_a_gap_is_always_found_whole() {
    check_up_to(2, || {
        let (buckets, region) = parts(2, 25);
        let shard = Arc::new(Shard::new(buckets, region, writer_of(5, 20)));
        // Four entries fill the main ring, so the fifth one waits.
        for key in 1..=5 {
            set(&shard, key, &[key * 10; 2]);
        }
        let (gap, waits) = (place(&shard, 1), place(&shard, 5));
        assert_eq!((gap, waits), (Some(5), Some(0)));
        for _ in 0..2 {
            assert_eq!(value(&shard, 5), Some(vec![50, 50]));
        }
        let writer = spawn(&shard, |shard| {
            remove(shard, 1);
            set(shard, 6, &[60, 60]);
        });
        assert!(value(&shard, 1).is_none_or(|value| value == [10, 10]));
        assert_eq!(value(&shard, 5), Some(vec![50, 50]));
        join(writer);
        assert_eq!((place(&shard, 5), place(&shard, 6)), (gap, waits));
        assert_eq!(value(&shard, 5), Some(vec![50, 50]));
    });
}

/// A key's home among three buckets, and the other one it may be in, as
/// `Table` computes them. The model checks that they still agree.
fn buckets_of(hash: u64) -> (u64, u64) {
    let mixed = hash.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let home = ((mixed >> 32) * 3) >> 32;
    let tag = (mixed >> 24 & 0xff).max(1);
    let offset = ((((tag * 0x9e37_79b9) & 0xffff_ffff) * 2) >> 32) + 1;
    (home, (home + offset) % 3)
}

/// The first `count` keys with this home and other bucket.
fn keys_of(home: u64, other: u64, count: usize) -> Vec<u64> {
    let keys = (1..10_000).filter(|key| buckets_of(*key) == (home, other));
    keys.take(count).collect()
}

fn entries_in(shard: &Shard, bucket: usize) -> usize {
    shard.write(|_, table| table.slots_of(bucket).count())
}

/// A new key pushes another one from its home to its other bucket. A reader
/// of the pushed key always finds it.
#[test]
fn a_key_pushed_to_its_other_bucket_is_always_found() {
    // The first bucket holds the key to push and nine others, and the second,
    // which is the new key's other one, is full. Found outside the model,
    // since every run of a model must do the same.
    let pushed = keys_of(0, 2, 1)[0];
    let mut fillers = keys_of(0, 1, 10);
    let new = fillers.remove(9);
    fillers.extend(keys_of(1, 0, 10));
    check(move || {
        let (buckets, region) = parts(3, 12);
        let shard = Arc::new(Shard::new(buckets, region, writer(12)));
        shard.write(|_, table| {
            write_entry(table, 0, pushed, 10);
            write_entry(table, 4, new, 20);
            assert!(table.enter(pushed, 0).is_some());
            // The fillers' entries are never read: they share the third one.
            for filler in &fillers {
                assert!(table.enter(*filler, 8).is_some());
            }
        });
        assert_eq!([0, 1, 2].map(|at| entries_in(&shard, at)), [10, 10, 0]);
        let writer = spawn(&shard, move |shard| {
            shard.write(|_, table| assert!(table.enter(new, 4).is_some()));
        });
        assert_eq!(value(&shard, pushed), Some(vec![10]));
        join(writer);
        assert_eq!([0, 1, 2].map(|at| entries_in(&shard, at)), [10, 10, 1]);
        assert_eq!(value(&shard, pushed), Some(vec![10]));
        assert_eq!(value(&shard, new), Some(vec![20]));
    });
}

fn write_entry(table: &Table<'_>, place: usize, key: u64, value: u64) {
    let header = Header::new(8, 8, false);
    let written = header.and_then(|header| {
        let (key, value) = (key.to_le_bytes(), value.to_le_bytes());
        Entry::write(table.region, place, header, 1, 0, &key, &value)
    });
    assert!(written.is_some());
}

/// A reader misses, reads the store, and fills the cache, while a writer
/// changes the store and then the cache. The old value never stays.
fn slow_fill(change: fn(&Shard)) {
    check(move || {
        let shard = shard(24);
        let store = Arc::new(AtomicU64::new(10));
        let writer = {
            let store = Arc::clone(&store);
            spawn(&shard, move |shard| {
                store.store(20, std::sync::atomic::Ordering::Release);
                change(shard);
            })
        };
        if let Search::Absent(version) = get(&shard, 1) {
            let from_store = store.load(std::sync::atomic::Ordering::Acquire);
            let vacant = Condition::Vacant(Vacancy(version));
            insert(&shard, 1, &[from_store], vacant);
        }
        join(writer);
        assert!(value(&shard, 1).is_none_or(|value| value == [20]));
    });
}

#[test]
fn a_fill_loses_to_a_write() {
    slow_fill(|shard| set(shard, 1, &[20]));
}

/// The writer's condition fails, because the key is absent or the late fill
/// came first, so it removes the key.
#[test]
fn a_fill_loses_to_a_failed_write_and_a_removal() {
    slow_fill(|shard| {
        let unchanged = Condition::Unchanged(Version(99));
        assert_eq!(insert(shard, 1, &[20], unchanged), Outcome::Changed);
        remove(shard, 1);
    });
}

#[test]
fn a_fill_loses_to_a_removal() {
    slow_fill(|shard| {
        remove(shard, 1);
    });
}
