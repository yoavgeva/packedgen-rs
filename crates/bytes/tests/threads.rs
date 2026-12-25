//! Threads that read and write the same keys. Every value names its key and
//! write and fills its length with bytes that follow from them, so a copy
//! that mixes two writes, or an entry in the wrong place, shows.

use std::sync::atomic::{
    AtomicBool, AtomicU64,
    Ordering::{Acquire, Relaxed, Release},
};
use std::thread;
use std::time::{Duration, Instant};

use packedgen_bytes::{ByteCache, ByteCacheBuilder, Condition, Cursor, Lookup, Options, Outcome};

type Checked = Result<(), String>;

const RUN: Duration = Duration::from_millis(700);
/// How long a busy machine may take until a test has seen enough.
const PATIENCE: Duration = Duration::from_secs(60);
const WRITERS: u64 = 3;
const READERS: u64 = 4;

fn mix(value: u64) -> u64 {
    let mixed = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    mixed ^ (mixed >> 31)
}

/// The value of one write: the key, the write's number, and up to `longest`
/// bytes that follow from both.
fn value(key: u64, write: u64, longest: u64) -> Vec<u8> {
    let seed = mix(key ^ mix(write));
    let length = usize::try_from(seed % longest).unwrap_or(0);
    let mut value = key.to_le_bytes().to_vec();
    value.extend(write.to_le_bytes());
    value
        .extend((0..length).map(|at| seed.to_le_bytes()[at % 8].wrapping_add(at.to_le_bytes()[0])));
    value
}

/// The number of the write that stored `bytes`, if they are whole.
fn write_of(key: u64, bytes: &[u8], longest: u64) -> Result<u64, String> {
    let write = bytes
        .get(8..16)
        .and_then(|bytes| bytes.try_into().ok())
        .map(u64::from_le_bytes)
        .ok_or_else(|| format!("{} bytes for key {key}", bytes.len()))?;
    if bytes == value(key, write, longest) {
        Ok(write)
    } else {
        Err(format!("a torn or foreign value for key {key}"))
    }
}

fn number(cell: Option<&AtomicU64>) -> u64 {
    cell.map_or(0, |cell| cell.load(Acquire))
}

fn cells(keys: u64) -> Vec<AtomicU64> {
    (0..keys).map(|_| AtomicU64::new(0)).collect()
}

/// Runs `work` on `threads` threads until the time is up and the test has seen
/// `enough`, or one fails.
fn run(
    threads: u64,
    enough: impl Fn() -> bool + Sync,
    work: impl Fn(u64, u64) -> Checked + Sync,
) -> Checked {
    let failed = AtomicBool::new(false);
    let start = Instant::now();
    let goes_on = || {
        let time = start.elapsed();
        time < RUN || (time < PATIENCE && !enough())
    };
    let body = |thread: u64| {
        let mut turn = 0;
        while !failed.load(Relaxed) && (turn % 64 != 0 || goes_on()) {
            let result = work(thread, turn);
            if result.is_err() {
                failed.store(true, Relaxed);
                return result;
            }
            turn += 1;
        }
        Ok(())
    };
    thread::scope(|scope| {
        let body = &body;
        let threads: Vec<_> = (0..threads)
            .map(|thread| scope.spawn(move || body(thread)))
            .collect();
        threads.into_iter().try_for_each(|thread| {
            thread
                .join()
                .unwrap_or_else(|_| Err("a thread panicked".into()))
        })
    })
}

struct Race {
    cache: ByteCache,
    keys: u64,
    longest: u64,
    /// The last write of each key that has returned.
    done: Vec<AtomicU64>,
}

impl Race {
    /// Each key has one writer, which overwrites and sometimes removes it.
    fn write(&self, writer: u64, turn: u64) -> Checked {
        let random = mix(turn << 8 | writer);
        let key = random % (self.keys / WRITERS) * WRITERS + writer;
        let index = usize::try_from(key).unwrap_or(0);
        let write = number(self.done.get(index)) + 1;
        if (random >> 32).is_multiple_of(16) {
            self.cache.remove(&key.to_le_bytes());
        } else {
            let value = value(key, write, self.longest);
            let outcome = self
                .cache
                .insert(&key.to_le_bytes(), &value, Options::default());
            if !matches!(outcome, Outcome::Stored(_)) {
                return Err(format!("{outcome:?} for an unconditional write"));
            }
        }
        if let Some(done) = self.done.get(index) {
            done.store(write, Release);
        }
        self.read(key).map(drop)
    }

    /// A hit is whole and at least as new as the last finished write. Returns
    /// whether it was one.
    fn read(&self, key: u64) -> Result<bool, String> {
        let floor = number(self.done.get(usize::try_from(key).unwrap_or(0)));
        let mut bytes = Vec::new();
        if !self.cache.get(&key.to_le_bytes(), 0, &mut bytes).is_hit() {
            return Ok(false);
        }
        let write = write_of(key, &bytes, self.longest)?;
        if write < floor {
            return Err(format!("write {write} of key {key} after write {floor}"));
        }
        Ok(true)
    }
}

/// Reads while writers overwrite in place, evict, and move entries.
fn race(memory: usize, keys: u64, longest: u64) -> Checked {
    let builder = ByteCacheBuilder::new(memory).average_entry(32).shards(1);
    let race = Race {
        cache: builder.build().map_err(|error| error.to_string())?,
        keys,
        longest,
        done: cells(keys),
    };
    let hits = AtomicU64::new(0);
    let enough = || hits.load(Relaxed) >= 100;
    run(WRITERS + READERS, enough, |thread, turn| {
        if thread < WRITERS {
            return race.write(thread, turn);
        }
        let hit = race.read(mix(turn << 8 | thread) % keys)?;
        // Seldom, as threads that share a counter wait for each other.
        if hit && turn.is_multiple_of(64) {
            hits.fetch_add(1, Relaxed);
        }
        Ok(())
    })?;
    if !enough() {
        return Err("the readers hardly ever found an entry".into());
    }
    Ok(())
}

#[test]
fn a_few_hot_keys_are_read_whole_and_in_order() -> Checked {
    race(1 << 20, 6, 200)
}

#[test]
fn a_full_cache_is_read_whole_and_in_order() -> Checked {
    race(64 << 10, 3_000, 200)
}

#[test]
fn long_values_are_read_whole_and_in_order() -> Checked {
    race(256 << 10, 200, 6_000)
}

/// Readers fill the cache from a store after a miss, while writers change the
/// store and then either write or remove the cache's entry. A reader must
/// never see a value older than one whose write finished before its lookup.
#[test]
fn a_slow_fill_never_brings_an_old_value_back() -> Checked {
    const KEYS: u64 = 16;
    let cache = ByteCache::new(64 << 10).map_err(|error| error.to_string())?;
    let (store, done) = (cells(KEYS), cells(KEYS));
    let write = |writer: u64, turn: u64| {
        let random = mix(turn << 8 | writer);
        let key = random % (KEYS / WRITERS) * WRITERS + writer;
        let index = usize::try_from(key).unwrap_or(0);
        let write = number(store.get(index)) + 1;
        if let (Some(store), Some(done)) = (store.get(index), done.get(index)) {
            store.store(write, Release);
            if (random >> 32).is_multiple_of(2) {
                cache.remove(&key.to_le_bytes());
            } else {
                cache.insert(
                    &key.to_le_bytes(),
                    &value(key, write, 90),
                    Options::default(),
                );
            }
            done.store(write, Release);
        }
        Ok(())
    };
    let filled = AtomicU64::new(0);
    let read = |random: u64| {
        let key = random % KEYS;
        let index = usize::try_from(key).unwrap_or(0);
        let floor = number(done.get(index));
        let mut bytes = Vec::new();
        match cache.get(&key.to_le_bytes(), 0, &mut bytes) {
            Lookup::Miss(vacancy) => {
                let from_store = number(store.get(index));
                (0..random >> 40 & 63).for_each(|_| std::hint::spin_loop());
                let condition = Condition::Vacant(vacancy);
                let fill = Options {
                    condition,
                    ..Options::default()
                };
                let value = value(key, from_store, 90);
                let outcome = cache.insert(&key.to_le_bytes(), &value, fill);
                filled.fetch_add(u64::from(outcome != Outcome::Changed), Relaxed);
            }
            _ if write_of(key, &bytes, 90)? < floor => {
                return Err(format!("an old value of key {key} came back"));
            }
            _ => {}
        }
        Ok(())
    };
    let enough = || filled.load(Relaxed) >= 100;
    run(WRITERS + READERS, enough, |thread, turn| {
        if thread < WRITERS {
            write(thread, turn)
        } else {
            read(mix(turn << 8 | thread))
        }
    })?;
    if !enough() {
        return Err("the readers hardly ever filled the cache".into());
    }
    Ok(())
}

/// Counters that only conditional writes change: none of the increments that
/// reported success is lost.
#[test]
fn conditional_writes_lose_no_update() -> Checked {
    let cache = ByteCache::new(1 << 20).map_err(|error| error.to_string())?;
    let key = b"counter";
    cache.insert(key, &0_u64.to_le_bytes(), Options::default());
    let added = AtomicU64::new(0);
    let read = || {
        let mut bytes = Vec::new();
        let Lookup::Hit(info) = cache.get(key, 0, &mut bytes) else {
            return Err("the counter is gone".to_string());
        };
        let count = bytes.try_into().map(u64::from_le_bytes);
        Ok((count.map_err(|_| "not a counter")?, info.version))
    };
    let enough = || added.load(Relaxed) >= 100;
    run(READERS, enough, |_, _| {
        let (count, version) = read()?;
        let condition = Condition::Unchanged(version);
        let options = Options {
            condition,
            ..Options::default()
        };
        if cache.insert(key, &(count + 1).to_le_bytes(), options) != Outcome::Changed {
            added.fetch_add(1, Relaxed);
        }
        Ok(())
    })?;
    let seen = enough();
    let (count, added) = (read()?.0, added.load(Relaxed));
    if count != added || !seen {
        return Err(format!("{count} counted, {added} added"));
    }
    Ok(())
}

/// Scans and clears run beside writers and leave the books balanced.
#[test]
fn scans_and_clears_keep_the_count() -> Checked {
    let cache = ByteCache::new(128 << 10).map_err(|error| error.to_string())?;
    let cleared = AtomicU64::new(0);
    let enough = || cleared.load(Relaxed) >= 10;
    run(4, enough, |thread, turn| {
        let random = mix(turn << 8 | thread);
        match random % 500 {
            0 => {
                cache.clear();
                cleared.fetch_add(1, Relaxed);
            }
            1 => {
                cache.scan(Cursor::START, usize::MAX, |key, _| key.first() != Some(&0));
            }
            _ => {
                let key = (random >> 32 & 0xfff).to_le_bytes();
                cache.insert(&key, &[7; 50], Options::default());
            }
        }
        Ok(())
    })?;
    let mut seen = 0;
    cache.scan(Cursor::START, usize::MAX, |_, _| {
        seen += 1;
        true
    });
    if !enough() {
        return Err("the cache was hardly ever cleared".into());
    }
    if seen != cache.len() {
        return Err(format!("{seen} entries, {} counted", cache.len()));
    }
    cache.clear();
    cache
        .is_empty()
        .then_some(())
        .ok_or_else(|| "not empty".into())
}
