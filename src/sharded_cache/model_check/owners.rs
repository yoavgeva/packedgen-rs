//! Threads that each own some keys race every operation on one cache: each
//! reads only the versions it wrote last, and every version that went
//! missing was heard leaving.

use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::hash::BuildHasher;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use parking_lot::Mutex;

use super::super::{
    GuardResult, RemovalCause, RemovalListener, ShardedCache, ShardedCacheBuilder, Weighter,
};
use super::hashers::Clustered;
use super::tables::check_tables;
use super::{Rng, to_index};

/// Values the owned-key runs built or cloned and have not dropped, across
/// their threads.
static OWNED_ALIVE: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

/// A value of an owned-key run: its key, a version no other write reuses,
/// and its weight.
#[derive(Debug)]
struct Owned {
    key: u64,
    version: u64,
    weight: u64,
}

impl Owned {
    fn new(key: u64, version: u64, weight: u64) -> Self {
        OWNED_ALIVE.fetch_add(1, Ordering::Relaxed);
        Self {
            key,
            version,
            weight,
        }
    }
}

impl Clone for Owned {
    fn clone(&self) -> Self {
        Self::new(self.key, self.version, self.weight)
    }
}

impl Drop for Owned {
    fn drop(&mut self) {
        OWNED_ALIVE.fetch_sub(1, Ordering::Relaxed);
    }
}

struct OwnedWeight;

impl Weighter<u64, Owned> for OwnedWeight {
    fn weight(&self, _key: &u64, value: &Owned) -> u64 {
        value.weight
    }
}

type Removals = Arc<Mutex<Vec<(u64, u64, RemovalCause)>>>;

struct OwnedListener(Removals);

impl RemovalListener<u64, Owned> for OwnedListener {
    fn on_removal(&self, key: &u64, value: &Owned, cause: RemovalCause) {
        assert_eq!(*key, value.key, "a removal names another key's value");
        self.0.lock().push((*key, value.version, cause));
    }
}

type OwnedCache<S> = ShardedCache<u64, Owned, OwnedWeight, S, OwnedListener>;

/// What an owner knows of its key: the version it wrote last, if it may be
/// cached.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Latest {
    Absent,
    /// A write the cache confirmed caching.
    Cached(u64),
    /// A load whose value may not have been cached: a clear from another
    /// thread can supersede it.
    Maybe(u64),
}

impl Latest {
    fn version(self) -> Option<u64> {
        match self {
            Self::Absent => None,
            Self::Cached(version) | Self::Maybe(version) => Some(version),
        }
    }
}

/// What one owner thread saw.
#[derive(Default)]
struct Owner {
    latest: HashMap<u64, Latest>,
    /// Versions the cache confirmed caching.
    cached: Vec<(u64, u64)>,
    /// Confirmed versions the owner then found missing: something else
    /// removed them, and the listener must have heard it.
    missing: Vec<(u64, u64)>,
}

impl Owner {
    fn latest(&self, key: u64) -> Latest {
        self.latest.get(&key).copied().unwrap_or(Latest::Absent)
    }

    /// Notes that `key`, last known as `latest`, is not cached.
    fn absent(&mut self, key: u64, latest: Latest) {
        if let Latest::Cached(version) = latest {
            self.missing.push((key, version));
        }
        self.latest.insert(key, Latest::Absent);
    }

    /// Checks a read of `key` that found `found`, and notes a confirmed
    /// version gone missing.
    fn read(&mut self, key: u64, found: Option<&Owned>) {
        let latest = self.latest(key);
        match (latest, found) {
            (_, Some(value)) => {
                assert_eq!(value.key, key, "{key} read another key's value");
                assert_eq!(
                    Some(value.version),
                    latest.version(),
                    "{key} read a version its owner did not write last"
                );
            }
            (_, None) => self.absent(key, latest),
        }
    }

    /// Notes that the cache confirmed caching `version` of `key`.
    fn cached(&mut self, key: u64, version: u64) {
        self.cached.push((key, version));
        self.latest.insert(key, Latest::Cached(version));
    }
}

const OWNED_KEYS: u64 = 200;
const OWNED_THREADS: u64 = 4;
const OWNED_ROUNDS: u64 = if cfg!(miri) { 150 } else { 30_000 };

/// One owner thread's operations on its keys, with the shared ones every
/// thread may run: clears, partial drains, `retain` of its own keys,
/// iteration, and resizes.
struct Owning<'cache, S> {
    cache: &'cache OwnedCache<S>,
    thread: u64,
    rng: Rng,
    versions: u64,
    owner: Owner,
}

impl<S: BuildHasher> Owning<'_, S> {
    /// A version no other write of any thread reuses.
    fn version(&mut self) -> u64 {
        self.versions += 1;
        self.thread << 40 | self.versions
    }

    /// One of this thread's keys.
    fn key(&mut self) -> u64 {
        self.thread * OWNED_KEYS + self.rng.below(OWNED_KEYS)
    }

    fn owns(&self, key: u64) -> bool {
        key / OWNED_KEYS == self.thread
    }

    fn fits(&self, key: u64, weight: u64) -> bool {
        weight <= self.cache.shard(self.cache.hash(&key)).limits.weight()
    }

    fn insert(&mut self, key: u64, weight: u64) {
        let written = self.version();
        if self.cache.insert(key, Owned::new(key, written, weight)) {
            self.owner.cached(key, written);
        } else {
            assert!(!self.fits(key, weight), "{key} refused at weight {weight}");
            self.owner.latest.insert(key, Latest::Absent);
        }
    }

    fn remove(&mut self, key: u64) {
        let latest = self.owner.latest(key);
        let live = self.cache.remove(&key);
        assert!(
            !live || latest != Latest::Absent,
            "removed {key}, which its owner had not cached"
        );
        if live {
            self.owner.latest.insert(key, Latest::Absent);
        } else {
            self.owner.absent(key, latest);
        }
    }

    fn remove_if(&mut self, key: u64) {
        let offered = Cell::new(None);
        let removed = self.cache.remove_if(&key, |value| {
            offered.set(Some(value.version));
            value.version % 2 == 0
        });
        let latest = self.owner.latest(key);
        if let Some(version) = offered.get() {
            assert_eq!(Some(version), latest.version(), "{key} offered stale");
        } else {
            self.owner.absent(key, latest);
        }
        if removed {
            self.owner.latest.insert(key, Latest::Absent);
        }
    }

    fn replace(&mut self, key: u64, weight: u64) {
        let written = self.version();
        let latest = self.owner.latest(key);
        match self.cache.replace(key, Owned::new(key, written, weight)) {
            Ok(()) => {
                assert_ne!(latest, Latest::Absent, "replaced {key}, which was absent");
                self.owner.cached(key, written);
            }
            Err((_, value)) => {
                assert_eq!(value.version, written);
                if self.fits(key, weight) {
                    self.owner.absent(key, latest);
                } else {
                    self.owner.latest.insert(key, Latest::Absent);
                }
            }
        }
    }

    fn get_or_insert_with(&mut self, key: u64) {
        let written = self.version();
        let latest = self.owner.latest(key);
        let got = self
            .cache
            .get_or_insert_with(&key, || Owned::new(key, written, 1));
        if got.version == written {
            self.owner.absent(key, latest);
            self.owner.latest.insert(key, Latest::Maybe(written));
        } else {
            self.owner.read(key, Some(&got));
        }
    }

    fn get_value_or_guard(&mut self, key: u64, weight: u64) {
        let written = self.version();
        let latest = self.owner.latest(key);
        let result = self.cache.get_value_or_guard(&key, Some(Duration::ZERO));
        assert!(
            !matches!(result, GuardResult::Timeout),
            "{key} loads only on its owner's thread"
        );
        match result {
            GuardResult::Value(value) => self.owner.read(key, Some(&value)),
            GuardResult::Guard(guard) => {
                self.owner.absent(key, latest);
                if guard.insert(Owned::new(key, written, weight)) {
                    self.owner.cached(key, written);
                }
            }
            GuardResult::Timeout => {}
        }
    }

    fn insert_many(&mut self) {
        let mut batch = Vec::new();
        let mut drawn = HashSet::new();
        for _ in 0..=self.rng.below(16) {
            let key = self.key();
            if drawn.insert(key) {
                batch.push((key, self.version()));
            }
        }
        let entries = batch
            .iter()
            .map(|(key, written)| (*key, Owned::new(*key, *written, 1)));
        assert_eq!(self.cache.insert_many(entries), batch.len());
        for (key, written) in batch {
            self.owner.cached(key, written);
        }
    }

    /// Iteration sees the owner's keys at their latest versions.
    fn iterate(&mut self) {
        let entries: Vec<(u64, Owned)> = self.cache.iter().collect();
        for (seen_key, value) in &entries {
            assert_eq!(*seen_key, value.key);
        }
        for (seen_key, value) in entries {
            if self.owns(seen_key) {
                self.owner.read(seen_key, Some(&value));
            }
        }
    }

    /// Removes this thread's keys of versions divisible by three.
    fn retain(&mut self) {
        let mut rejected = Vec::new();
        self.cache.retain(|seen_key, value| {
            let own = self.owns(*seen_key);
            let reject = own && value.version % 3 == 0;
            if own {
                rejected.push((*seen_key, value.version, reject));
            }
            !reject
        });
        for (seen_key, seen, reject) in rejected {
            let latest = self.owner.latest(seen_key);
            assert_eq!(Some(seen), latest.version(), "{seen_key} offered stale");
            if reject {
                self.owner.latest.insert(seen_key, Latest::Absent);
            }
        }
    }

    fn clear_or_drain(&mut self) {
        if self.rng.below(20) == 0 {
            self.cache.clear();
        } else {
            let taken = self.rng.index(4);
            for (seen_key, value) in self.cache.drain().take(taken) {
                assert_eq!(seen_key, value.key);
            }
        }
    }

    fn resize(&mut self) {
        let reserve = self.cache.max_capacity();
        let capacity = reserve / 2 + self.rng.index(reserve / 2 + 1);
        self.cache.set_capacity(capacity);
    }

    fn step(&mut self) {
        let key = self.key();
        let weight = if self.rng.below(50) == 0 {
            u64::MAX >> 1
        } else {
            1 + self.rng.below(2)
        };
        match self.rng.below(100) {
            0..30 => self.insert(key, weight),
            30..50 => self.owner.read(key, self.cache.get(&key).as_ref()),
            50..55 => self.owner.read(key, self.cache.peek(&key).as_ref()),
            55..62 => self.remove(key),
            62..66 => self.remove_if(key),
            66..71 => self.replace(key, weight),
            71..78 => self.get_or_insert_with(key),
            78..84 => self.get_value_or_guard(key, weight),
            84..88 => self.owner.read(key, self.cache.pin().get(&key)),
            88..92 => self.insert_many(),
            92..94 => self.iterate(),
            94..96 => self.retain(),
            96 => self.clear_or_drain(),
            97 => self.resize(),
            _ => self.cache.maintain(),
        }
    }
}

fn own_keys<S: BuildHasher>(cache: &OwnedCache<S>, thread: u64, seed: u64) -> Owner {
    let mut owning = Owning {
        cache,
        thread,
        rng: Rng::new(seed * 64 + thread),
        versions: 0,
        owner: Owner::default(),
    };
    for _ in 0..OWNED_ROUNDS {
        owning.step();
    }
    owning.owner
}

/// Each version the listener heard leaving, once, with its key and cause.
fn versions_left(removals: &Removals) -> HashMap<u64, (u64, RemovalCause)> {
    let heard = std::mem::take(&mut *removals.lock());
    let mut left = HashMap::new();
    for (key, version, cause) in heard {
        assert_eq!(
            version >> 40,
            key / OWNED_KEYS,
            "{key} v{version} not its owner's"
        );
        assert!(
            left.insert(version, (key, cause)).is_none(),
            "{key} v{version} left twice"
        );
    }
    left
}

/// Checks what owner `thread` saw against the versions that left, and
/// returns how many of its keys are resident.
fn check_owner<S: BuildHasher>(
    cache: &OwnedCache<S>,
    thread: u64,
    owner: &Owner,
    left: &HashMap<u64, (u64, RemovalCause)>,
) -> usize {
    for (key, version) in &owner.missing {
        let cause = left.get(version).map(|(_, cause)| *cause);
        assert!(cause.is_some(), "{key} v{version} went missing unheard");
        assert_ne!(
            cause,
            Some(RemovalCause::Replaced),
            "{key} v{version} replaced"
        );
    }
    let mut resident = 0;
    for key in thread * OWNED_KEYS..(thread + 1) * OWNED_KEYS {
        if let Some(value) = cache.peek(&key) {
            resident += 1;
            let latest = owner.latest(key);
            assert_eq!(Some(value.version), latest.version(), "{key} holds stale");
            assert!(
                !left.contains_key(&value.version),
                "{key} heard leaving, resident"
            );
        }
    }
    for (key, version) in &owner.cached {
        let stayed = cache
            .peek(key)
            .is_some_and(|value| value.version == *version);
        assert!(
            stayed || left.contains_key(version),
            "{key} v{version} vanished unheard"
        );
    }
    resident
}

/// Runs `OWNED_THREADS` owners on one cache, then checks every removal the
/// listener heard against the versions the owners wrote, and that every
/// version the cache confirmed caching left once or is resident.
fn run_owned<S: BuildHasher + Clone + Send + Sync>(
    seed: u64,
    hasher: &S,
) -> Result<(), &'static str> {
    let mut rng = Rng::new(seed);
    let total = OWNED_THREADS * OWNED_KEYS;
    let capacity = to_index(total * rng.pick(&[1, 2, 3]) / 2);
    let shards = rng.pick(&[2_usize, 4, 16]);
    let removals = Removals::default();
    let alive = OWNED_ALIVE.load(Ordering::Relaxed);
    let cache: OwnedCache<S> = ShardedCacheBuilder::new(capacity)
        .max_capacity(capacity)
        .shards(shards)
        .max_weight(2 * capacity as u64)
        .hasher(hasher.clone())
        .weighter(OwnedWeight)
        .removal_listener(OwnedListener(Arc::clone(&removals)))
        .build();
    let owners = std::thread::scope(|scope| {
        let cache = &cache;
        let workers = (0..OWNED_THREADS)
            .map(|thread| scope.spawn(move || own_keys(cache, thread, seed)))
            .collect::<Vec<_>>();
        workers
            .into_iter()
            .map(|worker| worker.join().map_err(|_| "an owner panicked"))
            .collect::<Result<Vec<Owner>, _>>()
    })?;
    check_tables(&cache);
    let left = versions_left(&removals);
    let resident: usize = (0..)
        .zip(&owners)
        .map(|(thread, owner)| check_owner(&cache, thread, owner, &left))
        .sum();
    assert_eq!(cache.len(), resident);
    drop((owners, cache));
    assert_eq!(
        OWNED_ALIVE.load(Ordering::Relaxed),
        alive,
        "seed {seed}: values leaked or dropped twice"
    );
    Ok(())
}

const OWNED_SEEDS: u64 = if cfg!(miri) { 1 } else { 12 };

#[test]
#[cfg_attr(miri, ignore = "parking_lot's futex wait fails Miri's variadic check")]
fn owners_racing_every_operation_read_only_their_latest_versions() -> Result<(), Box<dyn Error>> {
    for seed in 0..OWNED_SEEDS {
        run_owned(seed, &crate::DefaultHashBuilder::default())?;
        run_owned(100 + seed, &Clustered)?;
    }
    Ok(())
}
