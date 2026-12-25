//! One run's operations, each checked against the model.

use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::hash::BuildHasher;
use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::sharded_arena::MAX_WEIGHT;

use super::super::GuardResult;
use super::model::{Cache, Heard, Model, Modeled, Ttl, Versioned};
use super::tables::check_tables;
use super::{HOUR, JUMP_MINUTES, Rng};

/// What a set of runs exercised, so a test can tell it reached each path.
#[derive(Debug, Default)]
pub(super) struct Exercised {
    pub(super) evictions: u64,
    pub(super) expirations: u64,
    pub(super) refusals: u64,
    pub(super) loads_cached: u64,
    pub(super) replacements: u64,
    pub(super) resizes: u64,
    pub(super) pair_evictions: u64,
    pub(super) relocations: u64,
    pub(super) overflowed: u64,
}

/// One run's cache and what it checks against.
pub(super) struct Run<'cache, S> {
    pub(super) cache: &'cache Cache<S>,
    pub(super) heard: Heard,
    pub(super) model: Model,
    pub(super) rng: Rng,
    pub(super) keys: u64,
    /// The weight a heavy value takes: past some shard's share, if limited.
    pub(super) heavy: u64,
    pub(super) exercised: Exercised,
}

impl<S: BuildHasher> Run<'_, S> {
    /// Takes the removals heard since the last call out of the model.
    fn settle(&mut self, explicit_expired: bool) {
        let heard = std::mem::take(&mut *self.heard.lock());
        for removal in heard {
            self.model.remove_heard(removal, explicit_expired);
        }
    }

    fn weight(&mut self) -> u64 {
        match self.rng.below(20) {
            0 => 0,
            1 => self.heavy,
            2 => u64::from(MAX_WEIGHT) + 1,
            _ => 1 + self.rng.below(4),
        }
    }

    /// Whether a value of `weight` fits `key`'s shard.
    fn fits(&self, key: u64, weight: u64) -> bool {
        weight <= u64::from(MAX_WEIGHT)
            && weight <= self.cache.shard(self.cache.hash(&key)).limits.weight()
    }

    fn insert(&mut self, key: u64) {
        let weight = self.weight();
        let ttl = self
            .rng
            .pick(&[Ttl::Default, Ttl::Default, Ttl::Hour, Ttl::Zero]);
        self.write(key, weight, ttl);
    }

    fn write(&mut self, key: u64, weight: u64, ttl: Ttl) {
        let version = self.model.version();
        let value = Versioned::new(version, weight);
        let cached = match ttl {
            Ttl::Default => self.cache.insert(key, value),
            Ttl::Hour => self.cache.insert_with_ttl(key, value, HOUR),
            Ttl::Zero => self.cache.insert_with_ttl(key, value, Duration::ZERO),
        };
        assert_eq!(cached, self.fits(key, weight), "insert of weight {weight}");
        self.exercised.refusals += u64::from(!cached);
        self.settle(false);
        if cached {
            let written = self.model.written(version, weight, ttl);
            assert!(
                self.model.entries.insert(key, written).is_none(),
                "{key}'s previous value was not heard leaving"
            );
        } else {
            assert!(
                !self.model.entries.contains_key(&key),
                "a refused write left {key}'s previous value"
            );
        }
    }

    fn insert_many(&mut self) {
        let count = 2 + self.rng.below(40);
        // Distinct keys, in the order drawn.
        let mut batch = Vec::new();
        let mut drawn = HashSet::new();
        while (batch.len() as u64) < count.min(self.keys) {
            let key = self.rng.below(self.keys);
            if drawn.insert(key) {
                batch.push((key, (self.model.version(), 1 + self.rng.below(2))));
            }
        }
        let entries: Vec<(u64, Versioned)> = batch
            .iter()
            .map(|(key, (version, weight))| (*key, Versioned::new(*version, *weight)))
            .collect();
        let fitting = batch
            .iter()
            .filter(|(key, (_, weight))| self.fits(*key, *weight))
            .count();
        assert_eq!(self.cache.insert_many(entries), fitting);
        // Each batch key's previous value leaves once: replaced, removed by
        // a write too heavy to cache, or evicted by an earlier insert.
        let mut before: HashMap<u64, Modeled> = batch
            .iter()
            .filter_map(|(key, _)| Some((*key, self.model.entries.remove(key)?)))
            .collect();
        for (key, (version, weight)) in &batch {
            if self.fits(*key, *weight) {
                let written = self.model.written(*version, *weight, Ttl::Default);
                self.model.entries.insert(*key, written);
            }
        }
        let heard = std::mem::take(&mut *self.heard.lock());
        for (key, version, cause) in heard {
            if let Some(previous) = before.remove(&key) {
                self.model.previous_heard(&previous, (key, version, cause));
            } else {
                // Others' values, and the batch's own, evicted by a later
                // insert of it.
                self.model.remove_heard((key, version, cause), false);
            }
        }
        assert!(
            before.is_empty(),
            "previous values never heard leaving: {before:?}"
        );
    }

    fn get(&mut self, key: u64) {
        let found = self.cache.get(&key).map(|value| value.version);
        let modeled = self.model.read(key);
        assert_eq!(found, modeled.map(|modeled| modeled.version), "get({key})");
    }

    fn peek(&mut self, key: u64) {
        let live = self.model.live(key).map(|modeled| modeled.version);
        assert_eq!(
            self.cache.peek(&key).map(|value| value.version),
            live,
            "peek({key})"
        );
        assert_eq!(self.cache.contains_key(&key), live.is_some());
    }

    fn remove(&mut self, key: u64) {
        let live = self.model.live(key).is_some();
        assert_eq!(self.cache.remove(&key), live, "remove({key})");
        self.settle(false);
        assert!(!self.model.entries.contains_key(&key));
    }

    fn remove_if(&mut self, key: u64) {
        let live = self.model.live(key);
        let offered = Cell::new(None);
        let removed = self.cache.remove_if(&key, |value| {
            offered.set(Some(value.version));
            value.version % 2 == 0
        });
        assert_eq!(offered.get(), live.map(|modeled| modeled.version));
        assert_eq!(
            removed,
            live.is_some_and(|modeled| modeled.version % 2 == 0)
        );
        self.settle(false);
        if live.is_none() {
            assert!(!self.model.entries.contains_key(&key));
        }
    }

    fn replace(&mut self, key: u64) {
        let (version, weight) = (self.model.version(), self.weight());
        let live = self.model.live(key).is_some();
        let fits = self.fits(key, weight);
        match self.cache.replace(key, Versioned::new(version, weight)) {
            Ok(()) => {
                assert!(live && fits, "replaced {key}, live {live}, fits {fits}");
                self.exercised.replacements += 1;
                self.settle(false);
                let written = self.model.written(version, weight, Ttl::Default);
                assert!(self.model.entries.insert(key, written).is_none());
            }
            Err((returned, value)) => {
                assert!(
                    !live || !fits,
                    "refused to replace live {key} of weight {weight}"
                );
                assert_eq!((returned, value.version), (key, version));
                self.settle(false);
                if !fits {
                    assert!(!self.model.entries.contains_key(&key));
                }
            }
        }
    }

    /// The value a load caches: as an insert's, but a load too heavy to
    /// cache leaves an expired entry it would have replaced.
    fn loaded(&mut self, key: u64, version: u64, weight: u64, cached: bool) {
        assert_eq!(cached, self.fits(key, weight));
        self.exercised.loads_cached += u64::from(cached);
        self.settle(false);
        if cached {
            let written = self.model.written(version, weight, Ttl::Default);
            assert!(self.model.entries.insert(key, written).is_none());
        }
    }

    fn get_or_insert_with(&mut self, key: u64) {
        let (version, weight) = (self.model.version(), self.weight());
        let loads = Cell::new(0);
        let got = self.cache.get_or_insert_with(&key, || {
            loads.set(loads.get() + 1);
            Versioned::new(version, weight)
        });
        if let Some(modeled) = self.model.read(key) {
            assert_eq!((got.version, loads.get()), (modeled.version, 0));
            assert!(self.heard.lock().is_empty());
        } else {
            assert_eq!((got.version, loads.get()), (version, 1));
            let cached = self
                .cache
                .peek(&key)
                .is_some_and(|value| value.version == version);
            self.loaded(key, version, weight, cached);
        }
    }

    fn get_or_fail(&mut self, key: u64) {
        let got = self
            .cache
            .get_or_try_insert_with(&key, || Err::<Versioned, _>(key));
        let modeled = self.model.read(key);
        match got {
            Ok(value) => assert_eq!(Some(value.version), modeled.map(|modeled| modeled.version)),
            Err(failed) => assert_eq!((failed, modeled.map(|_| ())), (key, None)),
        }
        assert!(self.heard.lock().is_empty());
    }

    fn get_value_or_guard(&mut self, key: u64) {
        let (version, weight) = (self.model.version(), self.weight());
        let insert = self.rng.below(4) != 0;
        let cache = self.cache;
        let result = cache.get_value_or_guard(&key, Some(Duration::ZERO));
        let modeled = self.model.read(key);
        assert!(
            !matches!(result, GuardResult::Timeout),
            "no other load of {key} to wait for"
        );
        match result {
            GuardResult::Value(value) => {
                assert_eq!(Some(value.version), modeled.map(|modeled| modeled.version));
            }
            GuardResult::Guard(guard) => {
                assert!(modeled.is_none(), "a guard for live {key}");
                assert_eq!(*guard.key(), key);
                if insert {
                    let cached = guard.insert(Versioned::new(version, weight));
                    self.loaded(key, version, weight, cached);
                }
            }
            GuardResult::Timeout => {}
        }
        assert!(self.heard.lock().is_empty());
    }

    /// Reads through a guard, writes `key` and churns its shard, then checks
    /// the value borrowed before the writes.
    fn pinned_read(&mut self, key: u64) {
        let cache = self.cache;
        let guard = cache.pin();
        let borrowed = guard.get(&key);
        let modeled = self.model.read(key);
        assert_eq!(
            borrowed.map(|value| value.version),
            modeled.map(|modeled| modeled.version)
        );
        let kept = borrowed.map(|value| (value.version, value.weight));
        self.insert(key);
        for _ in 0..self.rng.below(8) {
            let other = self.rng.below(self.keys);
            self.insert(other);
        }
        assert_eq!(borrowed.map(|value| (value.version, value.weight)), kept);
    }

    /// Holds a guard across more writes than the slab region has slots, so
    /// entries move into overflow chunks, and checks every value it
    /// borrowed before them.
    fn long_pin(&mut self) {
        let cache = self.cache;
        let guard = cache.pin();
        let mut borrowed = Vec::new();
        for key in 0..self.keys {
            let value = guard.get(&key);
            let modeled = self.model.read(key);
            assert_eq!(
                value.map(|value| value.version),
                modeled.map(|modeled| modeled.version)
            );
            borrowed.extend(value.map(|value| (value, value.version)));
        }
        let mut writes = 0;
        while cache.slots.overflow_chunks() == 0 {
            assert!(
                writes < 3 * cache.slots.region_slots(),
                "{writes} writes under a guard stayed within the region"
            );
            // Weightless, so no write is refused.
            let key = self.rng.below(self.keys);
            if self.rng.below(8) == 0 {
                self.remove(key);
            } else {
                self.write(key, 0, Ttl::Default);
            }
            writes += 1;
        }
        // Some cached entries then live in overflow slots.
        for _ in 0..64 {
            let key = self.rng.below(self.keys);
            self.write(key, 0, Ttl::Default);
        }
        self.check();
        for (value, version) in borrowed {
            assert_eq!(value.version, version);
        }
        self.exercised.overflowed += 1;
    }

    fn retain(&mut self) {
        let salt = self.rng.below(3);
        let mut offered = HashMap::new();
        self.cache.retain(|key, value| {
            assert!(
                offered.insert(*key, value.version).is_none(),
                "{key} offered twice"
            );
            !(value.version + salt).is_multiple_of(3)
        });
        let live: HashMap<u64, u64> = self
            .model
            .entries
            .keys()
            .filter_map(|key| Some((*key, self.model.live(*key)?.version)))
            .collect();
        assert_eq!(offered, live, "retain offers each live entry once");
        self.settle(false);
        for (key, version) in &offered {
            let kept = !(version + salt).is_multiple_of(3);
            assert_eq!(self.model.entries.contains_key(key), kept, "{key}");
        }
        assert!(
            self.model
                .entries
                .keys()
                .all(|key| offered.contains_key(key))
        );
    }

    fn drain(&mut self) {
        let take = self.rng.pick(&[0, 1, 5, usize::MAX]);
        let mut drained = HashMap::new();
        {
            let mut drain = self.cache.drain();
            for (key, value) in drain.by_ref().take(take) {
                assert!(
                    drained.insert(key, value.version).is_none(),
                    "{key} drained twice"
                );
                assert_eq!(
                    self.model.live(key).map(|modeled| modeled.version),
                    Some(value.version),
                    "drained {key}"
                );
            }
        }
        self.settle(false);
        for key in drained.keys() {
            assert!(!self.model.entries.contains_key(key));
        }
        if take == usize::MAX {
            assert!(self.model.entries.is_empty());
        }
    }

    fn clear(&mut self) {
        self.cache.clear();
        self.settle(true);
        assert!(self.model.entries.is_empty());
    }

    fn resize(&mut self) {
        let cache = self.cache;
        self.exercised.resizes += 1;
        if self.rng.below(2) == 0 {
            let wanted = self.rng.index(2 * cache.max_capacity() + 2);
            let set = cache.set_capacity(wanted);
            assert_eq!(set, wanted.clamp(cache.shards.len(), cache.max_capacity()));
            assert_eq!(set, cache.capacity());
        } else if cache.max_weight() != u64::MAX {
            let wanted = cache.shards.len() as u64 * (1 + self.rng.below(12));
            cache.set_max_weight(wanted);
            self.heavy = wanted;
        }
        self.settle(false);
    }

    fn iterate(&mut self) {
        let live: HashMap<u64, u64> = self
            .model
            .entries
            .keys()
            .filter_map(|key| Some((*key, self.model.live(*key)?.version)))
            .collect();
        let mut seen = HashMap::new();
        for (key, value) in self.cache.iter() {
            assert!(seen.insert(key, value.version).is_none(), "{key} twice");
        }
        assert_eq!(seen, live);
        let guard = self.cache.pin();
        let borrowed: HashMap<u64, u64> = guard
            .iter()
            .map(|(key, value)| (*key, value.version))
            .collect();
        assert_eq!(borrowed, live);
    }

    fn jump(&mut self) {
        self.cache
            .clock_skew_nanos
            .fetch_add(60_000_000_000 * JUMP_MINUTES, Ordering::Relaxed);
        self.model.now += JUMP_MINUTES;
    }

    /// Checks the cache's counts and tables against the model.
    fn check(&mut self) {
        assert!(
            self.heard.lock().is_empty(),
            "removals heard after an operation"
        );
        check_tables(self.cache);
        assert_eq!(self.cache.len(), self.model.entries.len());
        assert_eq!(
            self.cache.weight(),
            self.model
                .entries
                .values()
                .map(|modeled| modeled.weight)
                .sum::<u64>()
        );
        let stats = self.cache.stats();
        assert_eq!(stats.evictions, self.model.evictions, "evictions");
        assert_eq!(stats.expirations, self.model.expirations, "expirations");
        assert_eq!(
            (stats.hits, stats.misses),
            (self.model.hits, self.model.misses)
        );
    }

    /// Runs one random operation, after `long_pin` if asked, and checks the
    /// cache.
    pub(super) fn step(&mut self, long_pin: bool) {
        if long_pin {
            self.long_pin();
        }
        let key = self.rng.below(self.keys);
        match self.rng.below(100) {
            0..30 => self.insert(key),
            30..45 => self.get(key),
            45..50 => self.peek(key),
            50..56 => self.remove(key),
            56..60 => self.remove_if(key),
            60..65 => self.replace(key),
            65..72 => self.get_or_insert_with(key),
            72..74 => self.get_or_fail(key),
            74..79 => self.get_value_or_guard(key),
            79..82 => self.pinned_read(key),
            82..85 => self.insert_many(),
            85 => self.retain(),
            86 => self.drain(),
            87 => self.clear(),
            88..91 => self.resize(),
            91..93 => self.iterate(),
            93..95 => self.jump(),
            _ => {
                if self.rng.below(4) == 0 {
                    self.cache.maintain();
                }
                for key in 0..self.keys {
                    self.peek(key);
                }
            }
        }
        self.check();
    }
}
