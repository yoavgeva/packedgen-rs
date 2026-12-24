//! Random operations on one thread, checked against a plain map: a lookup
//! returns the last write of its key or, if the entry was evicted, nothing.

use std::collections::HashMap;

use packedgen_bytes::{
    ByteCache, ByteCacheBuilder, Condition, Cursor, Info, Lookup, Options, Outcome, Vacancy,
    Version,
};

type Checked = Result<(), String>;

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mixed = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ (mixed >> 31)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }

    fn one_in(&mut self, chances: u64) -> bool {
        self.below(chances) == 0
    }

    fn bytes(&mut self, longest: u64) -> Vec<u8> {
        let length = self.below(longest + 1);
        (0..length).map(|_| self.next().to_le_bytes()[0]).collect()
    }
}

/// The last write of a key.
#[derive(Clone, Debug, PartialEq)]
struct Written {
    value: Vec<u8>,
    version: Version,
    expires_at: u64,
}

struct Model {
    cache: ByteCache,
    /// Whether an entry may be missing because it was evicted.
    evicts: bool,
    longest: u64,
    random: Random,
    now: u64,
    written: HashMap<Vec<u8>, Written>,
    /// Vacancies by key, all seen since the key was last written or removed.
    vacancies: HashMap<Vec<u8>, Vacancy>,
    /// Writes that a good vacancy allowed, and those it failed anyway.
    fills: (usize, usize),
}

impl Model {
    fn new(cache: ByteCache, evicts: bool, longest: u64, seed: u64) -> Self {
        Self {
            cache,
            evicts,
            longest,
            random: Random(seed),
            now: 1,
            written: HashMap::new(),
            vacancies: HashMap::new(),
            fills: (0, 0),
        }
    }

    /// Keys of zero to forty bytes, few enough that they repeat.
    fn key(&mut self, keys: u64) -> Vec<u8> {
        let id = self.random.below(keys);
        let length = usize::try_from(id % 41).unwrap_or(0);
        let mut key = id.to_le_bytes().repeat(6);
        key.truncate(length.max(8 * usize::from(id != 0)));
        key
    }

    fn check_info(&self, key: &[u8], info: &Info) -> Result<&Written, String> {
        let written = self.written.get(key).ok_or("an entry of a removed key")?;
        let same = info.version == written.version
            && info.expires_at == written.expires_at
            && info.length == written.value.len();
        same.then_some(written)
            .ok_or_else(|| format!("{info:?} instead of {written:?}"))
    }

    fn get(&mut self, key: &[u8]) -> Checked {
        let mut value = vec![1, 2, 3];
        let found = if self.random.one_in(4) {
            self.cache.peek(key, self.now, &mut value)
        } else {
            self.cache.get(key, self.now, &mut value)
        };
        match found {
            Lookup::Hit(info) => {
                let written = self.check_info(key, &info)?;
                if value != written.value {
                    return Err(format!("{value:?} instead of {written:?}"));
                }
                if written.expires_at != 0 && written.expires_at <= self.now {
                    return Err(format!("{written:?} returned at {}", self.now));
                }
            }
            Lookup::Expired(info) => {
                let written = self.check_info(key, &info)?;
                if written.expires_at == 0 || written.expires_at > self.now {
                    return Err(format!("{written:?} expired at {}", self.now));
                }
            }
            Lookup::Miss(vacancy) => {
                if !self.evicts && self.written.contains_key(key) {
                    return Err(format!("{key:?} was lost"));
                }
                self.vacancies.insert(key.to_vec(), vacancy);
            }
        }
        Ok(())
    }

    fn condition(&mut self, key: &[u8]) -> Condition {
        let vacancy = self.vacancies.get(key).copied();
        let version = self.written.get(key).map(|written| written.version);
        match (self.random.below(8), version, vacancy) {
            (0, ..) => Condition::Absent,
            (1 | 2, Some(version), _) => Condition::Unchanged(version),
            (3 | 4, _, Some(vacancy)) => Condition::Vacant(vacancy),
            _ => Condition::Always,
        }
    }

    fn insert(&mut self, key: &[u8]) -> Checked {
        let value = self.random.bytes(self.longest);
        let expires_at = self.now + self.random.below(200);
        let options = Options {
            expires_at: expires_at * u64::from(self.random.one_in(3)),
            now: self.now,
            condition: self.condition(key),
        };
        let present = self.cache.info(key, 0).is_hit();
        let outcome = self.cache.insert(key, &value, options);
        let allowed = match options.condition {
            Condition::Always => true,
            Condition::Unchanged(_) => present,
            Condition::Absent => !present,
            Condition::Vacant(_) => !present && self.filled(outcome),
        };
        match outcome {
            Outcome::Stored(version) if allowed => {
                let expires_at = options.expires_at;
                let written = Written {
                    value,
                    version,
                    expires_at,
                };
                let old = self.written.insert(key.to_vec(), written);
                if old.is_some_and(|old| old.version == version) {
                    return Err(format!("{version:?} repeats"));
                }
            }
            Outcome::TooLarge if allowed && value.len() + key.len() > self.largest() => {
                self.written.remove(key);
            }
            Outcome::Changed if !allowed => return Ok(()),
            other => return Err(format!("{other:?} for {options:?}, present: {present}")),
        }
        self.vacancies.remove(key);
        Ok(())
    }

    /// Counts a write for a good vacancy. A change of another key in the same
    /// bucket may have outdated it.
    fn filled(&mut self, outcome: Outcome) -> bool {
        let filled = outcome != Outcome::Changed;
        self.fills.0 += usize::from(filled);
        self.fills.1 += usize::from(!filled);
        filled
    }

    fn largest(&self) -> usize {
        self.cache.largest_entry()
    }

    fn remove(&mut self, key: &[u8]) -> Checked {
        let present = self.cache.info(key, 0).is_hit();
        let version = self.written.get(key).map(|written| written.version);
        let removed = match version.filter(|_| self.random.one_in(2)) {
            Some(version) => self.cache.remove_if(key, version),
            None => self.cache.remove(key),
        };
        if removed != present {
            return Err(format!("removed: {removed}, present: {present}"));
        }
        self.written.remove(key);
        self.vacancies.remove(key);
        Ok(())
    }

    /// Changes a deadline, which leaves the value and the version alone.
    fn expire(&mut self, key: &[u8]) -> Checked {
        let present = self.cache.info(key, 0).is_hit();
        let expires_at = self.now + self.random.below(200);
        let expires_at = expires_at * u64::from(!self.random.one_in(3));
        let version = self.written.get(key).map(|written| written.version);
        let changed = match version.filter(|_| self.random.one_in(2)) {
            Some(version) => self.cache.expire_if(key, expires_at, version),
            None => self.cache.expire(key, expires_at),
        };
        if changed != present {
            // The one entry that a deadline makes too large is removed.
            let gone = present && !self.cache.info(key, 0).is_hit();
            let length = self.written.get(key).map_or(0, |old| old.value.len());
            if !gone || length + key.len() + 8 < self.largest() {
                return Err(format!("changed: {changed}, present: {present}"));
            }
        }
        if let Some(written) = self.written.get_mut(key) {
            written.expires_at = expires_at;
        }
        self.vacancies.remove(key);
        Ok(())
    }

    /// Removes expired entries, and checks every entry on the way.
    fn scan(&mut self) -> Checked {
        let mut cursor = Some(Cursor::START);
        let mut removed = Vec::new();
        let mut seen = 0;
        let mut wrong = Vec::new();
        while let Some(from) = cursor {
            cursor = self.cache.scan(from, 7, |key, info| {
                seen += 1;
                wrong.extend(self.check_info(key, info).err());
                let keep = !info.is_expired(self.now);
                removed.extend((!keep).then(|| key.to_vec()));
                keep
            });
        }
        for key in &removed {
            self.written.remove(key);
        }
        self.vacancies.clear();
        if seen != self.cache.len() + removed.len() {
            return Err(format!("{seen} seen, {} left", self.cache.len()));
        }
        wrong.pop().map_or(Ok(()), Err)
    }

    fn step(&mut self, keys: u64) -> Checked {
        self.now += self.random.below(3);
        let key = self.key(keys);
        match self.random.below(1_000) {
            0 => self.scan(),
            1 if self.random.one_in(5) => {
                self.cache.clear();
                self.written.clear();
                self.vacancies.clear();
                if self.cache.is_empty() {
                    Ok(())
                } else {
                    Err("entries after clear".into())
                }
            }
            2..=79 => self.remove(&key),
            80..=149 => self.expire(&key),
            150..=499 => self.insert(&key),
            _ => self.get(&key),
        }
    }

    fn run(&mut self, keys: u64, steps: usize) -> Checked {
        for step in 0..steps {
            self.step(keys)
                .map_err(|error| format!("step {step}: {error}"))?;
        }
        Ok(())
    }
}

fn build(memory: usize, average: usize, shards: usize) -> Result<ByteCache, String> {
    let builder = ByteCacheBuilder::new(memory).average_entry(average);
    builder.shards(shards).build().map_err(|e| e.to_string())
}

#[test]
fn nothing_is_lost_while_everything_fits() -> Checked {
    for seed in 0..4 {
        let cache = build(1 << 20, 64, 2)?;
        let mut model = Model::new(cache, false, 60, seed);
        model.run(500, 30_000)?;
        if model.fills.1 * 5 > model.fills.0 {
            return Err(format!("(filled, failed): {:?}", model.fills));
        }
    }
    Ok(())
}

#[test]
fn an_evicting_cache_never_returns_a_wrong_value() -> Checked {
    for (seed, average, longest, shards) in [
        (1, 64, 100, 1),
        (2, 16, 300, 1),
        (3, 512, 40, 2),
        (4, 64, 3_000, 1),
        (5, 8, 20_000, 1),
    ] {
        let cache = build(64 << 10, average, shards)?;
        Model::new(cache, true, longest, seed)
            .run(3_000, 40_000)
            .map_err(|error| format!("seed {seed}, {error}"))?;
    }
    Ok(())
}

#[test]
fn the_memory_stays_within_its_budget() -> Checked {
    for (memory, average, largest) in [
        (64 << 10, 1, 1),
        (1 << 20, 24, 16 << 10),
        (3_000_000, 4_096, 256 << 10),
        (50 << 20, 100, 1 << 20),
    ] {
        let builder = ByteCacheBuilder::new(memory).average_entry(average);
        let cache = builder.largest_entry(largest).build();
        let total = cache.map_err(|e| e.to_string())?.memory().total();
        if total > memory || total < memory - memory / 50 {
            return Err(format!("{total} bytes of {memory}"));
        }
    }
    Ok(())
}

#[test]
fn a_full_cache_holds_what_its_memory_should() -> Checked {
    let cache = build(4 << 20, 88, 4)?;
    for key in 0..200_000_u64 {
        cache.insert(&key.to_le_bytes().repeat(3), &[7; 64], Options::default());
    }
    // 88 bytes of key and value, and about 30 of everything else.
    let each = cache.memory().total() / cache.len();
    if each > 120 {
        return Err(format!("{each} bytes for each entry"));
    }
    Ok(())
}
