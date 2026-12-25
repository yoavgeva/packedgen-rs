//! What a store in front of a disk relies on, one promise at a time.

use std::hash::{BuildHasherDefault, DefaultHasher};

use packedgen_bytes::{
    ByteCache, ByteCacheBuilder, Condition, Cursor, Info, Lookup, Options, OutOfMemory, Outcome,
    Vacancy, Version,
};

type Checked = Result<(), Box<dyn std::error::Error>>;

fn plain(cache: &ByteCache, key: &[u8], value: &[u8]) -> Outcome {
    cache.insert(key, value, Options::default())
}

fn when(cache: &ByteCache, key: &[u8], value: &[u8], condition: Condition) -> Outcome {
    let options = Options {
        condition,
        ..Options::default()
    };
    cache.insert(key, value, options)
}

fn expiring(cache: &ByteCache, key: &[u8], value: &[u8], expires_at: u64) -> Outcome {
    let options = Options {
        expires_at,
        ..Options::default()
    };
    cache.insert(key, value, options)
}

fn hit(lookup: Lookup) -> Result<Info, String> {
    match lookup {
        Lookup::Hit(info) => Ok(info),
        other => Err(format!("{other:?} instead of a hit")),
    }
}

fn miss(lookup: Lookup) -> Result<Vacancy, String> {
    match lookup {
        Lookup::Miss(vacancy) => Ok(vacancy),
        other => Err(format!("{other:?} instead of a miss")),
    }
}

fn stored(outcome: Outcome) -> Result<Version, String> {
    match outcome {
        Outcome::Stored(version) => Ok(version),
        other => Err(format!("{other:?} instead of a stored entry")),
    }
}

/// The store changed its disk before a conditional change of the cache, so a
/// fill that read the disk earlier must fail even if the condition does too.
#[test]
fn a_conditional_change_of_an_absent_key_outdates_its_vacancies() -> Checked {
    let cache = ByteCache::new(1 << 20)?;
    let gone = stored(plain(&cache, b"k", b"1"))?;
    cache.remove(b"k");

    let slow = miss(cache.info(b"k", 0))?;
    let update = when(&cache, b"k", b"2", Condition::Unchanged(gone));
    assert_eq!(update, Outcome::Changed);
    let fill = when(&cache, b"k", b"1", Condition::Vacant(slow));
    assert_eq!(fill, Outcome::Changed, "after a failed write");

    let slow = miss(cache.info(b"k", 0))?;
    assert!(!cache.remove_if(b"k", gone));
    let fill = when(&cache, b"k", b"1", Condition::Vacant(slow));
    assert_eq!(fill, Outcome::Changed, "after a failed removal");

    let slow = miss(cache.info(b"k", 0))?;
    assert!(!cache.expire(b"k", 9));
    let fill = when(&cache, b"k", b"1", Condition::Vacant(slow));
    assert_eq!(fill, Outcome::Changed, "after a failed change of deadline");
    Ok(())
}

/// Keys that share a bucket with a busy counter must still get filled.
#[test]
fn overwrites_of_other_keys_leave_a_vacancy_good() -> Checked {
    let cache = ByteCacheBuilder::new(64 << 10).shards(1).build()?;
    let key = |id: u32| id.to_le_bytes();
    for id in 0..300_u32 {
        let vacancy = miss(cache.info(&key(id), 0))?;
        for other in 0..id {
            stored(plain(&cache, &key(other), &[7; 8]))?;
            assert!(cache.expire(&key(other), u64::from(id)));
        }
        // With a deadline from the start, no later one moves the entry.
        let options = Options {
            expires_at: 1,
            now: 0,
            condition: Condition::Vacant(vacancy),
        };
        let fill = cache.insert(&key(id), &[7; 8], options);
        stored(fill).map_err(|error| format!("key {id}: {error}"))?;
    }
    Ok(())
}

#[test]
fn a_deadline_changes_without_the_value_or_the_version() -> Checked {
    let cache = ByteCache::new(1 << 20)?;
    let lengths = (0..70).chain([1_000, 5_000]);
    for (length, had_one) in lengths.flat_map(|length| [(length, false), (length, true)]) {
        let written = vec![7; length];
        let first = if had_one { 5 } else { 0 };
        let version = stored(expiring(&cache, b"key", &written, first))?;
        let mut value = Vec::new();
        for expires_at in [90, 0, 80, 70, 0, 0, 60] {
            assert!(cache.expire(b"key", expires_at));
            let info = hit(cache.get(b"key", 50, &mut value))?;
            assert_eq!((info.version, info.expires_at), (version, expires_at));
            assert_eq!(value, written);
        }
        assert!(matches!(cache.info(b"key", 60), Lookup::Expired(_)));
        assert_eq!(cache.len(), 1);

        // Only the entry that the caller saw.
        assert!(cache.expire_if(b"key", 99, version));
        let newer = stored(expiring(&cache, b"key", &written, 5))?;
        assert!(!cache.expire_if(b"key", 98, version));
        assert_eq!(hit(cache.info(b"key", 1))?.expires_at, 5);
        assert_ne!(newer, version);
        assert!(cache.remove(b"key"));
    }
    Ok(())
}

/// An entry of the largest size has no room for a deadline to be added.
#[test]
fn a_deadline_never_leaves_an_entry_that_outlives_it() -> Checked {
    let cache = ByteCacheBuilder::new(64 << 10).shards(1).build()?;
    for extra in 0..40 {
        let value = vec![7; cache.largest_entry() - 3 + extra];
        if plain(&cache, b"key", &value) == Outcome::TooLarge {
            continue;
        }
        let set = cache.expire(b"key", 9);
        assert_eq!(cache.info(b"key", 5).is_hit(), set, "{extra}");
        assert!(!cache.info(b"key", 9).is_hit(), "{extra}");
    }
    Ok(())
}

#[test]
fn a_peek_copies_the_value_and_does_not_count_as_a_read() -> Checked {
    // The same places for the same keys each time.
    type Cache = ByteCache<BuildHasherDefault<DefaultHasher>>;
    let survivors = |look: fn(&Cache, &[u8]) -> bool| -> Result<usize, OutOfMemory> {
        let builder = ByteCacheBuilder::new(256 << 10).average_entry(16);
        let builder = builder.shards(1).hasher(BuildHasherDefault::default());
        let cache = builder.build()?;
        let key = |id: u32| id.to_le_bytes();
        for id in 0..1_000 {
            cache.insert(&key(id), &id.to_le_bytes(), Options::default());
        }
        for _ in 0..3 {
            for id in 0..1_000 {
                assert!(look(&cache, &key(id)));
            }
        }
        for id in 1_000..100_000 {
            cache.insert(&key(id), &id.to_le_bytes(), Options::default());
        }
        Ok((0..1_000)
            .filter(|id| cache.info(&key(*id), 0).is_hit())
            .count())
    };
    let get = survivors(|cache, key| {
        let mut value = Vec::new();
        cache.get(key, 0, &mut value).is_hit() && value == key
    })?;
    let peek = survivors(|cache, key| {
        let mut value = Vec::new();
        cache.peek(key, 0, &mut value).is_hit() && value == key
    })?;
    let unread = survivors(|_, _| true)?;
    assert_eq!(peek, unread, "{get} after gets");
    assert!(get > 900 && unread < 600, "{get} read, {unread} unread");
    Ok(())
}

/// A host that calls from another language carries these as integers.
#[test]
fn versions_vacancies_and_cursors_travel_as_bits() -> Checked {
    let cache = ByteCacheBuilder::new(1 << 20).shards(4).build()?;
    let vacancy = Vacancy::from_bits(miss(cache.info(b"k", 0))?.to_bits());
    let version = stored(when(&cache, b"k", b"v", Condition::Vacant(vacancy)))?;
    for id in 0..100_u8 {
        stored(plain(&cache, &[id], b"v"))?;
    }
    let mut seen = 0;
    let mut bits = Some(Cursor::START.to_bits());
    while let Some(from) = bits {
        let next = cache.scan(Cursor::from_bits(from), 3, |_, _| {
            seen += 1;
            true
        });
        bits = next.map(Cursor::to_bits);
    }
    assert_eq!(seen, 101);
    assert_eq!(
        cache.scan(Cursor::from_bits(u64::MAX), 3, |_, _| true),
        None
    );
    assert!(cache.remove_if(b"k", Version::from_bits(version.to_bits())));
    Ok(())
}

#[test]
fn a_shard_count_never_breaks_the_budget_or_the_largest_entry() -> Checked {
    let check = |memory: usize, average: usize, largest: usize| -> Checked {
        let builder = ByteCacheBuilder::new(memory).average_entry(average);
        let builder = builder.largest_entry(largest);
        let shards = [1, 7, 32, 128, 512, usize::MAX].map(|most| builder.clone().shards(most));
        for builder in shards.into_iter().chain([builder]) {
            let case = format!("{builder:?}");
            let cache = builder.build()?;
            assert!(cache.memory().total() <= memory, "{case}");
            // A cache of less than eight of them takes less.
            let takes = cache.largest_entry();
            assert!(takes >= largest || memory < 8 * largest, "{takes}: {case}");
        }
        Ok(())
    };
    for memory in [64 << 10, 70_136, 145_554, 256 << 10, 1 << 20, 16 << 20] {
        for average in [1, 16, 128, 4_096] {
            for largest in [100, 1_000, 1_239, 10_000, memory / 8] {
                check(memory, average, largest)?;
            }
        }
    }
    Ok(())
}

#[test]
fn a_cleared_cache_takes_no_fill_from_before() -> Checked {
    let cache = ByteCache::new(1 << 20)?;
    let Lookup::Miss(vacancy) = cache.info(b"k", 0) else {
        return Err("an empty cache has the key".into());
    };
    cache.clear();
    let condition = Condition::Vacant(vacancy);
    let fill = Options {
        condition,
        ..Options::default()
    };
    assert_eq!(cache.insert(b"k", b"old", fill), Outcome::Changed);
    Ok(())
}

#[test]
fn one_scan_of_everything_visits_each_entry_once() -> Checked {
    let cache = ByteCacheBuilder::new(4 << 20).average_entry(16);
    let cache = cache.shards(1).build()?;
    for id in 0..20_000_u32 {
        stored(plain(&cache, &id.to_le_bytes(), b"v"))?;
    }
    let mut visits = std::collections::HashMap::new();
    let end = cache.scan(Cursor::START, usize::MAX, |key, _| {
        *visits.entry(key.to_vec()).or_insert(0) += 1;
        true
    });
    assert_eq!(end, None);
    assert_eq!(visits.len(), cache.len());
    assert!(visits.values().all(|visits| *visits == 1));
    Ok(())
}

#[test]
fn an_overwrite_of_another_size_keeps_the_entrys_standing() -> Checked {
    let builder = ByteCacheBuilder::new(256 << 10).average_entry(16);
    let cache = builder.shards(1).build()?;
    let key = |id: u32| id.to_le_bytes();
    for id in 0..1_000 {
        stored(plain(&cache, &key(id), &[1; 8]))?;
    }
    for id in (0..3_000).map(|id| id % 1_000) {
        assert!(cache.get(&key(id), 0, &mut ()).is_hit());
    }
    // Every read key gets a longer value in the middle of a scan.
    for id in 1_000..60_000 {
        stored(plain(&cache, &key(id), &[1; 8]))?;
        if let Some(read) = id.checked_sub(30_000).filter(|read| *read < 1_000) {
            stored(plain(&cache, &key(read), &[2; 40]))?;
        }
    }
    let left = (0..1_000).filter(|id| cache.info(&key(*id), 0).is_hit());
    let left = left.count();
    assert!(left > 900, "{left} of the read keys");
    Ok(())
}

/// Keys whose values change their length with every write, in a cache that
/// has little more room than they need.
#[test]
fn values_that_change_their_length_hardly_cost_other_entries() -> Checked {
    const KEYS: u32 = 20_000;
    let mut seed = 7_u64;
    let mut random = move |below: u32| {
        seed = seed.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
        u32::try_from(seed >> 40).unwrap_or(0) % below
    };
    let builder = ByteCacheBuilder::new(2_300 << 10).average_entry(68);
    let cache = builder.shards(1).build()?;
    let mut write = |id: u32| {
        let value = vec![7; usize::try_from(32 + random(65)).unwrap_or(0)];
        stored(plain(&cache, &id.to_le_bytes(), &value)).map(drop)
    };
    (0..KEYS).try_for_each(&mut write)?;
    assert_eq!(cache.stats().evictions, 0, "they fit at first");
    for step in 0..10 * KEYS {
        write(step.wrapping_mul(7_919) % KEYS)?;
    }
    let left = cache.len();
    assert!(left > 19_400, "{left} of {KEYS} keys");
    Ok(())
}
