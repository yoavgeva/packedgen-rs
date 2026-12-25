use std::collections::HashMap;

use crate::{ByteCache, ByteCacheBuilder, Condition, Lookup, Options};

type Checked = Result<(), crate::OutOfMemory>;

fn insert(cache: &ByteCache, key: u64, value: &[u8]) {
    cache.insert(&key.to_le_bytes(), value, Options::default());
}

/// Where each entry's words start, and how many they are, by key.
fn places(cache: &ByteCache) -> HashMap<Vec<u8>, (usize, usize)> {
    let mut places = HashMap::new();
    for shard in &cache.shards {
        let table = shard.table();
        for slot in (0..table.buckets.len()).flat_map(|bucket| table.slots_of(bucket)) {
            let Some((place, entry)) = table.entry(slot) else {
                continue;
            };
            let mut key = Vec::new();
            entry.copy_key(&mut key);
            places.insert(key, (place, entry.words()));
        }
    }
    places
}

/// Fills the cache several times over and reads all that stayed three times.
/// Returns the most entries and the most words that one more write moves.
fn moved_among_read_entries(cache: &ByteCache, value: &[u8]) -> (usize, usize) {
    let mut next = 0;
    while cache.stats().evictions < 2 * u64::try_from(cache.len()).unwrap_or(0) + 100 {
        insert(cache, next, value);
        next += 1;
    }
    let mut before = places(cache);
    for key in before.keys().cycle().take(3 * before.len()) {
        assert!(cache.get(key, 0, &mut ()).is_hit());
    }
    let mut most = (0, 0);
    for key in next..next + 50 {
        insert(cache, key, b"new");
        let after = places(cache);
        let moved = before.iter().filter_map(|(key, (place, words))| {
            let (now, _) = after.get(key)?;
            (now != place).then_some(*words)
        });
        let (entries, words) =
            moved.fold((0, 0), |(entries, sum), words| (entries + 1, sum + words));
        most = (most.0.max(entries), most.1.max(words));
        before = after;
    }
    most
}

#[test]
fn a_write_among_read_entries_moves_few_when_the_table_is_full() -> Checked {
    // Entries far smaller than expected fill the table before the memory.
    let builder = ByteCacheBuilder::new(4 << 20).average_entry(1_024);
    let (entries, _) = moved_among_read_entries(&builder.shards(1).build()?, b"v");
    assert!(entries <= 72, "{entries} entries moved for one write");
    Ok(())
}

#[test]
fn a_write_among_large_read_entries_moves_few_words() -> Checked {
    let builder = ByteCacheBuilder::new(64 << 20).largest_entry(1 << 20);
    let cache = builder.average_entry(256 << 10).shards(1).build()?;
    let (_, words) = moved_among_read_entries(&cache, &vec![7; 256 << 10]);
    assert!(words <= 72 << 10, "{words} words moved for one write");
    Ok(())
}

/// The entries in the rings, removed ones included.
fn queued(cache: &ByteCache) -> usize {
    let queued = |shard: &crate::shard::Shard| shard.write(|writer, _| writer.queues.queued());
    cache.shards.iter().map(queued).sum()
}

#[test]
fn a_write_passes_few_of_the_entries_that_were_removed() -> Checked {
    // The table is full, so words that removed entries left don't help.
    let builder = ByteCacheBuilder::new(4 << 20).average_entry(1_024);
    let cache = builder.shards(1).build()?;
    let mut key = 0;
    while cache.stats().evictions < 100 {
        insert(&cache, key, b"v");
        key += 1;
    }
    for removed in key..key + 10_000 {
        insert(&cache, removed, b"v");
        cache.remove(&removed.to_le_bytes());
    }
    let mut most = 0;
    for key in key..key + 500 {
        let before = queued(&cache);
        insert(&cache, key, b"v");
        most = most.max(before.saturating_sub(queued(&cache)));
    }
    assert!(most <= 130, "{most} entries passed for one write");
    Ok(())
}

/// The share of a read set of keys that stays while as many keys as the
/// cache holds eight times pass through it once.
fn stays_through_a_scan(cache: &ByteCache, value: &[u8]) -> f64 {
    let mut key = 0;
    while cache.stats().evictions == 0 {
        insert(cache, key, value);
        key += 1;
    }
    let capacity = key;
    let hot = capacity / 2;
    // Read as they are written, until they have settled.
    for _ in 0..4 {
        for key in 0..hot {
            if let Lookup::Miss(vacancy) = cache.get(&key.to_le_bytes(), 0, &mut ()) {
                let condition = Condition::Vacant(vacancy);
                let options = Options {
                    condition,
                    ..Options::default()
                };
                cache.insert(&key.to_le_bytes(), value, options);
            }
        }
    }
    for cold in capacity..9 * capacity {
        insert(cache, cold, value);
    }
    let left = (0..hot).filter(|key| cache.info(&key.to_le_bytes(), 0).is_hit());
    let share = |count: u64| f64::from(u32::try_from(count).unwrap_or(0));
    share(u64::try_from(left.count()).unwrap_or(0)) / share(hot)
}

#[test]
fn a_scan_leaves_the_read_entries_whatever_limits_the_cache() -> Checked {
    // With 16 bytes for each entry, the memory is the limit. With 128, the
    // table is.
    for average in [8, 16, 24, 32, 40, 48, 64, 128, 1_024] {
        let builder = ByteCacheBuilder::new(2 << 20).average_entry(average);
        let left = stays_through_a_scan(&builder.shards(1).build()?, &[7; 8]);
        assert!(left > 0.9, "average {average}: {left:.3} of the read keys");
    }
    Ok(())
}

#[test]
fn a_scan_leaves_the_read_entries_up_to_the_largest_size() -> Checked {
    for value in [1_000, 4_000, 8_000, 12_000, 16_000] {
        let builder = ByteCacheBuilder::new(8 << 20).largest_entry(16 << 10);
        let left = stays_through_a_scan(&builder.build()?, &vec![7; value]);
        assert!(left > 0.9, "{value} bytes: {left:.3} of the read keys");
    }
    Ok(())
}

#[test]
fn keys_that_keep_coming_back_take_the_places_of_unread_entries() -> Checked {
    let cache = ByteCacheBuilder::new(256 << 10).average_entry(16);
    let cache = cache.shards(1).build()?;
    let mut fresh = 0;
    while cache.stats().evictions < 5_000 {
        insert(&cache, fresh, &[1; 8]);
        fresh += 1;
    }
    let capacity = u64::try_from(cache.len()).unwrap_or(0);
    // They return long after their fingerprints are gone, so only their counts
    // tell them from the keys that come once. The counts are rough: a few keys
    // share theirs with others.
    let regular = u64::MAX - 100..u64::MAX;
    for _ in 0..8 {
        for key in regular.clone() {
            insert(&cache, key, &[1; 8]);
        }
        for _ in 0..2 * capacity {
            insert(&cache, fresh, &[1; 8]);
            fresh += 1;
        }
    }
    let stay = |key: &u64| cache.info(&key.to_le_bytes(), 0).is_hit();
    let left = regular.filter(stay).count();
    // 72 to 93 in 60 runs, and at most 23 if no count let a key stay.
    assert!(left > 50, "{left} of 100 keys that came 8 times are there");
    Ok(())
}

#[test]
fn by_default_the_largest_entry_has_room_to_wait_until_it_is_read() -> Checked {
    for memory in [16 << 20, 24 << 20, 96 << 20, 100 << 20] {
        for average in [1, 16, 128, 4_096] {
            for largest in [512, 16 << 10, 64 << 10] {
                let builder = ByteCacheBuilder::new(memory).average_entry(average);
                let cache = builder.largest_entry(largest).build()?;
                let room = cache.shards[0].write(|writer, _| writer.queues.waiting_room());
                let case = format!("{memory} bytes, {average} on average, up to {largest}");
                assert!(room * 8 > largest + 24, "{case}: {} bytes", room * 8);
            }
        }
    }
    Ok(())
}
