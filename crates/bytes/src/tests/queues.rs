use std::collections::HashMap;
use std::hash::BuildHasher;

use foldhash::fast::FixedState;

use crate::batch::Budget;
use crate::{ByteCache, ByteCacheBuilder, Condition, Lookup, Options, OutOfMemory};

type Checked = Result<(), OutOfMemory>;

fn insert(cache: &ByteCache<impl BuildHasher>, key: u64, value: &[u8]) {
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
    let both = |shard: &crate::shard::Shard| {
        shard.write(|writer, _| writer.queues.both().map(|queue| queue.ring.entries()))
    };
    cache.shards.iter().flat_map(both).sum()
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

/// A cache of one shard whose keys always have the same hashes. With others, a
/// key now and then shares its counts, and is taken for one that keeps coming.
fn fixed(memory: usize, average: usize) -> Result<ByteCache<FixedState>, OutOfMemory> {
    let builder = ByteCacheBuilder::new(memory).average_entry(average);
    builder.shards(1).hasher(FixedState::with_seed(0)).build()
}

/// A cache with small entries for the keys below `small`, all of them in the
/// main ring.
fn small_entries(small: u64) -> Result<ByteCache<FixedState>, OutOfMemory> {
    let cache = fixed(4 << 20, 48)?;
    for key in 0..small {
        insert(&cache, key, &[7; 48]);
    }
    assert_eq!(cache.stats().evictions, 0);
    Ok(cache)
}

fn read_often(cache: &ByteCache<impl BuildHasher>, keys: impl Iterator<Item = u64> + Clone) {
    for key in keys.clone().chain(keys.clone()).chain(keys) {
        assert!(cache.get(&key.to_le_bytes(), 0, &mut ()).is_hit());
    }
}

fn remove(cache: &ByteCache<impl BuildHasher>, keys: impl Iterator<Item = u64>) {
    for key in keys {
        assert!(cache.remove(&key.to_le_bytes()));
    }
}

fn count(cache: &ByteCache<impl BuildHasher>, keys: impl Iterator<Item = u64>) -> usize {
    let there = |key: &u64| cache.info(&key.to_le_bytes(), 0).is_hit();
    keys.filter(there).count()
}

/// The entries that were read often since main's hand last took a mark.
fn fully_marked(cache: &ByteCache<impl BuildHasher>) -> usize {
    let table = cache.shards[0].table();
    let slots = (0..table.buckets.len()).flat_map(|bucket| table.slots_of(bucket));
    let there = slots.filter(|slot| table.entry(*slot).is_some());
    there.filter(|slot| table.marks(*slot) == 0b11).count()
}

/// How many in 1,000 read entries a scan of longer ones leaves, in a cache that
/// some entries were removed from.
fn left_by_a_scan(removed: fn(&u64) -> bool, length: usize) -> Result<usize, OutOfMemory> {
    /// So many fill the main ring.
    const FULL: u64 = 46_750;
    let cache = small_entries(FULL)?;
    read_often(&cache, 0..FULL);
    remove(&cache, (0..FULL).filter(removed));
    for key in FULL..FULL + 200 + 12_000_000 / u64::try_from(length).unwrap_or(1) {
        insert(&cache, key, &vec![7; length]);
    }
    // Little more stays empty than the gaps that main tolerates.
    let entries = cache.memory().entries;
    let empty = (entries - cache.stats().live_bytes) * 100 / entries;
    assert!(empty < 9, "{length}: {empty}% empty");
    let read = (0..FULL).filter(|key| !removed(key));
    let (left, all) = (count(&cache, read.clone()), read.count());
    // Closing gaps moves nearly all entries here, and takes no marks. Entries of
    // the same length may have filled the gaps before the scan.
    if length > 48 && u64::try_from(all).is_ok_and(|all| all < FULL) {
        let marked = fully_marked(&cache);
        assert!(
            marked * 100 > all * 95,
            "{length}: {marked} of {all} marked"
        );
    }
    Ok(left * 1_000 / all)
}

/// Gaps let unread entries into main, but never at the cost of others there.
#[test]
fn a_scan_among_gaps_leaves_the_read_entries() -> Checked {
    for length in [48, 456, 3_000, 16_000] {
        // The counts of so many keys are rough, which costs a few without gaps
        // too: about 1% at the smallest length.
        let without_gaps = left_by_a_scan(|_| false, length)?;
        assert!(without_gaps > 980, "{length}: {without_gaps}");
        let scattered = left_by_a_scan(|key| key % 8 == 0, length)?;
        let far_from_the_hand = left_by_a_scan(|key| (40_000..45_750).contains(key), length)?;
        for left in [scattered, far_from_the_hand] {
            assert!(left + 5 > without_gaps, "{length}: {left}");
        }
    }
    Ok(())
}

/// Main then has room for the longer ones, but not the slots.
#[test]
fn a_scan_of_longer_entries_leaves_the_read_ones_when_the_table_is_full() -> Checked {
    for (average, hot, length) in [
        (1_024, 4_000, 1_000),
        (1_024, 2_000, 1_000),
        (1_024, 4_000, 4_000),
        (128, 28_000, 300),
    ] {
        let cache = fixed(4 << 20, average)?;
        for key in 0..hot {
            insert(&cache, key, b"readable");
        }
        let there = |key: &u64| cache.info(&key.to_le_bytes(), 0).is_hit();
        let read: Vec<_> = (0..hot).filter(there).collect();
        read_often(&cache, read.iter().copied());
        for key in hot..3 * hot + 4_000 {
            insert(&cache, key, &vec![7; length]);
        }
        let (left, all) = (count(&cache, read.iter().copied()), read.len());
        assert!(
            left * 100 > all * 95,
            "{average}, {length}: {left} of {all}"
        );
    }
    Ok(())
}

#[test]
fn unread_entries_fill_what_a_sweep_left_empty() -> Checked {
    // The oldest two thirds go, and entries come that are far larger.
    let cache = small_entries(46_000)?;
    remove(&cache, 0..30_667);
    for key in 46_000..46_300 {
        insert(&cache, key, &[7; 16_000]);
    }
    assert_eq!(count(&cache, 30_667..46_000), 15_333);
    let large = count(&cache, 46_000..46_300);
    assert!(large > 130, "{large} large entries");
    Ok(())
}

/// The table was full of entries so small that they leave no gaps to speak of.
#[test]
fn unread_entries_go_to_a_main_ring_that_is_mostly_empty() -> Checked {
    let cache = fixed(4 << 20, 1_024)?;
    let mut end = 0;
    while cache.stats().evictions < 500 {
        insert(&cache, end, b"v");
        end += 1;
    }
    let there = |key: &u64| cache.info(&key.to_le_bytes(), 0).is_hit();
    remove(&cache, (0..end - 200).filter(there));
    for key in end..end + 300 {
        insert(&cache, key, &[7; 8_000]);
    }
    let left = count(&cache, end..end + 300);
    assert!(left > 250, "{left} of 300");
    Ok(())
}

#[test]
fn unread_entries_take_gaps_of_their_length() -> Checked {
    let cache = small_entries(0)?;
    let small = |key: &u64| !key.is_multiple_of(246);
    let mut end = 0;
    while cache.stats().evictions == 0 {
        insert(&cache, end, &vec![7; if small(&end) { 48 } else { 16_000 }]);
        end += 1;
    }
    // The last ones wait in the probation ring, where larger ones replace them.
    let in_main = (0..end * 4 / 5).filter(small);
    assert_eq!(count(&cache, in_main.clone()), in_main.clone().count());
    let large: Vec<u64> = (0..end).filter(|key| !small(key)).collect();
    let there = |key: &u64| cache.info(&key.to_le_bytes(), 0).is_hit();
    remove(&cache, large.iter().copied().filter(there));
    for key in end..end + 200 {
        insert(&cache, key, &[7; 16_000]);
    }
    assert_eq!(count(&cache, in_main.clone()), in_main.count());
    let (new, gaps) = (count(&cache, end..end + 200), large.len());
    assert!(new * 100 > gaps * 80, "{new} for {gaps} gaps");
    Ok(())
}

/// Where main is half gaps, larger entries that belong there push out few, and
/// none that were read.
#[test]
fn entries_that_return_to_a_sparse_main_evict_few() -> Checked {
    let cache = small_entries(46_000)?;
    remove(&cache, (0..46_000).step_by(2));
    let read = (1..46_000).step_by(4);
    read_often(&cache, read.clone());
    // They are in main, so their longer values go there too.
    for key in (3..46_000).step_by(460) {
        insert(&cache, key, &[7; 4_800]);
    }
    assert_eq!(count(&cache, read.clone()), read.count());
    let left = count(&cache, (1..46_000).step_by(2));
    assert!(left > 21_500, "{left} of 23,000");
    Ok(())
}

#[test]
fn closing_gaps_leaves_a_part_of_the_budget() {
    let mut budget = Budget::new(10);
    budget.spend(1 << 20, true);
    assert!(budget.is_low() && !budget.is_spent());
    budget.spend(1 << 20, false);
    assert!(budget.is_spent());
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
                let [room, _] = cache.shards[0]
                    .write(|writer, _| writer.queues.both().map(|queue| queue.ring.capacity()));
                let case = format!("{memory} bytes, {average} on average, up to {largest}");
                assert!(room * 8 > largest + 24, "{case}: {} bytes", room * 8);
            }
        }
    }
    Ok(())
}
