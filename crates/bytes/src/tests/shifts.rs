//! What a cache keeps once other keys are read than before.

use crate::{ByteCache, ByteCacheBuilder, Options, OutOfMemory};

type Checked = Result<(), OutOfMemory>;

const VALUE: [u8; 16] = [1; 16];

/// Reads `key`, or fills it after a miss. Returns whether it was there.
fn access(cache: &ByteCache, key: u64, value: &[u8], now: u64, expires_at: u64) -> bool {
    let key = key.to_le_bytes();
    let there = cache.get(&key, now, &mut ()).is_hit();
    if !there {
        let options = Options {
            expires_at,
            now,
            ..Options::default()
        };
        cache.insert(&key, value, options);
    }
    there
}

/// A number below `limit`, any as likely as another.
fn draw(state: &mut u64, limit: u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mixed = (*state ^ (*state >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    (mixed >> 16) % limit
}

/// A cache of one shard, and how many entries it holds.
fn small() -> Result<(ByteCache, u64), OutOfMemory> {
    let cache = ByteCacheBuilder::new(256 << 10).average_entry(24);
    let cache = cache.shards(1).build()?;
    let mut capacity = 0;
    while cache.stats().evictions == 0 {
        access(&cache, capacity, &VALUE, 0, 0);
        capacity += 1;
    }
    cache.clear();
    Ok((cache, capacity))
}

#[test]
fn keys_that_nobody_reads_any_more_make_room_for_others() -> Checked {
    for tenths in [11, 13, 15] {
        // A few more keys than fit, read at random: main holds keys of high
        // counts, and what it evicts sets a high bar for others.
        let (cache, capacity) = small()?;
        let mut state = tenths;
        for _ in 0..60 * capacity {
            let key = draw(&mut state, capacity * tenths / 10);
            access(&cache, key, &VALUE, 0, 0);
        }
        // Then a loop over other keys, which come back but are not read
        // while they wait in probation.
        let others = capacity * 3 / 2;
        let mut hits = 0;
        for pass in 0..100 {
            for key in 0..others {
                let hit = access(&cache, 1 << 40 | key, &VALUE, 0, 0);
                hits += u64::from(hit && pass >= 90);
            }
        }
        let share = hits * 100 / (10 * others);
        assert!(share > 40, "{share}% of hits after {tenths} tenths");
    }
    Ok(())
}

#[test]
fn a_hot_set_settles_after_entries_that_all_expired() -> Checked {
    let (cache, capacity) = small()?;
    let once = |now: u64| 1 << 50 | now;
    let mut now = 0;
    for _ in 0..120 * capacity {
        now += 1;
        access(&cache, once(now), &VALUE, now, now + capacity / 3);
    }
    let (mut hits, mut reads, mut state) = (0, 0, 1);
    for turn in 0..60 * capacity {
        now += 1;
        if !now.is_multiple_of(10) {
            access(&cache, once(now), &VALUE, now, 0);
            continue;
        }
        let hit = access(&cache, draw(&mut state, capacity / 5), &VALUE, now, 0);
        if turn > 50 * capacity {
            reads += 1;
            hits += u64::from(hit);
        }
    }
    let share = hits * 100 / reads;
    assert!(share > 90, "{share}% of hits");
    Ok(())
}

#[test]
fn a_low_guess_of_the_average_keeps_up_with_new_keys() -> Checked {
    let share = |average| -> Result<u64, OutOfMemory> {
        let cache = ByteCacheBuilder::new(2 << 20).average_entry(average);
        let cache = cache.shards(1).build()?;
        let (mut hits, mut state) = (0, 1);
        for turn in 0..300_000 {
            // The product of two draws: low keys are read more often.
            let key = draw(&mut state, 90) * draw(&mut state, 90);
            let hit = access(&cache, (turn / 40_000) << 40 | key, &[1; 1_000], 0, 0);
            hits += u64::from(hit && turn >= 100_000);
        }
        Ok(hits / 2_000)
    };
    let (right, low) = (share(1_008)?, share(100)?);
    assert!(low + 4 > right, "{low}% of hits instead of {right}%");
    Ok(())
}
