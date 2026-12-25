//! What the words of a shard hold, after any operations: entries that the
//! table lists, and gaps that a list has, one after the other.

use std::collections::{BTreeMap, hash_map::RandomState};
use std::hash::{BuildHasher, Hasher};

use crate::entry::Entry;
use crate::ring::Ring;
use crate::shard::Shard;
use crate::sync::AtomicU64;
use crate::{ByteCache, ByteCacheBuilder, Lookup, Options, OutOfMemory};

type Checked = Result<(), OutOfMemory>;

struct Random(u64);

impl Random {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mixed = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        usize::try_from(mixed >> 32).unwrap_or(0) % bound
    }
}

/// The words of each entry that the table lists, by where it starts.
fn listed(shard: &Shard) -> BTreeMap<usize, usize> {
    let table = shard.table();
    let slots = (0..table.buckets.len()).flat_map(|bucket| table.slots_of(bucket));
    let entries: Vec<_> = slots.filter_map(|slot| table.entry(slot)).collect();
    let listed: BTreeMap<_, _> = entries.iter().map(|(at, e)| (*at, e.words())).collect();
    assert_eq!(listed.len(), entries.len(), "two slots with one place");
    listed
}

/// What a ring holds, by where it starts: the words of each entry, and of
/// each gap.
fn walk(region: &[AtomicU64], mut ring: Ring) -> [BTreeMap<usize, usize>; 2] {
    let mut found = [BTreeMap::new(), BTreeMap::new()];
    while let Some(place) = ring.front() {
        let entry = Entry::read(region, place);
        let (words, dead) = entry.map_or((0, true), |e| (e.words(), e.is_dead()));
        assert!(words != 0, "nothing at {place}");
        found[usize::from(dead)].insert(place, words);
        ring.pop(words, dead);
    }
    found
}

/// Checks both rings, and returns the words of their gaps.
fn check(shard: &Shard) -> usize {
    let mut listed = listed(shard);
    let entries = listed.len();
    let gaps = shard.write(|writer, table| {
        assert_eq!(writer.queues.entries(), entries);
        writer.queues.both().map(|queue| {
            let [entries, gaps] = walk(table.region, queue.ring);
            for (place, words) in entries {
                assert_eq!(listed.remove(&place), Some(words), "the entry at {place}");
            }
            let mut found = queue.gaps(table.region);
            found.sort_unstable();
            assert!(found.iter().eq(gaps.keys()), "{found:?} listed of {gaps:?}");
            assert_eq!(queue.ring.dead(), gaps.values().sum());
            queue.ring.dead()
        })
    });
    assert!(listed.is_empty(), "outside of both rings: {listed:?}");
    gaps.iter().sum()
}

fn value(key: usize, length: usize) -> Vec<u8> {
    vec![key.to_le_bytes()[0]; length]
}

/// Checks the layout after every few of `steps` random operations on `keys`
/// keys, whose values have up to `longest` bytes. Returns the most gap words.
fn run(cache: &ByteCache, keys: usize, longest: usize, steps: usize) -> usize {
    let mut random = Random(5);
    let mut most = 0;
    for step in 0..steps {
        let id = random.below(keys);
        let key = id.to_le_bytes();
        let now = u64::try_from(step).unwrap_or(0);
        let expires_at = now + 1 + u64::try_from(random.below(5_000)).unwrap_or(0);
        match random.below(100) {
            0 if random.below(30) == 0 => cache.clear(),
            0..15 => _ = cache.remove(&key),
            15..25 => _ = cache.expire(&key, expires_at),
            25..50 => {
                let mut read = Vec::new();
                if let Lookup::Hit(info) = cache.get(&key, now, &mut read) {
                    assert_eq!(read, value(id, info.length));
                }
            }
            chance => {
                let options = Options {
                    now,
                    expires_at: expires_at * u64::from(chance < 60),
                    ..Options::default()
                };
                let length = random.below(longest + 1);
                cache.insert(&key, &value(id, length), options);
            }
        }
        if step % 16 == 0 {
            most = most.max(cache.shards.iter().map(check).sum());
        }
    }
    most
}

#[test]
fn every_word_belongs_to_one_entry_or_one_gap() -> Checked {
    // Plenty of room, less than all keys need, and few but large entries.
    for (keys, longest) in [(300, 60), (3_000, 200), (200, 4_000)] {
        let builder = ByteCacheBuilder::new(64 << 10).average_entry(longest / 2 + 8);
        let cache = builder.shards(1).build()?;
        let gaps = run(&cache, keys, longest, 40_000);
        assert!(gaps > 0, "{keys} keys left no gap");
    }
    Ok(())
}

/// Gives the same key another hash each time, against the rules.
#[derive(Clone, Default)]
struct Broken(RandomState, std::rc::Rc<std::cell::Cell<u64>>);

impl BuildHasher for Broken {
    type Hasher = std::hash::DefaultHasher;

    fn build_hasher(&self) -> Self::Hasher {
        self.1.set(self.1.get() + 1);
        let mut hasher = self.0.build_hasher();
        hasher.write_u64(self.1.get());
        hasher
    }
}

/// The hand then finds entries that no slot seems to have. It must not take
/// them for gaps, whose words hold links.
#[test]
fn a_hasher_that_breaks_the_rules_loses_entries_and_nothing_else() -> Checked {
    let builder = ByteCacheBuilder::new(64 << 10).hasher(Broken::default());
    let cache = builder.shards(1).build()?;
    let mut random = Random(9);
    for step in 0..20_000 {
        let id = random.below(500);
        let length = random.below(200);
        cache.insert(&id.to_le_bytes(), &value(id, length), Options::default());
        cache.remove(&random.below(500).to_le_bytes());
        let mut read = Vec::new();
        if let Lookup::Hit(info) = cache.get(&id.to_le_bytes(), 0, &mut read) {
            assert_eq!(read, value(id, info.length));
        }
        if step % 16 == 0 {
            check(&cache.shards[0]);
        }
    }
    Ok(())
}
