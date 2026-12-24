//! Batches of inserts.

use super::*;

#[test]
fn insert_many_leaves_the_cache_as_inserting_one_at_a_time_does() {
    // Batches share a pin and retire their removals together; the
    // entries, replacements, and evictions are those of single inserts.
    let build = || {
        ShardedCacheBuilder::new(500)
            .shards(1)
            .hasher(BuildHasherDefault::<DefaultHasher>::default())
            .build::<u64, u64>()
    };
    let (one, many) = (build(), build());
    // Under Miri, a fifth of the inserts over fewer keys: still more
    // keys than the shard holds, and repeats that replace and re-admit.
    let (inserts, keys) = if cfg!(miri) {
        (1_000, 700)
    } else {
        (5_000, 1_700)
    };
    let pairs: Vec<(u64, u64)> = (0..inserts).map(|index| (index % keys, index)).collect();
    for &(key, value) in &pairs {
        one.insert(key, value);
    }
    assert_eq!(many.insert_many(pairs.iter().copied()), pairs.len());
    assert_eq!(many.len(), one.len());
    assert_eq!(many.stats().evictions, one.stats().evictions);
    for key in 0..keys {
        assert_eq!(many.peek(&key), one.peek(&key), "key {key}");
    }
    assert_eq!(many.insert_many(std::iter::empty()), 0);
    assert_eq!(many.insert_many([(9_999, 1)]), 1);
    assert_eq!(many.peek(&9_999), Some(1));
    // A value over the weight limit is refused and removes the key.
    let weighted = ShardedCacheBuilder::new(100)
        .max_weight(100)
        .weighter(|_: &u64, value: &u64| *value)
        .build::<u64, u64>();
    assert_eq!(weighted.insert_many([(1, 1), (2, 2), (1, 1_000)]), 2);
    assert_eq!(weighted.peek(&1), None);
    assert_eq!(weighted.peek(&2), Some(2));
}

#[test]
fn insert_many_pins_once_a_chunk_and_prefetches_each_home_bucket_first() {
    // A pin per insert holds back the loads after it; a chunk of a batch
    // takes one and starts loading every key's home bucket before
    // inserting.
    let cache = ShardedCacheBuilder::new(1_000).build::<u64, u64>();
    let homes: Vec<usize> = (0..64_u64)
        .map(|key| {
            let hash = cache.hash(&key);
            let shard = cache.shard(hash);
            std::ptr::from_ref(&shard.buckets[shard.home(hash)]) as usize
        })
        .collect();
    let pins = crate::sharded_arena::pins_taken();
    PREFETCHED.with(|prefetched| prefetched.borrow_mut().clear());
    assert_eq!(cache.insert_many((0..64).map(|key| (key, key))), 64);
    assert_eq!(
        crate::sharded_arena::pins_taken() - pins,
        64 / INSERT_MANY_CHUNK
    );
    let prefetched = PREFETCHED.with(std::cell::RefCell::take);
    assert_eq!(prefetched, homes, "an empty cache prefetches nothing else");
    for key in 0..64 {
        assert_eq!(cache.get(&key), Some(key));
    }
}

#[test]
fn insert_many_waits_for_its_callers_pairs_unpinned() {
    // The pairs may come from a channel or a file. A pin held while they do
    // keeps every entry the whole cache removes meanwhile.
    let cache = ShardedCache::<u64, u64>::new(1_000);
    let mut pinned = Vec::new();
    let pairs = (0..100_u64).map(|key| {
        if crate::sharded_arena::pins_held() != 0 {
            pinned.push(key);
        }
        (key, key)
    });
    assert_eq!(cache.insert_many(pairs), 100);
    assert!(pinned.is_empty(), "pinned while pairs {pinned:?} came");
}

#[test]
#[cfg_attr(miri, ignore = "fifty thousand inserts")]
fn a_long_insert_many_lets_its_removed_entries_be_reclaimed() {
    // One pin held for a whole batch would block every advance past
    // its epoch, so each removed entry would wait for the batch's end.
    let queued = |batched: bool| {
        let cache = ShardedCacheBuilder::new(500).shards(1).build::<u64, u64>();
        if batched {
            cache.insert_many((0..50_000).map(|key| (key, key)));
        } else {
            for key in 0..50_000 {
                cache.insert(key, key);
            }
        }
        cache
            .retired
            .queued(crate::sharded_arena::retired_queue_index())
    };
    let (single, batched) = (queued(false), queued(true));
    assert!(
        batched <= 2 * single.max(INSERT_MANY_CHUNK),
        "{batched} removed entries await reclamation, against {single} for single inserts"
    );
}

#[test]
#[cfg_attr(miri, ignore = "forty thousand inserts")]
fn insert_many_drains_a_reclamation_backlog_as_inserts_do() {
    // A pinned reader holds back every removal's reclamation. Once it
    // leaves, each write reclaims one more entry than it retires until
    // the backlog is gone; batches that retire a full reclamation batch
    // at a time never would, and the slab region would run out.
    let queued = |batched: bool| {
        let cache = ShardedCacheBuilder::new(500).shards(1).build::<u64, u64>();
        {
            let _reader = cache.pin();
            for key in 0..5_000 {
                cache.insert(key, key);
            }
        }
        let backlog = cache
            .retired
            .queued(crate::sharded_arena::retired_queue_index());
        let keys = 5_000..20_000;
        if batched {
            cache.insert_many(keys.map(|key| (key, key)));
        } else {
            for key in keys {
                cache.insert(key, key);
            }
        }
        let left = cache
            .retired
            .queued(crate::sharded_arena::retired_queue_index());
        (backlog, left)
    };
    let ((backlog, single), (_, batched)) = (queued(false), queued(true));
    assert!(backlog > 4_000, "the reader held back {backlog} removals");
    assert!(
        batched <= 2 * single.max(INSERT_MANY_CHUNK),
        "{batched} of {backlog} held-back removals await reclamation after a batch, \
         against {single} after single inserts"
    );
}
