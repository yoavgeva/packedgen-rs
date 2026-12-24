//! When and how the cache hashes its keys.

use super::*;

/// A hasher that notes when its thread hashes under an epoch pin.
#[derive(Clone, Default)]
struct PinWatching;

struct PinWatchingHasher(DefaultHasher);

thread_local! {
    static HASHED_UNDER_PIN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

impl Hasher for PinWatchingHasher {
    fn finish(&self) -> u64 {
        self.0.finish()
    }
    fn write(&mut self, bytes: &[u8]) {
        if crate::sharded_arena::pins_held() != 0 {
            HASHED_UNDER_PIN.set(true);
        }
        self.0.write(bytes);
    }
}

impl BuildHasher for PinWatching {
    type Hasher = PinWatchingHasher;
    fn build_hasher(&self) -> PinWatchingHasher {
        PinWatchingHasher(DefaultHasher::new())
    }
}

/// A hasher that notes each call of its one-shot `hash_one`.
#[derive(Clone, Default)]
struct NoOneShot;

thread_local! {
    static HASHED_ONE_SHOT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

impl BuildHasher for NoOneShot {
    type Hasher = DefaultHasher;
    fn build_hasher(&self) -> DefaultHasher {
        DefaultHasher::new()
    }
    fn hash_one<T: Hash>(&self, key: T) -> u64 {
        HASHED_ONE_SHOT.set(true);
        BuildHasherDefault::<DefaultHasher>::default().hash_one(key)
    }
}

#[test]
fn operations_hash_keys_through_build_hasher() {
    // `hash_one` is a generic default method that the compiler may keep
    // out of line. Built with one codegen unit, it was, and resident
    // hits at 1,000,000 entries ran 23% slower on Apple Silicon than
    // with the hasher's steps written out.
    let cache = ShardedCacheBuilder::new(100).hasher(NoOneShot).build();
    assert!(cache.insert(1_u64, 1_u64));
    assert!(cache.insert_with_ttl(2, 2, Duration::from_secs(60)));
    assert_eq!(cache.get(&1), Some(1));
    assert_eq!(cache.peek(&2), Some(2));
    assert!(cache.contains_key(&1));
    assert_eq!(cache.pin().get(&1), Some(&1));
    assert_eq!(cache.get_or_insert_with(&3, || 3), 3);
    assert_eq!(
        cache.get_or_try_insert_with(&4, || Ok::<_, Infallible>(4)),
        Ok(4)
    );
    assert!(cache.remove(&1));
    for key in 10..1_000 {
        cache.insert(key, key);
    }
    assert!(
        !HASHED_ONE_SHOT.get(),
        "the cache hashed through `hash_one`"
    );
}

/// A deterministic hasher that counts the keys its thread hashes.
#[derive(Clone, Default)]
struct Counting;

thread_local! {
    static KEYS_HASHED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

impl BuildHasher for Counting {
    type Hasher = DefaultHasher;
    fn build_hasher(&self) -> DefaultHasher {
        KEYS_HASHED.set(KEYS_HASHED.get() + 1);
        DefaultHasher::new()
    }
}

#[test]
#[cfg_attr(miri, ignore = "a thousand inserts counting hash calls")]
fn relocation_moves_residents_without_rehashing_their_keys() {
    // Both candidate buckets were full on 6% of inserts into a full
    // shard. Rehashing a resident to find its other bucket read its
    // entry, a cache miss apiece, before the move could start.
    let cache = ShardedCacheBuilder::new(1_000)
        .shards(1)
        .hasher(Counting)
        .build();
    let relocations = RELOCATIONS.with(std::cell::Cell::get);
    KEYS_HASHED.set(0);
    for key in 0..1_000_u64 {
        cache.insert(key, key);
    }
    assert!(
        RELOCATIONS.with(std::cell::Cell::get) > relocations,
        "filling the shard relocates keys"
    );
    assert_eq!(KEYS_HASHED.get(), 1_000, "each insert hashes only its key");
}

#[test]
fn reads_hash_their_keys_before_pinning() {
    // A pin's atomics hold back the loads after them, the key's
    // included: a read that hashed under its pin waited for the
    // previous read to finish instead of overlapping it.
    let cache = ShardedCacheBuilder::new(100).hasher(PinWatching).build();
    cache.insert(1_u64, 1_u64);
    HASHED_UNDER_PIN.set(false);
    assert_eq!(cache.get(&1), Some(1));
    assert_eq!(cache.get(&2), None);
    assert_eq!(cache.peek(&1), Some(1));
    assert!(cache.contains_key(&1));
    assert_eq!(cache.get_or_insert_with(&1, || 0), 1);
    assert!(!HASHED_UNDER_PIN.get());
}
