//! What must hold of every shard's table between operations.

use std::collections::HashSet;
use std::hash::BuildHasher;
use std::sync::atomic::Ordering;

use super::super::bucket::{OVERFLOW_MAX, SLOTS, overflow, tag};
use super::super::entry::entry;
use super::super::{RemovalListener, ShardedCache, Weighter};

/// Checks every shard's table against its entries and counts: each key
/// lives once, in its own shard, in one of its two candidate buckets, under
/// its tag, flagged as displaced exactly when outside its home; every home
/// counts its displaced keys unless the count saturated; and the shard's
/// length and weight are its entries' count and summed weight, within its
/// limits.
pub(super) fn check_tables<V, W, S, L>(cache: &ShardedCache<u64, V, W, S, L>)
where
    W: Weighter<u64, V>,
    S: BuildHasher,
    L: RemovalListener<u64, V>,
{
    for index in 0..cache.shards.len() {
        check_shard(cache, index);
    }
}

/// Checks one shard for [`check_tables`].
#[allow(
    unsafe_code,
    reason = "reads entries the table publishes under the check's pin"
)]
fn check_shard<V, W, S, L>(cache: &ShardedCache<u64, V, W, S, L>, index: usize)
where
    W: Weighter<u64, V>,
    S: BuildHasher,
    L: RemovalListener<u64, V>,
{
    let pin = cache.epochs.pin();
    let shard = cache.view(index);
    let writer = shard.lock();
    let mut displaced_from = vec![0_u64; shard.buckets.len()];
    let mut keys = HashSet::new();
    let mut weight = 0;
    for (bucket, current) in shard.buckets.iter().enumerate() {
        for slot in 0..SLOTS {
            let raw = current.handles[slot].load(Ordering::Relaxed);
            if raw == 0 {
                assert_eq!(current.tag(slot), 0, "an empty slot keeps a tag");
                continue;
            }
            // SAFETY: the table publishes this handle while `pin` is held.
            let found = unsafe { entry(&pin, shard.handle(raw)) };
            let key = found.value().0;
            let hash = cache.hash(&key);
            assert_eq!(cache.shard_index(hash), index, "{key} in another shard");
            assert_eq!(current.tag(slot), tag(hash), "{key} under another tag");
            let (home, alternate) = shard.candidates(hash);
            assert!(
                bucket == home || bucket == alternate,
                "{key} in bucket {bucket}, outside {home} and {alternate}"
            );
            assert_eq!(current.is_displaced(slot), bucket != home);
            displaced_from[home] += u64::from(bucket != home);
            assert!(keys.insert(key), "{key} published twice");
            weight += found.weight();
        }
    }
    for (bucket, (current, displaced)) in shard.buckets.iter().zip(displaced_from).enumerate() {
        let counted = overflow(current.meta.load(Ordering::Relaxed));
        assert!(
            counted == displaced || counted == OVERFLOW_MAX,
            "bucket {bucket} counts {counted} displaced keys of {displaced}"
        );
    }
    assert_eq!(writer.len(), keys.len(), "shard {index}'s length");
    assert_eq!(writer.weight(), weight, "shard {index}'s weight");
    assert!(
        keys.len() <= shard.limits.capacity(),
        "shard {index} holds {} of {}",
        keys.len(),
        shard.limits.capacity()
    );
    assert!(weight <= shard.limits.weight(), "shard {index} overweight");
}
