//! Hashers that make keys share shards, buckets, and tags.

use std::hash::{BuildHasher, Hasher};

/// Sends every key to one shard, one home bucket, and one tag, so a key
/// pair's two buckets hold all the cache can.
#[derive(Clone, Default)]
pub(super) struct Colliding;

pub(super) struct CollidingHasher;

impl Hasher for CollidingHasher {
    fn finish(&self) -> u64 {
        0
    }
    fn write(&mut self, _: &[u8]) {}
}

impl BuildHasher for Colliding {
    type Hasher = CollidingHasher;
    fn build_hasher(&self) -> CollidingHasher {
        CollidingHasher
    }
}

/// Keys that share a few hash patterns: shards, home buckets, and tags
/// collide often but not always.
#[derive(Clone, Default)]
pub(super) struct Clustered;

pub(super) struct ClusteredHasher(u64);

impl Hasher for ClusteredHasher {
    fn finish(&self) -> u64 {
        // Eight patterns, each a well-mixed hash.
        let mut mixed = (self.0 % 8).wrapping_add(0x9e37_79b9_7f4a_7c15);
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ (mixed >> 31)
    }
    fn write(&mut self, bytes: &[u8]) {
        assert!(bytes.is_empty(), "only `u64` keys");
    }
    fn write_u64(&mut self, key: u64) {
        self.0 = key;
    }
}

impl BuildHasher for Clustered {
    type Hasher = ClusteredHasher;
    fn build_hasher(&self) -> ClusteredHasher {
        ClusteredHasher(0)
    }
}
