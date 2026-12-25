//! The atomics, the lock, and the memory that the shards are made of. The Loom
//! models in `tests/` build the other modules with a stand-in for this one.

use std::hint::spin_loop;

pub(crate) use parking_lot::Mutex;
pub(crate) use std::sync::atomic::{AtomicU32, AtomicU64, fence};

/// How often a reader starts over before it asks for the shard's lock.
pub(crate) const ATTEMPTS: usize = 64;

/// Passes the time until a writer is done with a bucket.
#[inline]
pub(crate) fn pause() {
    spin_loop();
}

/// Words of zeros, which the system provides page by page when they are first
/// used. `None` if it refuses.
pub(crate) fn zeroed(words: usize) -> Option<Box<[AtomicU64]>> {
    bytemuck::allocation::try_zeroed_slice_box(words).ok()
}
