//! Iterating over the live entries, a shard's copy at a time.

use std::hash::{BuildHasher, Hash};
use std::sync::atomic::Ordering;

use super::ShardedCache;
use super::entry::{Handle, entry};
use super::listener::RemovalListener;
use super::weighter::Weighter;

impl<K, V, W, S, L> ShardedCache<K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    /// Iterates over clones of the live entries, shard by shard.
    ///
    /// A shard's entries are those it held at one moment while the
    /// iteration reached it, so an entry written meanwhile may or may not
    /// appear, and none appears twice. Iterating is not reading: entries are
    /// neither marked as read nor counted in the statistics. The iterator
    /// pins the cache, refreshing the pin between shards; see
    /// [`ShardedCacheGuard::iter`] to borrow the entries instead.
    #[allow(
        unsafe_code,
        reason = "reads entries copied from the table under the iterator's pin"
    )]
    pub fn iter(&self) -> impl Iterator<Item = (K, V)> + '_
    where
        K: Clone,
        V: Clone,
    {
        let mut pin = self.epochs.pin();
        let mut handles = Vec::new();
        let mut next_shard = 0;
        let mut now = None;
        std::iter::from_fn(move || {
            loop {
                if let Some(raw) = handles.pop() {
                    // SAFETY: copied from the table, under its shard's lock,
                    // while `pin` was held, and `pin` has not refreshed since.
                    let entry = unsafe { entry(&pin, self.published(raw)) };
                    if !self.expired(entry, &mut now) {
                        let (key, value) = entry.value();
                        return Some((key.clone(), value.clone()));
                    }
                    continue;
                }
                if next_shard == self.shards.len() {
                    return None;
                }
                // The previous shard's entries were cloned already.
                pin.refresh();
                self.copy_shard(next_shard, &mut handles);
                next_shard += 1;
            }
        })
    }

    /// Copies the handles shard `index` publishes to `handles`, under its
    /// lock. Copied while a pin is held, each names an entry readable for
    /// that pin's life.
    pub(super) fn copy_shard(&self, index: usize, handles: &mut Vec<u32>) {
        let shard = self.view(index);
        let _writer = shard.lock();
        handles.extend(
            shard
                .buckets
                .iter()
                .flat_map(|bucket| &bucket.handles)
                .map(|handle| handle.load(Ordering::Relaxed))
                .filter(|raw| *raw != 0),
        );
    }

    /// The handle `raw`, published in this cache's table.
    #[inline]
    pub(super) fn published(&self, raw: u32) -> Handle<(K, V)> {
        Handle {
            raw,
            slot: self.slots.slot(raw),
        }
    }
}
