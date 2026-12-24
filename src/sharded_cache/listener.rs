//! Why entries leave a cache, and the listener that hears about it.

#[cfg(doc)]
use super::ShardedCache;

/// Why an entry left a [`ShardedCache`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RemovalCause {
    /// Evicted to keep its shard within the entry or weight limit, or to
    /// make room for a new key whose two buckets were both full.
    Size,
    /// Its time to live ran out. Expired entries leave when eviction, a
    /// replacement, or a removal reaches them.
    Expired,
    /// Replaced by a later insert for the same key, including one whose
    /// value is too heavy to cache, which leaves the key absent.
    Replaced,
    /// Removed by [`ShardedCache::remove`], [`ShardedCache::remove_if`],
    /// [`ShardedCache::retain`], [`ShardedCache::drain`], or
    /// [`ShardedCache::clear`].
    Explicit,
}

/// Hears about entries leaving a [`ShardedCache`].
///
/// The cache calls the listener on the removing thread, after releasing the
/// shard lock and before the entry can be reclaimed. Another thread may have
/// inserted the key again by then. The listener may use the cache, and
/// resize it, except for loading the removed key through
/// [`ShardedCache::get_or_insert_with`]: the removal can come from that
/// key's own load on this thread, which the call would wait for. Dropping
/// the cache calls no listener.
///
/// A write the listener makes calls it again, from within the first call,
/// for what that write removes. So a listener that inserts on every
/// [`RemovalCause::Size`] removal recurses without limit, until it runs out
/// of stack: each insert into a full cache evicts another entry.
pub trait RemovalListener<K, V> {
    /// Called once for each entry that leaves the cache.
    fn on_removal(&self, key: &K, value: &V, cause: RemovalCause);
}

impl<K, V, F> RemovalListener<K, V> for F
where
    F: Fn(&K, &V, RemovalCause),
{
    fn on_removal(&self, key: &K, value: &V, cause: RemovalCause) {
        self(key, value, cause);
    }
}

/// Ignores removals.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoListener;

impl<K, V> RemovalListener<K, V> for NoListener {
    fn on_removal(&self, _key: &K, _value: &V, _cause: RemovalCause) {}
}
