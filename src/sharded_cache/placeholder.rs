//! Loading a missing key through a guard, outside any closure.

use std::borrow::Borrow;
use std::hash::{BuildHasher, Hash};
use std::time::{Duration, Instant};

use crate::DefaultHashBuilder;

use super::ShardedCache;
use super::flight::{FlightLanding, FlightWait, Landed};
use super::listener::{NoListener, RemovalListener};
use super::loading::Missed;
use super::weighter::{UnitWeighter, Weighter};

/// What [`ShardedCache::get_value_or_guard`] found.
pub enum GuardResult<'cache, K, V, W = UnitWeighter, S = DefaultHashBuilder, L = NoListener> {
    /// The key's live value, or the value another caller's load produced
    /// while this one waited.
    Value(V),
    /// The key had no value and no load in progress: this caller loads it,
    /// and inserts it through the guard while other callers wait.
    Guard(PlaceholderGuard<'cache, K, V, W, S, L>),
    /// Another caller was still loading the key when the timeout passed.
    Timeout,
}

/// The right to load one missing key; see
/// [`ShardedCache::get_value_or_guard`].
///
/// Other callers that miss the key, through `get_value_or_guard` or the
/// `get_or_insert` methods, wait until the guard inserts or is dropped. A
/// guard dropped without inserting abandons the load, and one waiter takes
/// it over. A write to the key meanwhile supersedes the guard: its insert
/// then caches nothing, and callers that miss the key after the write load
/// it again.
pub struct PlaceholderGuard<'cache, K, V, W = UnitWeighter, S = DefaultHashBuilder, L = NoListener>
{
    pub(super) cache: &'cache ShardedCache<K, V, W, S, L>,
    pub(super) landing: FlightLanding<'cache, K, V>,
    pub(super) key: K,
}

impl<K, V, W, S, L> PlaceholderGuard<'_, K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    /// The key this guard loads.
    #[must_use]
    pub fn key(&self) -> &K {
        &self.key
    }

    /// Inserts `value` for the key, as [`ShardedCache::insert`] would, and
    /// hands it to the callers waiting. Returns whether it was cached: not
    /// if a write to the key since the guard was handed out (an insert, a
    /// removal, a clear, or a drain) superseded the load, as for
    /// [`ShardedCache::get_or_try_insert_with`].
    ///
    /// # Panics
    ///
    /// As for [`ShardedCache::insert`].
    pub fn insert(self, value: V) -> bool
    where
        V: Clone,
    {
        let Self {
            cache,
            mut landing,
            key,
        } = self;
        let cached = cache.insert_loaded(&landing.flight, key, value.clone());
        landing.loaded = Some(value);
        cached
    }
}

impl<K: std::fmt::Debug, V: std::fmt::Debug, W, S, L> std::fmt::Debug
    for GuardResult<'_, K, V, W, S, L>
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Value(value) => f.debug_tuple("Value").field(value).finish(),
            Self::Guard(guard) => f.debug_tuple("Guard").field(guard).finish(),
            Self::Timeout => f.write_str("Timeout"),
        }
    }
}

impl<K: std::fmt::Debug, V, W, S, L> std::fmt::Debug for PlaceholderGuard<'_, K, V, W, S, L> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlaceholderGuard")
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}

impl<K, V, W, S, L> ShardedCache<K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    /// Returns the value cached for `key`, or else a guard through which
    /// this caller inserts it while other callers wait; see
    /// [`PlaceholderGuard`].
    ///
    /// A caller that finds another's guard or load in progress waits for
    /// it, up to `timeout`, and gets its value, or the guard if it was
    /// abandoned. A `None` timeout waits as long as it takes; a zero timeout
    /// never waits. A caller holding the key's guard that asks again
    /// without a timeout deadlocks.
    pub fn get_value_or_guard<Q>(
        &self,
        key: &Q,
        timeout: Option<Duration>,
    ) -> GuardResult<'_, K, V, W, S, L>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ToOwned<Owned = K> + ?Sized,
        V: Clone,
    {
        let hash = self.hash(key);
        let cached = self.lookup(&self.epochs.pin(), key, hash).cloned();
        self.count(cached.is_some());
        if let Some(value) = cached {
            return GuardResult::Value(value);
        }
        // A timeout past the clock's range waits as long as it takes.
        let deadline = timeout.and_then(|timeout| Instant::now().checked_add(timeout));
        let lane = &self.flights[self.shard_index(hash)];
        loop {
            match self.join_or_lead(lane, key, hash) {
                Missed::Found(value) => return GuardResult::Value(value),
                Missed::Wait(flight) => match flight.wait_until(deadline) {
                    Landed::Loaded(value) => return GuardResult::Value(value),
                    Landed::Abandoned => {}
                    Landed::TimedOut => return GuardResult::Timeout,
                },
                Missed::Lead(flight) => {
                    return GuardResult::Guard(PlaceholderGuard {
                        cache: self,
                        landing: self.landing(flight),
                        key: key.to_owned(),
                    });
                }
            }
        }
    }

    /// Returns the value cached for `key`, or else a guard through which
    /// this caller inserts it, as [`Self::get_value_or_guard`] does
    /// without a timeout, waiting without blocking the thread. The future
    /// and the guard are `Send` when the cache and the key are.
    ///
    /// # Errors
    ///
    /// Returns the guard when this caller is to load the key.
    pub async fn get_value_or_guard_async<Q>(
        &self,
        key: &Q,
    ) -> Result<V, PlaceholderGuard<'_, K, V, W, S, L>>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ToOwned<Owned = K> + ?Sized,
        V: Clone,
    {
        let hash = self.hash(key);
        let cached = self.lookup(&self.epochs.pin(), key, hash).cloned();
        self.count(cached.is_some());
        if let Some(value) = cached {
            return Ok(value);
        }
        let lane = &self.flights[self.shard_index(hash)];
        loop {
            match self.join_or_lead(lane, key, hash) {
                Missed::Found(value) => return Ok(value),
                Missed::Wait(flight) => {
                    let wait = FlightWait {
                        flight: &flight,
                        waker: None,
                    };
                    if let Some(value) = wait.await {
                        return Ok(value);
                    }
                }
                Missed::Lead(flight) => {
                    return Err(PlaceholderGuard {
                        cache: self,
                        landing: self.landing(flight),
                        key: key.to_owned(),
                    });
                }
            }
        }
    }
}
