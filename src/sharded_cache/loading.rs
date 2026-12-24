//! Reads that load a missing key once, blocking or async, and the writes that
//! supersede such loads.

use std::borrow::Borrow;
use std::convert::Infallible;
use std::hash::{BuildHasher, Hash};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::ShardedCache;
use super::flight::{Flight, FlightLanding, FlightLane, FlightWait};
use super::listener::RemovalListener;
use super::weighter::Weighter;

/// What a caller that missed a key does next.
pub(super) enum Missed<K, V> {
    /// A load landed after the miss and inserted this value.
    Found(V),
    /// Wait for this flight's load.
    Wait(Arc<Flight<K, V>>),
    /// Load the key: this caller listed this flight.
    Lead(Arc<Flight<K, V>>),
}

impl<K, V, W, S, L> ShardedCache<K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    /// Returns the value cached for `key`, or loads it with `load` and
    /// caches it; see [`Self::get_or_try_insert_with`].
    pub fn get_or_insert_with<Q>(&self, key: &Q, load: impl FnOnce() -> V) -> V
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ToOwned<Owned = K> + ?Sized,
        V: Clone,
    {
        let Ok(value) = self.get_or_try_insert_with(key, || Ok::<V, Infallible>(load()));
        value
    }

    /// Returns the value cached for `key`, or loads it with `load` and
    /// caches it.
    ///
    /// Callers that miss the same key while it loads wait for that load and
    /// share its value, so a key is loaded once however many callers miss
    /// it together, through this method or
    /// [`Self::get_or_try_insert_async`]. If the load fails or panics, its
    /// caller gets the error or the panic, and one waiter loads again with
    /// its own `load`. A `load` that reads this key through the cache
    /// deadlocks.
    ///
    /// A write to the key while it loads (an insert, a removal, a clear, or
    /// a drain) supersedes the load, which may have read its source before
    /// the write: its value still goes to the callers sharing it, but is
    /// not cached, and callers that miss the key afterwards load it again.
    /// So removing a key after updating its source leaves no older value
    /// cached.
    ///
    /// # Errors
    ///
    /// Returns the error from this caller's `load`.
    ///
    /// # Panics
    ///
    /// Propagates a panic from this caller's `load`.
    pub fn get_or_try_insert_with<Q, E>(
        &self,
        key: &Q,
        load: impl FnOnce() -> Result<V, E>,
    ) -> Result<V, E>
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
        let mut load = Some(load);
        loop {
            match self.join_or_lead(lane, key, hash) {
                Missed::Found(value) => return Ok(value),
                Missed::Wait(flight) => {
                    if let Some(value) = flight.wait() {
                        return Ok(value);
                    }
                }
                Missed::Lead(flight) => {
                    let mut landing = self.landing(flight);
                    let load = load.take().expect("a caller leads at most one load");
                    let value = load()?;
                    self.insert_loaded(&landing.flight, key.to_owned(), value.clone());
                    landing.loaded = Some(value.clone());
                    return Ok(value);
                }
            }
        }
    }

    /// Returns the value cached for `key`, or awaits `load` and caches its
    /// value; see [`Self::get_or_try_insert_async`].
    pub async fn get_or_insert_async<Q>(&self, key: &Q, load: impl Future<Output = V>) -> V
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ToOwned<Owned = K> + ?Sized,
        V: Clone,
    {
        let Ok(value) = self
            .get_or_try_insert_async(key, async { Ok::<V, Infallible>(load.await) })
            .await;
        value
    }

    /// Returns the value cached for `key`, or awaits `load` and caches its
    /// value, waiting without blocking the thread.
    ///
    /// Works with any executor. Callers that miss the same key while it
    /// loads, through this method or [`Self::get_or_try_insert_with`], wait
    /// for that load and share its value. If the load fails, or its future
    /// is dropped before it completes, one waiter loads again with its own
    /// `load`. A write to the key while it loads supersedes the load, as for
    /// [`Self::get_or_try_insert_with`]. The future is `Send` when the
    /// cache, the key, and `load` are.
    ///
    /// # Errors
    ///
    /// Returns the error from this caller's `load`.
    ///
    /// # Panics
    ///
    /// Propagates a panic from this caller's `load`.
    pub async fn get_or_try_insert_async<Q, E>(
        &self,
        key: &Q,
        load: impl Future<Output = Result<V, E>>,
    ) -> Result<V, E>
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
        let mut load = Some(load);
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
                    // Dropped with the future, the landing abandons the load.
                    let mut landing = self.landing(flight);
                    let load = load.take().expect("a caller leads at most one load");
                    let value = load.await?;
                    self.insert_loaded(&landing.flight, key.to_owned(), value.clone());
                    landing.loaded = Some(value.clone());
                    return Ok(value);
                }
            }
        }
    }

    /// Joins the flight loading `key`, or lists a new one for this caller to
    /// lead. Under the shard lock, as writes supersede loads: a write to the
    /// key either precedes the listing, and this caller finds its value or
    /// loads after it, or supersedes the new load.
    pub(super) fn join_or_lead<Q>(
        &self,
        lane: &FlightLane<K, V>,
        key: &Q,
        hash: u64,
    ) -> Missed<K, V>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ToOwned<Owned = K> + ?Sized,
        V: Clone,
    {
        let shard = self.shard(hash);
        let pin = self.epochs.pin();
        let found = {
            let mut writer = shard.lock();
            let mut flights = lane.0.lock();
            if let Some(flight) = flights
                .iter()
                .find(|flight| flight.hash == hash && flight.key.borrow() == key)
            {
                return Missed::Wait(Arc::clone(flight));
            }
            // A load that landed after this caller missed has inserted its
            // value, and unlisted its flight under this lock.
            if let Some(value) = self.lookup(&pin, key, hash) {
                value
            } else {
                let flight = Arc::new(Flight::new(hash, key.to_owned()));
                flights.push(Arc::clone(&flight));
                writer.listed();
                return Missed::Lead(flight);
            }
        };
        // Cloned outside the locks, under the pin.
        Missed::Found(found.clone())
    }

    /// The landing of `flight`, which this caller leads.
    pub(super) fn landing(&self, flight: Arc<Flight<K, V>>) -> FlightLanding<'_, K, V> {
        let index = self.shard_index(flight.hash);
        FlightLanding {
            shard: &self.shards[index],
            lane: &self.flights[index],
            flight,
            loaded: None,
        }
    }

    /// Unlists the loads of `key` listed in its shard's lane, as a write to
    /// the key does, superseding any still in progress: their values go to
    /// their callers but are not cached. The insert of a load's own value
    /// unlists it the same way. Requires the shard lock; it takes no guard,
    /// so that writers need not keep theirs in memory to call it.
    #[cold]
    #[inline(never)]
    pub(super) fn supersede_loads<Q>(&self, hash: u64, key: &Q)
    where
        K: Borrow<Q>,
        Q: Eq + ?Sized,
    {
        self.unlist_loads(self.shard_index(hash), |flight| {
            flight.hash == hash && flight.key.borrow() == key
        });
    }

    /// Unlists and supersedes the loads in shard `index`'s lane that
    /// `picks` returns true for. Requires that shard's lock.
    pub(super) fn unlist_loads(&self, index: usize, mut picks: impl FnMut(&Flight<K, V>) -> bool) {
        let mut flights = self.flights[index].0.lock();
        let listed = flights.len();
        flights.retain(|flight| {
            let picked = picks(flight);
            if picked {
                flight.unlisted.store(true, Ordering::Release);
            }
            !picked
        });
        let limits = &self.shards[index].limits;
        limits.set_loads(limits.loads() - (listed - flights.len()));
    }
}
