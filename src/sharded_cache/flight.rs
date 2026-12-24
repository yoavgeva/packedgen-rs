//! Loads in progress, which callers that miss the same key wait for.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::Instant;

use parking_lot::{Condvar, Mutex};

use super::shard::Shard;

/// One shard's loads in progress. Listed and unlisted only under the shard
/// lock, which every write to the shard holds while it supersedes the loads
/// of its key.
#[repr(align(128))]
pub(super) struct FlightLane<K, V>(pub(super) Mutex<Vec<Arc<Flight<K, V>>>>);

/// A load of one missing key that later callers wait for.
pub(super) struct Flight<K, V> {
    pub(super) hash: u64,
    pub(super) key: K,
    pub(super) progress: Mutex<FlightProgress<V>>,
    /// Blocking waiters wait on it; asynchronous ones leave their wakers.
    landed: Condvar,
    /// Set under the shard lock by the write that unlists the flight: the
    /// insert of its value, or a write to the key while it loads, which
    /// supersedes the load. The load may have read its source before that
    /// write, so its value then goes to its callers but is not cached.
    pub(super) unlisted: AtomicBool,
}

/// A flight's outcome so far, and the wakers of its asynchronous waiters.
/// Waiters check the state and leave their wakers under one lock, so none
/// can miss the landing.
pub(super) struct FlightProgress<V> {
    pub(super) state: FlightState<V>,
    /// By the index each waiter holds; a waiter dropped before the landing
    /// clears its own.
    pub(super) wakers: Vec<Option<Waker>>,
    /// Indices of cleared wakers, which later waiters reuse: waiters that
    /// give up and retry during a long load take no more room than those
    /// waiting at once.
    vacant: Vec<usize>,
}

pub(super) enum FlightState<V> {
    Loading,
    Loaded(V),
    /// The loader failed or panicked, or its future was dropped; waiters
    /// look again.
    Abandoned,
}

impl<K, V: Clone> Flight<K, V> {
    pub(super) fn new(hash: u64, key: K) -> Self {
        Self {
            hash,
            key,
            progress: Mutex::new(FlightProgress {
                state: FlightState::Loading,
                wakers: Vec::new(),
                vacant: Vec::new(),
            }),
            landed: Condvar::new(),
            unlisted: AtomicBool::new(false),
        }
    }

    /// Blocks until the flight lands, and returns its value, or `None` if
    /// the load was abandoned.
    pub(super) fn wait(&self) -> Option<V> {
        match self.wait_until(None) {
            Landed::Loaded(value) => Some(value),
            Landed::Abandoned | Landed::TimedOut => None,
        }
    }

    /// Blocks until the flight lands or `deadline` passes. A deadline
    /// already passed returns before parking, so a zero timeout never
    /// waits.
    pub(super) fn wait_until(&self, deadline: Option<Instant>) -> Landed<V> {
        let mut progress = self.progress.lock();
        loop {
            match &progress.state {
                FlightState::Loaded(value) => return Landed::Loaded(value.clone()),
                FlightState::Abandoned => return Landed::Abandoned,
                FlightState::Loading => {}
            }
            match deadline {
                None => self.landed.wait(&mut progress),
                Some(deadline) if Instant::now() >= deadline => return Landed::TimedOut,
                Some(deadline) => {
                    self.landed.wait_until(&mut progress, deadline);
                }
            }
        }
    }
}

/// How a wait for a flight ended.
pub(super) enum Landed<V> {
    Loaded(V),
    Abandoned,
    TimedOut,
}

/// Waits for a flight to land without blocking its thread, and yields its
/// value, or `None` if the load was abandoned.
pub(super) struct FlightWait<'flight, K, V> {
    pub(super) flight: &'flight Flight<K, V>,
    /// This waiter's index among the flight's wakers, once it left one.
    pub(super) waker: Option<usize>,
}

impl<K, V: Clone> Future for FlightWait<'_, K, V> {
    type Output = Option<V>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<V>> {
        let flight = self.flight;
        let mut progress = flight.progress.lock();
        match &progress.state {
            FlightState::Loaded(value) => return Poll::Ready(Some(value.clone())),
            FlightState::Abandoned => return Poll::Ready(None),
            FlightState::Loading => {}
        }
        let waker = context.waker();
        if let Some(index) = self.waker {
            let left = &mut progress.wakers[index];
            if !left.as_ref().is_some_and(|left| left.will_wake(waker)) {
                *left = Some(waker.clone());
            }
        } else {
            let index = if let Some(index) = progress.vacant.pop() {
                progress.wakers[index] = Some(waker.clone());
                index
            } else {
                progress.wakers.push(Some(waker.clone()));
                progress.wakers.len() - 1
            };
            drop(progress);
            self.waker = Some(index);
        }
        Poll::Pending
    }
}

impl<K, V> Drop for FlightWait<'_, K, V> {
    fn drop(&mut self) {
        if let Some(index) = self.waker {
            // The landing took the wakers if it came first.
            let mut progress = self.flight.progress.lock();
            if let Some(left) = progress.wakers.get_mut(index) {
                *left = None;
                progress.vacant.push(index);
            }
        }
    }
}

/// Unlists a leader's flight when dropped and hands `loaded` to its waiters,
/// or abandons the load if there is none, as when the loader fails or panics.
pub(super) struct FlightLanding<'lane, K, V> {
    pub(super) shard: &'lane Shard<(K, V)>,
    pub(super) lane: &'lane FlightLane<K, V>,
    pub(super) flight: Arc<Flight<K, V>>,
    pub(super) loaded: Option<V>,
}

impl<K, V> Drop for FlightLanding<'_, K, V> {
    fn drop(&mut self) {
        // The insert of its value, or a write that superseded it, has
        // unlisted the flight already, and with the release of the flag,
        // every waiter that joined it is counted below.
        if !self.flight.unlisted.load(Ordering::Acquire) {
            let mut writer = self.shard.lock();
            let mut flights = self.lane.0.lock();
            if let Some(index) = flights
                .iter()
                .position(|flight| Arc::ptr_eq(flight, &self.flight))
            {
                flights.swap_remove(index);
                writer.unlisted();
            }
        }
        // Waiters join under the lane lock, so once the flight is unlisted
        // the count only falls; alone, the leader has nobody to tell.
        if Arc::strong_count(&self.flight) > 1 {
            let wakers = {
                let mut progress = self.flight.progress.lock();
                progress.state = self
                    .loaded
                    .take()
                    .map_or(FlightState::Abandoned, FlightState::Loaded);
                std::mem::take(&mut progress.wakers)
            };
            self.flight.landed.notify_all();
            for waker in wakers.into_iter().flatten() {
                waker.wake();
            }
        }
    }
}
