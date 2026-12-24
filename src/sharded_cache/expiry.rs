//! The cache's clock and its entries' deadlines, in ticks.

use std::hash::{BuildHasher, Hash};
#[cfg(test)]
use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::sharded_arena::MAX_EXPIRY_TICK;

use super::ShardedCache;
use super::entry::Entry;
use super::listener::RemovalListener;
use super::weighter::Weighter;

pub(super) const NEVER_EXPIRES: u64 = u64::MAX;

/// Deadlines are 100 ms ticks since the cache was built, kept in the entry's
/// 31-bit expiry field: about 6.8 years of range.
const EXPIRY_TICK_NANOS: u128 = 100_000_000;

impl<K, V, W, S, L> ShardedCache<K, V, W, S, L>
where
    K: Hash + Eq,
    W: Weighter<K, V>,
    S: BuildHasher,
    L: RemovalListener<K, V>,
{
    fn elapsed_nanos(&self) -> u128 {
        let elapsed = self.started.elapsed().as_nanos();
        #[cfg(test)]
        let elapsed = elapsed + u128::from(self.clock_skew_nanos.load(Ordering::Relaxed));
        elapsed
    }

    /// The current tick; it saturates after about 6.8 years. Out of line:
    /// reads of entries without a deadline never call it.
    #[cold]
    #[inline(never)]
    pub(super) fn now(&self) -> u64 {
        tick_at(self.elapsed_nanos())
    }

    /// The current tick for a marking read of `entry`, which has a
    /// deadline. With a time to idle, it also moves the deadline of an
    /// entry live now to the time to idle from now. Out of line, as
    /// [`Self::now`].
    #[cold]
    #[inline(never)]
    pub(super) fn read_tick(&self, entry: Entry<'_, (K, V)>) -> u64 {
        let elapsed = self.elapsed_nanos();
        let now = tick_at(elapsed);
        if let Some(idle) = self.time_to_idle {
            entry.extend_deadline(deadline_at(elapsed, idle), now);
        }
        now
    }

    /// The first tick at which an entry stored now with `ttl` reads as
    /// expired.
    pub(super) fn deadline(&self, ttl: Duration) -> u64 {
        deadline_at(self.elapsed_nanos(), ttl)
    }

    /// How long a new entry lives without its own time to live: the
    /// builder's time to live or time to idle, if either.
    #[inline]
    pub(super) fn lifetime(&self) -> Option<Duration> {
        self.time_to_live.or(self.time_to_idle)
    }

    /// Whether `entry` has expired, reading the clock at most once per
    /// operation through `now`.
    pub(super) fn expired(&self, entry: Entry<'_, (K, V)>, now: &mut Option<u64>) -> bool {
        let expires_at = entry.expires_at();
        expires_at != NEVER_EXPIRES && expires_at <= *now.get_or_insert_with(|| self.now())
    }
}

/// The tick `elapsed` nanoseconds after a cache was built; it saturates
/// after about 6.8 years.
fn tick_at(elapsed: u128) -> u64 {
    u64::try_from(elapsed / EXPIRY_TICK_NANOS)
        .unwrap_or(u64::MAX)
        .min(MAX_EXPIRY_TICK)
}

/// The first tick at which an entry stored `elapsed` nanoseconds after its
/// cache was built, with `ttl`, reads as expired: rounding the deadline up
/// keeps it readable for all of `ttl`.
fn deadline_at(elapsed: u128, ttl: Duration) -> u64 {
    if ttl.is_zero() {
        return 0;
    }
    u64::try_from((elapsed + ttl.as_nanos()).div_ceil(EXPIRY_TICK_NANOS))
        .unwrap_or(u64::MAX)
        .min(MAX_EXPIRY_TICK)
}
