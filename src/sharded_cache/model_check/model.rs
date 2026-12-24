//! The exact model: what each operation and each removal heard leave in the
//! cache.

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;

use super::super::{RemovalCause, RemovalListener, ShardedCache, Weighter};
use super::HOUR_MINUTES;

thread_local! {
    /// `Versioned` values alive on this thread: built or cloned, not dropped.
    pub(super) static VERSIONED_ALIVE: Cell<i64> = const { Cell::new(0) };
}

/// A value whose version no other write reuses, with its weight. Counts its
/// instances, so a value the cache leaks or drops twice shows.
#[derive(Debug)]
pub(super) struct Versioned {
    pub(super) version: u64,
    pub(super) weight: u64,
}

impl Versioned {
    pub(super) fn new(version: u64, weight: u64) -> Self {
        VERSIONED_ALIVE.set(VERSIONED_ALIVE.get() + 1);
        Self { version, weight }
    }
}

impl Clone for Versioned {
    fn clone(&self) -> Self {
        Self::new(self.version, self.weight)
    }
}

impl Drop for Versioned {
    fn drop(&mut self) {
        VERSIONED_ALIVE.set(VERSIONED_ALIVE.get() - 1);
    }
}

/// How the cache under test expires entries written without their own time
/// to live.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Lifetime {
    Forever,
    ToLive,
    ToIdle,
}

/// A time to live a write asks for.
#[derive(Clone, Copy, Debug)]
pub(super) enum Ttl {
    /// The cache's own lifetime.
    Default,
    Hour,
    /// Never readable.
    Zero,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Modeled {
    pub(super) version: u64,
    pub(super) weight: u64,
    /// Written with a zero time to live: never readable.
    pub(super) stillborn: bool,
    /// The model minute from which it reads as expired, if it expires.
    pub(super) deadline: Option<u64>,
}

pub(super) struct Model {
    pub(super) entries: HashMap<u64, Modeled>,
    /// Minutes the cache's clock was moved.
    pub(super) now: u64,
    pub(super) lifetime: Lifetime,
    pub(super) next_version: u64,
    pub(super) evictions: u64,
    pub(super) expirations: u64,
    pub(super) hits: u64,
    pub(super) misses: u64,
}

impl Model {
    pub(super) fn expired(&self, modeled: &Modeled) -> bool {
        modeled.stillborn
            || modeled
                .deadline
                .is_some_and(|deadline| deadline <= self.now)
    }

    pub(super) fn live(&self, key: u64) -> Option<Modeled> {
        self.entries
            .get(&key)
            .copied()
            .filter(|modeled| !self.expired(modeled))
    }

    /// A marking read of `key`: counted, and under a time to idle, a live
    /// entry's deadline moves to an hour from now if that is later.
    pub(super) fn read(&mut self, key: u64) -> Option<Modeled> {
        let live = self.live(key);
        if live.is_some() {
            self.hits += 1;
            let idle = self.now + HOUR_MINUTES;
            if self.lifetime == Lifetime::ToIdle
                && let Some(modeled) = self.entries.get_mut(&key)
            {
                modeled.deadline = modeled.deadline.map(|deadline| deadline.max(idle));
            }
        } else {
            self.misses += 1;
        }
        live
    }

    pub(super) fn version(&mut self) -> u64 {
        self.next_version += 1;
        self.next_version
    }

    pub(super) fn written(&self, version: u64, weight: u64, ttl: Ttl) -> Modeled {
        Modeled {
            version,
            weight,
            stillborn: matches!(ttl, Ttl::Zero),
            deadline: match (ttl, self.lifetime) {
                (Ttl::Default, Lifetime::Forever) => None,
                _ => Some(self.now + HOUR_MINUTES),
            },
        }
    }

    /// Takes one removal the listener heard out of the model, checking that
    /// the model held that version and that the cause fits it. `explicit_expired`
    /// allows an explicit removal of an expired entry, as `clear` reports.
    pub(super) fn remove_heard(
        &mut self,
        (key, version, cause): (u64, u64, RemovalCause),
        explicit_expired: bool,
    ) {
        let modeled = self.entries.remove(&key);
        assert_eq!(
            modeled.map(|modeled| modeled.version),
            Some(version),
            "heard {key} v{version} leave ({cause:?}), modeled {modeled:?}"
        );
        let Some(modeled) = modeled else { return };
        let expired = self.expired(&modeled);
        match cause {
            RemovalCause::Size => {
                assert!(!expired, "{key} v{version} evicted for size, but expired");
                self.evictions += 1;
            }
            RemovalCause::Replaced => {
                assert!(!expired, "{key} v{version} replaced, but expired");
            }
            RemovalCause::Expired => {
                assert!(expired, "{key} v{version} expired early");
                self.expirations += 1;
            }
            RemovalCause::Explicit => {
                assert!(
                    !expired || explicit_expired,
                    "{key} v{version} removed explicitly, but expired"
                );
            }
        }
    }

    /// Checks how the previous value of a batch's key left while
    /// `insert_many` wrote it.
    pub(super) fn previous_heard(
        &mut self,
        previous: &Modeled,
        (key, version, cause): (u64, u64, RemovalCause),
    ) {
        assert_eq!(previous.version, version, "{key} v{version} left");
        let expired = self.expired(previous);
        match cause {
            RemovalCause::Expired => {
                assert!(expired, "{key} v{version} expired early");
                self.expirations += 1;
            }
            RemovalCause::Size => {
                assert!(!expired, "{key} v{version} evicted, but expired");
                self.evictions += 1;
            }
            RemovalCause::Replaced => assert!(!expired, "{key} v{version} expired"),
            RemovalCause::Explicit => {
                assert_ne!(
                    cause,
                    RemovalCause::Explicit,
                    "{key} v{version} left explicitly"
                );
            }
        }
    }
}

pub(super) type Heard = Arc<Mutex<Vec<(u64, u64, RemovalCause)>>>;

pub(super) struct Listener(pub(super) Heard);

impl RemovalListener<u64, Versioned> for Listener {
    fn on_removal(&self, key: &u64, value: &Versioned, cause: RemovalCause) {
        self.0.lock().push((*key, value.version, cause));
    }
}

pub(super) struct ByWeight;

impl Weighter<u64, Versioned> for ByWeight {
    fn weight(&self, _key: &u64, value: &Versioned) -> u64 {
        value.weight
    }
}

pub(super) type Cache<S> = ShardedCache<u64, Versioned, ByWeight, S, Listener>;
