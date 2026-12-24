//! The epoch clock a cache's readers and writers pin, and their pins.

mod advance;
pub(super) mod announcers;
pub(super) mod fences;

use std::marker::PhantomData;
use std::sync::atomic::{AtomicUsize, Ordering, fence};

use parking_lot::Mutex;

use crate::direct_epoch_protocol::{
    ANNOUNCED_EPOCH, ANNOUNCED_PIN, EPOCHS, announce_afresh, enter_epoch, epoch_slot,
    leave_announcement, leave_epoch, reuse_announcement,
};
use crate::thread_index::thread_index;
use announcers::{
    ANNOUNCER, ANNOUNCER_PIN, ANNOUNCER_SLOT, ANNOUNCERS, UNCLAIMED, claim_announcer,
    claim_shared_pinner,
};
use fences::{ANNOUNCEABLE, announcements_supported, light_fence};

/// Reader counters are spread over this many cache lines per epoch.
pub(super) const READER_SHARDS: usize = 64;
/// As for reference counts: a process aborts long before a live count can
/// wrap, even with leaked pins.
const MAX_READERS: usize = isize::MAX as usize;

#[repr(align(128))]
struct ReaderCount(AtomicUsize);

#[repr(align(128))]
struct PendingCount(AtomicUsize);

/// An announcer slot's line in one cache.
///
/// A thread announces the epoch it pins in `word`, and leaves the
/// announcement parked when its last pin drops, so its next pin only marks it
/// active again: a store, a [`light_fence`], and loads of `evicted` and the
/// generation. An advance that a parked announcement blocks evicts it:
/// it sets `evicted`, issues a [`fences::heavy_fence`], and finds the
/// announcement still parked, so any pin that marks it active afterwards sees
/// `evicted` and announces afresh. A fresh announcement, made when the epoch
/// has moved or after an eviction, stores and issues a sequentially
/// consistent fence, as the shared counters' read-modify-writes order.
#[repr(C, align(128))]
struct Announcement {
    /// Written only by the slot's thread: `pins << 3 | ANNOUNCED | epoch`.
    word: AtomicUsize,
    /// `EVICTING` or `EVICTED` and an epoch, once an advance evicts the
    /// parked announcement; the slot's thread clears it after announcing
    /// afresh.
    evicted: AtomicUsize,
}

/// The epoch clock a cache's readers and writers pin.
pub(crate) struct Epochs {
    /// Generation token: its low two bits name the current epoch slot.
    generation: AtomicUsize,
    /// `readers[epoch * READER_SHARDS + shard]`.
    readers: Box<[ReaderCount]>,
    /// One line per announcer slot; empty where announcements are
    /// unsupported.
    announcements: Box<[Announcement]>,
    /// Serializes advances; a writer that finds it held skips advancing.
    advancing: Mutex<()>,
    /// Retirements reported since the generation last advanced.
    pending: PendingCount,
}

impl Epochs {
    /// Bytes of the reader counters and announcement lines.
    pub(crate) fn bytes_used(&self) -> usize {
        size_of_val(&*self.readers) + size_of_val(&*self.announcements)
    }

    pub(crate) fn new() -> Self {
        let announcers = if announcements_supported() {
            ANNOUNCERS
        } else {
            0
        };
        Self {
            generation: AtomicUsize::new(0),
            readers: (0..EPOCHS * READER_SHARDS)
                .map(|_| ReaderCount(AtomicUsize::new(0)))
                .collect(),
            announcements: (0..announcers)
                .map(|_| Announcement {
                    word: AtomicUsize::new(0),
                    evicted: AtomicUsize::new(0),
                })
                .collect(),
            advancing: Mutex::new(()),
            pending: PendingCount(AtomicUsize::new(0)),
        }
    }

    /// Pins the current epoch: slots unpublished after this returns are not
    /// reclaimed until the pin is dropped or refreshed.
    #[cfg_attr(
        any(
            all(
                target_os = "linux",
                any(target_arch = "x86_64", target_arch = "aarch64")
            ),
            test,
            miri
        ),
        allow(
            clippy::inline_always,
            reason = "out of line, every read calls it and receives the pin through memory"
        ),
        inline(always)
    )]
    #[cfg_attr(
        not(any(
            all(
                target_os = "linux",
                any(target_arch = "x86_64", target_arch = "aarch64")
            ),
            test,
            miri
        )),
        inline
    )]
    pub(crate) fn pin(&self) -> EpochPin<'_> {
        #[cfg(test)]
        PINS_HELD.set(PINS_HELD.get() + 1);
        #[cfg(test)]
        PINS_TAKEN.set(PINS_TAKEN.get() + 1);
        if !ANNOUNCEABLE {
            return self.pin_shared();
        }
        let state = ANNOUNCER.get();
        let slot = state & ANNOUNCER_SLOT;
        if let Some(announcement) = self.announcements.get(slot) {
            ANNOUNCER.set(state + ANNOUNCER_PIN);
            return EpochPin {
                epochs: self,
                epoch: self.announce(announcement),
                reader: ANNOUNCED_READER | slot,
                _not_send: PhantomData,
            };
        }
        if slot == UNCLAIMED {
            return self.pin_unclaimed();
        }
        self.pin_shared()
    }

    /// Claims this thread's announcer slot, or else its shared bit, then
    /// pins through it.
    #[cold]
    #[inline(never)]
    fn pin_unclaimed(&self) -> EpochPin<'_> {
        claim_announcer();
        let state = ANNOUNCER.get();
        let slot = state & ANNOUNCER_SLOT;
        if let Some(announcement) = self.announcements.get(slot) {
            ANNOUNCER.set(state + ANNOUNCER_PIN);
            return EpochPin {
                epochs: self,
                epoch: self.announce(announcement),
                reader: ANNOUNCED_READER | slot,
                _not_send: PhantomData,
            };
        }
        self.pin_shared()
    }

    /// Pins through the shared counters.
    #[inline]
    fn pin_shared(&self) -> EpochPin<'_> {
        let shard = thread_index() & (READER_SHARDS - 1);
        EpochPin {
            epochs: self,
            epoch: self.enter(shard),
            reader: shard,
            _not_send: PhantomData,
        }
    }

    /// Pins through this thread's announcement, reusing its epoch if it is
    /// parked in the current one and not evicted.
    #[allow(clippy::inline_always, reason = "the body of every announced pin")]
    #[inline(always)]
    fn announce(&self, announcement: &Announcement) -> usize {
        reuse_announcement(
            announcement.word.load(Ordering::Relaxed),
            |word| announcement.word.store(word, Ordering::Relaxed),
            light_fence,
            || announcement.evicted.load(Ordering::Relaxed),
            || self.generation.load(Ordering::Relaxed),
        )
        .unwrap_or_else(
            #[cold]
            || self.announce_afresh(announcement),
        )
    }

    #[cold]
    #[inline(never)]
    fn announce_afresh(&self, announcement: &Announcement) -> usize {
        #[cfg(test)]
        ORDERED_PINS.set(ORDERED_PINS.get() + 1);
        announce_afresh(
            || self.generation.load(Ordering::Relaxed),
            // Release: an advance that reads the new epoch takes the thread
            // to have left its old one, so its reads under that one must
            // happen before; a relaxed store would not carry the release
            // of the unpin before it.
            |word| announcement.word.store(word, Ordering::Release),
            || fence(Ordering::SeqCst),
            || announcement.evicted.load(Ordering::Relaxed),
            || announcement.evicted.store(0, Ordering::Relaxed),
        )
    }

    /// Whether another pin of this thread holds its announcement in an epoch
    /// that has passed. The line names one epoch, so a pin that wants the
    /// current one must count itself in the shared counters instead: two pins
    /// that take turns to refresh would else hold the old epoch for good.
    fn is_held_behind(&self, announcement: &Announcement) -> bool {
        let word = announcement.word.load(Ordering::Relaxed);
        let current = epoch_slot(self.generation.load(Ordering::Relaxed));
        word >= ANNOUNCED_PIN && word & ANNOUNCED_EPOCH != current
    }

    #[inline]
    fn enter(&self, shard: usize) -> usize {
        #[cfg(test)]
        ORDERED_PINS.set(ORDERED_PINS.get() + 1);
        enter_epoch(
            || self.generation.load(Ordering::SeqCst),
            |epoch| {
                let previous = self.readers[epoch * READER_SHARDS + shard]
                    .0
                    .fetch_add(1, Ordering::SeqCst);
                if previous >= MAX_READERS {
                    std::process::abort();
                }
            },
            |epoch| {
                self.readers[epoch * READER_SHARDS + shard]
                    .0
                    .fetch_sub(1, Ordering::SeqCst)
            },
        )
    }

    #[inline]
    fn leave(&self, epoch: usize, reader: usize) {
        if ANNOUNCEABLE
            && let Some(announcement) = self.announcements.get(reader ^ ANNOUNCED_READER)
        {
            let word = leave_announcement(announcement.word.load(Ordering::Relaxed));
            announcement.word.store(word, Ordering::Release);
            ANNOUNCER.set(ANNOUNCER.get() - ANNOUNCER_PIN);
            return;
        }
        leave_epoch(epoch, |epoch| {
            self.readers[epoch * READER_SHARDS + reader]
                .0
                .fetch_sub(1, Ordering::SeqCst)
        });
    }

    /// The generation to tag slots unpublished before this call.
    #[inline]
    pub(crate) fn generation(&self) -> usize {
        self.generation.load(Ordering::SeqCst)
    }
}

/// `EpochPin::reader` for a pin through announcer slot `reader ^ ANNOUNCED_READER`.
const ANNOUNCED_READER: usize = 1 << 16;

/// A pinned epoch; see [`Epochs::pin`].
pub(crate) struct EpochPin<'epochs> {
    pub(super) epochs: &'epochs Epochs,
    epoch: usize,
    /// The shared counters' shard, or `ANNOUNCED_READER` and an announcer
    /// slot.
    pub(super) reader: usize,
    _not_send: PhantomData<*mut ()>,
}

impl EpochPin<'_> {
    /// Leaves and re-enters the current epoch, letting slots unpublished
    /// since the pin be reclaimed.
    pub(crate) fn refresh(&mut self) {
        self.epochs.leave(self.epoch, self.reader);
        if ANNOUNCEABLE
            && let Some(announcement) = self
                .epochs
                .announcements
                .get(self.reader ^ ANNOUNCED_READER)
        {
            if !self.epochs.is_held_behind(announcement) {
                ANNOUNCER.set(ANNOUNCER.get() + ANNOUNCER_PIN);
                self.epoch = self.epochs.announce(announcement);
                return;
            }
            claim_shared_pinner();
            self.reader = thread_index() & (READER_SHARDS - 1);
        }
        self.epoch = self.epochs.enter(self.reader);
    }

    /// Unpins, as dropping the pin does. Writes end with it: their drop of
    /// the pin stayed an out-of-line call.
    #[allow(clippy::inline_always, reason = "every write unpins")]
    #[inline(always)]
    pub(crate) fn unpin(self) {
        let pin = std::mem::ManuallyDrop::new(self);
        pin.epochs.leave(pin.epoch, pin.reader);
        #[cfg(test)]
        PINS_HELD.set(PINS_HELD.get() - 1);
    }
}

impl Drop for EpochPin<'_> {
    #[inline]
    fn drop(&mut self) {
        self.epochs.leave(self.epoch, self.reader);
        #[cfg(test)]
        PINS_HELD.set(PINS_HELD.get() - 1);
    }
}

#[cfg(test)]
thread_local! {
    /// The epoch pins this thread holds.
    static PINS_HELD: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The epoch pins this thread has taken.
    static PINS_TAKEN: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Pins this thread took with a read-modify-write or a sequentially
    /// consistent fence.
    pub(in crate::sharded_arena) static ORDERED_PINS: std::cell::Cell<usize> =
        const { std::cell::Cell::new(0) };
}

/// How many epoch pins this thread has taken, for tests of work sharing
/// one.
#[cfg(test)]
pub(crate) fn pins_taken() -> usize {
    PINS_TAKEN.get()
}

/// How many epoch pins this thread holds, for tests of work kept outside
/// them.
#[cfg(test)]
pub(crate) fn pins_held() -> usize {
    PINS_HELD.get()
}
