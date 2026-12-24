//! The slots threads claim to announce their pins, and the threads that found none.

use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering, fence};

use super::fences::{ANNOUNCEABLE, announcements_supported};
use crate::thread_index::{claimed_thread_shards, thread_index};

/// Threads that hold one of these slots announce their pins on the slot's
/// line in each cache, with plain stores (see [`Announcement`]). Others
/// count their pins in the shared reader counters.
pub(in crate::sharded_arena) const ANNOUNCERS: usize = 64;
/// `ANNOUNCER`'s low byte: the thread's slot, or one of these.
pub(in crate::sharded_arena) const ANNOUNCER_SLOT: usize = 0xff;
/// The thread pins through the shared reader counters.
const SHARED_PINNER: usize = 0xfe;
/// The thread has not pinned yet.
pub(super) const UNCLAIMED: usize = 0xff;
/// `ANNOUNCER` counts the pins its thread holds through its slot from here.
pub(super) const ANNOUNCER_PIN: usize = 1 << 8;

/// Bit `slot` is set while a thread holds announcer slot `slot`.
pub(in crate::sharded_arena) static ANNOUNCERS_HELD: AtomicU64 = AtomicU64::new(0);
/// Bit `index & 63` is set before a thread first pins through the shared
/// counters, as the cache arena's thread mask is.
static SHARED_PINNERS: AtomicU64 = AtomicU64::new(0);

thread_local! {
    /// The thread's announcer slot and the pins it holds through it.
    pub(in crate::sharded_arena) static ANNOUNCER: Cell<usize> = const { Cell::new(UNCLAIMED) };
    /// Returns the thread's slot when the thread exits.
    static ANNOUNCER_RELEASE: AnnouncerRelease = const { AnnouncerRelease };
}

/// Releases its thread's announcer slot at thread exit, unless a pin through
/// it is still held: another thread-local's destructor may drop that pin
/// later, and the slot then stays held for good. Pins taken after it find
/// no slot to claim and use the shared counters.
struct AnnouncerRelease;

impl Drop for AnnouncerRelease {
    fn drop(&mut self) {
        let state = ANNOUNCER.get();
        ANNOUNCER.set(state | UNCLAIMED);
        let slot = state & ANNOUNCER_SLOT;
        if slot < ANNOUNCERS && state < ANNOUNCER_PIN {
            ANNOUNCERS_HELD.fetch_and(!(1 << slot), Ordering::Release);
        }
    }
}

/// Sets this thread's bit in `SHARED_PINNERS`, sequentially consistently,
/// before its first pin through the shared counters.
fn claim_shared_pinner() {
    SHARED_PINNERS.fetch_or(1 << (thread_index() & 63), Ordering::SeqCst);
}

/// The shared pinners, read with a zero-delta read-modify-write, which
/// observes every claim before it in the mask's modification order (see
/// `tests/cache_concurrency_model.rs`). Builds that cannot announce pin
/// every thread through the shared counters, by its arena thread index.
pub(super) fn shared_pinners() -> u64 {
    if ANNOUNCEABLE {
        SHARED_PINNERS.fetch_or(0, Ordering::SeqCst)
    } else {
        claimed_thread_shards()
    }
}

/// Claims an announcer slot for this thread, or a shared bit if none is
/// free or announcements are unsupported.
#[cold]
pub(super) fn claim_announcer() {
    let mut held = ANNOUNCERS_HELD.load(Ordering::Relaxed);
    if announcements_supported() && ANNOUNCER_RELEASE.try_with(|_| ()).is_ok() {
        while held != u64::MAX {
            let slot = held.trailing_ones() as usize;
            match ANNOUNCERS_HELD.compare_exchange_weak(
                held,
                held | 1 << slot,
                Ordering::SeqCst,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    // An advance that misses the claim in the mask orders
                    // after this fence, and pins read its generation.
                    fence(Ordering::SeqCst);
                    ANNOUNCER.set(ANNOUNCER.get() & !ANNOUNCER_SLOT | slot);
                    return;
                }
                Err(current) => held = current,
            }
        }
    }
    claim_shared_pinner();
    ANNOUNCER.set(ANNOUNCER.get() & !ANNOUNCER_SLOT | SHARED_PINNER);
}
