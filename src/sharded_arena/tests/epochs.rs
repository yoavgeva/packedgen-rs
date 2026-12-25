//! Pins, advances, and the aging that follows from them.

use std::cell::RefCell;
use std::sync::atomic::Ordering;
use std::thread;

use super::{TestResult, joined};
use crate::direct_epoch_protocol::{AGING_ADVANCES, EPOCHS, next_epoch_token, reclaim_at};
use crate::sharded_arena::epochs::ORDERED_PINS;
use crate::sharded_arena::epochs::announcers::{
    ANNOUNCER, ANNOUNCER_SLOT, ANNOUNCERS, ANNOUNCERS_HELD,
};
use crate::sharded_arena::{EpochPin, Epochs};

#[test]
fn slots_are_reclaimable_three_advances_after_their_tag() {
    // Tokens skip every fourth value: slot 2 advances by two.
    assert_eq!(reclaim_at(0), 4);
    assert_eq!(reclaim_at(1), 5);
    assert_eq!(reclaim_at(2), 6);
    assert_eq!(reclaim_at(4), 8);
    assert_eq!(reclaim_at(usize::MAX - 1), usize::MAX);
    let advanced =
        |tag: usize| (0..AGING_ADVANCES).try_fold(tag, |token, _| next_epoch_token(token));
    let near_end = (usize::MAX - 64..=usize::MAX).filter(|token| token & 3 != 3);
    for tag in (0..1_024).filter(|token| token & 3 != 3).chain(near_end) {
        assert_eq!(
            reclaim_at(tag),
            advanced(tag).unwrap_or(usize::MAX),
            "tag {tag}"
        );
    }
}

#[test]
fn consecutive_pins_on_a_thread_reuse_one_ordered_announcement() {
    // On x86 a pin's read-modify-write is a full barrier, so each read
    // waited for the previous one's misses. Where announcements are
    // supported (Linux, and tests and Miri elsewhere), a thread's
    // later pins reuse its parked announcement until the epoch moves.
    let epochs = Epochs::new();
    drop(epochs.pin());
    let before = ORDERED_PINS.get();
    for _ in 0..1_000 {
        drop(epochs.pin());
    }
    assert_eq!(ORDERED_PINS.get() - before, 0);
    assert!(epochs.try_advance());
    drop(epochs.pin());
    assert_eq!(
        ORDERED_PINS.get() - before,
        1,
        "a moved epoch is announced afresh, once"
    );
}

#[test]
fn threads_that_exit_return_their_announcer_slots() -> TestResult {
    // Without the release, the first 64 threads would keep every slot
    // and later threads would pin through the shared counters.
    let epochs = Epochs::new();
    for _ in 0..2 * ANNOUNCERS {
        thread::scope(|scope| {
            scope.spawn(|| drop(epochs.pin()));
        });
    }
    let slot = thread::scope(|scope| {
        scope
            .spawn(|| {
                drop(epochs.pin());
                ANNOUNCER.get() & ANNOUNCER_SLOT
            })
            .join()
            .map_err(|_| "the pinning thread panicked")
    })?;
    assert!(slot < ANNOUNCERS, "a thread found no announcer slot free");
    Ok(())
}

#[test]
fn a_thread_that_exits_holding_a_pin_keeps_its_announcer_slot() -> TestResult {
    // A thread-local that a thread fills after its first pin drops after
    // the slot's release would: the pin it holds still writes the
    // slot's lines, so no other thread may claim the slot.
    // A static, as the pin outlives the thread's other locals; Miri
    // reports a leaked box.
    static CLOCK: std::sync::LazyLock<Epochs> = std::sync::LazyLock::new(Epochs::new);
    let epochs: &'static Epochs = &CLOCK;
    thread_local! {
        static HELD: RefCell<Option<EpochPin<'static>>> = const { RefCell::new(None) };
    }
    let slot = joined(thread::spawn(move || {
        // Registered before the slot's release, so dropped after it.
        HELD.with(|_| ());
        HELD.with(|held| *held.borrow_mut() = Some(epochs.pin()));
        ANNOUNCER.get() & ANNOUNCER_SLOT
    }))?;
    assert!(slot < ANNOUNCERS);
    assert_ne!(
        ANNOUNCERS_HELD.load(Ordering::Relaxed) & 1 << slot,
        0,
        "the slot was released under a pin that its thread still held"
    );
    // The pin left before the thread exited: advances pass it.
    for _ in 0..EPOCHS {
        assert!(epochs.try_advance());
    }
    Ok(())
}

#[test]
#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
fn linux_pins_through_announcements_with_membarrier_evictions() {
    use crate::sharded_arena::epochs::fences::{announcements_supported, heavy_fence};

    assert!(announcements_supported());
    let epochs = Epochs::new();
    drop(epochs.pin());
    assert!(epochs.try_advance());
    // The parked announcement blocks the next advance until evicted.
    assert!(epochs.try_advance());
    assert!(heavy_fence());
}

#[test]
fn a_pin_blocks_the_second_advance_past_its_epoch() {
    let epochs = Epochs::new();
    let pin = epochs.pin();
    assert!(
        epochs.try_advance(),
        "readers in the current slot allow one advance"
    );
    assert!(
        !epochs.try_advance(),
        "the pin's slot must be quiescent for the next"
    );
    drop(pin);
    assert!(epochs.try_advance());
    assert!(epochs.try_advance());
}

#[test]
fn two_pins_of_a_thread_that_both_refresh_let_the_epoch_advance() {
    // Both announce on one line, which names one epoch, so neither left it
    // while the other was held.
    let epochs = Epochs::new();
    let mut pins = [epochs.pin(), epochs.pin()];
    for round in 0..3 * EPOCHS {
        assert!(
            epochs.try_advance(),
            "pins that refresh held round {round} back"
        );
        for pin in &mut pins {
            pin.refresh();
        }
    }
}
