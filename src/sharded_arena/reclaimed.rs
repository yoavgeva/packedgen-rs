//! A batch of aged slots whose values are about to be dropped.

use std::ptr::NonNull;

use super::{Slot, SlotStore, drop_value};

/// Up to `RECLAIM_BATCH` aged slots collected under a queue lock, whose
/// values are dropped and slots given to the thread's stack after it is
/// released.
pub(crate) struct Reclaimed<T> {
    pub(super) slots: [NonNull<Slot<T>>; RECLAIM_BATCH],
    pub(super) len: usize,
}

/// Aged slots one batch holds. A write reclaims about as many as it retires,
/// one or two.
pub(crate) const RECLAIM_BATCH: usize = 4;

impl<T> Reclaimed<T> {
    pub(crate) const fn new() -> Self {
        Self {
            slots: [NonNull::dangling(); RECLAIM_BATCH],
            len: 0,
        }
    }

    pub(super) const fn is_full(&self) -> bool {
        self.len == RECLAIM_BATCH
    }

    /// Drops each value and gives the vacant slots to this thread's stack,
    /// leaving the batch empty. If a value panics while dropping, the
    /// batch's slots leak, with the values after it.
    ///
    /// It borrows the batch. Taking it by value, and handing it on by value
    /// to `finish_many`, made single-thread writes a third slower on the
    /// Linux VM and on an `x86_64` runner, with the same instructions and
    /// simulated cache misses: the core stalled.
    #[allow(unsafe_code, reason = "drops values of slots no pin reaches")]
    #[allow(clippy::inline_always, reason = "every write's reclamation")]
    #[inline(always)]
    pub(crate) fn finish(&mut self, store: &SlotStore<T>) {
        let len = std::mem::take(&mut self.len);
        if len == 0 {
            return;
        }
        // A write usually reclaims one slot, without the loops.
        if len == 1 {
            // SAFETY: an aged retired slot holds an initialized value that no
            // pin reaches and that only this batch owned.
            unsafe { drop_value(self.slots[0]) };
            store.give_one(self.slots[0]);
            return;
        }
        self.finish_many(len, store);
    }

    #[allow(unsafe_code, reason = "drops values of slots no pin reaches")]
    #[inline(never)]
    fn finish_many(&self, len: usize, store: &SlotStore<T>) {
        let slots = &self.slots[..len];
        for slot in slots {
            // SAFETY: an aged retired slot holds an initialized value that no
            // pin reaches and that only this batch owns.
            unsafe { drop_value(*slot) };
        }
        store.give(slots);
    }
}
