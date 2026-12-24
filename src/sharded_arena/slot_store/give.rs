//! Taking vacant slots back: this thread's stacks, then the depot.

use std::ptr::NonNull;

use super::SlotStore;
use super::thread_stacks::{THREAD_BATCH, THREAD_LIMIT, first_stack};
use crate::sharded_arena::Slot;

impl<T> SlotStore<T> {
    /// Gives back one vacant slot: a region slot to this thread's stack,
    /// which overflows into the depot, and an overflow slot to its chunk.
    #[allow(unsafe_code, reason = "reads this thread's own thread-local")]
    #[allow(clippy::inline_always, reason = "every write's reclamation")]
    #[inline(always)]
    pub(crate) fn give_one(&self, slot: NonNull<Slot<T>>) {
        if self.depot.in_region(slot.cast())
            && let Some(mut stack) = first_stack()
        {
            // SAFETY: as in `take`.
            let stack = unsafe { stack.as_mut() };
            if stack.store == self.id && stack.len < THREAD_LIMIT {
                stack.slots[stack.len] = slot.cast();
                stack.len += 1;
                return;
            }
        }
        self.give_cold(slot);
    }

    /// `give_one` for an overflow slot, a full first stack, or a store
    /// whose stack is listed.
    #[allow(unsafe_code, reason = "reads this thread's own thread-local")]
    #[cold]
    #[inline(never)]
    fn give_cold(&self, slot: NonNull<Slot<T>>) {
        let depot = &*self.depot;
        if !depot.in_region(slot.cast()) {
            depot.give_overflow(&mut depot.state.lock(), slot.cast());
            return;
        }
        if !self.push_first_spilling(slot) {
            self.give_listed(&[slot]);
        }
    }

    /// Pushes `slot` on this thread's first stack if it is this store's,
    /// first moving the stack's newest batch to the depot when it is full.
    /// Returns false if the stack is another store's or thread-local
    /// storage is gone.
    #[allow(unsafe_code, reason = "reads this thread's own thread-local")]
    fn push_first_spilling(&self, slot: NonNull<Slot<T>>) -> bool {
        let Some(mut stack) = first_stack() else {
            return false;
        };
        let mut spilled = [NonNull::dangling(); THREAD_BATCH];
        let spill = {
            // SAFETY: as in `take`.
            let stack = unsafe { stack.as_mut() };
            if stack.store != self.id {
                return false;
            }
            let spill = stack.len == THREAD_LIMIT;
            if spill {
                stack.len -= THREAD_BATCH;
                spilled.copy_from_slice(&stack.slots[stack.len..][..THREAD_BATCH]);
            }
            stack.slots[stack.len] = slot.cast();
            stack.len += 1;
            spill
        };
        // Outside the stack's access: extending the depot may allocate.
        if spill {
            self.depot.state.lock().vacant.extend_from_slice(&spilled);
        }
        true
    }

    /// Gives back vacant slots: region slots to this thread's stack, which
    /// overflows into the depot, and overflow slots to their chunks.
    pub(crate) fn give(&self, slots: &[NonNull<Slot<T>>]) {
        for &slot in slots {
            self.give_one(slot);
        }
    }

    /// `give` for a store whose stack this thread lists in
    /// `THREAD_STORES`.
    fn give_listed(&self, slots: &[NonNull<Slot<T>>]) {
        let depot = &*self.depot;
        let mut overflow = false;
        let stacked = self.with_stack(|stack| {
            for slot in slots {
                if depot.in_region(slot.cast()) {
                    stack.push(slot.cast());
                } else {
                    overflow = true;
                }
            }
            if stack.len() > THREAD_LIMIT {
                let keep = stack.len() - THREAD_BATCH;
                depot.state.lock().vacant.extend(stack.drain(keep..));
            }
        });
        if stacked.is_none() || overflow {
            let mut state = depot.state.lock();
            for slot in slots {
                let slot = slot.cast();
                if !depot.in_region(slot) {
                    depot.give_overflow(&mut state, slot);
                } else if stacked.is_none() {
                    state.vacant.push(slot);
                }
            }
        }
    }
}
