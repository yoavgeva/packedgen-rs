//! Handing out vacant slots: this thread's stacks, then the depot.

use std::ptr::NonNull;
use std::sync::Arc;

use super::SlotStore;
use super::thread_stacks::{THREAD_BATCH, first_stack};
use crate::sharded_arena::Slot;

impl<T> SlotStore<T> {
    /// A vacant slot the caller now owns, with its handle, from this
    /// thread's first stack when it is this store's.
    #[allow(unsafe_code, reason = "reads this thread's own thread-local")]
    #[allow(
        clippy::inline_always,
        reason = "with `insert_many` as a second caller of the insert body, it stayed out of line"
    )]
    #[inline(always)]
    pub(crate) fn take(&self) -> (NonNull<Slot<T>>, u32) {
        if let Some(mut stack) = first_stack() {
            // SAFETY: this thread's own first stack, which nothing else on
            // the thread references while this runs.
            let stack = unsafe { stack.as_mut() };
            if stack.store == self.id && stack.len != 0 {
                stack.len -= 1;
                let slot = stack.slots[stack.len];
                return (slot.cast(), self.region_handle(slot));
            }
        }
        self.take_cold()
    }

    /// `take` from the first stack once claimed or refilled, else from a
    /// stack found by search, refilled if empty.
    #[cold]
    #[inline(never)]
    fn take_cold(&self) -> (NonNull<Slot<T>>, u32) {
        if let Some(slot) = self.take_from_first() {
            return (slot.cast(), self.region_handle(slot));
        }
        if let Some(Some(slot)) = self.with_stack(|stack| {
            if stack.is_empty() {
                self.refill(stack);
            }
            stack.pop()
        }) {
            return (slot.cast(), self.region_handle(slot));
        }
        self.take_unbatched()
    }

    /// Takes a slot from this thread's first stack, claiming it if it is
    /// unclaimed or its store has dropped, and refilling it if empty.
    /// Returns `None` if another live store holds it, the region is used
    /// up, or thread-local storage is gone.
    #[allow(unsafe_code, reason = "reads this thread's own thread-local")]
    fn take_from_first(&self) -> Option<NonNull<u8>> {
        let mut stack = first_stack()?;
        let mut previous = None;
        let slot = {
            // SAFETY: as in `take`; the depot's lock runs no user code.
            let stack = unsafe { stack.as_mut() };
            let ours = stack.store == self.id;
            if !ours
                && stack
                    .depot
                    .as_ref()
                    .is_some_and(|depot| depot.strong_count() != 0)
            {
                return None;
            }
            if !ours {
                // A dropped store's slots are gone with its region.
                stack.store = self.id;
                stack.len = 0;
                previous = stack.depot.replace(Arc::downgrade(&self.depot));
            }
            if stack.len == 0 {
                stack.len = self.refill_into(&mut stack.slots[..THREAD_BATCH]);
            }
            stack.len.checked_sub(1).map(|top| {
                stack.len = top;
                stack.slots[top]
            })
        };
        // Outside the stack's access: the last reference to a dropped
        // depot frees it.
        drop(previous);
        slot
    }

    /// Fills `slots` from the start with vacant region slots, from the
    /// depot or else from the region's untouched rest, as `refill` does;
    /// returns how many. None once the region is used up.
    fn refill_into(&self, slots: &mut [NonNull<u8>]) -> usize {
        let depot = &*self.depot;
        let mut state = depot.state.lock();
        if !state.vacant.is_empty() {
            let keep = state.vacant.len().saturating_sub(slots.len());
            let mut count = 0;
            for (target, slot) in slots.iter_mut().zip(state.vacant.drain(keep..)) {
                *target = slot;
                count += 1;
            }
            return count;
        }
        let first = state.fresh;
        let end = (first + slots.len()).min(depot.region_slots);
        state.fresh = end;
        drop(state);
        // Last first, so pops walk the region in address order.
        for (target, index) in slots.iter_mut().zip((first..end).rev()) {
            *target = depot.region_slot(index);
        }
        end - first
    }

    /// A slot straight from the depot: the region is used up, or
    /// thread-local storage is gone.
    #[cold]
    fn take_unbatched(&self) -> (NonNull<Slot<T>>, u32) {
        let depot = &*self.depot;
        let mut state = depot.state.lock();
        let slot = if let Some(slot) = state.vacant.pop() {
            slot
        } else if state.fresh < depot.region_slots {
            state.fresh += 1;
            depot.region_slot(state.fresh - 1)
        } else {
            let (slot, handle) = depot.take_overflow(&mut state);
            return (slot.cast(), handle);
        };
        (slot.cast(), self.region_handle(slot))
    }

    /// Moves a batch of vacant region slots into `stack`, from the depot or
    /// else from the region's untouched rest. Moves none once the region is
    /// used up.
    fn refill(&self, stack: &mut Vec<NonNull<u8>>) {
        let depot = &*self.depot;
        let mut state = depot.state.lock();
        if !state.vacant.is_empty() {
            let keep = state.vacant.len().saturating_sub(THREAD_BATCH);
            stack.extend(state.vacant.drain(keep..));
            return;
        }
        let first = state.fresh;
        let end = (first + THREAD_BATCH).min(depot.region_slots);
        state.fresh = end;
        drop(state);
        // Last first, so pops walk the region in address order. `fill`
        // initializes each slot before anything reads it.
        stack.extend((first..end).rev().map(|index| depot.region_slot(index)));
    }
}
