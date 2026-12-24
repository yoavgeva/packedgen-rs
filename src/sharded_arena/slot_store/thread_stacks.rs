//! Each thread's own stacks of vacant region slots.

use std::cell::{RefCell, UnsafeCell};
use std::ptr::NonNull;
use std::sync::{Arc, Weak};

use super::SlotStore;
use super::depot::Depot;

/// Vacant slots a thread draws at a time, and moves to the depot at a time.
pub(super) const THREAD_BATCH: usize = 32;
/// A thread's stack moves a batch to the depot past this many slots.
pub(super) const THREAD_LIMIT: usize = 4 * THREAD_BATCH;

/// One thread's vacant region slots for one store. Only the store whose id
/// matches casts the pointers back to slots.
struct ThreadSlots {
    store: u64,
    depot: Weak<Depot>,
    slots: Vec<NonNull<u8>>,
}

#[derive(Default)]
struct ThreadStores(Vec<ThreadSlots>);

impl Drop for ThreadStores {
    fn drop(&mut self) {
        for stack in self.0.drain(..) {
            if let Some(depot) = stack.depot.upgrade() {
                depot.state.lock().vacant.extend(stack.slots);
            }
        }
    }
}

thread_local! {
    static THREAD_STORES: RefCell<ThreadStores> = RefCell::new(ThreadStores::default());
}

/// This thread's slot stacks, or `None` while thread-local storage is
/// unavailable, as during thread exit. Every caller shares this one small
/// `try_with`, so the compiler inlines it into each; a closure per caller
/// stayed out of line once the insert body had two copies.
#[inline]
fn thread_stores() -> Option<NonNull<RefCell<ThreadStores>>> {
    #[cfg(test)]
    STACK_BORROWS.with(|count| count.set(count.get() + 1));
    THREAD_STORES.try_with(|stores| NonNull::from(stores)).ok()
}

/// The vacant region slots of the first store this thread takes a slot
/// from. Most threads write to one cache, whose writes reach this stack in
/// a constant-initialized thread-local, without `THREAD_STORES`' `RefCell`
/// and search; other stores' stacks stay there. Once its store drops, the
/// next store to take a slot claims it.
///
/// Only this thread reaches it, and each access ends before running
/// anything that could reach it again: no allocation, no user code.
pub(super) struct FirstStack {
    /// The store's id, or 0 while unclaimed.
    pub(super) store: u64,
    pub(super) depot: Option<Weak<Depot>>,
    pub(super) len: usize,
    pub(super) slots: [NonNull<u8>; THREAD_LIMIT],
}

impl Drop for FirstStack {
    fn drop(&mut self) {
        if let Some(depot) = self.depot.take().and_then(|depot| depot.upgrade()) {
            depot
                .state
                .lock()
                .vacant
                .extend_from_slice(&self.slots[..self.len]);
        }
    }
}

thread_local! {
    static FIRST_STACK: UnsafeCell<FirstStack> = const {
        UnsafeCell::new(FirstStack {
            store: 0,
            depot: None,
            len: 0,
            slots: [NonNull::dangling(); THREAD_LIMIT],
        })
    };
}

/// This thread's first stack, or `None` while thread-local storage is
/// unavailable, as during thread exit.
#[inline]
pub(super) fn first_stack() -> Option<NonNull<FirstStack>> {
    FIRST_STACK
        .try_with(|stack| NonNull::new(stack.get()))
        .ok()
        .flatten()
}

impl<T> SlotStore<T> {
    /// Runs `with` on this thread's stack for this store, creating it if
    /// needed. Returns `None` when thread-local storage is unavailable, as
    /// during thread exit.
    #[allow(
        clippy::inline_always,
        reason = "with `insert_many` as a second caller of the insert body, it stayed out of line"
    )]
    #[inline(always)]
    #[allow(unsafe_code, reason = "reads this thread's own thread-local")]
    pub(super) fn with_stack<R>(&self, with: impl FnOnce(&mut Vec<NonNull<u8>>) -> R) -> Option<R> {
        #[cfg(test)]
        STACK_SEARCHES.with(|count| count.set(count.get() + 1));
        let stores = thread_stores()?;
        // SAFETY: a thread-local lives at a fixed address until its thread
        // exits, past this call on this thread.
        let mut stores = unsafe { stores.as_ref() }.try_borrow_mut().ok()?;
        let index = if let Some(index) = stores.0.iter().position(|stack| stack.store == self.id) {
            index
        } else {
            // Forget stacks of stores that no longer exist: their regions are
            // gone, and their pointers are never read.
            stores.0.retain(|stack| stack.depot.strong_count() != 0);
            stores.0.push(ThreadSlots {
                store: self.id,
                depot: Arc::downgrade(&self.depot),
                slots: Vec::new(),
            });
            stores.0.len() - 1
        };
        Some(with(&mut stores.0[index].slots))
    }
}

#[cfg(test)]
thread_local! {
    /// Times this thread searched its slot stacks for a store's.
    pub(crate) static STACK_SEARCHES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Times this thread borrowed its slot stacks' `RefCell`.
    pub(crate) static STACK_BORROWS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}
