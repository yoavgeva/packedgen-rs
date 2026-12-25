//! Handles to slab entries, and entries reached under an epoch pin.

use std::ptr::NonNull;

use crate::sharded_arena::{EpochPin, Slot};

/// An entry's slot with the nonzero four-byte handle the table publishes
/// for it (see `SlotStore`).
pub(super) struct Handle<T> {
    pub(super) raw: u32,
    pub(super) slot: NonNull<Slot<T>>,
}

impl<T> Clone for Handle<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for Handle<T> {}

/// An entry reached through its handle for the life of an epoch pin.
pub(super) struct Entry<'pin, T> {
    pub(super) slot: &'pin Slot<T>,
}

impl<T> Clone for Entry<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for Entry<'_, T> {}

impl<'pin, T> Entry<'pin, T> {
    #[inline]
    #[allow(
        unsafe_code,
        reason = "relies on `entry`'s proof that the value outlives the pin"
    )]
    pub(super) fn value(self) -> &'pin T {
        // SAFETY: `entry` required the slot's value to stay initialized and
        // unmodified for the pin's life.
        unsafe { self.slot.value() }
    }

    #[inline]
    pub(super) fn weight(self) -> u64 {
        self.slot.weight()
    }

    #[inline]
    pub(super) fn expires_at(self) -> u64 {
        self.slot.expires_at()
    }

    #[inline]
    pub(super) fn mark_accessed_if_live(self, now: impl FnOnce() -> u64) -> bool {
        self.slot.mark_accessed_if_live(now)
    }

    #[inline]
    pub(super) fn take_accessed(self) -> bool {
        self.slot.take_accessed()
    }

    #[inline]
    pub(super) fn extend_deadline(self, deadline: u64, now: u64) {
        self.slot.extend_deadline(deadline, now);
    }
}

/// Reaches the entry behind `handle` for the life of `pin`.
///
/// # Safety
///
/// `handle` must name a slot of this cache whose value stays initialized
/// while `pin` is held: published in a table while `pin` was held, or
/// unpublished under a shard lock while `pin` was held, or filled by the
/// caller under the shard lock that still guards it.
#[inline]
#[allow(unsafe_code, reason = "centralizes the table-handle and pin proof")]
pub(super) unsafe fn entry<'pin, T>(_pin: &'pin EpochPin<'_>, handle: Handle<T>) -> Entry<'pin, T> {
    // SAFETY: the caller proves the slot and its value outlive the pin.
    let slot = unsafe { handle.slot.as_ref() };
    Entry { slot }
}
