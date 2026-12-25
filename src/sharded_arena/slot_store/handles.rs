//! The four-byte handles that name slots, and their decoder.

use std::marker::PhantomData;
use std::ptr::NonNull;

use super::SlotStore;
use super::depot::OVERFLOW_CHUNK_SLOTS;
use super::directory::Directory;
use crate::sharded_arena::Slot;

/// Set in overflow slots' handles.
pub(crate) const OVERFLOW_HANDLE: u32 = 1 << 31;

/// A store's handle decoder; see [`SlotStore::decoder`].
pub(crate) struct SlotDecoder<'store, T> {
    /// One word below the region's first slot, holding the directory's
    /// address.
    pub(super) handle_base: NonNull<u8>,
    pub(super) _store: PhantomData<&'store SlotStore<T>>,
}

impl<T> Clone for SlotDecoder<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for SlotDecoder<'_, T> {}

impl<T> SlotDecoder<'_, T> {
    /// The slot `handle` names, as [`SlotStore::slot`].
    #[allow(unsafe_code, reason = "decodes a region handle")]
    #[inline]
    pub(crate) fn slot(self, handle: u32) -> NonNull<Slot<T>> {
        if handle & OVERFLOW_HANDLE == 0 {
            let offset = (handle as usize) << 3;
            // SAFETY: a region handle is its slot's offset in words from
            // `handle_base`, so the address lies within the region.
            unsafe { NonNull::new_unchecked(self.handle_base.as_ptr().wrapping_add(offset)) }.cast()
        } else {
            self.overflow_slot(handle)
        }
    }

    /// Decodes an overflow handle. Writers' lookups inline it. It reads the
    /// directory through `handle_base`, so they keep no more state live, and
    /// its failure path never returns to them. Readers' lookups never decode
    /// an overflow handle: they stop at one and search again out of line, as
    /// an overflow path within the lookup, though it never ran while the
    /// region had room, made resident hits at 1,000,000 entries 23% slower
    /// on Apple Silicon.
    #[allow(
        unsafe_code,
        reason = "reads the directory's address from the region's header"
    )]
    #[allow(
        clippy::inline_always,
        reason = "out of line, its call slowed every lookup that could reach it"
    )]
    #[inline(always)]
    fn overflow_slot(self, handle: u32) -> NonNull<Slot<T>> {
        debug_assert_ne!(handle & OVERFLOW_HANDLE, 0);
        // SAFETY: the store wrote the directory's address there before
        // handing out any slot, and its depot outlives `'store`.
        let directory = unsafe { &*self.handle_base.cast::<*const Directory>().read() };
        let index = (handle & !OVERFLOW_HANDLE) as usize;
        let offset = index % OVERFLOW_CHUNK_SLOTS * size_of::<Slot<T>>();
        let slot = directory
            .get(index / OVERFLOW_CHUNK_SLOTS)
            .and_then(|chunk| NonNull::new(chunk.as_ptr().wrapping_add(offset)));
        let Some(slot) = slot else { broken_handle() };
        slot.cast()
    }
}

/// The handle of slot `index` in overflow chunk `chunk`.
pub(super) fn overflow_handle(chunk: usize, index: usize) -> u32 {
    // The depot keeps chunk ids low enough for 31 bits.
    let Ok(number) = u32::try_from(chunk * OVERFLOW_CHUNK_SLOTS + index) else {
        broken_handle()
    };
    number | OVERFLOW_HANDLE
}

/// Ends the process at a handle that names no slot of its store. Following it
/// would be undefined behaviour, and a caller could catch a panic and go on
/// using the cache.
#[cold]
#[inline(never)]
pub(super) fn broken_handle() -> ! {
    std::process::abort()
}
