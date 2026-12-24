//! A cache's slab: the slots it hands out, takes back, and names by handle.

mod depot;
mod directory;
mod give;
mod handles;
mod take;
mod thread_stacks;

use std::alloc::{Layout, alloc, handle_alloc_error};
use std::collections::{BTreeMap, BTreeSet};
use std::marker::PhantomData;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;

use super::{Slot, advise_huge_pages};
use depot::{Depot, DepotState, OVERFLOW_CHUNK_SLOTS};
use directory::Directory;
use handles::broken_handle;
pub(crate) use handles::{OVERFLOW_HANDLE, SlotDecoder};
#[cfg(test)]
pub(crate) use thread_stacks::{STACK_BORROWS, STACK_SEARCHES};

/// A cache's vacant slots.
///
/// Slots live in one region the store allocates up front, uninitialized,
/// sized for the cache's entries and the retired entries reclamation usually
/// trails by. Its pages are touched only as slots are first filled. Each
/// thread keeps its own stack of vacant region slots for each cache it
/// writes, filled by the slots it reclaims, so a slot whose value a thread
/// just dropped is refilled from that thread's cache lines. Threads draw
/// region slots from the shared depot, in batches. A thread's stack overflows
/// into the depot, and returns to it when the thread exits while the cache
/// lives.
///
/// Once the region is used up, as while a pinned reader holds back
/// reclamation, slots come one at a time from small overflow chunks, the
/// lowest-addressed chunk with room first. Overflow slots return to their
/// chunk, never to a thread's stack, and vacant region slots are taken
/// first, so a chunk whose entries are all removed and reclaimed is freed.
/// An entry that stays cached keeps its chunk.
///
/// The table publishes each slot as a nonzero four-byte handle. A region
/// slot's handle is its offset in words from one word before the region, so
/// readers decode it with one add. An overflow slot's handle has
/// `OVERFLOW_HANDLE` set and names its chunk's id and its index there, which
/// readers decode through the depot's directory.
pub(crate) struct SlotStore<T> {
    /// One word before the region.
    handle_base: NonNull<u8>,
    id: u64,
    depot: Arc<Depot>,
    _slots: PhantomData<Slot<T>>,
}

// SAFETY: `handle_base` only locates the depot's region, which the store
// keeps alive; otherwise the store is `Send` and `Sync` as its other fields
// make it: as `Slot<T>` is.
#[allow(unsafe_code, reason = "the store keeps a pointer to its region")]
unsafe impl<T: Send> Send for SlotStore<T> {}
// SAFETY: as above.
#[allow(unsafe_code, reason = "the store keeps a pointer to its region")]
unsafe impl<T: Send + Sync> Sync for SlotStore<T> {}

static NEXT_STORE_ID: AtomicU64 = AtomicU64::new(1);

/// The largest region: its last slot's handle stays below `OVERFLOW_HANDLE`.
const MAX_REGION_BYTES: usize = (1 << 34) - 8;

impl<T> SlotStore<T> {
    /// A store whose region holds `region_slots` slots, at most 16 GiB.
    #[allow(unsafe_code, reason = "allocates the region")]
    pub(crate) fn new(region_slots: usize) -> Self {
        let slot = Layout::new::<Slot<T>>();
        let region_slots = region_slots.clamp(1, MAX_REGION_BYTES / slot.size());
        // The header's last word, just below the first slot, holds the
        // directory's address.
        let header = slot.align().max(size_of::<usize>());
        // Always a layout: at most 16 GiB of slots, and one alignment more.
        let size = header + region_slots * slot.size();
        let Ok(layout) = Layout::from_size_align(size, slot.align()) else {
            handle_alloc_error(slot)
        };
        // SAFETY: the layout has a nonzero size.
        let allocation =
            NonNull::new(unsafe { alloc(layout) }).unwrap_or_else(|| handle_alloc_error(layout));
        // Before any slot is touched: the kernel picks page sizes as it
        // first backs each page.
        advise_huge_pages(allocation.as_ptr(), layout.size());
        // SAFETY: the header lies within the allocation.
        let region = unsafe { allocation.add(header) };
        // SAFETY: the header holds at least one word.
        let handle_base = unsafe { region.sub(size_of::<usize>()) };
        let depot = Arc::new(Depot {
            allocation,
            allocation_layout: layout,
            region,
            region_slots,
            slot,
            directory: Directory {
                blocks: OnceLock::new(),
            },
            state: Mutex::new(DepotState {
                vacant: Vec::new(),
                fresh: 0,
                overflow: BTreeMap::new(),
                open: BTreeSet::new(),
                free_ids: Vec::new(),
                next_id: 0,
            }),
        });
        // SAFETY: `handle_base` is aligned and lies in the header, which
        // nothing else uses. The directory lives in the depot, which every
        // decoder's store keeps alive.
        unsafe {
            handle_base
                .cast::<*const Directory>()
                .write(&raw const depot.directory);
        };
        Self {
            handle_base,
            id: NEXT_STORE_ID.fetch_add(1, Ordering::Relaxed),
            depot,
            _slots: PhantomData,
        }
    }

    /// The slot `handle` names. Its slot must be one this store handed out
    /// and has not yet been given back.
    #[inline]
    pub(crate) fn slot(&self, handle: u32) -> NonNull<Slot<T>> {
        self.decoder().slot(handle)
    }

    /// Decodes handles with the region's base already loaded. Readers take
    /// one after pinning, with their shard's view and before they load any
    /// handle, so decoding a region handle loads nothing: a base loaded
    /// behind the handle's acquire lengthened every hit's chain of loads.
    #[inline]
    pub(crate) fn decoder(&self) -> SlotDecoder<'_, T> {
        SlotDecoder {
            handle_base: self.handle_base,
            _store: PhantomData,
        }
    }

    /// A region slot's handle.
    #[inline]
    fn region_handle(&self, slot: NonNull<u8>) -> u32 {
        // `MAX_REGION_BYTES` keeps region handles within 31 bits.
        let words = (slot.addr().get() - self.handle_base.addr().get()) >> 3;
        let Ok(handle) = u32::try_from(words) else {
            broken_handle()
        };
        handle
    }

    /// Bytes of the slots handed out so far: region slots up to the furthest
    /// any thread took, whether they now hold entries or wait for reuse,
    /// and every overflow chunk. A large region's untouched rest takes no
    /// memory until first written.
    pub(crate) fn bytes_used(&self) -> usize {
        let depot = &*self.depot;
        let state = depot.state.lock();
        (state.fresh + state.overflow.len() * OVERFLOW_CHUNK_SLOTS) * depot.slot.size()
    }
}

#[cfg(test)]
impl<T> SlotStore<T> {
    /// Vacant slots in the shared depot.
    pub(crate) fn depot_len(&self) -> usize {
        self.depot.state.lock().vacant.len()
    }

    pub(crate) fn in_region(&self, slot: NonNull<Slot<T>>) -> bool {
        self.depot.in_region(slot.cast())
    }

    /// Slots the region holds.
    pub(crate) fn region_slots(&self) -> usize {
        self.depot.region_slots
    }

    /// The address and length of the region's slots.
    #[cfg(target_os = "linux")]
    pub(crate) fn region_span(&self) -> (usize, usize) {
        (
            self.depot.region.as_ptr() as usize,
            self.depot.region_slots * self.depot.slot.size(),
        )
    }

    /// Overflow chunks the store holds.
    pub(crate) fn overflow_chunks(&self) -> usize {
        self.depot.state.lock().overflow.len()
    }

    /// Whether handles into overflow chunk `id` decode.
    pub(super) fn names_chunk(&self, id: usize) -> bool {
        self.depot.directory.get(id).is_some()
    }
}
