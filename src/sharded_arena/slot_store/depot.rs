//! The slab region and overflow chunks behind every thread's stack.

use std::alloc::{Layout, alloc, dealloc, handle_alloc_error};
use std::collections::{BTreeMap, BTreeSet};
use std::ptr::{self, NonNull};

use parking_lot::Mutex;

use super::directory::{Directory, MAX_OVERFLOW_CHUNKS};
use super::handles::OVERFLOW_HANDLE;

/// Slots per overflow chunk: few, so that the entries a cache keeps for long
/// keep little memory allocated past the region.
pub(super) const OVERFLOW_CHUNK_SLOTS: usize = 64;

/// A store's region, vacant slots, and overflow chunks, with slot types
/// erased so threads' stacks can name the depot without naming the cache's
/// entry type.
pub(super) struct Depot {
    /// The region's allocation: a header, then the slots.
    pub(super) allocation: NonNull<u8>,
    pub(super) allocation_layout: Layout,
    /// The region's first slot.
    pub(super) region: NonNull<u8>,
    pub(super) region_slots: usize,
    /// The layout of one slot.
    pub(super) slot: Layout,
    pub(super) directory: Directory,
    pub(super) state: Mutex<DepotState>,
}

pub(super) struct DepotState {
    /// Vacant region slots.
    pub(super) vacant: Vec<NonNull<u8>>,
    /// Region slots from this index on have never been handed out.
    pub(super) fresh: usize,
    /// Overflow chunks by address.
    pub(super) overflow: BTreeMap<usize, OverflowChunk>,
    /// Addresses of the overflow chunks with a slot to hand out.
    pub(super) open: BTreeSet<usize>,
    /// Ids of freed overflow chunks.
    pub(super) free_ids: Vec<usize>,
    /// Overflow chunk ids from this one on have never been used.
    pub(super) next_id: usize,
}

pub(super) struct OverflowChunk {
    start: NonNull<u8>,
    id: usize,
    /// Slots from this index on have never been handed out.
    fresh: usize,
    vacant: Vec<NonNull<u8>>,
    /// Slots handed out and not yet returned.
    outstanding: usize,
}

// SAFETY: the depot only names slots of its own region and chunks, behind
// its mutex. Slots carry values between threads; `SlotStore<T>` is `Send`
// and `Sync` only as `Slot<T>` is.
#[allow(unsafe_code, reason = "depots own raw slot pointers")]
unsafe impl Send for Depot {}
// SAFETY: as above; the region's address and size never change, and the
// rest is behind the mutex.
#[allow(unsafe_code, reason = "depots own raw slot pointers")]
unsafe impl Sync for Depot {}

impl Depot {
    #[inline]
    pub(super) fn in_region(&self, slot: NonNull<u8>) -> bool {
        slot.addr().get().wrapping_sub(self.region.addr().get())
            < self.region_slots * self.slot.size()
    }

    #[allow(unsafe_code, reason = "indexes the region's slots")]
    #[inline]
    pub(super) fn region_slot(&self, index: usize) -> NonNull<u8> {
        debug_assert!(index < self.region_slots);
        // SAFETY: the index is within the region.
        unsafe { self.region.add(index * self.slot.size()) }
    }

    fn chunk_layout(&self, slots: usize) -> Layout {
        Layout::from_size_align(slots * self.slot.size(), self.slot.align())
            .expect("an overflow chunk's size fits isize")
    }

    /// A vacant slot of the lowest-addressed overflow chunk with one, or of
    /// a new chunk, with its handle.
    #[allow(unsafe_code, reason = "allocates and indexes overflow chunks")]
    #[cold]
    pub(super) fn take_overflow(&self, state: &mut DepotState) -> (NonNull<u8>, u32) {
        let address = if let Some(&address) = state.open.first() {
            address
        } else {
            let layout = self.chunk_layout(OVERFLOW_CHUNK_SLOTS);
            // SAFETY: a slot has a nonzero size: it holds an `AtomicU64`.
            let start = NonNull::new(unsafe { alloc(layout) })
                .unwrap_or_else(|| handle_alloc_error(layout));
            let id = state.free_ids.pop().unwrap_or_else(|| {
                state.next_id += 1;
                state.next_id - 1
            });
            assert!(
                id < MAX_OVERFLOW_CHUNKS,
                "a cache holds fewer than 2^31 overflow slots"
            );
            self.directory.set(id, start.as_ptr());
            let address = start.addr().get();
            state.overflow.insert(
                address,
                OverflowChunk {
                    start,
                    id,
                    fresh: 0,
                    vacant: Vec::new(),
                    outstanding: 0,
                },
            );
            state.open.insert(address);
            address
        };
        let chunk = state.overflow.get_mut(&address).expect("open chunks exist");
        let slot = chunk.vacant.pop().unwrap_or_else(|| {
            chunk.fresh += 1;
            // SAFETY: an open chunk without vacant slots has fresh ones, so
            // the index is within the chunk.
            unsafe { chunk.start.add((chunk.fresh - 1) * self.slot.size()) }
        });
        chunk.outstanding += 1;
        let index = (slot.addr().get() - address) / self.slot.size();
        let handle = u32::try_from(chunk.id * OVERFLOW_CHUNK_SLOTS + index)
            .expect("overflow handles fit 31 bits")
            | OVERFLOW_HANDLE;
        if chunk.vacant.is_empty() && chunk.fresh == OVERFLOW_CHUNK_SLOTS {
            state.open.remove(&address);
        }
        (slot, handle)
    }

    /// Returns an overflow slot to its chunk, freeing the chunk once all of
    /// its slots are back.
    #[allow(
        unsafe_code,
        reason = "frees an overflow chunk none of whose slots is out"
    )]
    #[cold]
    pub(super) fn give_overflow(&self, state: &mut DepotState, slot: NonNull<u8>) {
        let (&address, chunk) = state
            .overflow
            .range_mut(..=slot.addr().get())
            .next_back()
            .expect("an overflow slot belongs to a chunk");
        debug_assert!(
            slot.addr().get() - address < OVERFLOW_CHUNK_SLOTS * self.slot.size(),
            "an overflow slot belongs to a chunk"
        );
        chunk.outstanding -= 1;
        if chunk.outstanding == 0 {
            let chunk = state
                .overflow
                .remove(&address)
                .expect("the chunk was found");
            state.open.remove(&address);
            self.directory.set(chunk.id, ptr::null_mut());
            state.free_ids.push(chunk.id);
            let layout = self.chunk_layout(OVERFLOW_CHUNK_SLOTS);
            // SAFETY: allocated with this layout, and none of its slots is
            // out: each holds no value and is named nowhere else, so no
            // reader holds one of their handles.
            unsafe { dealloc(chunk.start.as_ptr(), layout) };
        } else {
            chunk.vacant.push(slot);
            state.open.insert(address);
        }
    }
}

impl Drop for Depot {
    /// Frees the region and every overflow chunk. Values are dropped or
    /// vacant by now: the cache dropped its published and retired values
    /// before releasing the depot.
    #[allow(unsafe_code, reason = "frees memory this depot allocated")]
    fn drop(&mut self) {
        // SAFETY: the region was allocated with this layout.
        unsafe { dealloc(self.allocation.as_ptr(), self.allocation_layout) };
        let layout = self.chunk_layout(OVERFLOW_CHUNK_SLOTS);
        for chunk in std::mem::take(&mut self.state.get_mut().overflow).into_values() {
            // SAFETY: allocated with this layout.
            unsafe { dealloc(chunk.start.as_ptr(), layout) };
        }
    }
}
