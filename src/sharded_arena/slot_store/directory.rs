//! Overflow chunks' addresses by id, read without the depot's lock.

use std::ptr::{self, NonNull};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicPtr, Ordering};

use super::depot::OVERFLOW_CHUNK_SLOTS;

/// Overflow chunks a store can hold: their slots' handles fill the 31 bits
/// below `OVERFLOW_HANDLE`.
pub(super) const MAX_OVERFLOW_CHUNKS: usize = (1 << 31) / OVERFLOW_CHUNK_SLOTS;
/// Chunk addresses per directory block.
const DIRECTORY_BLOCK: usize = 4_096;

/// Overflow chunks' addresses by id, which readers decoding an overflow
/// handle read without the depot's lock. Blocks are allocated as ids reach
/// them, and kept until the depot drops.
pub(super) struct Directory {
    pub(super) blocks: OnceLock<Box<[AtomicPtr<DirectoryBlock>]>>,
}

pub(super) struct DirectoryBlock([AtomicPtr<u8>; DIRECTORY_BLOCK]);

impl Directory {
    /// Records chunk `id`'s address. Requires the depot's lock, and precedes
    /// handing out any of the chunk's slots.
    pub(super) fn set(&self, id: usize, chunk: *mut u8) {
        let blocks = self.blocks.get_or_init(|| {
            (0..MAX_OVERFLOW_CHUNKS / DIRECTORY_BLOCK)
                .map(|_| AtomicPtr::new(ptr::null_mut()))
                .collect()
        });
        let entry = &blocks[id / DIRECTORY_BLOCK];
        let mut block = entry.load(Ordering::Acquire);
        if block.is_null() {
            block = Box::into_raw(Box::new(DirectoryBlock(std::array::from_fn(|_| {
                AtomicPtr::new(ptr::null_mut())
            }))));
            entry.store(block, Ordering::Release);
        }
        // SAFETY: blocks live until the directory drops.
        #[allow(unsafe_code, reason = "reads a block the directory owns")]
        let block = unsafe { &*block };
        block.0[id % DIRECTORY_BLOCK].store(chunk, Ordering::Release);
    }

    /// Chunk `id`'s address, for a handle published after it was recorded;
    /// `None` if no live chunk has the id, which no such handle names.
    #[inline]
    pub(super) fn get(&self, id: usize) -> Option<NonNull<u8>> {
        let block = self.blocks.get()?[id / DIRECTORY_BLOCK].load(Ordering::Acquire);
        // SAFETY: as in `set`; the block was published before the chunk's
        // handles.
        #[allow(unsafe_code, reason = "reads a block the directory owns")]
        let block = unsafe { &*block };
        NonNull::new(block.0[id % DIRECTORY_BLOCK].load(Ordering::Acquire))
    }
}

impl Drop for Directory {
    #[allow(unsafe_code, reason = "frees the blocks this directory allocated")]
    fn drop(&mut self) {
        for entry in self
            .blocks
            .get_mut()
            .into_iter()
            .flat_map(|blocks| blocks.iter_mut())
        {
            let block = *entry.get_mut();
            if !block.is_null() {
                // SAFETY: allocated by `set` with `Box::new`, and freed once.
                drop(unsafe { Box::from_raw(block) });
            }
        }
    }
}
