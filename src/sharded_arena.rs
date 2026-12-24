//! Epoch-reclaimed slab storage for `ShardedCache` entries.
//!
//! Readers and writers pin an epoch with the direct arena's reader protocol
//! and its shared state machine in `direct_epoch_protocol`. On Linux a
//! thread announces its pins on a line of its own instead, and keeps the
//! announcement parked between them, so a pin is a few plain stores (see
//! [`Announcement`]). Entries live in one slab region per cache rather than
//! in individual allocations, with overflow chunks for bursts past the
//! region (see `SlotStore`):
//!
//! - Writers take vacant slots from their thread's stack for the cache, and
//!   write entries into them before taking the shard lock to publish.
//! - A writer that unpublishes a slot queues it in its shard with the epoch
//!   generation read after the unpublication, while its pin from before the
//!   unpublication is still held.
//! - The writer's thread reclaims a queued slot once the generation has
//!   advanced three times past its tag: the advance that reuses the tag's
//!   epoch slot found that slot and the one after it quiescent, which is the
//!   direct arena's two-rotation aging. Each write reclaims as many slots as
//!   it retires, twice as many while a backlog is due, and other writers
//!   drain the queue of a thread that stopped retiring.
//! - Values are dropped outside the shard lock by the reclaiming thread, and
//!   their slots join that thread's stack, so it refills slots it just
//!   touched. Each write prefetches the slot its thread reclaims next.

mod epochs;
mod memory_hints;
mod reclaimed;
mod retired;
mod slot;
mod slot_store;
#[cfg(test)]
mod tests;

pub(crate) use epochs::{EpochPin, Epochs};
#[cfg(test)]
pub(crate) use epochs::{pins_held, pins_taken};
#[cfg(test)]
pub(crate) use memory_hints::PREFETCHED;
pub(crate) use memory_hints::{advise_huge_pages, prefetch, prefetch_write};
pub(crate) use reclaimed::{RECLAIM_BATCH, Reclaimed};
pub(crate) use retired::RetiredSlots;
#[cfg(test)]
pub(crate) use retired::retired_queue_index;
pub(crate) use slot::{MAX_EXPIRY_TICK, MAX_WEIGHT, Slot, drop_value, fill};
pub(crate) use slot_store::{OVERFLOW_HANDLE, SlotDecoder, SlotStore};
#[cfg(test)]
pub(crate) use slot_store::{STACK_BORROWS, STACK_SEARCHES};
