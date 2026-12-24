//! Unpublished slots waiting, by thread, until no pin can reach them.

pub(super) mod ring;

use std::ptr::NonNull;

use parking_lot::Mutex;

use super::epochs::fences::ANNOUNCEABLE;
use super::epochs::{EpochPin, READER_SHARDS};
use super::{RECLAIM_BATCH, Reclaimed, Slot, SlotStore, drop_value, prefetch};
use crate::direct_epoch_protocol::reclaim_at;
use crate::thread_index::thread_index;
use ring::RetiredRing;

/// Retired queues per cache: threads map to queues by their thread index, as
/// to reader shards, so each thread's queue stays in its own cache lines.
pub(super) const RETIRED_QUEUES: usize = READER_SHARDS;

/// The retired queue this thread uses in every cache.
#[inline]
pub(crate) fn retired_queue_index() -> usize {
    thread_index() & (RETIRED_QUEUES - 1)
}
/// A thread drains another thread's aged slots once per this many of its
/// own retirements, so a queue whose thread stopped writing still drains.
pub(super) const FOREIGN_DRAIN_EVERY: u32 = 16;

/// A cache's unpublished slots awaiting reclamation, in one queue per thread
/// index.
pub(crate) struct RetiredSlots<T> {
    queues: Box<[RetiredQueue<T>]>,
}

#[repr(align(128))]
struct RetiredQueue<T>(Mutex<QueueState<T>>);

struct QueueState<T> {
    /// Unpublished slots with the first generation at which each may be
    /// reclaimed, oldest first.
    slots: RetiredRing<T>,
    /// Slots retired here since this queue last reported to its epochs.
    unreported: usize,
    /// Retirements left before this queue's thread drains another queue.
    until_foreign_drain: u32,
    /// The next queue a foreign drain visits.
    next_foreign: usize,
}

// SAFETY: queues only name slots of their cache's store, which outlives them,
// and are only touched under their mutexes.
#[allow(unsafe_code, reason = "retired queues hold raw slot pointers")]
unsafe impl<T: Send> Send for QueueState<T> {}

impl<T> RetiredSlots<T> {
    /// Bytes of the queues and of the buffers holding their retired slots;
    /// takes each queue's lock in turn.
    pub(crate) fn bytes_used(&self) -> usize {
        size_of_val(&*self.queues)
            + self
                .queues
                .iter()
                .map(|queue| {
                    queue.0.lock().slots.capacity() * size_of::<(usize, NonNull<Slot<T>>)>()
                })
                .sum::<usize>()
    }

    pub(crate) fn new() -> Self {
        Self {
            queues: (0..RETIRED_QUEUES)
                .map(|index| {
                    RetiredQueue(Mutex::new(QueueState {
                        slots: RetiredRing::new(),
                        unreported: 0,
                        until_foreign_drain: FOREIGN_DRAIN_EVERY,
                        next_foreign: index + 1,
                    }))
                })
                .collect(),
        }
    }

    /// Queues `slots`, unpublished by this thread while it held `pin`, taken
    /// before unpublishing them, and moves as many aged slots as it queued,
    /// twice as many while a backlog is due, from this thread's queue into
    /// `reclaimed`. Periodically it also
    /// reclaims aged slots from another queue into `store`, if that queue's
    /// thread has stopped retiring. Reads the generation that tags the slots
    /// here, while the caller still holds `pin`. Returns whether enough
    /// retirements are pending across the cache to try advancing.
    #[allow(clippy::inline_always, reason = "every write retires")]
    #[inline(always)]
    pub(crate) fn retire(
        &self,
        pin: &EpochPin<'_>,
        slots: impl Iterator<Item = NonNull<Slot<T>>>,
        reclaimed: &mut Reclaimed<T>,
        store: &SlotStore<T>,
    ) -> bool {
        let epochs = pin.epochs;
        // A pin through the shared counters names the thread's index, as
        // its queue does; an announced pin names its slot instead.
        let own = if ANNOUNCEABLE {
            retired_queue_index()
        } else {
            pin.reader
        };
        debug_assert_eq!(own, retired_queue_index());
        let generation = epochs.generation();
        let due = reclaim_at(generation);
        let mut queue = self.queues[own].0.lock();
        let mut retired = 0;
        for slot in slots {
            queue.slots.push_back((due, slot));
            retired += 1;
        }
        if retired == 0 {
            return false;
        }
        // Reclaim as many slots as this write retired, so values are dropped
        // as steadily as writes allocate them, which allocators' per-thread
        // caches absorb. Slots due since an earlier advance are a backlog,
        // and each write drains as many more of it, within one batch.
        Self::take_aged(&mut queue, generation, reclaimed, retired);
        if queue.slots.front().is_some_and(|(due, _)| due < generation) {
            Self::take_aged(&mut queue, generation, reclaimed, retired);
        }
        // The next write reclaims the front slot, a few advances after this
        // thread last touched it: start loading the lines its drop reads.
        if let Some((_, next)) = queue.slots.front() {
            let first = next.as_ptr().cast::<u8>();
            prefetch(first);
            prefetch(first.wrapping_add(size_of::<Slot<T>>() - 1));
        }
        queue.unreported += retired;
        queue.until_foreign_drain = queue.until_foreign_drain.saturating_sub(1);
        let foreign_queue = (queue.until_foreign_drain == 0).then(|| {
            queue.until_foreign_drain = FOREIGN_DRAIN_EVERY;
            let next = queue.next_foreign;
            queue.next_foreign = next.wrapping_add(1);
            next
        });
        let advance = if queue.unreported >= REPORT_EVERY {
            epochs.note_retired(std::mem::take(&mut queue.unreported))
        } else {
            false
        };
        drop(queue);
        if let Some(next) = foreign_queue {
            self.drain_foreign(own, next, generation, store);
        }
        advance
    }

    /// `retire` for writes that removed more than one entry, out of line.
    #[inline(never)]
    pub(crate) fn retire_many(
        &self,
        pin: &EpochPin<'_>,
        slots: impl Iterator<Item = NonNull<Slot<T>>>,
        reclaimed: &mut Reclaimed<T>,
        store: &SlotStore<T>,
    ) -> bool {
        self.retire(pin, slots, reclaimed, store)
    }

    /// Reclaims a batch from the queue `next` names, if its thread has
    /// stopped retiring; a write in sixteen calls it. Out of line, the batch
    /// it sets up costs the others nothing.
    #[cold]
    #[inline(never)]
    fn drain_foreign(&self, own: usize, next: usize, generation: usize, store: &SlotStore<T>) {
        let index = next & (RETIRED_QUEUES - 1);
        if index != own
            && let Some(mut queue) = self.queues[index].0.try_lock()
            // Only a queue whose newest slot is aged: its thread has retired
            // nothing for three advances, so it is not draining the queue.
            && queue.slots.back().is_some_and(|(due, _)| due <= generation)
        {
            let mut foreign = Reclaimed::new();
            Self::take_aged(&mut queue, generation, &mut foreign, RECLAIM_BATCH);
            drop(queue);
            // Return to this queue until it is drained.
            self.queues[own].0.lock().next_foreign = next;
            foreign.finish(store);
        }
    }

    /// Reclaims every slot aged by `generation`, a batch at a time, dropping
    /// values outside the queue locks.
    pub(crate) fn reclaim_all(&self, generation: usize, store: &SlotStore<T>) {
        for queue in &self.queues {
            while Self::reclaim_batch(queue, generation, store) {}
        }
    }

    /// Reclaims up to a batch from one queue; returns whether the batch was
    /// full, so the queue may hold more.
    fn reclaim_batch(queue: &RetiredQueue<T>, generation: usize, store: &SlotStore<T>) -> bool {
        let mut reclaimed = Reclaimed::new();
        Self::take_aged(
            &mut queue.0.lock(),
            generation,
            &mut reclaimed,
            RECLAIM_BATCH,
        );
        let full = reclaimed.is_full();
        reclaimed.finish(store);
        full
    }

    /// Moves up to `limit` aged slots from one queue while `reclaimed` has
    /// room.
    #[inline]
    fn take_aged(
        queue: &mut QueueState<T>,
        generation: usize,
        reclaimed: &mut Reclaimed<T>,
        limit: usize,
    ) {
        let end = (reclaimed.len + limit).min(RECLAIM_BATCH);
        while reclaimed.len < end {
            match queue.slots.front() {
                Some((due, slot)) if due <= generation => {
                    queue.slots.pop_front();
                    reclaimed.slots[reclaimed.len] = slot;
                    reclaimed.len += 1;
                }
                _ => break,
            }
        }
    }
}

/// Retirements a queue gathers before reporting them to its epochs.
const REPORT_EVERY: usize = 16;

impl<T> Drop for RetiredSlots<T> {
    /// Drops every queued value. The owning cache is gone with every pin on
    /// it, and its store frees the slots' memory only after this.
    #[allow(unsafe_code, reason = "drops retired values no pin reaches")]
    fn drop(&mut self) {
        for queue in &mut self.queues {
            while let Some((_, slot)) = queue.0.get_mut().slots.pop_front() {
                // SAFETY: retired slots hold initialized values, and nothing
                // can reach them once their cache is gone.
                unsafe { drop_value(slot) };
            }
        }
    }
}

#[cfg(test)]
impl<T> RetiredSlots<T> {
    /// Slots waiting in one queue.
    pub(crate) fn queued(&self, queue: usize) -> usize {
        self.queues[queue].0.lock().slots.len()
    }

    /// The address of the slot one queue reclaims next.
    pub(super) fn front(&self, queue: usize) -> Option<usize> {
        let queue = self.queues[queue].0.lock();
        queue.slots.front().map(|(_, slot)| slot.as_ptr() as usize)
    }
}
