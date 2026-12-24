//! The state a shard's writer lock guards: probation, the main queue, the
//! filters, and the averages eviction compares keys by.

use std::collections::VecDeque;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::MutexGuard;

use crate::sharded_arena::{prefetch, prefetch_write};

use super::convert::low_half;
use super::filters::Filters;
use super::listener::RemovalCause;
use super::main_queue::MainQueue;
#[cfg(test)]
use super::probes::MAIN_RECORDS_EXAMINED;
use super::shard::{ShardLimits, ShardLock, ShardView};
use super::sketch::FrequencySketch;

/// Main-queue records compaction examines per append.
pub(super) const MAIN_CLEANUP_CHUNK: usize = 64;

/// A key leaving probation unread joins the main area instead if the sketch
/// counts it more than this above the keys the main area evicts.
const FREQUENCY_MARGIN: u8 = 2;
/// A missed key the ghost remembers joins the main area if the sketch
/// counts it this often, or at least as often as the keys the main area
/// evicts.
pub(super) const REMEMBERED_ADMISSION: u8 = 3;
/// Read keys a main-area eviction's sweep leaves to count at the next; one
/// more counts the oldest at once.
const PENDING_HARVESTS: usize = 4;

#[repr(C)]
pub(super) struct ShardWriter {
    /// Probationary keys in insertion order. A key moved to its other bucket
    /// leaves probation for the main area.
    pub(super) probation: VecDeque<Probationary>,
    pub(super) filters: Filters,
    pub(super) main: MainQueue,
    /// The CLOCK hand: the next slot the main-area sweep examines.
    pub(super) hand: usize,
    /// How often the sketch counted the keys the main area evicted lately:
    /// a moving average of the last sixteen or so, times sixteen. Beside
    /// the hand, on a line inserts read only for keys counted often.
    pub(super) victim_counts: u32,
    /// Counts a main-area eviction leaves for the next, on the same line.
    pub(super) pending: PendingCounts,
}

/// The sketch counts a main-area eviction leaves for the next: its victim's,
/// which the victims' average takes, and the read keys its sweep passed,
/// each counted once more. Their lines lie anywhere in the sketch, which in
/// a large cache means memory; each was prefetched when it was left, so it
/// loads between the two evictions rather than under the lock.
#[derive(Default)]
pub(super) struct PendingCounts {
    /// The last main-area victim's hash, or zero for none.
    pub(super) victim: u64,
    harvested: [u64; PENDING_HARVESTS],
    harvested_len: u8,
}

/// A probationary key: its slot record, the low half of its hash, which is
/// all the ghost reads, the handle it was published with, whose entry
/// evictions prefetch alongside its bucket, and how often the sketch
/// counted it as it arrived, which leaving unread compares: a key on
/// probation misses no more.
#[derive(Clone, Copy)]
pub(super) struct Probationary {
    pub(super) hash: u32,
    pub(super) record: u32,
    pub(super) handle: u32,
    pub(super) count: u8,
}

/// The half of `hash` a probationary record keeps.
#[inline]
pub(super) fn ghost_half(hash: u64) -> u32 {
    low_half(hash)
}

/// A shard's writer state under its lock, with the counts kept beside it.
pub(super) struct LockedShard<'shard> {
    pub(super) counts: &'shard ShardLock,
    pub(super) limits: &'shard ShardLimits,
    pub(super) sketch: &'shard FrequencySketch,
    pub(super) writer: MutexGuard<'shard, ShardWriter>,
}

impl Deref for LockedShard<'_> {
    type Target = ShardWriter;

    #[inline]
    fn deref(&self) -> &ShardWriter {
        &self.writer
    }
}

impl DerefMut for LockedShard<'_> {
    #[inline]
    fn deref_mut(&mut self) -> &mut ShardWriter {
        &mut self.writer
    }
}

/// Adds one to a count. Counts change only under the shard lock, so a load
/// and a store suffice.
#[inline]
pub(super) fn increment(count: &AtomicU64) {
    count.store(count.load(Ordering::Relaxed) + 1, Ordering::Relaxed);
}

impl ShardWriter {
    /// The keys the main area evicted lately were counted this often, on
    /// average, rounded up.
    #[inline]
    fn victim_count(&self) -> u32 {
        self.victim_counts.div_ceil(16)
    }

    /// Folds the count of a key the main area evicted into the average.
    #[inline]
    fn count_victim(&mut self, count: u8) {
        self.victim_counts = self.victim_counts - self.victim_counts / 16 + u32::from(count);
    }

    /// Whether a key leaving probation unread, counted `count` times,
    /// joins the main area instead.
    #[inline]
    pub(super) fn outcounts_victims(&self, count: u8) -> bool {
        count > FREQUENCY_MARGIN
            && u32::from(count) > self.victim_count() + u32::from(FREQUENCY_MARGIN)
    }

    /// Whether a missed key the ghost remembers, counted `count` times,
    /// skips probation.
    #[inline]
    pub(super) fn admits_remembered(&self, count: u8) -> bool {
        count >= REMEMBERED_ADMISSION || u32::from(count) >= self.victim_count()
    }
}

impl LockedShard<'_> {
    /// Takes the counts the last main-area eviction left, whose lines it
    /// prefetched.
    #[inline]
    pub(super) fn settle_counts(&mut self) {
        let victim = std::mem::take(&mut self.pending.victim);
        if victim != 0 {
            let count = self.sketch.estimate(victim);
            self.count_victim(count);
        }
        let harvested = std::mem::take(&mut self.pending.harvested_len);
        for index in 0..usize::from(harvested) {
            self.sketch.increment(self.pending.harvested[index]);
        }
    }

    /// Leaves a read key the main sweep passed to be counted at the next
    /// main-area eviction, and starts loading its sketch line. With the
    /// queue full, the oldest, whose line has had longest, is counted now.
    #[inline]
    pub(super) fn harvest(&mut self, hash: u64) {
        prefetch_write(self.sketch.line_of(hash));
        let pending = &mut self.writer.pending;
        if usize::from(pending.harvested_len) == PENDING_HARVESTS {
            let oldest = pending.harvested[0];
            pending.harvested.copy_within(1.., 0);
            pending.harvested[PENDING_HARVESTS - 1] = hash;
            self.sketch.increment(oldest);
        } else {
            pending.harvested[usize::from(pending.harvested_len)] = hash;
            pending.harvested_len += 1;
        }
    }

    /// Leaves the main area's victim, `hash`, for the next main-area
    /// eviction to fold into the victims' average, and starts loading its
    /// sketch line.
    #[inline]
    pub(super) fn leave_victim(&mut self, hash: u64) {
        prefetch(self.sketch.line_of(hash));
        self.pending.victim = hash;
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        self.counts.len.load(Ordering::Relaxed)
    }

    /// The loads listed in the shard's flight lane.
    #[inline]
    pub(super) fn loads(&self) -> usize {
        self.limits.loads()
    }

    /// Accounts for a load listed in the shard's flight lane.
    pub(super) fn listed(&mut self) {
        self.limits.set_loads(self.loads() + 1);
    }

    /// Accounts for a load unlisted from the shard's flight lane.
    pub(super) fn unlisted(&mut self) {
        self.limits.set_loads(self.loads() - 1);
    }

    #[inline]
    pub(super) fn weight(&self) -> u64 {
        self.counts.weight.load(Ordering::Relaxed)
    }

    #[inline]
    pub(super) fn over_limit(&self, incoming_weight: u64) -> bool {
        self.len() >= self.limits.capacity()
            || self.weight().saturating_add(incoming_weight) > self.limits.weight()
    }

    #[inline]
    pub(super) fn set_len(&mut self, len: usize) {
        self.counts.len.store(len, Ordering::Relaxed);
    }

    #[inline]
    pub(super) fn set_weight(&mut self, weight: u64) {
        self.counts.weight.store(weight, Ordering::Relaxed);
    }

    /// Accounts for an entry published in the table.
    #[inline]
    pub(super) fn entered(&mut self, weight: u64) {
        self.set_len(self.len() + 1);
        self.set_weight(self.weight() + weight);
    }

    /// Accounts for an entry cleared from the table.
    #[inline]
    pub(super) fn left(&mut self, weight: u64) {
        self.set_len(self.len() - 1);
        self.set_weight(self.weight() - weight);
    }

    #[inline]
    fn count_expiration(&mut self) {
        increment(&self.counts.expirations);
    }

    /// Why an entry a write unpublished left: `cause`, unless it had
    /// expired, which it counts.
    #[inline]
    pub(super) fn left_as(&mut self, expired: bool, cause: RemovalCause) -> RemovalCause {
        if expired {
            self.count_expiration();
            RemovalCause::Expired
        } else {
            cause
        }
    }

    /// Accounts for an entry that eviction cleared from the table, and says
    /// why it left.
    #[inline]
    pub(super) fn evicted(&mut self, weight: u64, expired: bool) -> RemovalCause {
        self.left(weight);
        if expired {
            self.count_expiration();
            RemovalCause::Expired
        } else {
            let evictions = self.counts.evictions.load(Ordering::Relaxed) + 1;
            self.counts.evictions.store(evictions, Ordering::Relaxed);
            self.sketch.age(evictions);
            RemovalCause::Size
        }
    }

    /// Enrolls a key just placed at `record`, which the sketch counts
    /// `count` times: in the main area if `main`, otherwise on probation.
    #[allow(
        clippy::inline_always,
        reason = "part of the insert body, which inlines into each caller"
    )]
    #[inline(always)]
    pub(super) fn enroll<T>(
        &mut self,
        shard: ShardView<'_, T>,
        hash: u64,
        record: u32,
        handle: u32,
        main: bool,
        count: u8,
    ) {
        if main {
            self.enter_main(shard, record);
            return;
        }
        if self.probation.len() >= self.filters.probation_record_limit()
            && let Some(overflow) = self.probation.pop_front()
        {
            // An overflowing record's key joins the main area.
            self.enter_main(shard, overflow.record);
        }
        self.probation.push_back(Probationary {
            hash: ghost_half(hash),
            record,
            handle,
            count,
        });
    }

    /// Appends a slot record to the main area's queue. Within a sixteenth
    /// of its limit, each append first compacts a chunk of the queue, so no
    /// write holds the shard lock for a whole-queue pass. A walk over the
    /// queue takes at most one append per chunk, and the remaining room
    /// lasts two walks, which drop every record stale when the first began:
    /// at least a sixth of the shard, as live records name distinct keys.
    pub(super) fn enter_main<T>(&mut self, shard: ShardView<'_, T>, record: u32) {
        let limit = self.limits.main_limit();
        if self.main.span() >= limit - limit / 16 {
            self.main.compact(
                MAIN_CLEANUP_CHUNK,
                |record| shard.prefetch_record(record),
                |record| {
                    #[cfg(test)]
                    MAIN_RECORDS_EXAMINED.with(|count| count.set(count.get() + 1));
                    shard.is_live(record)
                },
            );
        }
        self.main.push_back(record);
    }
}
