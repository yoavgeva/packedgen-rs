//! One entry's storage: its value and its metadata word.

use std::cell::UnsafeCell;
use std::mem::MaybeUninit;
use std::ptr::{self, NonNull};
use std::sync::atomic::{AtomicU64, Ordering};

/// The largest weight one entry can account. The weight word's top bit is the
/// second access mark.
pub(crate) const MAX_WEIGHT: u32 = u32::MAX >> 1;
/// The largest deadline tick; all ones in the 31-bit field means none.
pub(crate) const MAX_EXPIRY_TICK: u64 = 0x7fff_fffe;
pub(crate) const NEVER_EXPIRES: u64 = u64::MAX;
const WEIGHT_MASK: u64 = MAX_WEIGHT as u64;
const SECOND_ACCESS_BIT: u64 = 1 << 31;
const EXPIRY_SHIFT: u32 = 32;
const EXPIRY_MASK: u64 = 0x7fff_ffff << EXPIRY_SHIFT;
const ACCESS_BIT: u64 = 1 << 63;

/// One entry's storage: atomic metadata, then the value.
///
/// Metadata holds the weight in bits 0 to 30, the second access mark in bit
/// 31, the deadline tick in bits 32 to 62 (all ones for none), and the first
/// access mark in bit 63. A vacant slot's memory may be uninitialized.
#[repr(C)]
pub(crate) struct Slot<T> {
    metadata: AtomicU64,
    value: UnsafeCell<MaybeUninit<T>>,
}

// SAFETY: a slot's value is written only while one writer exclusively owns
// the slot, before release publication, and read only through shared
// references; the metadata is atomic.
#[allow(unsafe_code, reason = "slots hand shared values between threads")]
unsafe impl<T: Send + Sync> Sync for Slot<T> {}

impl<T> Slot<T> {
    /// The initialized value.
    ///
    /// # Safety
    ///
    /// The slot must hold a value that stays initialized for the returned
    /// lifetime: it is published, or unpublished and not yet reclaimed, under
    /// an epoch pin held for that lifetime, or owned by the caller.
    #[allow(unsafe_code, reason = "reads a value the caller proves initialized")]
    pub(crate) const unsafe fn value(&self) -> &T {
        // SAFETY: the caller proves the value is initialized and not mutated
        // for the returned lifetime.
        unsafe { (*self.value.get()).assume_init_ref() }
    }

    pub(crate) fn weight(&self) -> u64 {
        self.metadata.load(Ordering::Relaxed) & WEIGHT_MASK
    }

    /// The deadline tick, or `NEVER_EXPIRES`.
    pub(crate) fn expires_at(&self) -> u64 {
        let expiry = (self.metadata.load(Ordering::Relaxed) & EXPIRY_MASK) >> EXPIRY_SHIFT;
        if expiry == EXPIRY_MASK >> EXPIRY_SHIFT {
            NEVER_EXPIRES
        } else {
            expiry
        }
    }

    /// Marks the entry read unless its deadline has passed, deciding both
    /// from one load of its metadata; `now` runs only for entries with a
    /// deadline. Returns whether the entry is live.
    #[inline]
    pub(crate) fn mark_accessed_if_live(&self, now: impl FnOnce() -> u64) -> bool {
        let metadata = self.metadata.load(Ordering::Relaxed);
        // A field of all ones is the never-expiring encoding.
        let expiry = metadata & EXPIRY_MASK;
        if expiry != EXPIRY_MASK && expiry >> EXPIRY_SHIFT <= now() {
            return false;
        }
        if metadata & ACCESS_BIT == 0 {
            self.metadata.fetch_or(ACCESS_BIT, Ordering::Relaxed);
        } else if metadata & SECOND_ACCESS_BIT == 0 {
            self.metadata.fetch_or(SECOND_ACCESS_BIT, Ordering::Relaxed);
        }
        true
    }

    /// Moves the deadline of an entry live at tick `now` later, to
    /// `deadline`. An entry without a deadline, with a later one, or
    /// expired by `now` keeps its own; access marks set meanwhile stay.
    pub(crate) fn extend_deadline(&self, deadline: u64, now: u64) {
        let deadline = deadline.min(MAX_EXPIRY_TICK);
        let mut current = self.metadata.load(Ordering::Relaxed);
        loop {
            let expiry = (current & EXPIRY_MASK) >> EXPIRY_SHIFT;
            // The never-expiring encoding is above every deadline.
            if expiry >= deadline || expiry <= now {
                return;
            }
            match self.metadata.compare_exchange_weak(
                current,
                current & !EXPIRY_MASK | deadline << EXPIRY_SHIFT,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return,
                Err(observed) => current = observed,
            }
        }
    }

    /// Whether the entry holds an access mark, without clearing it.
    #[cfg(test)]
    pub(crate) fn accessed(&self) -> bool {
        self.metadata.load(Ordering::Relaxed) & (ACCESS_BIT | SECOND_ACCESS_BIT) != 0
    }

    /// Clears one access mark and reports whether there was one, so a key
    /// read twice survives two eviction sweeps.
    pub(crate) fn take_accessed(&self) -> bool {
        let mut current = self.metadata.load(Ordering::Relaxed);
        loop {
            let mark = if current & SECOND_ACCESS_BIT != 0 {
                SECOND_ACCESS_BIT
            } else if current & ACCESS_BIT != 0 {
                ACCESS_BIT
            } else {
                return false;
            };
            match self.metadata.compare_exchange_weak(
                current,
                current & !mark,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(observed) => current = observed,
            }
        }
    }
}

/// Writes an entry into a vacant slot the caller owns.
///
/// # Safety
///
/// The caller must own `slot` exclusively: taken from its store and not yet
/// published. Its memory may be uninitialized.
#[allow(unsafe_code, reason = "initializes a slot the caller owns")]
pub(crate) unsafe fn fill<T>(slot: NonNull<Slot<T>>, value: T, weight: u32, expires_at: u64) {
    debug_assert!(weight <= MAX_WEIGHT);
    let expiry = if expires_at == NEVER_EXPIRES {
        EXPIRY_MASK >> EXPIRY_SHIFT
    } else {
        expires_at.min(MAX_EXPIRY_TICK)
    };
    let slot = slot.as_ptr();
    // SAFETY: the caller owns the slot, so no other thread accesses it; raw
    // field writes initialize it without reading what was there.
    unsafe {
        ptr::addr_of_mut!((*slot).metadata)
            .write(AtomicU64::new(u64::from(weight) | (expiry << EXPIRY_SHIFT)));
        ptr::addr_of_mut!((*slot).value).write(UnsafeCell::new(MaybeUninit::new(value)));
    }
}

/// Drops a slot's value in place, leaving the slot vacant.
///
/// # Safety
///
/// The slot must hold an initialized value that nothing else can reach, now
/// or later.
#[allow(unsafe_code, reason = "drops a value the caller owns exclusively")]
pub(crate) unsafe fn drop_value<T>(slot: NonNull<Slot<T>>) {
    // SAFETY: the caller owns the initialized value exclusively.
    unsafe { (*slot.as_ref().value.get()).assume_init_drop() };
}
