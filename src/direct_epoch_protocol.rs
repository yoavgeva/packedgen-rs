//! The epoch state machine that every reclamation decision goes through.
//!
//! The arena instantiates these functions with standard atomics. The Loom
//! models in `tests/cache_concurrency_model.rs` include this exact source and
//! instantiate it with Loom atomics, so the modeled transitions cannot drift
//! from the shipped ones. The models use every item here, so none needs a
//! lint exception; one that only the arena needs belongs in the arena. The
//! unpublished research crate includes the source too, for its own cache.

pub(crate) const EPOCHS: usize = 3;
const EPOCH_SLOT_MASK: usize = 3;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct EpochAdvance {
    pub(crate) next_generation: usize,
    pub(crate) next_epoch: usize,
}

#[inline]
pub(crate) const fn epoch_slot(token: usize) -> usize {
    let slot = token & EPOCH_SLOT_MASK;
    debug_assert!(slot < EPOCHS);
    slot
}

#[inline]
pub(crate) const fn next_epoch_token(token: usize) -> Option<usize> {
    match epoch_slot(token) {
        0 | 1 => token.checked_add(1),
        2 => token.checked_add(2),
        // No token names a fourth slot, so none follows it.
        _ => None,
    }
}

/// Generation advances between retiring a slot and reclaiming it.
pub(crate) const AGING_ADVANCES: usize = 3;

/// The first generation token at which a slot tagged `tag` may be
/// reclaimed: `AGING_ADVANCES` advances later. The advance that reuses the
/// tag's epoch slot found that slot and the next quiescent. Saturates, never
/// reclaiming, past the last representable token.
///
/// As many advances as there are epoch slots pass every slot once, so they
/// step over exactly one skipped token and add one more than their count.
/// Every write computes this, which a loop over the advances made a
/// three-step chain of branches.
#[inline]
pub(crate) fn reclaim_at(tag: usize) -> usize {
    const _: () = assert!(AGING_ADVANCES == EPOCHS);
    tag.saturating_add(AGING_ADVANCES + 1)
}

/// The announcer slots an advance checks, from `load` of the held-slot
/// mask. A thread that exits gives its slot back with a release, and the
/// advance then skips its announcement, so only this load can order the
/// pins the thread made before it exited ahead of a reclamation.
#[inline]
pub(crate) fn held_announcers<Load>(load: Load) -> u64
where
    Load: FnOnce(std::sync::atomic::Ordering) -> u64,
{
    load(std::sync::atomic::Ordering::Acquire)
}

#[inline]
pub(crate) fn enter_epoch<Load, Acquire, Release>(
    mut load_generation: Load,
    mut acquire_reader: Acquire,
    mut release_reader: Release,
) -> usize
where
    Load: FnMut() -> usize,
    Acquire: FnMut(usize),
    Release: FnMut(usize) -> usize,
{
    loop {
        let generation = load_generation();
        let epoch = epoch_slot(generation);
        acquire_reader(epoch);
        if load_generation() == generation {
            return epoch;
        }
        let previous = release_reader(epoch);
        debug_assert_ne!(previous, 0);
    }
}

#[inline]
pub(crate) fn leave_epoch<Release>(epoch: usize, release_reader: Release)
where
    Release: FnOnce(usize) -> usize,
{
    let previous = release_reader(epoch);
    assert_ne!(previous, 0, "direct reader guard left twice");
}

pub(crate) fn plan_epoch_advance<IsQuiescent>(
    current_generation: usize,
    mut is_quiescent: IsQuiescent,
) -> Option<EpochAdvance>
where
    IsQuiescent: FnMut(usize) -> bool,
{
    let current_epoch = epoch_slot(current_generation);
    let next_generation = next_epoch_token(current_generation)?;
    let next_epoch = epoch_slot(next_generation);
    let previous_epoch = match current_epoch {
        0 => EPOCHS - 1,
        later => later - 1,
    };
    // A just-completed rotation most often leaves readers in the immediately
    // previous epoch. Check it first so contended maintenance fails fast.
    if !is_quiescent(previous_epoch) || !is_quiescent(next_epoch) {
        return None;
    }
    Some(EpochAdvance {
        next_generation,
        next_epoch,
    })
}

/// An announcement word, written only by its thread: `pins << 3 |
/// ANNOUNCED | epoch`. A thread that leaves its last pin keeps the epoch
/// announced, parked, so its next pin can reuse it with a light fence.
pub(crate) const ANNOUNCED_EPOCH: usize = 0b11;
pub(crate) const ANNOUNCED: usize = 1 << 2;
pub(crate) const ANNOUNCED_PIN: usize = 1 << 3;
/// An announcement's eviction state: an advance set it before its heavy
/// fence...
pub(crate) const EVICTING: usize = 1;
/// ...and found the announcement parked after it, in the epoch that the low
/// bits hold. The thread may announce afresh, in a later epoch, before this
/// is stored, so it says nothing about an announcement of another epoch.
const EVICTED: usize = 1 << 2;

/// Pins through an announcement whose word is `word`: under an outer pin, or
/// by reusing a parked epoch. Reuse stores the word active, issues the light
/// fence, and keeps the epoch only if no advance evicted it and the
/// generation still names it. Returns `None` when the caller must announce
/// afresh; the stored word then counts this pin.
#[inline]
pub(crate) fn reuse_announcement<StoreWord, LightFence, LoadEvicted, LoadGeneration>(
    word: usize,
    store_word: StoreWord,
    light_fence: LightFence,
    load_evicted: LoadEvicted,
    load_generation: LoadGeneration,
) -> Option<usize>
where
    StoreWord: FnOnce(usize),
    LightFence: FnOnce(),
    LoadEvicted: FnOnce() -> usize,
    LoadGeneration: FnOnce() -> usize,
{
    let epoch = word & ANNOUNCED_EPOCH;
    if word >= ANNOUNCED_PIN {
        store_word(word + ANNOUNCED_PIN);
        return Some(epoch);
    }
    if word & ANNOUNCED == 0 {
        return None;
    }
    store_word(word + ANNOUNCED_PIN);
    light_fence();
    (load_evicted() == 0 && epoch_slot(load_generation()) == epoch).then_some(epoch)
}

/// Announces the current epoch for one pin, as `enter_epoch` enters it:
/// store, sequentially consistent fence, and a generation that has not
/// moved. Then clears any eviction, as the announcement is fresh. The store
/// must release: an advance that reads the new epoch counts the thread out
/// of its old one.
pub(crate) fn announce_afresh<LoadGeneration, StoreWord, Fence, LoadEvicted, ClearEvicted>(
    mut load_generation: LoadGeneration,
    mut store_word: StoreWord,
    mut fence: Fence,
    load_evicted: LoadEvicted,
    clear_evicted: ClearEvicted,
) -> usize
where
    LoadGeneration: FnMut() -> usize,
    StoreWord: FnMut(usize),
    Fence: FnMut(),
    LoadEvicted: FnOnce() -> usize,
    ClearEvicted: FnOnce(),
{
    loop {
        let generation = load_generation();
        let epoch = epoch_slot(generation);
        store_word(ANNOUNCED_PIN | ANNOUNCED | epoch);
        fence();
        if load_generation() == generation {
            if load_evicted() != 0 {
                clear_evicted();
            }
            return epoch;
        }
    }
}

/// The word once a pin leaves `word`: the last pin leaves it parked.
#[inline]
pub(crate) fn leave_announcement(word: usize) -> usize {
    assert!(word >= ANNOUNCED_PIN, "direct reader guard left twice");
    word - ANNOUNCED_PIN
}

/// How an advance that needs `epoch` quiescent treats an announcement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Announced {
    /// Not in `epoch`, or parked there and already evicted.
    Clear,
    /// A pin holds it in `epoch`.
    Blocks,
    /// Parked in `epoch`: the advance must evict it.
    Evict,
}

pub(crate) fn classify_announcement<LoadEvicted>(
    word: usize,
    load_evicted: LoadEvicted,
    epoch: usize,
) -> Announced
where
    LoadEvicted: FnOnce() -> usize,
{
    if word & ANNOUNCED == 0 || word & ANNOUNCED_EPOCH != epoch {
        Announced::Clear
    } else if word >= ANNOUNCED_PIN {
        Announced::Blocks
    } else if load_evicted() == EVICTED | epoch {
        Announced::Clear
    } else {
        Announced::Evict
    }
}

/// What an advance finds after the heavy fence of an eviction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Eviction {
    /// A pin holds an epoch that the advance needs quiescent.
    Blocked,
    /// The thread announced the current epoch: there is nothing to evict.
    Announced,
    /// The announcement is parked and now evicted. Holds the state to store.
    Evicted(usize),
}

/// An eviction's outcome from the word read after the heavy fence, for an
/// advance from a generation whose epoch is `current`.
///
/// A word parked in the current epoch is a new announcement, whose thread
/// cleared the eviction. Marking it evicted would let the next advance pass
/// it without a heavy fence, and miss a pin that reuses it.
pub(crate) fn eviction_outcome(word: usize, current: usize) -> Eviction {
    let epoch = word & ANNOUNCED_EPOCH;
    if epoch == current {
        Eviction::Announced
    } else if word >= ANNOUNCED_PIN {
        Eviction::Blocked
    } else {
        Eviction::Evicted(EVICTED | epoch)
    }
}
