//! The gaps of a ring: the words of entries that left the table while others
//! around them stayed. An entry of about the same length may take one, instead
//! of waiting until the head has passed it.
//!
//! Gaps of about the same length form a list. Its links are in the gaps' own
//! words, so that it needs no memory for each of them, and the head can take
//! any gap out of its list.

use std::mem;
use std::sync::atomic::Ordering::{Relaxed, Release};

use crate::entry::{Entry, Header};
use crate::sync::AtomicU64;

/// No gap: past the end of every region.
const NOWHERE: u32 = u32::MAX;
/// The lists between one power of two and the next. Gaps shorter than twice
/// as many words have a list for each length.
const LISTS_PER_DOUBLING: usize = 8;
/// The gaps of a list that are tried for one entry. Those of its first list
/// and its last may have a length that doesn't fit.
const TRIES: usize = 4;

/// The newest gap of each list.
pub(crate) struct Gaps(Box<[u32]>);

/// The gaps before and after one in its list.
#[derive(Clone, Copy)]
struct Links {
    newer: u32,
    older: u32,
}

/// The list for gaps of `words` words.
fn list_of(words: usize) -> usize {
    let shift = words
        .checked_ilog2()
        .unwrap_or(0)
        .saturating_sub(LISTS_PER_DOUBLING.ilog2());
    let doublings = usize::try_from(shift).unwrap_or(0);
    doublings
        .saturating_mul(LISTS_PER_DOUBLING)
        .saturating_add(words >> shift)
}

/// The word of a gap that holds its links. Its header keeps its length.
fn links_of(region: &[AtomicU64], place: u32) -> Option<&AtomicU64> {
    region.get(usize::try_from(place).ok()?.checked_add(1)?)
}

impl Links {
    fn load(region: &[AtomicU64], place: u32) -> Option<Self> {
        let [newer, older] = bytemuck::cast(links_of(region, place)?.load(Relaxed));
        Some(Self { newer, older })
    }

    fn store(self, region: &[AtomicU64], place: u32) {
        if let Some(word) = links_of(region, place) {
            // A reader may still take the gap for an entry, and this word for
            // its version. If it sees the links, it must see that the entry
            // left, even if another thread removed it.
            word.store(bytemuck::cast([self.newer, self.older]), Release);
        }
    }
}

impl Gaps {
    fn lists_for(longest: usize) -> usize {
        list_of(longest).wrapping_add(1)
    }

    /// Lists for gaps of up to `longest` words, or `None` if the system
    /// refuses the memory.
    pub(crate) fn new(longest: usize) -> Option<Self> {
        let lists = Self::lists_for(longest);
        let mut newest = Vec::new();
        newest.try_reserve_exact(lists).ok()?;
        newest.resize(lists, NOWHERE);
        Some(Self(newest.into_boxed_slice()))
    }

    /// The bytes that the lists for gaps of up to `longest` words take.
    pub(crate) fn bytes_for(longest: usize) -> usize {
        Self::lists_for(longest).saturating_mul(size_of::<u32>())
    }

    pub(crate) fn bytes(&self) -> usize {
        size_of_val(&*self.0)
    }

    /// Lists the gap of `words` words at `place`, whose entry left the table and
    /// is marked as dead.
    pub(crate) fn add(&mut self, region: &[AtomicU64], place: usize, words: usize) {
        let (Some(newest), Ok(place)) = (self.0.get_mut(list_of(words)), u32::try_from(place))
        else {
            return;
        };
        let older = mem::replace(newest, place);
        let links = Links {
            newer: NOWHERE,
            older,
        };
        links.store(region, place);
        if let Some(links) = Links::load(region, older) {
            let links = Links {
                newer: place,
                ..links
            };
            links.store(region, older);
        }
    }

    /// Takes the gap of `words` words at `place` out of its list.
    pub(crate) fn remove(&mut self, region: &[AtomicU64], place: usize, words: usize) {
        let links = u32::try_from(place).ok();
        let Some(Links { newer, older }) = links.and_then(|place| Links::load(region, place))
        else {
            return;
        };
        if let Some(links) = Links::load(region, older) {
            Links { newer, ..links }.store(region, older);
        }
        if let Some(links) = Links::load(region, newer) {
            Links { older, ..links }.store(region, newer);
        } else if let Some(newest) = self.0.get_mut(list_of(words)) {
            *newest = older;
        }
    }

    /// Finds a gap that an entry nearly fills. Returns its place, and the
    /// entry's header with the gap's length.
    pub(crate) fn find(&self, region: &[AtomicU64], header: Header) -> Option<(usize, Header)> {
        let words = header.words();
        // Past the last list that may have a gap which `within` accepts.
        let end = list_of(words.saturating_add(words.div_ceil(3))).saturating_add(1);
        let lists = self.0.get(list_of(words)..end.min(self.0.len()))?;
        lists
            .iter()
            .find_map(|newest| fitting(region, *newest, header))
    }

    pub(crate) fn clear(&mut self) {
        self.0.fill(NOWHERE);
    }

    /// Where the listed gaps start.
    #[cfg(test)]
    pub(crate) fn places(&self, region: &[AtomicU64]) -> Vec<usize> {
        let older = |place: &u32| Some(Links::load(region, *place)?.older);
        let lists = self.0.iter().filter(|newest| **newest != NOWHERE);
        let places = lists.flat_map(|newest| {
            std::iter::successors(Some(*newest), older).take_while(|place| *place != NOWHERE)
        });
        places.filter_map(|place| place.try_into().ok()).collect()
    }
}

/// The first gap from `place` on that the entry nearly fills.
fn fitting(region: &[AtomicU64], mut place: u32, header: Header) -> Option<(usize, Header)> {
    for _ in 0..TRIES {
        let at = usize::try_from(place).ok()?;
        let gap = Entry::read(region, at)?;
        if let Some(header) = header.within(gap.words()) {
            return Some((at, header));
        }
        place = Links::load(region, place)?.older;
    }
    None
}
