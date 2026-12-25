//! One queue of entries: the ring they are in, and the gaps among them.

use crate::entry::Header;
use crate::gaps::Gaps;
use crate::ring::Ring;
use crate::sync::AtomicU64;

/// A ring over some of a shard's words, and the gaps that entries left there.
pub(crate) struct Queue {
    pub(crate) ring: Ring,
    gaps: Gaps,
}

impl Queue {
    /// An empty queue over the words `start..end`, or `None` if the system
    /// refuses the memory.
    pub(crate) fn new(start: usize, end: usize) -> Option<Self> {
        let ring = Ring::new(start, end);
        Some(Self {
            gaps: Gaps::new(ring.capacity())?,
            ring,
        })
    }

    /// The bytes that the lists of gaps of a queue over `words` words take.
    pub(crate) fn bytes_for(words: usize) -> usize {
        Gaps::bytes_for(words)
    }

    pub(crate) fn bytes(&self) -> usize {
        self.gaps.bytes()
    }

    /// Notes that the entry of `words` words at `place` left the table, and is
    /// marked as dead.
    pub(crate) fn died(&mut self, region: &[AtomicU64], place: usize, words: usize) {
        self.ring.died(words);
        self.gaps.add(region, place, words);
    }

    /// Passes the head over the gap of `words` words that it has reached.
    pub(crate) fn pass_gap(&mut self, region: &[AtomicU64], place: usize, words: usize) {
        self.gaps.remove(region, place, words);
        self.ring.pop(words, true);
    }

    /// Takes a gap that an entry nearly fills. Returns its place, and the
    /// entry's header with the gap's length.
    pub(crate) fn take_gap(
        &mut self,
        region: &[AtomicU64],
        header: Header,
    ) -> Option<(usize, Header)> {
        let (place, header) = self.find_gap(region, header)?;
        self.gaps.remove(region, place, header.words());
        self.ring.revived(header.words());
        Some((place, header))
    }

    /// Finds the gap that [`Queue::take_gap`] would take.
    pub(crate) fn find_gap(&self, region: &[AtomicU64], header: Header) -> Option<(usize, Header)> {
        if self.ring.dead() == 0 {
            return None;
        }
        self.gaps.find(region, header)
    }

    /// Whether a quarter of the ring holds nothing, or a sixteenth is gaps
    /// that no entry took.
    pub(crate) fn is_sparse(&self) -> bool {
        let capacity = self.ring.capacity();
        let empty = capacity.saturating_sub(self.ring.live());
        empty > capacity >> 2 || self.ring.dead() > capacity >> 4
    }

    /// Takes room at the tail.
    pub(crate) fn push(&mut self, header: Header) -> Option<(usize, Header)> {
        Some((self.ring.push(header.words())?, header))
    }

    /// Where the gaps start that an entry may take.
    #[cfg(test)]
    pub(crate) fn gaps(&self, region: &[AtomicU64]) -> Vec<usize> {
        self.gaps.places(region)
    }

    pub(crate) fn clear(&mut self) {
        self.ring = self.ring.emptied();
        self.gaps.clear();
    }
}
