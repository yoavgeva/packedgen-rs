//! How often each key missed or was read: the counts eviction and admission
//! compare.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

#[cfg(test)]
use super::probes::{SKETCH_ESTIMATES, SKETCH_LOADS, SKETCH_PLACEMENTS};
use super::zeroed::zeroed_slice;

/// Each shard's frequency sketch holds this many 4-bit counters per entry
/// of its capacity: four bytes.
pub(super) const SKETCH_COUNTERS_PER_ENTRY: usize = 8;
/// A sketch line's words, of sixteen counters each.
const SKETCH_WORDS_PER_LINE: usize = 8;
const SKETCH_COUNTERS_PER_LINE: usize = SKETCH_WORDS_PER_LINE * 16;
/// A shard halves the next word of its sketch every `1 <<
/// SKETCH_AGING_SHIFT` evictions.
const SKETCH_AGING_SHIFT: u32 = 4;
/// Evictions per entry of capacity over which every counter halves once.
#[cfg(test)]
pub(super) const SKETCH_AGING_PER_ENTRY: usize =
    (SKETCH_COUNTERS_PER_ENTRY << SKETCH_AGING_SHIFT) / 16;

/// How often each key missed, and how often the main area's sweep found it
/// read, in 4-bit counters its shard ages as it evicts: `TinyLFU`'s sketch,
/// fed by writers alone. A key's two counters sit in different words of one
/// cache line, so counting or estimating a key touches one line. Writers
/// change it only under the shard lock; its words are atomic so that it can
/// sit outside the lock, where an insert finds its line before locking.
///
/// It holds lines for the shard's reserve, and places counters in those
/// sized for its capacity, so a resize can widen or narrow it in place.
/// Lines are zeroed memory, untouched until a capacity uses them.
pub(super) struct FrequencySketch {
    pub(super) lines: Box<[SketchLine]>,
    /// The lines counters are placed in, sized for the shard's capacity.
    /// Changed only under the shard lock, by a resize.
    in_use: AtomicUsize,
}

/// Eight words of sixteen 4-bit counters.
#[repr(C, align(64))]
pub(super) struct SketchLine([AtomicU64; SKETCH_WORDS_PER_LINE]);

/// A counter: its line, its word in the line, and its shift in the word.
pub(super) type SketchCounter = (usize, usize, u32);

impl FrequencySketch {
    /// A sketch for `capacity` keys, with lines for up to `reserve`.
    #[allow(unsafe_code, reason = "builds the lines from zeroed memory")]
    pub(super) fn new(capacity: usize, reserve: usize) -> Self {
        let lines = Self::lines_for(reserve.max(capacity));
        Self {
            // SAFETY: a line is atomics, valid as all-zero bits: counts of
            // zero.
            lines: unsafe { zeroed_slice(lines) },
            in_use: AtomicUsize::new(Self::lines_for(capacity)),
        }
    }

    /// The lines that hold counters for `capacity` keys.
    fn lines_for(capacity: usize) -> usize {
        (capacity.max(1) * SKETCH_COUNTERS_PER_ENTRY).div_ceil(SKETCH_COUNTERS_PER_LINE)
    }

    /// The lines counters are placed in.
    #[inline]
    pub(super) fn in_use(&self) -> usize {
        self.in_use.load(Ordering::Relaxed)
    }

    /// Places counters in the lines sized for `capacity` keys, and forgets
    /// every count, as counters move with the lines' number. Requires the
    /// shard lock.
    pub(super) fn resize(&self, capacity: usize) {
        self.in_use.store(
            Self::lines_for(capacity).min(self.lines.len()),
            Ordering::Relaxed,
        );
        self.clear();
    }

    /// The bits that place `hash` in the sketch: its high half, which the
    /// filters do not use, spread by one multiply.
    #[inline]
    pub(super) fn mixed(hash: u64) -> u64 {
        #[cfg(test)]
        SKETCH_PLACEMENTS.with(|count| count.set(count.get() + 1));
        hash.rotate_left(32).wrapping_mul(0xa076_1d64_78bd_642f)
    }

    #[inline]
    pub(super) fn line_index(&self, mixed: u64) -> usize {
        usize::try_from(((mixed >> 32) * self.in_use() as u64) >> 32)
            .expect("a sketch line index fits usize")
    }

    /// The lines counters are placed in.
    #[cfg(test)]
    pub(super) fn lines(&self) -> usize {
        self.in_use()
    }

    /// The line holding `hash`'s counters.
    #[cfg(test)]
    pub(super) fn line(&self, hash: u64) -> &SketchLine {
        &self.lines[self.line_index(Self::mixed(hash))]
    }

    /// The address of the line holding `hash`'s counters, to prefetch.
    #[inline]
    pub(super) fn line_of(&self, hash: u64) -> *const SketchLine {
        self.lines
            .as_ptr()
            .wrapping_add(self.line_index(Self::mixed(hash)))
    }

    /// `hash`'s two counters, in different words of its line.
    #[inline]
    pub(super) fn counters(&self, hash: u64) -> [SketchCounter; 2] {
        let mixed = Self::mixed(hash);
        let line = self.line_index(mixed);
        let word = |shift: u32| {
            usize::try_from((mixed >> shift) % SKETCH_WORDS_PER_LINE as u64)
                .expect("a word index fits usize")
        };
        let first = word(8);
        // An odd distance flips the lowest bit, so the words differ.
        let second = first ^ (word(11) | 1);
        let nibble =
            |shift: u32| u32::try_from((mixed >> shift) % 16).expect("a nibble index fits u32") * 4;
        [(line, first, nibble(0)), (line, second, nibble(4))]
    }

    #[inline]
    fn word(&self, (line, word, _): SketchCounter) -> &AtomicU64 {
        &self.lines[line].0[word]
    }

    #[inline]
    pub(super) fn counter(&self, counter: SketchCounter) -> u8 {
        u8::try_from((self.load(counter) >> counter.2) & 15).expect("a counter fits u8")
    }

    #[inline]
    pub(super) fn load(&self, counter: SketchCounter) -> u64 {
        #[cfg(test)]
        SKETCH_LOADS.with(|count| count.set(count.get() + 1));
        self.word(counter).load(Ordering::Relaxed)
    }

    /// How often the sketch counts `hash`: the smaller of its counters.
    #[inline]
    pub(super) fn estimate(&self, hash: u64) -> u8 {
        #[cfg(test)]
        SKETCH_ESTIMATES.with(|count| count.set(count.get() + 1));
        let [first, second] = self.counters(hash);
        self.counter(first).min(self.counter(second))
    }

    /// Counts `hash` once more; see [`Self::count`].
    #[inline]
    pub(super) fn increment(&self, hash: u64) -> u8 {
        self.count(self.counters(hash))
    }

    /// Counts the key at `counters` once more, raising only its smaller
    /// counters, so that a key sharing a counter with a more frequent one
    /// leaves it alone. Returns its count. Requires the shard lock.
    ///
    /// The counters lie in different words, so each word is loaded once and
    /// stored once, whether or not its counter rises: which counter is the
    /// smaller follows no pattern a branch predictor learns.
    #[inline]
    pub(super) fn count(&self, [first, second]: [SketchCounter; 2]) -> u8 {
        let (first_word, second_word) = (self.load(first), self.load(second));
        let (first_value, second_value) =
            ((first_word >> first.2) & 15, (second_word >> second.2) & 15);
        let least = first_value.min(second_value);
        if least == 15 {
            return 15;
        }
        self.word(first).store(
            first_word + (u64::from(first_value == least) << first.2),
            Ordering::Relaxed,
        );
        self.word(second).store(
            second_word + (u64::from(second_value == least) << second.2),
            Ordering::Relaxed,
        );
        u8::try_from(least + 1).expect("a count fits u8")
    }

    /// Ages the sketch as its shard's evictions reach `evictions`: every
    /// sixteenth halves the next word's counters, so each counter halves
    /// once per `SKETCH_AGING_PER_ENTRY` evictions per entry. Requires the
    /// shard lock.
    #[inline]
    pub(super) fn age(&self, evictions: u64) {
        if evictions.trailing_zeros() >= SKETCH_AGING_SHIFT {
            let words = (self.in_use() * SKETCH_WORDS_PER_LINE) as u64;
            let index = usize::try_from((evictions >> SKETCH_AGING_SHIFT) % words)
                .expect("a sketch word index fits usize");
            let word = &self.lines[index / SKETCH_WORDS_PER_LINE].0[index % SKETCH_WORDS_PER_LINE];
            word.store(
                (word.load(Ordering::Relaxed) >> 1) & 0x7777_7777_7777_7777,
                Ordering::Relaxed,
            );
        }
    }

    /// Forgets every count. Requires the shard lock.
    pub(super) fn clear(&self) {
        for word in self.lines[..self.in_use()].iter().flat_map(|line| &line.0) {
            word.store(0, Ordering::Relaxed);
        }
    }
}
