//! How often each key missed or was read lately, roughly: what admission and
//! eviction compare. This is the sketch of `TinyLFU`, except that only writers
//! count in it.

use std::hint::black_box;

/// The 4-bit counters for each entry the shard is meant to hold: four bytes.
const COUNTERS_PER_ENTRY: usize = 8;
const WORDS: usize = 8;
const COUNTERS_PER_LINE: usize = WORDS * 16;
/// One in this many evictions halves the next word's counters.
const AGING: usize = 16;
const HALVES: u64 = 0x7777_7777_7777_7777;

/// The counters of a cache line. A key's two lie in different words of it.
#[repr(align(64))]
#[derive(Clone)]
struct Line([u64; WORDS]);

/// Where a key's counters are: their line, and the word and the shift of each.
struct Counters {
    line: usize,
    at: [(usize, u32); 2],
}

#[derive(Default)]
pub(crate) struct Sketch {
    lines: Box<[Line]>,
    evictions: usize,
}

impl Sketch {
    /// Room to count the keys of `entries` entries, or `None` if the system
    /// refuses it.
    pub(crate) fn new(entries: usize) -> Option<Self> {
        let length = Self::lines_for(entries);
        let mut lines = Vec::new();
        lines.try_reserve_exact(length).ok()?;
        lines.resize(length, Line([0; WORDS]));
        Some(Self {
            lines: lines.into_boxed_slice(),
            evictions: 0,
        })
    }

    fn lines_for(entries: usize) -> usize {
        entries
            .saturating_mul(COUNTERS_PER_ENTRY)
            .div_ceil(COUNTERS_PER_LINE)
    }

    /// The bytes that a sketch for `entries` entries takes.
    pub(crate) fn bytes_for(entries: usize) -> usize {
        Self::lines_for(entries).saturating_mul(size_of::<Line>())
    }

    pub(crate) fn bytes(&self) -> usize {
        size_of_val(&*self.lines)
    }

    fn counters(&self, hash: u64) -> Counters {
        let mixed = hash.rotate_left(32).wrapping_mul(0xa076_1d64_78bd_642f);
        let lines = u64::try_from(self.lines.len()).unwrap_or(0);
        let [_, _, _, _, first, step, shifts, _] = mixed.to_be_bytes();
        let first = usize::from(first) % WORDS;
        // An odd step flips the lowest bit, so the words differ.
        let second = first ^ ((usize::from(step) % WORDS) | 1);
        Counters {
            line: usize::try_from((mixed >> 32).wrapping_mul(lines) >> 32).unwrap_or(0),
            at: [
                (first, u32::from(shifts & 15).wrapping_mul(4)),
                (second, u32::from(shifts >> 4).wrapping_mul(4)),
            ],
        }
    }

    /// How often `hash` was counted: the smaller of its counters.
    pub(crate) fn estimate(&self, hash: u64) -> u8 {
        let Counters { line, at } = self.counters(hash);
        let Some(Line(words)) = self.lines.get(line) else {
            return 0;
        };
        let counts = at.map(|(word, shift)| count_at(words, word, shift));
        u8::try_from(counts[0].min(counts[1])).unwrap_or(0)
    }

    /// Counts `hash` once more, up to 15, and returns the count. Only its
    /// smaller counters rise: the other also counts a more frequent key.
    pub(crate) fn increment(&mut self, hash: u64) -> u8 {
        let Counters { line, at } = self.counters(hash);
        let Some(Line(words)) = self.lines.get_mut(line) else {
            return 0;
        };
        let counts = at.map(|(word, shift)| count_at(words, word, shift));
        let least = counts[0].min(counts[1]);
        if least == 15 {
            return 15;
        }
        for ((word, shift), count) in at.into_iter().zip(counts) {
            if let Some(word) = words.get_mut(word) {
                *word = word.wrapping_add(u64::from(count == least) << shift);
            }
        }
        u8::try_from(least).unwrap_or(0).saturating_add(1)
    }

    /// Loads the line of a hash, so that the loads of several run at once.
    #[inline]
    pub(crate) fn touch(&self, hash: u64) {
        let line = self.lines.get(self.counters(hash).line);
        black_box(line.is_some_and(|line| line.0[0] == 0));
    }

    /// Notes that an entry left. Every counter halves once in a while.
    pub(crate) fn age(&mut self) {
        self.evictions = self.evictions.wrapping_add(1);
        if self.evictions.is_multiple_of(AGING) {
            let words = self.lines.len().wrapping_mul(WORDS);
            let turn = self.evictions / AGING;
            let word = turn.checked_rem(words).unwrap_or(0);
            let line = self.lines.get_mut(word / WORDS);
            if let Some(word) = line.and_then(|line| line.0.get_mut(word % WORDS)) {
                *word = (*word >> 1) & HALVES;
            }
        }
    }

    pub(crate) fn clear(&mut self) {
        self.lines.fill(Line([0; WORDS]));
    }
}

fn count_at(words: &[u64; WORDS], word: usize, shift: u32) -> u64 {
    words.get(word).map_or(0, |word| (word >> shift) & 15)
}
