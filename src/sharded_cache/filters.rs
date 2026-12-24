//! A shard's memory of the keys it evicted, which sizes its probation.

/// Entries a returning key the ghost's current generation remembers adds to
/// the probation target.
pub(super) const PROBATION_GROWTH: usize = 1;
/// Entries a returning key the main filter remembers takes from it.
pub(super) const PROBATION_SHRINKAGE: usize = 2;
/// The ghost holds this many generations of evicted probationary keys, and
/// a key's word in each fills one cache line.
pub(super) const GHOST_GENERATIONS: usize = GENERATION_COUNT as usize;
/// A key remembered in the ghost adds this to its count, which keeps the
/// current generation's index below it.
const GENERATION_COUNT: u32 = 8;
/// Ghost lines one remembered key clears ahead of the next generation.
pub(super) const GHOST_CLEARED_LINES: usize = 32;
/// Each ghost generation, and the main filter, holds this fraction of the
/// shard's capacity.
const GHOST_GENERATION_DIVISOR: usize = 16;
const GHOST_BITS_PER_KEY: usize = 32;
const GHOST_KEY_BITS: u32 = 5;

/// A shard's filters of recently evicted keys, and the probation target
/// they size; guarded by the shard lock.
///
/// - The ghost remembers keys evicted from probation unread, in eight
///   generations of a sixteenth of the shard: seven sixteenths to half of
///   the shard. A missed key it remembers enters the main area directly.
/// - The main filter remembers keys evicted from the main area, a sixteenth
///   of the shard at most, and forgets them all once it holds that many.
///
/// The ghost's current generation and the main filter each hold up to the
/// same number of their queue's most recent evictions. A missed key one of
/// them remembers would most likely have hit had that queue been a little
/// longer, so it moves the probation target toward the queue: one entry for
/// probation, two for the main area, between one entry and a quarter of the
/// shard.
///
/// A key's words in every ghost generation fill one cache line, which also
/// tells whether its current generation remembers it. The main filter is
/// read only while it remembers a key, so an insert that evicts only from
/// probation touches no filter line but the ghost's.
pub(super) struct Filters {
    /// The ghost's lines, then the main filter's.
    pub(super) lines: Box<[FilterLine]>,
    /// The words of its lines the main filter uses.
    main_words: u32,
    /// Keys remembered in the ghost's current generation, times the number
    /// of generations, plus the current generation's index. Counts fit 32
    /// bits, as shards hold fewer than 2^24 slots, and the filters then
    /// share one cache line with the main queue.
    ghost_remembered: u32,
    /// Keys remembered in the main filter.
    main_remembered: u32,
    probation_target: u32,
}

/// One cache line of filter words: a key's ghost word in every generation,
/// or eight words of the main filter.
#[repr(C, align(64))]
pub(super) struct FilterLine(pub(super) [u64; GHOST_GENERATIONS]);

/// Each filter word holds about this many keys.
const KEYS_PER_FILTER_WORD: usize = 64 / GHOST_BITS_PER_KEY;

impl Filters {
    pub(super) fn new(capacity: usize, probation_target: usize) -> Self {
        let generation = capacity.div_ceil(GHOST_GENERATION_DIVISOR);
        let ghost_lines = generation.max(8).div_ceil(KEYS_PER_FILTER_WORD);
        let main_words = generation.div_ceil(KEYS_PER_FILTER_WORD).max(1);
        let main_lines = main_words.div_ceil(GHOST_GENERATIONS);
        Self {
            lines: (0..ghost_lines + main_lines)
                .map(|_| FilterLine([0; GHOST_GENERATIONS]))
                .collect(),
            main_words: u32::try_from(main_words).expect("a shard's main filter fits u32 words"),
            ghost_remembered: 0,
            main_remembered: 0,
            probation_target: u32::try_from(probation_target)
                .expect("a shard's probation target fits u32"),
        }
    }

    /// Keys probation holds before it evicts.
    #[inline]
    pub(super) fn probation_target(&self) -> usize {
        self.probation_target as usize
    }

    /// Where the main filter's lines begin: the ghost's line count, which
    /// the lines' length holds, so no field must.
    #[inline]
    pub(super) fn main_start(&self) -> usize {
        self.lines.len() - (self.main_words as usize).div_ceil(GHOST_GENERATIONS)
    }

    /// The ghost's current generation.
    #[inline]
    pub(super) fn current(&self) -> usize {
        self.ghost_remembered as usize % GHOST_GENERATIONS
    }

    /// Past this many records the oldest is dropped, leaving its key to the
    /// main sweep, so records never copy more than a share of the keys.
    #[inline]
    pub(super) fn probation_record_limit(&self) -> usize {
        let target = self.probation_target();
        target + target / 4 + 4
    }

    /// The bits that place `hash` in every filter.
    #[inline]
    pub(super) fn mixed(hash: u64) -> u64 {
        (hash & 0xffff_ffff).wrapping_mul(0x9e37_79b9_7f4a_7c15)
    }

    #[inline]
    fn mask(mixed: u64) -> u64 {
        (0..GHOST_KEY_BITS).fold(0_u64, |mask, lane| mask | 1 << ((mixed >> (lane * 6)) & 63))
    }

    /// `n` scaled by the fraction `mixed`'s high half picks.
    #[inline]
    pub(super) fn pick(mixed: u64, n: usize) -> usize {
        usize::try_from(((mixed >> 32) * n as u64) >> 32).expect("a filter index fits usize")
    }

    /// The line of `hash`'s ghost words.
    #[inline]
    pub(super) fn ghost_line(&self, hash: u64) -> *const FilterLine {
        let line = Self::pick(Self::mixed(hash), self.main_start());
        std::ptr::from_ref(&self.lines[line])
    }

    /// The main filter's word for `mixed`: its line and its index there.
    #[inline]
    fn main_word(&self, mixed: u64) -> (usize, usize) {
        let word = Self::pick(mixed, self.main_words as usize);
        (
            self.main_start() + word / GHOST_GENERATIONS,
            word % GHOST_GENERATIONS,
        )
    }

    /// Whether the ghost remembers `hash`, a missed key the shard now
    /// inserts. Moves the probation target if the ghost's current
    /// generation or the main filter remembers it.
    #[allow(
        clippy::inline_always,
        reason = "with `insert_many` as a second caller of the insert body, it stayed out of line"
    )]
    #[inline(always)]
    pub(super) fn admit(&mut self, hash: u64, max: usize) -> bool {
        let mixed = Self::mixed(hash);
        let mask = Self::mask(mixed);
        let words = &self.lines[Self::pick(mixed, self.main_start())].0;
        let remembered = words.iter().any(|word| word & mask == mask);
        let target = self.probation_target();
        let target = if words[self.current()] & mask == mask {
            (target + PROBATION_GROWTH).min(max)
        } else if self.main_remembered != 0 && {
            let (line, word) = self.main_word(mixed);
            self.lines[line].0[word] & mask == mask
        } {
            target.saturating_sub(PROBATION_SHRINKAGE).max(1)
        } else {
            return remembered;
        };
        self.probation_target = u32::try_from(target).expect("a probation target fits u32");
        remembered
    }

    /// Remembers a key evicted from probation unread, in the ghost.
    #[inline]
    pub(super) fn remember_probationary(&mut self, hash: u64) {
        let mixed = Self::mixed(hash);
        let main_start = self.main_start();
        let line = Self::pick(mixed, main_start);
        let current = self.current();
        self.lines[line].0[current] |= Self::mask(mixed);
        self.ghost_remembered += GENERATION_COUNT;
        // The generation's last 64th clears the next one's word, a bounded
        // number of lines per key, so no write clears the whole ghost at
        // once. The oldest generation fades over that 64th instead of
        // vanishing at its end.
        let remembered = self.ghost_remembered as usize / GHOST_GENERATIONS;
        let generation = main_start * KEYS_PER_FILTER_WORD;
        let next = (current + 1) % GHOST_GENERATIONS;
        let left = generation - remembered;
        if left * GHOST_CLEARED_LINES < main_start {
            let first = main_start.saturating_sub((left + 1) * GHOST_CLEARED_LINES);
            for line in &mut self.lines[first..main_start - left * GHOST_CLEARED_LINES] {
                line.0[next] = 0;
            }
        }
        if remembered == generation {
            self.ghost_remembered = u32::try_from(next).expect("a generation index fits u32");
        }
    }

    /// Remembers a key evicted from the main area, in the main filter.
    #[inline]
    pub(super) fn remember_main(&mut self, hash: u64) {
        let mixed = Self::mixed(hash);
        let (line, word) = self.main_word(mixed);
        self.lines[line].0[word] |= Self::mask(mixed);
        self.main_remembered += 1;
        if self.main_remembered as usize == self.main_words as usize * KEYS_PER_FILTER_WORD {
            let main_start = self.main_start();
            for line in &mut self.lines[main_start..] {
                line.0 = [0; GHOST_GENERATIONS];
            }
            self.main_remembered = 0;
        }
    }

    /// Forgets every key; the probation target stays.
    pub(super) fn clear(&mut self) {
        for line in &mut self.lines {
            line.0 = [0; GHOST_GENERATIONS];
        }
        self.ghost_remembered = 0;
        self.main_remembered = 0;
    }
}
