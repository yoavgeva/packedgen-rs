//! A ring of words that entries enter at the tail, or in the gap of one that
//! left early, and leave at the head.
//! An entry never wraps: one that doesn't fit before the end starts over at
//! the beginning. This keeps only positions; the words belong to the shard.

/// Positions of a ring over the words `start..end`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Ring {
    start: usize,
    end: usize,
    head: usize,
    tail: usize,
    /// Where the lap that the head is in ends, while the tail is a lap ahead.
    lap: Option<usize>,
    /// The entries inside, dead ones included.
    entries: usize,
    /// The words of entries that left the table.
    dead: usize,
}

impl Ring {
    pub(crate) const fn new(start: usize, end: usize) -> Self {
        Self {
            start,
            end,
            head: start,
            tail: start,
            lap: None,
            entries: 0,
            dead: 0,
        }
    }

    pub(crate) const fn capacity(&self) -> usize {
        self.end.wrapping_sub(self.start)
    }

    pub(crate) const fn entries(&self) -> usize {
        self.entries
    }

    /// The words between the head and the tail.
    const fn used(&self) -> usize {
        let span = self.tail.wrapping_sub(self.head);
        match self.lap {
            None => span,
            Some(lap) => span.wrapping_add(lap.wrapping_sub(self.start)),
        }
    }

    /// The words of entries that left the table.
    pub(crate) const fn dead(&self) -> usize {
        self.dead
    }

    /// The words that hold live entries.
    pub(crate) const fn live(&self) -> usize {
        self.used().wrapping_sub(self.dead)
    }

    /// Whether word `at` lies in this ring.
    pub(crate) const fn covers(&self, at: usize) -> bool {
        self.start <= at && at < self.end
    }

    /// Where an entry of `words` words would go, if there is room.
    const fn place(&self, words: usize) -> Option<usize> {
        let room_at_tail = match self.lap {
            None => self.end.wrapping_sub(self.tail),
            Some(_) => self.head.wrapping_sub(self.tail),
        };
        if words <= room_at_tail {
            return Some(self.tail);
        }
        if self.lap.is_none() && words <= self.head.wrapping_sub(self.start) {
            return Some(self.start);
        }
        None
    }

    pub(crate) const fn fits(&self, words: usize) -> bool {
        self.place(words).is_some()
    }

    /// Takes room for an entry of `words` words at the tail.
    pub(crate) fn push(&mut self, words: usize) -> Option<usize> {
        let at = self.place(words)?;
        if at != self.tail {
            self.lap = Some(self.tail);
        }
        self.tail = at.wrapping_add(words);
        self.entries = self.entries.wrapping_add(1);
        Some(at)
    }

    /// Where the entry at the head starts.
    pub(crate) const fn front(&self) -> Option<usize> {
        if self.entries == 0 {
            None
        } else {
            Some(self.head)
        }
    }

    /// Gives back the `words` words of the entry at the head, which were dead
    /// if `dead`.
    pub(crate) fn pop(&mut self, words: usize, dead: bool) {
        self.entries = self.entries.saturating_sub(1);
        if dead {
            self.dead = self.dead.saturating_sub(words);
        }
        if self.entries == 0 {
            *self = self.emptied();
            return;
        }
        self.head = self.head.wrapping_add(words);
        if self.lap == Some(self.head) {
            self.head = self.start;
            self.lap = None;
        }
    }

    /// Notes that an entry of `words` words inside left the table.
    pub(crate) fn died(&mut self, words: usize) {
        self.dead = self.dead.wrapping_add(words);
    }

    /// Notes that an entry took the `words` words that another had left.
    pub(crate) fn revived(&mut self, words: usize) {
        self.dead = self.dead.saturating_sub(words);
    }

    /// The same ring without entries.
    pub(crate) const fn emptied(&self) -> Self {
        Self::new(self.start, self.end)
    }
}
