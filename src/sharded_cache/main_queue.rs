//! The main area's CLOCK queue, a ring compacted a chunk at a time.

/// Main-area keys in the order they entered it, as `slot << 8 |
/// generation`, in a ring sized for the queue's limit. Stale records
/// (removed, replaced by another key, or moved) are skipped when popped.
///
/// Compaction walks the queue from its front a chunk at a time and drops
/// stale records. The live records it passes close up behind the front, so
/// a gap of dropped records' slots trails them. The gap closes when pops
/// reach it, or frees the ring's slots once the walk reaches the back.
pub(super) struct MainQueue {
    pub(super) records: Box<[u32]>,
    head: u32,
    pub(super) len: u32,
    /// Records compaction has passed, which precede the gap.
    pub(super) cursor: u32,
    /// Slots between the first `cursor` records and the rest.
    gap: u32,
}

impl MainQueue {
    pub(super) fn with_capacity(capacity: usize) -> Self {
        Self {
            records: vec![0; capacity.max(1)].into_boxed_slice(),
            head: 0,
            len: 0,
            cursor: 0,
            gap: 0,
        }
    }

    /// Widens the ring to `capacity` slots if it is narrower, keeping the
    /// records, and the gap between them, in place past the head.
    pub(super) fn grow(&mut self, capacity: usize) {
        if capacity <= self.records.len() {
            return;
        }
        let mut records = vec![0; capacity].into_boxed_slice();
        for (offset, record) in records[..self.span()].iter_mut().enumerate() {
            *record = self.records[self.index(offset)];
        }
        self.records = records;
        self.head = 0;
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        self.len as usize
    }

    /// Slots the records and the gap between them take.
    #[inline]
    pub(super) fn span(&self) -> usize {
        (self.len + self.gap) as usize
    }

    /// The ring slot `offset` slots past the head.
    #[inline]
    pub(super) fn index(&self, offset: usize) -> usize {
        let index = self.head as usize + offset;
        if index >= self.records.len() {
            index - self.records.len()
        } else {
            index
        }
    }

    /// Appends `record`. The queue never outgrows its ring: `enter_main`
    /// compacts it early enough, and evictions pop before they push. A
    /// full ring would drop its oldest record.
    #[inline]
    pub(super) fn push_back(&mut self, record: u32) {
        debug_assert!(self.span() < self.records.len(), "the main queue is full");
        if self.span() == self.records.len() {
            self.pop_front();
        }
        let index = self.index(self.span());
        self.records[index] = record;
        self.len += 1;
    }

    /// The oldest record.
    #[inline]
    pub(super) fn front(&self) -> Option<u32> {
        (self.len != 0).then(|| self.records[self.head as usize])
    }

    #[inline]
    pub(super) fn pop_front(&mut self) -> Option<u32> {
        if self.len == 0 {
            return None;
        }
        let record = self.records[self.head as usize];
        self.head = u32::try_from(self.index(1)).expect("a main queue index fits u32");
        self.len -= 1;
        self.cursor = self.cursor.saturating_sub(1);
        self.settle();
        Some(record)
    }

    /// Examines up to `budget` records where compaction left off, dropping
    /// those `keep` rejects, and stops early once it passes the back.
    pub(super) fn compact(
        &mut self,
        budget: usize,
        mut fetch: impl FnMut(u32),
        mut keep: impl FnMut(u32) -> bool,
    ) {
        // Fetching what each record names first overlaps the misses that
        // checking them one by one would wait for in turn.
        let next = (self.cursor + self.gap) as usize;
        for offset in 0..budget.min((self.len - self.cursor) as usize) {
            fetch(self.records[self.index(next + offset)]);
        }
        for _ in 0..budget {
            if self.len == 0 {
                return;
            }
            let record = self.records[self.index((self.cursor + self.gap) as usize)];
            // Without branches on the outcome, a stale record mispredicts
            // nothing: a dropped record's copy is overwritten by the next.
            let kept = keep(record);
            let index = self.index(self.cursor as usize);
            self.records[index] = record;
            self.cursor += u32::from(kept);
            self.gap += u32::from(!kept);
            self.len -= u32::from(!kept);
            if self.settle() {
                return;
            }
        }
    }

    /// Closes a gap that reached an end of the queue: at the front the head
    /// skips it, and at the back its slots are free and the next walk starts
    /// over. Returns whether the walk passed the back.
    #[inline]
    pub(super) fn settle(&mut self) -> bool {
        if self.cursor == 0 {
            self.head =
                u32::try_from(self.index(self.gap as usize)).expect("a main queue index fits u32");
            self.gap = 0;
        }
        if self.cursor == self.len {
            self.cursor = 0;
            self.gap = 0;
            return true;
        }
        false
    }

    pub(super) fn clear(&mut self) {
        self.head = 0;
        self.len = 0;
        self.cursor = 0;
        self.gap = 0;
    }

    /// The records, front first.
    #[cfg(test)]
    pub(super) fn records(&self) -> Vec<u32> {
        (0..self.len)
            .map(|offset| {
                let gap = if offset < self.cursor { 0 } else { self.gap };
                self.records[self.index((offset + gap) as usize)]
            })
            .collect()
    }
}
