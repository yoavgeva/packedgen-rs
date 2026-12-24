//! The ring buffer behind one queue of retired slots.

use std::ptr::NonNull;

use crate::sharded_arena::Slot;

/// A queue's retired slots, oldest first, each with its due generation. Its
/// capacity is a power of two, so positions wrap with a mask: `VecDeque`
/// wraps them with a compare, and every write pushes one slot and pops one.
pub(in crate::sharded_arena) struct RetiredRing<T> {
    buffer: Box<[(usize, NonNull<Slot<T>>)]>,
    /// The oldest slot's position, counting every slot ever popped.
    head: usize,
    len: usize,
}

impl<T> RetiredRing<T> {
    pub(in crate::sharded_arena) fn new() -> Self {
        Self {
            buffer: Box::new([]),
            head: 0,
            len: 0,
        }
    }

    #[cfg(test)]
    pub(in crate::sharded_arena) const fn len(&self) -> usize {
        self.len
    }

    pub(in crate::sharded_arena) const fn capacity(&self) -> usize {
        self.buffer.len()
    }

    #[inline]
    fn at(&self, position: usize) -> (usize, NonNull<Slot<T>>) {
        self.buffer[position & (self.buffer.len() - 1)]
    }

    #[inline]
    pub(in crate::sharded_arena) fn push_back(&mut self, retired: (usize, NonNull<Slot<T>>)) {
        if self.len == self.buffer.len() {
            self.grow();
        }
        let mask = self.buffer.len() - 1;
        self.buffer[self.head.wrapping_add(self.len) & mask] = retired;
        self.len += 1;
    }

    #[inline]
    pub(in crate::sharded_arena) fn front(&self) -> Option<(usize, NonNull<Slot<T>>)> {
        (self.len != 0).then(|| self.at(self.head))
    }

    #[inline]
    pub(in crate::sharded_arena) fn back(&self) -> Option<(usize, NonNull<Slot<T>>)> {
        (self.len != 0).then(|| self.at(self.head.wrapping_add(self.len - 1)))
    }

    #[inline]
    pub(in crate::sharded_arena) fn pop_front(&mut self) -> Option<(usize, NonNull<Slot<T>>)> {
        let oldest = self.front()?;
        self.head = self.head.wrapping_add(1);
        self.len -= 1;
        Some(oldest)
    }

    /// Doubles the capacity, at least to 16, keeping the order.
    #[cold]
    #[inline(never)]
    fn grow(&mut self) {
        let capacity = (self.buffer.len() * 2).max(16);
        let mut buffer = vec![(0, NonNull::dangling()); capacity].into_boxed_slice();
        for (index, entry) in buffer.iter_mut().take(self.len).enumerate() {
            *entry = self.at(self.head.wrapping_add(index));
        }
        self.buffer = buffer;
        self.head = 0;
    }
}
