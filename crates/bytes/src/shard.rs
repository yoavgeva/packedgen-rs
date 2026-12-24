//! One shard: its table, its words, and the writer that changes them.

use crate::bucket::Bucket;
use crate::entry::Entry;
use crate::sync::{AtomicU64, Mutex};
use crate::table::{Search, Table};
use crate::writer::Writer;

/// Keeps the writer's lock off the line that readers load.
#[repr(align(128))]
struct Apart<T>(T);

pub(crate) struct Shard {
    buckets: Box<[Bucket]>,
    region: Box<[AtomicU64]>,
    writer: Apart<Mutex<Writer>>,
}

impl Shard {
    pub(crate) fn new(buckets: Box<[Bucket]>, region: Box<[AtomicU64]>, writer: Writer) -> Self {
        Self {
            buckets,
            region,
            writer: Apart(Mutex::new(writer)),
        }
    }

    #[inline]
    pub(crate) fn table(&self) -> Table<'_> {
        Table {
            buckets: &self.buckets,
            region: &self.region,
        }
    }

    /// Runs `write` with the shard's lock held.
    #[inline]
    pub(crate) fn write<R>(&self, write: impl FnOnce(&mut Writer, &Table<'_>) -> R) -> R {
        write(&mut self.writer.0.lock(), &self.table())
    }

    /// Looks `key` up, without the lock unless writers keep getting in the
    /// way.
    #[inline]
    pub(crate) fn search<R>(
        &self,
        hash: u64,
        key: &[u8],
        mark: bool,
        mut read: impl FnMut(Entry<'_>) -> R,
    ) -> Search<R> {
        if let Some(found) = self.table().search(hash, key, mark, &mut read) {
            return found;
        }
        self.search_locked(hash, key, mark, read)
    }

    #[cold]
    #[inline(never)]
    fn search_locked<R>(
        &self,
        hash: u64,
        key: &[u8],
        mark: bool,
        read: impl FnMut(Entry<'_>) -> R,
    ) -> Search<R> {
        // No writer can get in the way now, so the first pass succeeds.
        self.write(|_, table| table.search(hash, key, mark, read))
            .unwrap_or(Search::Absent(u64::MAX))
    }

    /// The bytes of the table and the entries' words.
    pub(crate) fn bytes(&self) -> (usize, usize) {
        (size_of_val(&*self.buckets), size_of_val(&*self.region))
    }
}
