//! The writes that a shard's lock admits, one at a time.

use std::hash::BuildHasher;
use std::sync::atomic::Ordering::Release;

use crate::entry::{Entry, Header};
use crate::queues::{Queues, Space};
use crate::sync::fence;
use crate::table::{Slot, Table};
use crate::{Condition, Options, Outcome, Vacancy, Version};

/// What a shard's lock guards.
pub(crate) struct Writer {
    pub(crate) queues: Queues,
    /// The number of the last write.
    version: u64,
}

/// One write of a key.
pub(crate) struct Write<'a> {
    pub(crate) hash: u64,
    pub(crate) key: &'a [u8],
    pub(crate) value: &'a [u8],
    pub(crate) options: Options,
}

impl Writer {
    pub(crate) fn new(queues: Queues) -> Self {
        Self { queues, version: 0 }
    }

    /// Writes `write.key`, if `write.options.condition` holds.
    pub(crate) fn insert(
        &mut self,
        space: &Space<'_, impl BuildHasher>,
        write: &Write<'_>,
    ) -> Outcome {
        let table = &space.table;
        let found = table.find(write.hash, write.key);
        if !holds(table, write, found) {
            return Outcome::Changed;
        }
        let header = Header::new(
            write.key.len(),
            write.value.len(),
            write.options.expires_at != 0,
        )
        .filter(|header| header.words() <= self.queues.max_words());
        let Some(header) = header else {
            // The old value is out of date, so it goes even though the new
            // one can't come.
            match found {
                Some(slot) => self.queues.discard(table, slot),
                None => table.turn_home(write.hash),
            }
            return Outcome::TooLarge;
        };
        self.version = self.version.wrapping_add(1);
        let version = self.version;
        if let Some(slot) = found {
            if Self::overwrite(table, slot, header, version, write) {
                return Outcome::Stored(Version(version));
            }
            self.queues.discard(table, slot);
        }
        let Some(place) = self.queues.make_place(space, write.hash, header.words()) else {
            table.turn_home(write.hash);
            return Outcome::TooLarge;
        };
        // Before the words change: a reader still copying what was there
        // sees the version of the bucket that entry left.
        fence(Release);
        write.store(table, place, header, version);
        self.queues.enter(table, write.hash, place);
        Outcome::Stored(Version(version))
    }

    /// Rewrites the entry in its own words, if the new one fits them.
    fn overwrite(
        table: &Table<'_>,
        slot: Slot,
        header: Header,
        version: u64,
        write: &Write<'_>,
    ) -> bool {
        let Some((place, entry)) = table.entry(slot) else {
            return false;
        };
        let Some(header) = header.within(entry.words()) else {
            return false;
        };
        table.change(slot, || write.store(table, place, header, version));
        true
    }

    /// Removes the key's entry, if it has `version` where one is given.
    /// Returns whether it was there.
    pub(crate) fn remove(
        &mut self,
        table: &Table<'_>,
        hash: u64,
        key: &[u8],
        version: Option<Version>,
    ) -> bool {
        let found = table.find(hash, key);
        let slot = found.filter(|slot| version.is_none_or(|version| is_at(table, *slot, version)));
        match slot {
            Some(slot) => self.queues.discard(table, slot),
            None if version.is_none() => table.turn_home(hash),
            None => {}
        }
        slot.is_some()
    }

    /// Removes every entry.
    pub(crate) fn clear(&mut self, table: &Table<'_>) {
        for bucket in 0..table.buckets.len() {
            for slot in table.slots_of(bucket) {
                table.leave(slot);
            }
            if let Some(bucket) = table.buckets.get(bucket) {
                bucket.turn();
            }
        }
        self.queues.clear();
    }
}

impl Write<'_> {
    fn store(&self, table: &Table<'_>, place: usize, header: Header, version: u64) {
        let expires_at = self.options.expires_at;
        Entry::write(
            table.region,
            place,
            header,
            version,
            expires_at,
            self.key,
            self.value,
        );
    }
}

fn is_at(table: &Table<'_>, slot: Slot, version: Version) -> bool {
    table
        .entry(slot)
        .is_some_and(|(_, entry)| entry.version() == version.0)
}

fn holds(table: &Table<'_>, write: &Write<'_>, found: Option<Slot>) -> bool {
    match write.options.condition {
        Condition::Always => true,
        Condition::Absent => found.is_none(),
        Condition::Unchanged(version) => found.is_some_and(|slot| is_at(table, slot, version)),
        Condition::Vacant(Vacancy(version)) => {
            found.is_none() && table.home_version(write.hash) == Some(version)
        }
    }
}
