//! What a write works on, and how it hashes keys.

use std::hash::{BuildHasher, Hasher};

use crate::entry::{Entry, KeyPart};
use crate::table::Table;

/// What every write works on.
pub(crate) struct Space<'a, S> {
    pub(crate) table: Table<'a>,
    pub(crate) hasher: &'a S,
    /// The caller's time. An entry whose deadline it reached goes when the
    /// hand comes to it.
    pub(crate) now: u64,
}

/// The hash of a key, as every use of it must compute it.
#[inline]
pub(crate) fn hash_of(hasher: &impl BuildHasher, key: &[u8]) -> u64 {
    let mut hasher = hasher.build_hasher();
    for part in key.chunks(size_of::<KeyPart>()) {
        hasher.write(part);
    }
    hasher.finish()
}

/// The same hash for the key of an entry, copied to `part` piece by piece.
pub(crate) fn hash_of_entry(
    hasher: &impl BuildHasher,
    entry: Entry<'_>,
    part: &mut KeyPart,
) -> u64 {
    let mut hasher = hasher.build_hasher();
    entry.key_in_parts(part, |part| hasher.write(part));
    hasher.finish()
}
