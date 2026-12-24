//! A concurrent cache for byte keys and values.
//!
//! [`ByteCache`] holds as many entries as fit a fixed amount of memory. It is
//! made for a store that keeps the truth elsewhere, on disk for example, and
//! wants its hot values in memory:
//!
//! - **Reads take no lock.** They copy the value out and check that no writer
//!   changed it meanwhile. A read never waits for another read.
//! - **Entries live in one block of memory**, key and value side by side, with
//!   no allocation for each. An overwrite that fits reuses the entry's place.
//! - **The caller passes the time**, in any unit, so expiry follows the
//!   store's own clock. An expired entry is reported, never returned.
//! - **Writes can be conditional.** A lookup that misses returns a
//!   [`Vacancy`], and a write with it fails if the key was written or removed
//!   since, so a slow read from disk can't bring back an old value.
//! - **Eviction is S3-FIFO**, which keeps a scan of cold keys from pushing out
//!   the hot ones.
//! - **There is no unsafe code**, no background thread, and no state outside
//!   the cache.
//!
//! # Examples
//!
//! ```
//! use packedgen_bytes::{ByteCache, Condition, Lookup, Options};
//!
//! let cache = ByteCache::new(16 << 20)?;
//! let mut value = Vec::new();
//!
//! // A miss, then a fill that loses to any write in between.
//! let Lookup::Miss(vacancy) = cache.get(b"user:1", 0, &mut value) else { return Ok(()) };
//! let from_disk = b"Ada";
//! let fill = Options { condition: Condition::Vacant(vacancy), ..Options::default() };
//! cache.insert(b"user:1", from_disk, fill);
//!
//! assert!(cache.get(b"user:1", 0, &mut value).is_hit());
//! assert_eq!(value, b"Ada");
//! # Ok::<(), packedgen_bytes::OutOfMemory>(())
//! ```

#![forbid(unsafe_code)]

#[cfg(not(target_pointer_width = "64"))]
compile_error!("packedgen-bytes supports only 64-bit targets");

mod bucket;
mod builder;
mod cache;
mod entry;
mod ghost;
mod queues;
mod ring;
mod scan;
mod shard;
mod sync;
mod table;
#[cfg(test)]
mod tests;
mod types;
mod words;
mod writer;

pub use builder::{ByteCacheBuilder, OutOfMemory};
pub use cache::ByteCache;
pub use scan::Cursor;
pub use types::{
    Condition, Info, Lookup, Memory, Options, Outcome, Stats, Vacancy, ValueBuffer, Version,
};

/// The hasher a [`ByteCache`] uses unless its builder is given another:
/// foldhash's fast hasher, seeded at random for each cache.
pub type DefaultHashBuilder = foldhash::fast::RandomState;
