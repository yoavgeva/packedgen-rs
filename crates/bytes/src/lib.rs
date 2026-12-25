//! A concurrent cache for byte keys and values.
//!
//! [`ByteCache`] holds as many entries as fit a fixed amount of memory. It is
//! made for a store that keeps the truth elsewhere, on disk for example, and
//! wants its hot values in memory:
//!
//! - **Reads take no lock.** They copy the value out and check that no writer
//!   changed it meanwhile. Only if a writer keeps changing the same few
//!   entries, or is busy with a large one, does a read wait for its lock.
//! - **Entries live in one block of memory**, key and value side by side, with
//!   no allocation for each. An overwrite of about the same size reuses the
//!   entry's place.
//! - **The caller passes the time**, in any unit, so expiry follows the
//!   store's own clock. An expired entry is reported, never returned.
//! - **Writes can be conditional.** A lookup that misses returns a
//!   [`Vacancy`], and a write with it fails if the key was written or removed
//!   since, so a slow read from disk can't bring back an old value.
//! - **A deadline can change** without the value or its version.
//! - **Eviction is S3-FIFO** with the counts of `TinyLFU`: how often each
//!   key comes back, so a scan of cold keys doesn't push out the hot ones.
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

mod batch;
mod bucket;
mod builder;
mod cache;
mod entry;
mod gaps;
mod ghost;
mod history;
mod queue;
mod queues;
mod reads;
mod ring;
mod scan;
mod shard;
mod sketch;
mod space;
mod stats;
mod sync;
mod table;
#[cfg(test)]
mod tests;
mod types;
mod words;
mod writer;
mod writes;

pub use builder::{ByteCacheBuilder, OutOfMemory};
pub use cache::ByteCache;
pub use scan::Cursor;
pub use stats::{Memory, Stats};
pub use types::{Condition, Info, Lookup, Options, Outcome, Vacancy, ValueBuffer, Version};

/// Compiles the README's example.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct Readme;

/// The hasher a [`ByteCache`] uses unless its builder is given another:
/// foldhash's fast hasher, seeded at random for each cache.
pub type DefaultHashBuilder = foldhash::fast::RandomState;
