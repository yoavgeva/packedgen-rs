//! Visiting entries in steps of bounded work.

use std::hash::BuildHasher;

use crate::shard::Shard;
use crate::{ByteCache, Info, Version};

/// Where a [`ByteCache::scan`] goes on.
///
/// # Examples
///
/// ```
/// use packedgen_bytes::{ByteCache, Cursor};
///
/// let cache = ByteCache::new(64 << 10)?;
/// assert_eq!(cache.scan(Cursor::START, usize::MAX, |_, _| true), None);
/// # Ok::<(), packedgen_bytes::OutOfMemory>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cursor {
    shard: usize,
    bucket: usize,
}

impl Cursor {
    /// The beginning.
    pub const START: Self = Self {
        shard: 0,
        bucket: 0,
    };

    /// The cursor as an integer, for a host that keeps it outside of Rust.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::Cursor;
    ///
    /// assert_eq!(Cursor::START.to_bits(), 0);
    /// ```
    #[must_use]
    pub fn to_bits(self) -> u64 {
        let [shard, bucket] = [self.shard, self.bucket].map(|at| u64::try_from(at).unwrap_or(0));
        shard << BUCKET_BITS | bucket
    }

    /// The cursor that [`Cursor::to_bits`] gave. Any other number starts at
    /// some other place, or past the end.
    ///
    /// # Examples
    ///
    /// ```
    /// use packedgen_bytes::Cursor;
    ///
    /// assert_eq!(Cursor::from_bits(0), Cursor::START);
    /// ```
    #[must_use]
    pub fn from_bits(bits: u64) -> Self {
        let bucket = bits & ((1 << BUCKET_BITS) - 1);
        let [shard, bucket] =
            [bits >> BUCKET_BITS, bucket].map(|at| usize::try_from(at).unwrap_or(usize::MAX));
        Self { shard, bucket }
    }
}

/// The bits of a cursor's integer that hold the bucket. A table of so many
/// would take 16 PiB.
const BUCKET_BITS: u32 = 48;

/// An entry copied out of its shard.
struct Seen {
    key: Vec<u8>,
    info: Info,
}

/// Copies the entries of up to `buckets` buckets from `start` on, and returns
/// them with how many buckets the shard has.
fn collect(shard: &Shard, start: usize, buckets: usize) -> (Vec<Seen>, usize) {
    shard.write(|_, table| {
        let end = table.buckets.len().min(start.saturating_add(buckets));
        let slots = (start..end).flat_map(|bucket| table.slots_of(bucket));
        let seen = slots.filter_map(|slot| {
            let (_, entry) = table.entry(slot)?;
            let mut key = Vec::new();
            entry.copy_key(&mut key);
            let version = Version(entry.version());
            let (expires_at, length) = (entry.expires_at(), entry.value_length());
            Some(Seen {
                key,
                info: Info {
                    version,
                    expires_at,
                    length,
                },
            })
        });
        (seen.collect(), table.buckets.len())
    })
}

impl<S: BuildHasher> ByteCache<S> {
    /// Visits the entries of up to `buckets` table buckets, about eight
    /// entries each, from `cursor` on, and removes those for which `keep`
    /// returns false. Returns where to go on, or `None` at the end.
    ///
    /// `keep` runs without a lock, so it may use the cache; an entry written
    /// again meanwhile is not removed. To see values, call
    /// [`ByteCache::peek`] in it. Entries that other threads write
    /// during a scan may be visited or not, and one that a write moved may be
    /// missed or visited twice.
    ///
    /// # Examples
    ///
    /// Remove what has expired, a little at a time:
    ///
    /// ```
    /// use packedgen_bytes::{ByteCache, Cursor, Options};
    ///
    /// let cache = ByteCache::new(1 << 20)?;
    /// for key in 0..100_u8 {
    ///     // The first one never expires.
    ///     cache.insert(&[key], b"v", Options { expires_at: key.into(), ..Options::default() });
    /// }
    /// let now = 60;
    /// let mut cursor = Some(Cursor::START);
    /// while let Some(from) = cursor {
    ///     cursor = cache.scan(from, 64, |_key, info| !info.is_expired(now));
    /// }
    /// assert_eq!(cache.len(), 40);
    /// # Ok::<(), packedgen_bytes::OutOfMemory>(())
    /// ```
    pub fn scan(
        &self,
        cursor: Cursor,
        buckets: usize,
        mut keep: impl FnMut(&[u8], &Info) -> bool,
    ) -> Option<Cursor> {
        let Cursor {
            mut shard,
            mut bucket,
        } = cursor;
        let mut left = buckets.max(1);
        while left != 0 {
            let (seen, length) = collect(self.shards.get(shard)?, bucket, left);
            for Seen { key, info } in seen.iter().filter(|seen| !keep(&seen.key, &seen.info)) {
                self.remove_if(key, info.version);
            }
            let end = length.min(bucket.saturating_add(left));
            left = left.saturating_sub(end.saturating_sub(bucket).max(1));
            bucket = end;
            if bucket >= length {
                shard = shard.saturating_add(1);
                bucket = 0;
            }
        }
        (shard < self.shards.len()).then_some(Cursor { shard, bucket })
    }
}
