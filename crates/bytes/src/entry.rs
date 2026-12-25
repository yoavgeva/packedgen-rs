//! An entry's words: a header, its version, the key, the value, its deadline
//! if it has one, and spare words that an overwrite may grow into.
//!
//! The deadline comes after the value so that, for a reader with the key in
//! hand, the value's place doesn't depend on the header. The processor then
//! loads both at once instead of one after the other.

use std::sync::atomic::Ordering::Relaxed;

use crate::sync::AtomicU64;
use crate::{ValueBuffer, words};

/// The longest key, in bytes.
pub(crate) const MAX_KEY: usize = 0xffff;
/// The longest value, in bytes, that a header can describe.
pub(crate) const MAX_VALUE: usize = 0xff_ffff;
/// The words of every entry besides its deadline, key, and value.
pub(crate) const FIXED_WORDS: usize = 2;

const VALUE_SHIFT: u32 = 16;
const SPARE_SHIFT: u32 = 40;
const MAX_SPARE: usize = 0xff;
const EXPIRES: u64 = 1 << 48;
const DEAD: u64 = 1 << 49;

const PART_WORDS: usize = 32;
/// Room for a part of a key. Hashers don't give the same hash for bytes that
/// come in other parts, so all keys are hashed in parts of this size.
pub(crate) type KeyPart = [u8; PART_WORDS * 8];

/// The lengths and flags of an entry, in its first word.
#[derive(Clone, Copy)]
pub(crate) struct Header(u64);

#[inline]
fn field(header: u64, shift: u32, mask: usize) -> usize {
    usize::try_from(header >> shift).unwrap_or(0) & mask
}

impl Header {
    /// The header of a new entry, or `None` if its key or value is too long.
    pub(crate) fn new(key: usize, value: usize, expires: bool) -> Option<Self> {
        if key > MAX_KEY || value > MAX_VALUE {
            return None;
        }
        let lengths = u64::try_from(key | (value << VALUE_SHIFT)).ok()?;
        Some(Self(lengths | if expires { EXPIRES } else { 0 }))
    }

    /// This header with spare words up to `words` in all, or `None` if the
    /// entry needs more words or would leave too many unused.
    pub(crate) fn within(self, words: usize) -> Option<Self> {
        let spare = words.checked_sub(self.used())?;
        if spare > MAX_SPARE.min(words >> 2) {
            return None;
        }
        Some(Self(self.0 | (u64::try_from(spare).ok()? << SPARE_SHIFT)))
    }

    /// This header without spare words.
    pub(crate) fn trimmed(self) -> Self {
        Self(self.0 & !(u64::from(u8::MAX) << SPARE_SHIFT))
    }

    #[inline]
    fn key_length(self) -> usize {
        field(self.0, 0, MAX_KEY)
    }

    /// The value's length in bytes.
    #[inline]
    pub(crate) fn value_length(self) -> usize {
        field(self.0, VALUE_SHIFT, MAX_VALUE)
    }

    const fn expires(self) -> bool {
        self.0 & EXPIRES != 0
    }

    #[inline]
    fn spare(self) -> usize {
        field(self.0, SPARE_SHIFT, MAX_SPARE)
    }

    /// This header with a deadline. `None` if there is no spare word for it.
    fn expiring(self) -> Option<Self> {
        if self.expires() {
            return Some(self);
        }
        (self.spare() != 0).then(|| Self(self.0.wrapping_sub(1 << SPARE_SHIFT) | EXPIRES))
    }

    #[inline]
    fn value_start(self) -> usize {
        value_start(self.key_length())
    }

    #[inline]
    fn deadline(self) -> usize {
        self.value_start()
            .wrapping_add(words::words_for(self.value_length()))
    }

    #[inline]
    fn used(self) -> usize {
        self.deadline().wrapping_add(usize::from(self.expires()))
    }

    /// The words the entry takes, spare ones included.
    #[inline]
    pub(crate) fn words(self) -> usize {
        self.used().wrapping_add(self.spare())
    }
}

/// Where the value of an entry starts, if its key has `key` bytes.
#[inline]
const fn value_start(key: usize) -> usize {
    FIXED_WORDS.wrapping_add(words::words_for(key))
}

/// The words of one entry.
#[derive(Clone, Copy)]
pub(crate) struct Entry<'a> {
    header: Header,
    value_start: usize,
    words: &'a [AtomicU64],
}

impl<'a> Entry<'a> {
    /// The entry at word `at` of `region`. A reader without the shard's lock
    /// may find any words there, so what it reads means nothing until the
    /// bucket's version confirms it.
    pub(crate) fn read(region: &'a [AtomicU64], at: usize) -> Option<Self> {
        let words = region.get(at..)?;
        let header = Header(words.first()?.load(Relaxed));
        Self::new(header, header.value_start(), words)
    }

    /// As [`Entry::read`], if the entry is the one of `key`.
    #[inline]
    pub(crate) fn read_of(region: &'a [AtomicU64], at: usize, key: &[u8]) -> Option<Self> {
        let value_start = value_start(key.len());
        let words = region.get(at..)?;
        let header = Header(words.first()?.load(Relaxed));
        let same = header.key_length() == key.len()
            && words::hold(words.get(FIXED_WORDS..value_start)?, key);
        if !same {
            return None;
        }
        Self::new(header, value_start, words)
    }

    #[inline]
    fn new(header: Header, value_start: usize, words: &'a [AtomicU64]) -> Option<Self> {
        Some(Self {
            header,
            value_start,
            words: words.get(..header.words())?,
        })
    }

    /// Writes an entry over word `at` onwards.
    pub(crate) fn write(
        region: &'a [AtomicU64],
        at: usize,
        header: Header,
        version: u64,
        expires_at: u64,
        key: &[u8],
        value: &[u8],
    ) -> Option<()> {
        let words = region.get(at..)?.get(..header.words())?;
        words.first()?.store(header.0, Relaxed);
        words.get(1)?.store(version, Relaxed);
        words::store(words.get(FIXED_WORDS..header.value_start())?, key);
        words::store(words.get(header.value_start()..)?, value);
        if header.expires() {
            words.get(header.deadline())?.store(expires_at, Relaxed);
        }
        Some(())
    }

    /// Copies this entry to word `to` of `region`, under a header with other
    /// spare words. It goes first to last: a target that overlaps the entry
    /// must start before it.
    pub(crate) fn copy_to(self, region: &[AtomicU64], to: usize, header: Header) {
        let mut target = region.get(to..).unwrap_or_default().iter();
        if let Some(first) = target.next() {
            first.store(header.0, Relaxed);
        }
        let used = self.words.iter().take(header.used()).skip(1);
        for (word, into) in used.zip(target) {
            into.store(word.load(Relaxed), Relaxed);
        }
    }

    pub(crate) fn header(self) -> Header {
        self.header
    }

    pub(crate) fn words(self) -> usize {
        self.words.len()
    }

    pub(crate) fn value_length(self) -> usize {
        self.header.value_length()
    }

    /// Whether the entry left the table, so its words only wait for reuse.
    pub(crate) fn is_dead(self) -> bool {
        self.header.0 & DEAD != 0
    }

    pub(crate) fn mark_dead(self) {
        if let Some(word) = self.words.first() {
            word.store(self.header.0 | DEAD, Relaxed);
        }
    }

    #[inline]
    pub(crate) fn version(self) -> u64 {
        self.words.get(1).map_or(0, |word| word.load(Relaxed))
    }

    /// When the entry expires, or zero if it never does.
    #[inline]
    pub(crate) fn expires_at(self) -> u64 {
        if !self.header.expires() {
            return 0;
        }
        self.words
            .get(self.header.deadline())
            .map_or(0, |word| word.load(Relaxed))
    }

    #[inline]
    pub(crate) fn is_expired(self, now: u64) -> bool {
        let expires_at = self.expires_at();
        expires_at != 0 && expires_at <= now
    }

    /// Whether the entry can take a deadline without more words.
    pub(crate) fn has_room_to_expire(self) -> bool {
        self.header.expiring().is_some()
    }

    /// Changes the deadline, if there is room for one.
    pub(crate) fn set_deadline(self, expires_at: u64) -> Option<()> {
        let header = self.header.expiring()?;
        self.words
            .get(header.deadline())?
            .store(expires_at, Relaxed);
        self.words.first()?.store(header.0, Relaxed);
        Some(())
    }

    /// Runs `each` on the key's bytes, copied to `room` part by part.
    pub(crate) fn key_in_parts(self, room: &mut KeyPart, mut each: impl FnMut(&[u8])) {
        let words = self.words.get(FIXED_WORDS..self.header.value_start());
        let mut left = self.header.key_length();
        for words in words.unwrap_or_default().chunks(PART_WORDS) {
            let length = left.min(room.len());
            if let Some(part) = room.get_mut(..length) {
                words::copy(words, part);
                each(part);
            }
            left = left.wrapping_sub(length);
        }
    }

    pub(crate) fn copy_key(self, buffer: &mut impl ValueBuffer) {
        copy(
            self.words.get(FIXED_WORDS..),
            self.header.key_length(),
            buffer,
        );
    }

    #[inline]
    pub(crate) fn copy_value(self, buffer: &mut impl ValueBuffer) {
        copy(
            self.words.get(self.value_start..),
            self.header.value_length(),
            buffer,
        );
    }
}

/// Copies the `length` bytes that `words` hold, or as many as fit.
#[inline]
fn copy(words: Option<&[AtomicU64]>, length: usize, buffer: &mut impl ValueBuffer) {
    let room = buffer.room(length);
    let end = room.len().min(length);
    if let (Some(words), Some(room)) = (words, room.get_mut(..end)) {
        words::copy(words, room);
    }
}
