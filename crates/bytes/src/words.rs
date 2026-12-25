//! Bytes kept in atomic words, so a reader may copy them while a writer
//! replaces them. Such a copy can mix old and new bytes, which the version of
//! the entry's bucket reveals; it is never undefined behaviour.

use std::sync::atomic::Ordering::Relaxed;

use crate::sync::AtomicU64;

const WORD_BYTES: usize = 8;
/// Long runs are copied in blocks of this many words. The compiler doesn't
/// unroll loops over atomic words itself.
const BLOCK_WORDS: usize = 8;
const BLOCK_BYTES: usize = WORD_BYTES * BLOCK_WORDS;

/// The words that hold `bytes` bytes.
#[inline]
pub(crate) const fn words_for(bytes: usize) -> usize {
    bytes.div_ceil(WORD_BYTES)
}

/// The bytes past the last whole word of `bytes`, padded with zeros. How many
/// there are changes from call to call, so a loop over them would often be
/// mispredicted.
#[inline]
fn last_word(bytes: &[u8]) -> u64 {
    let rest = bytes.len() % WORD_BYTES;
    if let Some(last) = bytes.last_chunk() {
        return u64::from_le_bytes(*last).unbounded_shr(bits(WORD_BYTES.wrapping_sub(rest)));
    }
    if let (Some(first), Some(last)) = (bytes.first_chunk(), bytes.last_chunk()) {
        // Where the two halves overlap, they hold the same bytes.
        let [first, last] = [first, last].map(|half| u64::from(u32::from_le_bytes(*half)));
        return first | last.unbounded_shl(bits(rest.wrapping_sub(size_of::<u32>())));
    }
    let byte = |at| bytes.get(at).copied().unwrap_or_default();
    u64::from_le_bytes([byte(0), byte(1), byte(2), 0, 0, 0, 0, 0])
}

/// The bits of up to eight bytes.
#[inline]
fn bits(bytes: usize) -> u32 {
    u32::try_from(bytes).unwrap_or(0).wrapping_mul(u8::BITS)
}

/// Writes `bytes` over the start of `words`.
#[inline]
pub(crate) fn store(words: &[AtomicU64], bytes: &[u8]) {
    let (blocks, rest) = bytes.as_chunks::<BLOCK_BYTES>();
    let (word_blocks, _) = words.as_chunks::<BLOCK_WORDS>();
    for (block, words) in blocks.iter().zip(word_blocks) {
        store_whole(words, block);
    }
    let words = words.get(blocks.len().wrapping_mul(BLOCK_WORDS)..);
    let words = store_whole(words.unwrap_or_default(), rest);
    if let (Some(word), false) = (words.first(), bytes.len().is_multiple_of(WORD_BYTES)) {
        word.store(last_word(bytes), Relaxed);
    }
}

/// Writes the whole words of `bytes`, and returns the words after them.
#[inline]
fn store_whole<'a>(words: &'a [AtomicU64], bytes: &[u8]) -> &'a [AtomicU64] {
    let (whole, _) = bytes.as_chunks::<WORD_BYTES>();
    for (word, bytes) in words.iter().zip(whole) {
        word.store(u64::from_le_bytes(*bytes), Relaxed);
    }
    words.get(whole.len()..).unwrap_or_default()
}

/// Whether `words`, as [`store`] wrote them, hold exactly `bytes`.
#[inline]
pub(crate) fn hold(words: &[AtomicU64], bytes: &[u8]) -> bool {
    let (whole, rest) = bytes.as_chunks::<WORD_BYTES>();
    let mut difference = 0;
    for (bytes, word) in whole.iter().zip(words) {
        difference |= u64::from_le_bytes(*bytes) ^ word.load(Relaxed);
    }
    if let (Some(word), false) = (words.get(whole.len()), rest.is_empty()) {
        difference |= last_word(bytes) ^ word.load(Relaxed);
    }
    difference == 0
}

/// Copies the bytes that `words` hold into `bytes`, as many as it has room
/// for.
#[inline]
pub(crate) fn copy(words: &[AtomicU64], bytes: &mut [u8]) {
    let (blocks, rest) = bytes.as_chunks_mut::<BLOCK_BYTES>();
    let (word_blocks, _) = words.as_chunks::<BLOCK_WORDS>();
    let words = words.get(blocks.len().wrapping_mul(BLOCK_WORDS)..);
    for (block, words) in blocks.iter_mut().zip(word_blocks) {
        // All loads, then all stores: the compiler pairs them up.
        *block = bytemuck::cast(
            words
                .each_ref()
                .map(|word| word.load(Relaxed).to_le_bytes()),
        );
    }
    let words = words.unwrap_or_default();
    let (whole, rest) = rest.as_chunks_mut::<WORD_BYTES>();
    for (bytes, word) in whole.iter_mut().zip(words) {
        *bytes = word.load(Relaxed).to_le_bytes();
    }
    if let (Some(word), false) = (words.get(whole.len()), rest.is_empty()) {
        for (into, byte) in rest.iter_mut().zip(word.load(Relaxed).to_le_bytes()) {
            *into = byte;
        }
    }
}
