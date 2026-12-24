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

/// The word of fewer than eight bytes, padded with zeros.
#[inline]
fn last_word(bytes: &[u8]) -> u64 {
    bytes
        .iter()
        .rev()
        .fold(0, |word, byte| (word << 8) | u64::from(*byte))
}

/// Writes `bytes` over the start of `words`.
#[inline]
pub(crate) fn store(words: &[AtomicU64], bytes: &[u8]) {
    let (blocks, rest) = bytes.as_chunks::<BLOCK_BYTES>();
    let (word_blocks, _) = words.as_chunks::<BLOCK_WORDS>();
    for (block, words) in blocks.iter().zip(word_blocks) {
        store_words(words, block);
    }
    let words = words.get(blocks.len().wrapping_mul(BLOCK_WORDS)..);
    store_words(words.unwrap_or_default(), rest);
}

#[inline]
fn store_words(words: &[AtomicU64], bytes: &[u8]) {
    let (whole, rest) = bytes.as_chunks::<WORD_BYTES>();
    for (word, bytes) in words.iter().zip(whole) {
        word.store(u64::from_le_bytes(*bytes), Relaxed);
    }
    if let (Some(word), false) = (words.get(whole.len()), rest.is_empty()) {
        word.store(last_word(rest), Relaxed);
    }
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
        difference |= last_word(rest) ^ word.load(Relaxed);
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
