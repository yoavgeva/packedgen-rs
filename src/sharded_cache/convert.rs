//! Integer conversions that lose nothing here, without a panic to compile.

/// `n` as an index. The crate builds only for 64-bit targets, where every
/// `u64` is one.
#[inline]
pub(super) fn to_index(n: u64) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}

/// The low half of `n`.
#[inline]
pub(super) fn low_half(n: u64) -> u32 {
    u32::try_from(n & 0xffff_ffff).unwrap_or(u32::MAX)
}

/// `n`, which a shard's size keeps below 2^32, in four bytes.
#[inline]
pub(super) fn narrow(n: usize) -> u32 {
    debug_assert!(u32::try_from(n).is_ok(), "a shard's sizes fit 32 bits");
    low_half(n as u64)
}
