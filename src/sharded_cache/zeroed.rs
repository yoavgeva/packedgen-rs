//! Large slices from zeroed memory.

/// `len` values from zeroed memory, which a large allocation takes straight
/// from the kernel, untouched until written.
///
/// # Safety
///
/// All-zero bits must be a valid `T`.
#[allow(unsafe_code, reason = "builds values from zeroed memory")]
pub(super) unsafe fn zeroed_slice<T>(len: usize) -> Box<[T]> {
    let layout = std::alloc::Layout::array::<T>(len).unwrap_or(std::alloc::Layout::new::<()>());
    assert_ne!(
        layout.size(),
        0,
        "a zeroed slice has a size that fits isize"
    );
    // SAFETY: the layout has a nonzero size.
    let memory = unsafe { std::alloc::alloc_zeroed(layout) };
    if memory.is_null() {
        std::alloc::handle_alloc_error(layout);
    }
    // SAFETY: the global allocator gave `memory` the layout a boxed slice of
    // `len` values uses, and the caller proves its zero bits valid values.
    unsafe { Box::from_raw(std::ptr::slice_from_raw_parts_mut(memory.cast(), len)) }
}
