//! Hints about memory: huge pages for large allocations, and prefetches.

/// Asks Linux to back the whole huge pages within `length` bytes from
/// `start` with transparent huge pages. Many distributions enable them only
/// where asked, and a large cache's table and slab region otherwise take a
/// TLB entry per 4 KB. Elsewhere, or for less than a huge page, it does
/// nothing; a kernel that refuses the advice leaves the pages as they were.
#[allow(
    unsafe_code,
    reason = "advises the kernel about memory this process owns"
)]
pub(crate) fn advise_huge_pages(start: *const u8, length: usize) {
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64"),
        not(miri)
    ))]
    {
        /// The `x86_64` and `aarch64` 4 KB-page huge page size. Every base page
        /// size divides it, so the advised range is page-aligned on kernels
        /// with larger base pages too.
        const HUGE_PAGE: usize = 2 << 20;
        const MADV_HUGEPAGE: i32 = 14;
        unsafe extern "C" {
            fn madvise(address: *mut std::ffi::c_void, length: usize, advice: i32) -> i32;
        }
        let first = start.addr().next_multiple_of(HUGE_PAGE);
        let past = start.addr().wrapping_add(length);
        let end = past.wrapping_sub(past % HUGE_PAGE);
        if end > first {
            // SAFETY: the range lies within an allocation the caller owns, and
            // the advice changes no contents. A failure is ignored: the pages
            // stay as they were.
            let _ = unsafe {
                madvise(
                    start.cast_mut().with_addr(first).cast(),
                    end.wrapping_sub(first),
                    MADV_HUGEPAGE,
                )
            };
        }
    }
    #[cfg(not(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64"),
        not(miri)
    )))]
    let _ = (start, length);
}

/// Starts loading the cache line at `address`. A prefetch reads nothing in
/// the language's sense, so any address is allowed, a stale one included.
#[inline]
#[allow(unsafe_code, reason = "issues a prefetch hint")]
pub(crate) fn prefetch<T>(address: *const T) {
    #[cfg(test)]
    PREFETCHED.with(|lines| lines.borrow_mut().push(address as usize));
    #[cfg(all(target_arch = "x86_64", not(miri)))]
    // SAFETY: a prefetch hint never faults and changes no program state.
    unsafe {
        core::arch::x86_64::_mm_prefetch::<{ core::arch::x86_64::_MM_HINT_T0 }>(address.cast());
    }
    #[cfg(all(target_arch = "aarch64", not(miri)))]
    // SAFETY: as above.
    unsafe {
        core::arch::asm!(
            "prfm pldl1keep, [{address}]",
            address = in(reg) address,
            options(nostack, preserves_flags, readonly)
        );
    }
    #[cfg(any(miri, not(any(target_arch = "x86_64", target_arch = "aarch64"))))]
    let _ = address;
}

/// Like [`prefetch`], for a line about to be written: fetching it for
/// ownership saves the upgrade a write after a read would wait for.
#[inline]
#[allow(unsafe_code, reason = "issues a prefetch hint")]
pub(crate) fn prefetch_write<T>(address: *const T) {
    #[cfg(test)]
    PREFETCHED.with(|lines| lines.borrow_mut().push(address as usize));
    #[cfg(all(target_arch = "x86_64", not(miri)))]
    // SAFETY: a prefetch hint never faults and changes no program state.
    unsafe {
        core::arch::x86_64::_mm_prefetch::<{ core::arch::x86_64::_MM_HINT_ET0 }>(address.cast());
    }
    #[cfg(all(target_arch = "aarch64", not(miri)))]
    // SAFETY: as above.
    unsafe {
        core::arch::asm!(
            "prfm pstl1keep, [{address}]",
            address = in(reg) address,
            options(nostack, preserves_flags, readonly)
        );
    }
    #[cfg(any(miri, not(any(target_arch = "x86_64", target_arch = "aarch64"))))]
    let _ = address;
}

#[cfg(test)]
thread_local! {
    /// Addresses this thread prefetched, for tests of what writers fetch.
    pub(crate) static PREFETCHED: std::cell::RefCell<Vec<usize>> = const { std::cell::RefCell::new(Vec::new()) };
}
