//! The fences that order pins with advances, and whether this process announces pins.

use std::sync::OnceLock;
use std::sync::atomic::{Ordering, compiler_fence, fence};

/// Whether pins that reuse an announcement need only a compiler fence,
/// with advances issuing `membarrier` to evict a parked announcement.
const ASYMMETRIC: bool = cfg!(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64"),
    not(miri)
));

/// Whether this build can announce pins: on Linux, where `membarrier`
/// decides at run time, and in tests and Miri elsewhere. Other builds
/// compile the shared counters alone, as before announcements.
pub(in crate::sharded_arena) const ANNOUNCEABLE: bool = ASYMMETRIC || cfg!(any(test, miri));

/// Whether this process announces pins: where `membarrier` registers, and
/// in tests and Miri elsewhere, with sequentially consistent fences on both
/// sides in its place.
pub(in crate::sharded_arena) fn announcements_supported() -> bool {
    static SUPPORTED: OnceLock<bool> = OnceLock::new();
    *SUPPORTED.get_or_init(|| {
        if ASYMMETRIC {
            membarrier::register()
        } else {
            cfg!(any(test, miri))
        }
    })
}

/// The fence a pin issues after marking a parked announcement active.
#[inline]
pub(super) fn light_fence() {
    if ASYMMETRIC {
        compiler_fence(Ordering::SeqCst);
    } else {
        fence(Ordering::SeqCst);
    }
}

/// The fence an advance issues before deciding a parked announcement is
/// evicted: with `light_fence`, it orders as two sequentially consistent
/// fences would. Returns false if the barrier failed.
pub(in crate::sharded_arena) fn heavy_fence() -> bool {
    if ASYMMETRIC {
        membarrier::private_expedited()
    } else {
        fence(Ordering::SeqCst);
        true
    }
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64"),
    not(miri)
))]
#[allow(unsafe_code, reason = "issues the membarrier system call")]
mod membarrier {
    unsafe extern "C" {
        fn syscall(number: i64, ...) -> i64;
    }
    #[cfg(target_arch = "x86_64")]
    const SYS_MEMBARRIER: i64 = 324;
    #[cfg(target_arch = "aarch64")]
    const SYS_MEMBARRIER: i64 = 283;
    const CMD_QUERY: i64 = 0;
    const CMD_PRIVATE_EXPEDITED: i64 = 1 << 3;
    const CMD_REGISTER_PRIVATE_EXPEDITED: i64 = 1 << 4;

    fn membarrier(command: i64) -> i64 {
        // SAFETY: membarrier reads no memory of this process; its arguments
        // are plain integers.
        unsafe { syscall(SYS_MEMBARRIER, command, 0_i64, 0_i64) }
    }

    /// Registers this process for private expedited barriers; returns
    /// whether the kernel supports and accepted it.
    pub(super) fn register() -> bool {
        let supported = membarrier(CMD_QUERY);
        supported >= 0
            && supported & CMD_PRIVATE_EXPEDITED != 0
            && membarrier(CMD_REGISTER_PRIVATE_EXPEDITED) == 0
    }

    /// Makes every running thread of this process execute a full memory
    /// barrier before returning. Re-registers once if the kernel refuses,
    /// as a forked child's may.
    pub(super) fn private_expedited() -> bool {
        membarrier(CMD_PRIVATE_EXPEDITED) == 0
            || (register() && membarrier(CMD_PRIVATE_EXPEDITED) == 0)
    }
}

#[cfg(not(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64"),
    not(miri)
)))]
mod membarrier {
    pub(super) fn register() -> bool {
        false
    }

    pub(super) fn private_expedited() -> bool {
        false
    }
}
