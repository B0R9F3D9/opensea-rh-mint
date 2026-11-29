#![deny(clippy::print_stdout, clippy::print_stderr)]
#![allow(clippy::inline_always)] // bounded spin loops: inlining is the point

//! OS-level runtime primitives: clocks, CPU pinning, realtime scheduling,
//! memory locking and cache-line-padded atomics.
//!
//! These are the only places in the crate that talk to `libc` for scheduling
//! and memory, which keeps `transport` a pure wire module.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Locks all current and future pages into RAM so a page fault can never land
/// inside the firing window.
pub(crate) fn lock_process_memory() {
    #[cfg(target_os = "linux")]
    // SAFETY: `setrlimit` and `mlockall` take plain values and no pointers; the
    // calls only affect the calling process, whose limits we intentionally
    // raise to infinity (a failure is reported, not fatal).
    unsafe {
        let rlim = libc::rlimit {
            rlim_cur: libc::RLIM_INFINITY,
            rlim_max: libc::RLIM_INFINITY,
        };
        libc::setrlimit(libc::RLIMIT_MEMLOCK, &rlim);

        let res = libc::mlockall(libc::MCL_CURRENT | libc::MCL_FUTURE);
        if res != 0 {
            tracing::warn!("mlockall failed with errno {}", *libc::__errno_location());
        } else {
            tracing::info!("Memory locked successfully via mlockall");
        }
    }
}

/// Pins the calling thread to `core_id`. Returns `true` when the pin took.
pub(crate) fn pin_thread_to_core(core_id: usize) -> bool {
    #[cfg(target_os = "linux")]
    // SAFETY: `cpu_set_t` is zero-initialized and then filled by `CPU_SET`,
    // which is the documented initializer for this opaque bitset; the pointer
    // and length passed to `sched_setaffinity` describe exactly that value.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(core_id, &mut set);
        let ret = libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
        if ret == 0 {
            tracing::info!(
                "Thread pinned to CPU core {} via sched_setaffinity",
                core_id
            );
            return true;
        }
        tracing::warn!(
            "sched_setaffinity failed with errno {}",
            *libc::__errno_location()
        );
    }

    let core_ids = core_affinity::get_core_ids().unwrap_or_default();
    if let Some(core) = core_ids.into_iter().find(|c| c.id == core_id) {
        let success = core_affinity::set_for_current(core);
        if success {
            tracing::info!("Thread pinned to CPU core {}", core_id);
        } else {
            tracing::warn!("Failed to pin thread to CPU core {}", core_id);
        }
        success
    } else {
        tracing::warn!("CPU core {} not found on system", core_id);
        false
    }
}

/// Raises the *calling* thread to `SCHED_FIFO`. Returns `true` on success.
///
/// Realtime threads must never spin unbounded. Every caller in this crate arms
/// a hard deadline, so a lost trigger cannot wedge the machine.
#[cfg(target_os = "linux")]
pub(crate) fn set_realtime_fifo(priority: i32) -> bool {
    let prio = priority.clamp(1, 99);
    // SAFETY: `sched_param` is a plain value type; `sched_setscheduler` only
    // reads it during the call and the pointer is valid for that duration.
    unsafe {
        let param = libc::sched_param {
            sched_priority: prio,
        };
        let ret = libc::sched_setscheduler(0, libc::SCHED_FIFO, &param);
        if ret != 0 {
            tracing::warn!(
                "sched_setscheduler(SCHED_FIFO, {}) failed with errno {} (continuing as SCHED_OTHER)",
                prio,
                *libc::__errno_location()
            );
            false
        } else {
            tracing::info!("Thread promoted to SCHED_FIFO priority {}", prio);
            true
        }
    }
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn set_realtime_fifo(_priority: i32) -> bool {
    false
}

/// Wall-clock UNIX nanoseconds, used to publish and consume the fire target.
pub(crate) fn unix_now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

/// Bounded busy-wait on the monotonic clock. Returns `false` if the deadline
/// has already passed.
#[inline(always)]
pub(crate) fn spin_until(target: Instant) -> bool {
    if Instant::now() >= target {
        return false;
    }
    while Instant::now() < target {
        std::hint::spin_loop();
    }
    true
}

/// Coarse-sleeps to within `precision` of `target`, then busy-waits.
/// Safe on a `SCHED_FIFO` thread because every sleep yields the CPU.
pub(crate) fn sleep_then_spin_until(target: Instant, precision: Duration) {
    let now = Instant::now();
    if now >= target {
        return;
    }
    let remaining = target - now;
    if let Some(sleep_for) = remaining.checked_sub(precision)
        && !sleep_for.is_zero()
    {
        std::thread::sleep(sleep_for);
    }
    spin_until(target);
}

/// 64-byte cache-line padded atomic boolean to eliminate false sharing between
/// producer and consumers.
#[repr(align(64))]
pub(crate) struct AlignedAtomicBool {
    pub value: AtomicBool,
    _pad: [u8; 63],
}

impl AlignedAtomicBool {
    pub(crate) const fn new(val: bool) -> Self {
        Self {
            value: AtomicBool::new(val),
            _pad: [0; 63],
        }
    }

    #[inline(always)]
    pub(crate) fn load(&self, order: Ordering) -> bool {
        self.value.load(order)
    }

    #[inline(always)]
    pub(crate) fn store(&self, val: bool, order: Ordering) {
        self.value.store(val, order);
    }
}

/// 64-byte cache-line padded atomic u64 (absolute UNIX-ns fire target).
#[repr(align(64))]
pub(crate) struct AlignedAtomicU64 {
    pub value: AtomicU64,
    _pad: [u8; 56],
}

impl AlignedAtomicU64 {
    pub(crate) const fn new(val: u64) -> Self {
        Self {
            value: AtomicU64::new(val),
            _pad: [0; 56],
        }
    }

    #[inline(always)]
    pub(crate) fn load(&self, order: Ordering) -> u64 {
        self.value.load(order)
    }

    #[inline(always)]
    pub(crate) fn store(&self, val: u64, order: Ordering) {
        self.value.store(val, order);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aligned_atomic_u64_round_trip() {
        let flag = AlignedAtomicU64::new(0);
        flag.store(42, Ordering::Release);
        assert_eq!(flag.load(Ordering::Acquire), 42);
        assert_eq!(std::mem::align_of::<AlignedAtomicU64>(), 64);
        assert_eq!(std::mem::size_of::<AlignedAtomicU64>(), 64);
    }

    #[test]
    fn spin_until_past_deadline_returns_false() {
        let past = Instant::now()
            .checked_sub(Duration::from_millis(1))
            .expect("clock is monotonic");
        assert!(!spin_until(past));
    }
}
