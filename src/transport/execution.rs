use crate::transport::response::{HttpResponse, ResponseParser};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::AsyncWrite;
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;

#[derive(Debug, Clone)]
pub struct ExecutionReport {
    pub write_start: Instant,
    pub write_complete: Instant,
    pub flush_complete: Instant,
    pub write_duration: Duration,
    pub flush_duration: Duration,
    pub response: Option<HttpResponse>,
}

pub fn lock_process_memory() {
    #[cfg(target_os = "linux")]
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

pub fn pin_thread_to_core(core_id: usize) -> bool {
    #[cfg(target_os = "linux")]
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

/// Raises the *calling* thread to SCHED_FIFO. Returns `true` on success.
///
/// SAFETY: realtime threads must never spin unbounded. Every caller in this
/// crate arms a hard deadline, so a lost trigger cannot wedge the machine.
#[cfg(target_os = "linux")]
pub fn set_realtime_fifo(priority: i32) -> bool {
    let prio = priority.clamp(1, 99);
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
pub fn set_realtime_fifo(_priority: i32) -> bool {
    false
}

pub fn unix_now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

/// Bounded busy-wait on the monotonic clock. Returns `false` if the deadline
/// has already passed.
#[inline(always)]
pub fn spin_until(target: Instant) -> bool {
    if Instant::now() >= target {
        return false;
    }
    while Instant::now() < target {
        std::hint::spin_loop();
    }
    true
}

/// Coarse-sleeps to within `precision` of `target`, then busy-waits.
/// Safe on a SCHED_FIFO thread because every sleep yields the CPU.
pub fn sleep_then_spin_until(target: Instant, precision: Duration) {
    let now = Instant::now();
    if now >= target {
        return;
    }
    let remaining = target - now;
    if remaining > precision {
        std::thread::sleep(remaining - precision);
    }
    spin_until(target);
}

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// 64-byte cache-line padded atomic boolean to eliminate False Sharing between producer and consumers.
#[repr(align(64))]
pub struct AlignedAtomicBool {
    pub value: AtomicBool,
    _pad: [u8; 63],
}

impl AlignedAtomicBool {
    pub const fn new(val: bool) -> Self {
        Self {
            value: AtomicBool::new(val),
            _pad: [0; 63],
        }
    }

    #[inline(always)]
    pub fn load(&self, order: Ordering) -> bool {
        self.value.load(order)
    }

    #[inline(always)]
    pub fn store(&self, val: bool, order: Ordering) {
        self.value.store(val, order);
    }
}

/// 64-byte cache-line padded atomic u64 (absolute UNIX-ns fire target).
#[repr(align(64))]
pub struct AlignedAtomicU64 {
    pub value: AtomicU64,
    _pad: [u8; 56],
}

impl AlignedAtomicU64 {
    pub const fn new(val: u64) -> Self {
        Self {
            value: AtomicU64::new(val),
            _pad: [0; 56],
        }
    }

    #[inline(always)]
    pub fn load(&self, order: Ordering) -> u64 {
        self.value.load(order)
    }

    #[inline(always)]
    pub fn store(&self, val: u64, order: Ordering) {
        self.value.store(val, order);
    }
}

#[cfg(target_os = "linux")]
#[inline(always)]
fn send_flags() -> libc::c_int {
    libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL
}

#[cfg(not(target_os = "linux"))]
#[inline(always)]
fn send_flags() -> libc::c_int {
    // macOS has no MSG_NOSIGNAL; SO_NOSIGPIPE is set on the socket instead.
    // The tokio socket is non-blocking, so send() still returns EWOULDBLOCK.
    0
}

/// Single syscall write path for a pre-encrypted TLS record.
///
/// The buffer is already encrypted and laid out as one TLS 1.3 application-data
/// record, so there is no crypto, allocation or state-machine work at fire time.
#[cfg(unix)]
pub fn raw_send_all(
    fd: std::os::fd::RawFd,
    buf: &[u8],
    deadline: Instant,
) -> anyhow::Result<(Instant, Instant)> {
    let start = Instant::now();
    let mut written = 0usize;
    let mut spins: u32 = 0;

    while written < buf.len() {
        let n = unsafe {
            libc::send(
                fd,
                buf[written..].as_ptr() as *const libc::c_void,
                buf.len() - written,
                send_flags(),
            )
        };

        if n > 0 {
            written += n as usize;
            continue;
        }
        if n == 0 {
            return Err(anyhow::anyhow!(
                "send() returned 0 before full record was written"
            ));
        }

        let err = std::io::Error::last_os_error();
        match err.kind() {
            std::io::ErrorKind::WouldBlock => {
                if (spins & 511) == 0 && Instant::now() >= deadline {
                    return Err(anyhow::anyhow!(
                        "raw_send timed out after {written}/{} bytes (socket backpressure)",
                        buf.len()
                    ));
                }
                spins = spins.wrapping_add(1);
                std::hint::spin_loop();
            }
            std::io::ErrorKind::Interrupted => continue,
            _ => {
                return Err(anyhow::anyhow!(
                    "raw_send failed after {written}/{} bytes: {err}",
                    buf.len()
                ));
            }
        }
    }

    Ok((start, Instant::now()))
}

/// Unrolled non-blocking write & flush loop on pre-warmed TLS stream with bounded timeout.
/// Deadline checks are throttled to every 512 iterations to eliminate vDSO clock query overhead on hot spin.
#[inline(always)]
pub fn fast_write_and_flush(
    stream: &mut TlsStream<TcpStream>,
    payload: &[u8],
    timeout: Duration,
) -> anyhow::Result<(Instant, Instant, Instant)> {
    let deadline = Instant::now() + timeout;
    let waker = futures_util::task::noop_waker();
    let mut cx = Context::from_waker(&waker);

    let write_start = Instant::now();
    let mut written = 0;
    let mut loop_count: u32 = 0;

    while written < payload.len() {
        if (loop_count & 511) == 0 && Instant::now() >= deadline {
            return Err(anyhow::anyhow!(
                "fast_write timed out after {written}/{} bytes written (socket backpressure)",
                payload.len()
            ));
        }
        loop_count = loop_count.wrapping_add(1);

        match Pin::new(&mut *stream).poll_write(&mut cx, &payload[written..]) {
            Poll::Ready(Ok(0)) => {
                return Err(anyhow::anyhow!("Socket closed by peer (0 bytes written)"));
            }
            Poll::Ready(Ok(n)) => {
                written += n;
            }
            Poll::Ready(Err(e)) => {
                return Err(anyhow::anyhow!("Write failed after {written} bytes: {e}"));
            }
            Poll::Pending => {
                std::hint::spin_loop();
            }
        }
    }
    let write_complete = Instant::now();

    loop_count = 0;
    loop {
        match Pin::new(&mut *stream).poll_flush(&mut cx) {
            Poll::Ready(Ok(())) => break,
            Poll::Ready(Err(e)) => return Err(anyhow::anyhow!("Flush failed: {e}")),
            Poll::Pending => {
                std::hint::spin_loop();
            }
        }
        if (loop_count & 511) == 0 && Instant::now() >= deadline {
            return Err(anyhow::anyhow!(
                "fast_flush timed out waiting for socket flush"
            ));
        }
        loop_count = loop_count.wrapping_add(1);
    }
    let flush_complete = Instant::now();

    Ok((write_start, write_complete, flush_complete))
}

/// Drains the HTTP response from stream with a deadline.
pub async fn drain_http_response(
    stream: &mut TlsStream<TcpStream>,
    timeout: Duration,
) -> anyhow::Result<HttpResponse> {
    use tokio::io::AsyncReadExt;

    tokio::time::timeout(timeout, async {
        let mut parser = ResponseParser::new();
        let mut buf = [0u8; 4096];

        loop {
            let n = stream
                .read(&mut buf)
                .await
                .map_err(|e| anyhow::anyhow!("Read error from stream: {e}"))?;

            if n == 0 {
                return Err(anyhow::anyhow!(
                    "Connection closed by peer before full HTTP response"
                ));
            }

            parser.feed(&buf[..n]);
            if let Some(resp) = parser.try_parse()? {
                return Ok(resp);
            }
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("Timed out waiting for complete HTTP response"))?
}

/// Drains the HTTP response and also returns the latency to the FIRST byte,
/// which is the metric used by the pre-staging A/B test.
pub async fn drain_http_response_timed(
    stream: &mut TlsStream<TcpStream>,
    timeout: Duration,
) -> anyhow::Result<(HttpResponse, Instant)> {
    use tokio::io::AsyncReadExt;

    tokio::time::timeout(timeout, async {
        let mut parser = ResponseParser::new();
        let mut buf = [0u8; 4096];
        let mut first_byte_at: Option<Instant> = None;

        loop {
            let n = stream
                .read(&mut buf)
                .await
                .map_err(|e| anyhow::anyhow!("Read error from stream: {e}"))?;

            if n == 0 {
                return Err(anyhow::anyhow!(
                    "Connection closed by peer before full HTTP response"
                ));
            }
            let now = Instant::now();
            if first_byte_at.is_none() {
                first_byte_at = Some(now);
            }

            parser.feed(&buf[..n]);
            if let Some(resp) = parser.try_parse()? {
                return Ok((resp, first_byte_at.unwrap_or(now)));
            }
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("Timed out waiting for complete HTTP response"))?
}

/// Dispatches raw HTTP wire bytes and awaits response.
pub async fn execute_monitored_dispatch(
    stream: &mut TlsStream<TcpStream>,
    payload: &[u8],
    read_timeout: Duration,
) -> anyhow::Result<ExecutionReport> {
    let (write_start, write_complete, flush_complete) =
        fast_write_and_flush(stream, payload, Duration::from_millis(500))?;
    let write_duration = write_complete.saturating_duration_since(write_start);
    let flush_duration = flush_complete.saturating_duration_since(write_complete);

    let response = drain_http_response(stream, read_timeout).await.ok();

    Ok(ExecutionReport {
        write_start,
        write_complete,
        flush_complete,
        write_duration,
        flush_duration,
        response,
    })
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
        assert!(!spin_until(Instant::now() - Duration::from_millis(1)));
    }
}
