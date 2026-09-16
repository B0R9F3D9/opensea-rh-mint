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
        let ret = libc::sched_setaffinity(
            0,
            std::mem::size_of::<libc::cpu_set_t>(),
            &set,
        );
        if ret == 0 {
            tracing::info!("Thread pinned to CPU core {} via sched_setaffinity", core_id);
            return true;
        }
        tracing::warn!("sched_setaffinity failed with errno {}", *libc::__errno_location());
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

use std::sync::atomic::{AtomicBool, Ordering};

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
            return Err(anyhow::anyhow!("fast_flush timed out waiting for socket flush"));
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
