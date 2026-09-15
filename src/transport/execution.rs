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
        let res = libc::mlockall(libc::MCL_CURRENT | libc::MCL_FUTURE);
        if res != 0 {
            tracing::warn!("mlockall failed with errno {}", *libc::__errno_location());
        } else {
            tracing::info!("Memory locked successfully via mlockall");
        }
    }
}

pub fn pin_thread_to_core(core_id: usize) -> bool {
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

/// Unrolled non-blocking write & flush loop on pre-warmed TLS stream with bounded timeout.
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

    while written < payload.len() {
        if Instant::now() >= deadline {
            return Err(anyhow::anyhow!(
                "fast_write timed out after {written}/{} bytes written (socket backpressure)",
                payload.len()
            ));
        }
        match Pin::new(&mut *stream).poll_write(&mut cx, &payload[written..]) {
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

    while Instant::now() < deadline {
        match Pin::new(&mut *stream).poll_flush(&mut cx) {
            Poll::Ready(Ok(())) => break,
            Poll::Ready(Err(e)) => return Err(anyhow::anyhow!("Flush failed: {e}")),
            Poll::Pending => {
                std::hint::spin_loop();
            }
        }
    }
    if Instant::now() >= deadline {
        return Err(anyhow::anyhow!("fast_flush timed out waiting for socket flush"));
    }
    let flush_complete = Instant::now();

    Ok((write_start, write_complete, flush_complete))
}

/// Drains the HTTP response from stream with a deadline.
pub async fn drain_http_response(
    stream: &mut TlsStream<TcpStream>,
    timeout: Duration,
) -> anyhow::Result<HttpResponse> {
    let mut parser = ResponseParser::new();
    let mut buf = [0u8; 4096];
    let deadline = Instant::now() + timeout;

    while Instant::now() < deadline {
        let read_future = async {
            use tokio::io::AsyncReadExt;
            stream.read(&mut buf).await
        };

        match tokio::time::timeout(Duration::from_millis(500), read_future).await {
            Ok(Ok(0)) => {
                return Err(anyhow::anyhow!("Connection closed by peer before full HTTP response"));
            }
            Ok(Ok(n)) => {
                parser.feed(&buf[..n]);
                if let Some(resp) = parser.try_parse()? {
                    return Ok(resp);
                }
            }
            Ok(Err(e)) => {
                return Err(anyhow::anyhow!("Read error from stream: {e}"));
            }
            Err(_) => {
                // Timeout on this individual chunk read, check overall deadline
                if Instant::now() >= deadline {
                    break;
                }
            }
        }
    }

    Err(anyhow::anyhow!("Timed out waiting for complete HTTP response"))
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
