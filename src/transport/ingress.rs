#![deny(clippy::print_stdout, clippy::print_stderr)]
#![allow(clippy::inline_always)] // bounded spin loops: inlining is the point

//! Sequencer ingress: endpoint resolution, TCP/TLS setup, and the hot-path
//! write/read primitives.
//!
//! Everything below is reachable through two types:
//! - [`Endpoint`] — resolving a pinned/DNS address, building the TLS config and
//!   opening an [`Ingress`].
//! - [`Ingress`] — one warm TLS connection: pre-encrypt, raw send, classic
//!   state-machine write, and HTTP response drain.

use crate::transport::prepared_tls::{
    self, MAX_SINGLE_RECORD_PLAINTEXT, PreEncryptOutcome, PreparedRecord,
};
use crate::transport::response::{HttpResponse, ResponseParser};
use rustls::ProtocolVersion;
use rustls::pki_types::ServerName;
use socket2::SockRef;
use std::io::Write;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::AsyncWrite;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;

/// `(write_start, write_complete, flush_complete)` captured on the fire path.
pub(crate) type FireTimings = (Instant, Instant, Instant);

/// One complete HTTP response plus the instant its first byte arrived.
#[derive(Debug)]
pub(crate) struct Reply {
    pub response: HttpResponse,
    pub first_byte_at: Instant,
}

/// Stateless factory for transports: resolution, TLS configuration, dialing.
#[derive(Debug)]
pub(crate) struct Endpoint;

impl Endpoint {
    /// rustls client config with ALPN `http/1.1` and browser TLS fingerprints.
    pub(crate) fn tls_config() -> anyhow::Result<Arc<rustls::ClientConfig>> {
        let root_store =
            rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let provider = rustls::crypto::ring::default_provider();
        let mut config = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])?
            .with_root_certificates(root_store)
            .with_no_client_auth();
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(Arc::new(config))
    }

    /// Resolves an explicitly pinned ingress endpoint (canonicalized to `ip:443`
    /// when the port is omitted) or falls back to the first DNS A record.
    pub(crate) async fn resolve(
        domain: &str,
        pinned: Option<&str>,
    ) -> anyhow::Result<(String, SocketAddr)> {
        if let Some(raw) = pinned
            && let Some(normalized) = crate::config::normalize_ingress_endpoint(raw)
        {
            if let Ok(addr) = normalized.parse::<SocketAddr>() {
                return Ok((normalized, addr));
            }
            tracing::warn!("Pinned ingress '{raw}' is not an ip:port; falling back to DNS");
        }
        let ips = Self::resolve_all(domain, 443).await?;
        let addr = ips
            .first()
            .copied()
            .ok_or_else(|| anyhow::anyhow!("No IPv4 addresses found for '{domain}:443'"))?;
        Ok((addr.to_string(), addr))
    }

    /// All IPv4 A records for `domain:port`.
    pub(crate) async fn resolve_all(domain: &str, port: u16) -> anyhow::Result<Vec<SocketAddr>> {
        let addr_str = format!("{domain}:{port}");
        let addrs: Vec<SocketAddr> = tokio::net::lookup_host(&addr_str)
            .await
            .map_err(|e| anyhow::anyhow!("DNS resolution failed for '{addr_str}': {e}"))?
            .filter(std::net::SocketAddr::is_ipv4)
            .collect();
        if addrs.is_empty() {
            return Err(anyhow::anyhow!("No IPv4 addresses found for '{addr_str}'"));
        }
        Ok(addrs)
    }

    /// Opens a low-latency TCP connection and completes the TLS handshake.
    pub(crate) async fn connect(
        domain: &str,
        target_addr: SocketAddr,
        tls_config: Arc<rustls::ClientConfig>,
    ) -> anyhow::Result<Ingress> {
        let server_name = ServerName::try_from(domain.to_string())
            .map_err(|e| anyhow::anyhow!("Invalid DNS server name '{domain}': {e}"))?;
        let tcp_stream = Self::tcp(target_addr).await?;
        let connector = TlsConnector::from(tls_config);
        let stream = connector
            .connect(server_name, tcp_stream)
            .await
            .map_err(|e| {
                anyhow::anyhow!("TLS handshake failed with {domain} ({target_addr}): {e}")
            })?;
        Ok(Ingress { stream })
    }

    /// TCP with `TCP_NODELAY`, 15s keepalive, Linux busy-poll/quickack and a
    /// 128 KiB buffer pair. The 15s keepalive deliberately stays off the
    /// T-2s..T fire window.
    pub(crate) async fn tcp(addr: SocketAddr) -> anyhow::Result<TcpStream> {
        let tcp_stream = TcpStream::connect(addr).await?;
        let sock = SockRef::from(&tcp_stream);
        sock.set_nodelay(true)?;

        let keepalive = socket2::TcpKeepalive::new()
            .with_time(Duration::from_secs(15))
            .with_interval(Duration::from_secs(5));
        #[cfg(target_os = "linux")]
        let keepalive = keepalive.with_retries(3);
        let _ = sock.set_tcp_keepalive(&keepalive);

        // macOS has no MSG_NOSIGNAL; suppress SIGPIPE on the socket itself.
        #[cfg(any(target_os = "macos", target_os = "ios"))]
        // SAFETY: `as_raw_fd()` yields a live socket for the lifetime of
        // `tcp_stream`; the option value and its length match `setsockopt`'s
        // contract for `SO_NOSIGPIPE`.
        unsafe {
            use std::os::fd::AsRawFd;
            let val: libc::c_int = 1;
            libc::setsockopt(
                tcp_stream.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_NOSIGPIPE,
                (&raw const val).cast::<libc::c_void>(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }

        #[cfg(target_os = "linux")]
        // SAFETY: `as_raw_fd()` yields a live socket for the lifetime of
        // `tcp_stream`; every `setsockopt` call passes a pointer to an
        // initialized value together with its exact size.
        unsafe {
            use std::os::fd::AsRawFd;
            let fd = tcp_stream.as_raw_fd();
            let val: libc::c_int = 1;
            libc::setsockopt(
                fd,
                libc::IPPROTO_TCP,
                libc::TCP_QUICKACK,
                (&raw const val).cast::<libc::c_void>(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );

            // Busy-poll the NIC queue for 50us instead of waiting for an IRQ.
            let busy_poll_us: libc::c_int = 50;
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_BUSY_POLL,
                (&raw const busy_poll_us).cast::<libc::c_void>(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );

            let notsent_lowat: libc::c_uint = 16384;
            libc::setsockopt(
                fd,
                libc::IPPROTO_TCP,
                libc::TCP_NOTSENT_LOWAT,
                (&raw const notsent_lowat).cast::<libc::c_void>(),
                std::mem::size_of::<libc::c_uint>() as libc::socklen_t,
            );
        }

        let _ = sock.set_send_buffer_size(128 * 1024);
        let _ = sock.set_recv_buffer_size(128 * 1024);
        Ok(tcp_stream)
    }
}

/// One warm TLS 1.3 connection to a sequencer ingress IP.
#[derive(Debug)]
pub(crate) struct Ingress {
    stream: TlsStream<TcpStream>,
}

impl Ingress {
    /// Wraps an already-handshaked TLS stream (benchmark timing paths).
    pub(crate) fn from_stream(stream: TlsStream<TcpStream>) -> Self {
        Self { stream }
    }

    /// Sends the `eth_sendRawTransaction "0x00"` probe and drains the reply, so
    /// calibration and the production race share one socket lifecycle.
    pub(crate) async fn warm(&mut self, domain: &str) -> anyhow::Result<HttpResponse> {
        let payload = crate::signer::format_raw_json_rpc_post(
            domain,
            "{\"jsonrpc\":\"2.0\",\"id\":999,\"method\":\"eth_sendRawTransaction\",\"params\":[\"0x00\"]}",
        );
        self.send_classic(&payload, Duration::from_millis(500))?;
        Ok(self.receive(Duration::from_secs(2)).await?.response)
    }

    /// Encrypts `payload` into a single TLS 1.3 application-data record on the
    /// cold path, so firing costs zero crypto and zero allocation.
    ///
    /// Only failures after `rustls` buffered plaintext poison the stream; every
    /// precondition failure leaves it untouched and returns `Fallback`.
    pub(crate) fn preencrypt(&mut self, payload: &[u8]) -> PreEncryptOutcome {
        let (_, conn) = self.stream.get_mut();

        if payload.len() > MAX_SINGLE_RECORD_PLAINTEXT {
            return PreEncryptOutcome::Fallback(
                "payload exceeds the single-record pre-encryption limit",
            );
        }
        if conn.is_handshaking() {
            return PreEncryptOutcome::Fallback("TLS handshake still in progress");
        }
        if conn.protocol_version() != Some(ProtocolVersion::TLSv1_3) {
            return PreEncryptOutcome::Fallback("negotiated protocol is not TLS 1.3");
        }
        // Control frames (KeyUpdate, alerts) would be interleaved with the
        // payload record; the state machine sequences them correctly.
        if conn.wants_write() {
            return PreEncryptOutcome::Fallback("pending outbound TLS control frame");
        }

        if let Err(e) = conn.writer().write_all(payload) {
            return PreEncryptOutcome::Poisoned(anyhow::anyhow!(
                "TLS plaintext buffering failed (stream poisoned): {e}"
            ));
        }

        let mut bytes = Vec::with_capacity(payload.len() + 64);
        while conn.wants_write() {
            if let Err(e) = conn.write_tls(&mut bytes) {
                return PreEncryptOutcome::Poisoned(anyhow::anyhow!(
                    "TLS record encryption failed (stream poisoned): {e}"
                ));
            }
        }

        if let Err(e) = prepared_tls::validate_single_record(&bytes, payload.len()) {
            return PreEncryptOutcome::Poisoned(e);
        }

        PreEncryptOutcome::Ready(PreparedRecord { bytes })
    }

    /// Single-syscall write path for a pre-encrypted TLS record.
    ///
    /// `MSG_DONTWAIT | MSG_NOSIGNAL` on Linux keeps the loop non-blocking and
    /// signal-free; back-pressure spins with a deadline check every 512 turns.
    pub(crate) fn send_raw(
        &mut self,
        buf: &[u8],
        deadline: Instant,
    ) -> anyhow::Result<(Instant, Instant)> {
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            let fd = self.stream.get_ref().0.as_raw_fd();
            let start = Instant::now();
            let mut written = 0usize;
            let mut spins: u32 = 0;

            while written < buf.len() {
                // SAFETY: `fd` is a live connected socket owned by `self`, and
                // `buf[written..]` is a valid slice of exactly
                // `buf.len() - written` initialized bytes.
                let n = unsafe {
                    libc::send(
                        fd,
                        buf[written..].as_ptr().cast::<libc::c_void>(),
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
                        if spins.trailing_zeros() >= 9 && Instant::now() >= deadline {
                            return Err(anyhow::anyhow!(
                                "raw_send timed out after {written}/{} bytes (socket backpressure)",
                                buf.len()
                            ));
                        }
                        spins = spins.wrapping_add(1);
                        std::hint::spin_loop();
                    }
                    std::io::ErrorKind::Interrupted => {}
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

        #[cfg(not(unix))]
        {
            let _ = (buf, deadline);
            Err(anyhow::anyhow!(
                "raw_send requires unix sockets; use send_classic"
            ))
        }
    }

    /// Unrolled non-blocking write & flush on the pre-warmed TLS stream.
    /// Deadline checks run every 512 iterations to keep the vDSO clock off the
    /// hot spin.
    #[inline(always)]
    pub(crate) fn send_classic(
        &mut self,
        payload: &[u8],
        timeout: Duration,
    ) -> anyhow::Result<FireTimings> {
        let deadline = Instant::now() + timeout;
        let waker = futures_util::task::noop_waker();
        let mut cx = Context::from_waker(&waker);

        let write_start = Instant::now();
        let mut written = 0;
        let mut loop_count: u32 = 0;

        while written < payload.len() {
            if loop_count.trailing_zeros() >= 9 && Instant::now() >= deadline {
                return Err(anyhow::anyhow!(
                    "fast_write timed out after {written}/{} bytes written (socket backpressure)",
                    payload.len()
                ));
            }
            loop_count = loop_count.wrapping_add(1);

            match Pin::new(&mut self.stream).poll_write(&mut cx, &payload[written..]) {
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
            match Pin::new(&mut self.stream).poll_flush(&mut cx) {
                Poll::Ready(Ok(())) => break,
                Poll::Ready(Err(e)) => return Err(anyhow::anyhow!("Flush failed: {e}")),
                Poll::Pending => {
                    std::hint::spin_loop();
                }
            }
            if loop_count.trailing_zeros() >= 9 && Instant::now() >= deadline {
                return Err(anyhow::anyhow!(
                    "fast_flush timed out waiting for socket flush"
                ));
            }
            loop_count = loop_count.wrapping_add(1);
        }
        let flush_complete = Instant::now();

        Ok((write_start, write_complete, flush_complete))
    }

    /// Drains one complete HTTP/1.1 response, recording the first-byte instant
    /// used by the pre-staging A/B test.
    pub(crate) async fn receive(&mut self, timeout: Duration) -> anyhow::Result<Reply> {
        use tokio::io::AsyncReadExt;

        tokio::time::timeout(timeout, async {
            let mut parser = ResponseParser::new();
            let mut buf = [0u8; 4096];
            let mut first_byte_at: Option<Instant> = None;

            loop {
                let n = self
                    .stream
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
                if let Some(response) = parser.try_parse()? {
                    return Ok(Reply {
                        response,
                        first_byte_at: first_byte_at.unwrap_or(now),
                    });
                }
            }
        })
        .await
        .map_err(|_| anyhow::anyhow!("Timed out waiting for complete HTTP response"))?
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
