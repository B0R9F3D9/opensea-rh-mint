use rustls_pki_types::ServerName;
use socket2::SockRef;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;

pub fn create_tls_config() -> anyhow::Result<Arc<rustls::ClientConfig>> {
    let mut root_store = rustls::RootCertStore::empty();
    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

    let mut config = rustls::ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth();

    // Critical: Force ALPN to HTTP/1.1 to prevent Envoy from negotiating HTTP/2
    config.alpn_protocols = vec![b"http/1.1".to_vec()];

    Ok(Arc::new(config))
}

pub const BROWSER_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36";

pub async fn connect_low_latency_tcp(addr: SocketAddr) -> anyhow::Result<TcpStream> {
    let tcp_stream = TcpStream::connect(addr).await?;
    let sock = SockRef::from(&tcp_stream);
    sock.set_nodelay(true)?;

    // Sockets in the hot path live for ~5s. A 1s keepalive fired probes exactly
    // at T-2s and T-1s, adding pointless traffic right before the trigger.
    // 15s keeps the probe strictly off the critical window.
    let keepalive = socket2::TcpKeepalive::new()
        .with_time(std::time::Duration::from_secs(15))
        .with_interval(std::time::Duration::from_secs(5));
    #[cfg(target_os = "linux")]
    let keepalive = keepalive.with_retries(3);
    let _ = sock.set_tcp_keepalive(&keepalive);

    // macOS has no MSG_NOSIGNAL; suppress SIGPIPE on the socket itself.
    #[cfg(any(target_os = "macos", target_os = "ios"))]
    unsafe {
        use std::os::fd::AsRawFd;
        let val: libc::c_int = 1;
        libc::setsockopt(
            tcp_stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_NOSIGPIPE,
            &val as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
    }

    #[cfg(target_os = "linux")]
    unsafe {
        use std::os::fd::AsRawFd;
        let fd = tcp_stream.as_raw_fd();
        let val: libc::c_int = 1;
        libc::setsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_QUICKACK,
            &val as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );

        // Busy poll socket in microseconds (50 us polling network queue by NIC/kernel)
        let busy_poll_us: libc::c_int = 50;
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_BUSY_POLL,
            &busy_poll_us as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );

        // Minimize buffering of unsent data to reduce latency
        let notsent_lowat: libc::c_uint = 16384;
        libc::setsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_NOTSENT_LOWAT,
            &notsent_lowat as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::c_uint>() as libc::socklen_t,
        );
    }

    let _ = sock.set_send_buffer_size(128 * 1024);
    let _ = sock.set_recv_buffer_size(128 * 1024);
    Ok(tcp_stream)
}

pub async fn connect_tls_to_addr(
    domain: &str,
    target_addr: SocketAddr,
    tls_config: Arc<rustls::ClientConfig>,
) -> anyhow::Result<TlsStream<TcpStream>> {
    let server_name = ServerName::try_from(domain.to_string())
        .map_err(|e| anyhow::anyhow!("Invalid DNS server name '{domain}': {e}"))?;

    let tcp_stream = connect_low_latency_tcp(target_addr).await?;
    let connector = TlsConnector::from(tls_config);
    let tls_stream = connector
        .connect(server_name, tcp_stream)
        .await
        .map_err(|e| anyhow::anyhow!("TLS handshake failed with {domain} ({target_addr}): {e}"))?;

    Ok(tls_stream)
}

pub async fn connect_tls(
    domain: &str,
    port: u16,
    tls_config: Arc<rustls::ClientConfig>,
) -> anyhow::Result<TlsStream<TcpStream>> {
    let addrs = resolve_domain_ips(domain, port).await?;
    if addrs.is_empty() {
        return Err(anyhow::anyhow!("No IP addresses found for {domain}"));
    }
    connect_tls_to_addr(domain, addrs[0], tls_config).await
}

pub async fn resolve_domain_ips(domain: &str, port: u16) -> anyhow::Result<Vec<SocketAddr>> {
    let addr_str = format!("{domain}:{port}");
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host(&addr_str)
        .await
        .map_err(|e| anyhow::anyhow!("DNS resolution failed for '{addr_str}': {e}"))?
        .filter(|addr| addr.is_ipv4())
        .collect();
    if addrs.is_empty() {
        return Err(anyhow::anyhow!("No IPv4 addresses found for '{addr_str}'"));
    }
    Ok(addrs)
}

/// Resolves an explicitly pinned ingress endpoint (canonicalized to `ip:443`
/// when the port is omitted) or falls back to the first DNS A record.
pub async fn resolve_pinned_or_dns(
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
    let ips = resolve_domain_ips(domain, 443).await?;
    let addr = ips
        .first()
        .copied()
        .ok_or_else(|| anyhow::anyhow!("No IP resolved for domain '{domain}'"))?;
    Ok((addr.to_string(), addr))
}
