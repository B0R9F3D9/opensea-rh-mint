use rustls_pki_types::ServerName;
use socket2::SockRef;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;
use tokio_rustls::TlsConnector;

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

pub async fn connect_low_latency_tcp(addr: SocketAddr) -> anyhow::Result<TcpStream> {
    let tcp_stream = TcpStream::connect(addr).await?;
    let sock = SockRef::from(&tcp_stream);
    sock.set_nodelay(true)?;
    sock.set_keepalive(true)?;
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
