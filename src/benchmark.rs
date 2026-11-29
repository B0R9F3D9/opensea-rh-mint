use crate::transport::execution::drain_http_response;
use crate::transport::socket::{connect_low_latency_tcp, create_tls_config, resolve_domain_ips};
use hdrhistogram::Histogram;
use rustls_pki_types::ServerName;
use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio_rustls::TlsConnector;

#[derive(Debug, Clone)]
pub struct BenchmarkStats {
    pub target_label: String,
    pub target_addr: SocketAddr,
    pub dns_duration: Duration,
    pub tcp_connect_duration: Duration,
    pub tls_handshake_duration: Duration,
    pub total_samples: u64,
    pub p50_us: u64,
    pub p90_us: u64,
    pub p95_us: u64,
    pub p99_us: u64,
    pub p999_us: u64,
    pub min_us: u64,
    pub max_us: u64,
    pub mean_us: f64,
    pub stddev_us: f64,
}

pub async fn benchmark_single_target(
    domain: &str,
    target_addr: SocketAddr,
    samples: u32,
    custom_label: Option<&str>,
    custom_path: &str,
    custom_probe: &str,
) -> anyhow::Result<BenchmarkStats> {
    let label = custom_label.unwrap_or(domain);
    println!("--------------------------------------------------------");
    println!("  🎯 Target: {label} ({target_addr})");

    // 1. TCP Connect
    let tcp_start = Instant::now();
    let tcp_stream = connect_low_latency_tcp(target_addr).await?;
    let tcp_duration = tcp_start.elapsed();
    println!(
        "    [1/3] TCP Connected with TCP_NODELAY in {:?}",
        tcp_duration
    );

    // 2. TLS Handshake with ALPN http/1.1
    let tls_config = create_tls_config()?;
    let connector = TlsConnector::from(tls_config);
    let server_name = ServerName::try_from(domain.to_string())
        .map_err(|e| anyhow::anyhow!("Invalid server name: {e}"))?;

    let tls_start = Instant::now();
    let mut tls_stream = connector.connect(server_name, tcp_stream).await?;
    let tls_duration = tls_start.elapsed();
    println!(
        "    [2/3] TLS 1.3 Handshake (ALPN http/1.1) in {:?}",
        tls_duration
    );

    // 3. Warm POST Round-Trips over persistent Keep-Alive connection
    println!("    [3/3] Executing {samples} warm HTTP POST round-trips...");
    let http_req = format!(
        "POST {custom_path} HTTP/1.1\r\n\
         Host: {domain}\r\n\
         User-Agent: {}\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Connection: keep-alive\r\n\
         \r\n\
         {custom_probe}",
        crate::transport::socket::BROWSER_USER_AGENT,
        custom_probe.len()
    )
    .into_bytes();

    let mut hist = Histogram::<u64>::new_with_bounds(1, 10_000_000, 3)
        .map_err(|e| anyhow::anyhow!("Histogram creation failed: {e}"))?;

    // Warm-up sample (not recorded in stats)
    let warm_start = Instant::now();
    tls_stream.write_all(&http_req).await?;
    tls_stream.flush().await?;
    let warm_resp = drain_http_response(&mut tls_stream, Duration::from_millis(800)).await;
    let warm_elapsed = warm_start.elapsed();

    match warm_resp {
        Ok(_) => {
            if warm_elapsed > Duration::from_millis(300) {
                println!(
                    "    ⚠️ Warm-up took {:?} (>300ms). Route is too slow for HFT, skipping target.",
                    warm_elapsed
                );
                anyhow::bail!("Route latency too high ({:?})", warm_elapsed);
            }
        }
        Err(e) => {
            println!("    ⚠️ Warm-up failed or timed out ({e}), skipping target.");
            anyhow::bail!("Warm-up failed: {e}");
        }
    }

    let mut consecutive_slow = 0;

    for i in 1..=samples {
        let sample_start = Instant::now();
        tls_stream.write_all(&http_req).await?;
        tls_stream.flush().await?;

        // 600ms fast timeout per sample: HFT paths taking >600ms are non-viable
        let resp = match drain_http_response(&mut tls_stream, Duration::from_millis(600)).await {
            Ok(r) => r,
            Err(e) => {
                consecutive_slow += 1;
                tracing::warn!("Timeout/error on sample {i}: {e}");
                if consecutive_slow >= 2 {
                    println!(
                        "\n    ⚠️ Route timed out on consecutive samples. Skipping remaining {} samples to save time.",
                        samples - i
                    );
                    break;
                }
                continue;
            }
        };

        let rtt_us = sample_start.elapsed().as_micros() as u64;

        if rtt_us > 150_000 {
            consecutive_slow += 1;
            if consecutive_slow >= 2 {
                println!(
                    "\n    ⚠️ Route consistently slow (>150ms for 2 samples). Skipping remaining {} samples to save time.",
                    samples - i
                );
                let _ = hist.record(rtt_us);
                break;
            }
        } else {
            consecutive_slow = 0;
        }

        if resp.status_code != 200 {
            tracing::warn!("Non-200 HTTP response on sample {i}: {}", resp.status_code);
        }

        let _ = hist.record(rtt_us);

        if i % 50 == 0 || i == samples {
            print!("\r      Progress: {i}/{samples} samples completed...");
            use std::io::Write;
            let _ = std::io::stdout().flush();
        }
    }
    println!();

    if hist.is_empty() {
        anyhow::bail!("No valid samples collected for {label}");
    }

    Ok(BenchmarkStats {
        target_label: format!("{label} ({target_addr})"),
        target_addr,
        dns_duration: Duration::ZERO,
        tcp_connect_duration: tcp_duration,
        tls_handshake_duration: tls_duration,
        total_samples: hist.len(),
        p50_us: hist.value_at_quantile(0.50),
        p90_us: hist.value_at_quantile(0.90),
        p95_us: hist.value_at_quantile(0.95),
        p99_us: hist.value_at_quantile(0.99),
        p999_us: hist.value_at_quantile(0.999),
        min_us: hist.min(),
        max_us: hist.max(),
        mean_us: hist.mean(),
        stddev_us: hist.stdev(),
    })
}

pub async fn run_multi_route_benchmark(
    sequencer_domain: &str,
    sequencer_port: u16,
    samples_per_route: u32,
    provider_rpc_url: Option<&str>,
) -> anyhow::Result<Vec<BenchmarkStats>> {
    println!("\n========================================================");
    println!("🚀 MULTI-ROUTE INGRESS BENCHMARK SUITE");
    println!("  Sequencer Domain: {sequencer_domain}:{sequencer_port}");
    println!("  Samples Per Route: {samples_per_route}");
    println!(
        "  Probe: Warm JSON-RPC RTT (eth_sendRawTransaction 0x00 payload over Keep-Alive TLS channel)"
    );
    println!("========================================================");

    // 1. Resolve all Sequencer Ingress IPs
    let dns_start = Instant::now();
    let sequencer_ips = resolve_domain_ips(sequencer_domain, sequencer_port).await?;
    let dns_dur = dns_start.elapsed();

    println!(
        "  DNS resolved {} IPv4 IP(s) for {sequencer_domain} in {:?}:",
        sequencer_ips.len(),
        dns_dur
    );
    for (idx, ip) in sequencer_ips.iter().enumerate() {
        println!("    [{idx}] {ip}");
    }

    let mut all_stats = Vec::new();

    // 2. Benchmark each resolved Sequencer Ingress IP
    for (idx, &ip) in sequencer_ips.iter().enumerate() {
        let label = format!("Sequencer Ingress IP #{}", idx + 1);
        match benchmark_single_target(
            sequencer_domain,
            ip,
            samples_per_route,
            Some(&label),
            "/",
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"eth_sendRawTransaction\",\"params\":[\"0x00\"]}",
        ).await {
            Ok(mut stats) => {
                stats.dns_duration = dns_dur;
                all_stats.push(stats);
            }
            Err(e) => {
                println!("    ⚠️ Skipping target {label} ({ip}): {e}");
            }
        }
    }

    // 3. Optional: Benchmark Provider RPC across all its resolved IPs symmetrically
    if let Some(rpc_url_str) = provider_rpc_url
        && let Ok(url) = url::Url::parse(rpc_url_str)
    {
        let host = url.host_str().unwrap_or("");
        let port = url.port_or_known_default().unwrap_or(443);
        let path = if url.path().is_empty() {
            "/"
        } else {
            url.path()
        };

        println!("\n  🌐 Benchmarking Provider RPC: {rpc_url_str}");
        match resolve_domain_ips(host, port).await {
            Ok(rpc_ips) => {
                println!(
                    "  DNS resolved {} IPv4 IP(s) for Provider RPC {host}:",
                    rpc_ips.len()
                );
                for (idx, &ip) in rpc_ips.iter().enumerate() {
                    let label = if rpc_ips.len() > 1 {
                        format!("Provider RPC IP #{}", idx + 1)
                    } else {
                        "Provider RPC".to_string()
                    };
                    match benchmark_single_target(
                            host,
                            ip,
                            samples_per_route,
                            Some(&label),
                            path,
                            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"eth_sendRawTransaction\",\"params\":[\"0x00\"]}",
                        ).await {
                            Ok(rpc_stats) => all_stats.push(rpc_stats),
                            Err(e) => {
                                println!("    ⚠️ Skipping target {label} ({ip}): {e}");
                            }
                        }
                }
            }
            Err(e) => {
                println!("  ⚠️ Failed to resolve Provider RPC {host}: {e}");
            }
        }
    }

    if !all_stats.is_empty() {
        print_comparative_table(&all_stats);
        print_ingress_recommendation(&all_stats);
    } else {
        println!("⚠️ No targets succeeded benchmark.");
    }
    Ok(all_stats)
}

pub async fn run_warm_ingress_benchmark(
    sequencer_domain: &str,
    sequencer_port: u16,
    samples: u32,
) -> anyhow::Result<()> {
    run_multi_route_benchmark(sequencer_domain, sequencer_port, samples, None).await?;
    Ok(())
}

pub fn print_ingress_recommendation(stats_list: &[BenchmarkStats]) {
    let mut ingress: Vec<&BenchmarkStats> = stats_list
        .iter()
        .filter(|s| s.target_label.starts_with("Sequencer Ingress"))
        .collect();
    if ingress.is_empty() {
        ingress = stats_list.iter().collect();
    }
    ingress.sort_by_key(|s| s.p50_us);

    println!("🎯 RECOMMENDED DUAL-FIRE CONFIG (lowest p50, then p99):");
    let best = ingress[0];
    println!(
        "  [network] selected_ingress_ip = \"{}\"   # p50 {:.3}ms / p99 {:.3}ms",
        best.target_addr,
        best.p50_us as f64 / 1000.0,
        best.p99_us as f64 / 1000.0
    );

    match ingress
        .iter()
        .skip(1)
        .find(|s| s.target_addr != best.target_addr)
    {
        Some(second) => {
            println!(
                "  [network] fallback_ingress_ip = \"{}\"   # p50 {:.3}ms / p99 {:.3}ms",
                second.target_addr,
                second.p50_us as f64 / 1000.0,
                second.p99_us as f64 / 1000.0
            );
            if second.p50_us.saturating_sub(best.p50_us) < 200 {
                println!(
                    "  ⚠️ Both routes are within 0.2ms at p50 — they may share the same Envoy/AZ. Benchmark from each physical AZ ID before trusting the split."
                );
            }
        }
        None => {
            println!(
                "  [network] fallback_ingress_ip = \"\"   # only one distinct ingress IP resolved"
            );
            println!(
                "  ⚠️ Dual-Fire cannot be split. Resolve additional IPs or deploy in the AZ that owns the fastest one."
            );
        }
    }
    println!();
}

pub fn print_comparative_table(stats_list: &[BenchmarkStats]) {
    let col1_width = stats_list
        .iter()
        .map(|s| s.target_label.len())
        .max()
        .unwrap_or(34)
        .max("Target Route".len());

    let dash1 = "─".repeat(col1_width + 2);

    println!("\n📊 COMPARATIVE INGRESS LATENCY SUMMARY (Keep-Alive HTTP POST)");
    println!("┌{dash1}┬──────────┬──────────┬──────────┬──────────┬──────────┐");
    println!(
        "│ {:<col1_width$} │ p50 (ms) │ p90 (ms) │ p99 (ms) │ Min (ms) │ StdDev   │",
        "Target Route"
    );
    println!("├{dash1}┼──────────┼──────────┼──────────┼──────────┼──────────┤");
    for s in stats_list {
        println!(
            "│ {:<col1_width$} │ {:>8.3} │ {:>8.3} │ {:>8.3} │ {:>8.3} │ {:>6.2}ms │",
            s.target_label,
            s.p50_us as f64 / 1000.0,
            s.p90_us as f64 / 1000.0,
            s.p99_us as f64 / 1000.0,
            s.min_us as f64 / 1000.0,
            s.stddev_us / 1000.0
        );
    }
    println!("└{dash1}┴──────────┴──────────┴──────────┴──────────┴──────────┘\n");
}
