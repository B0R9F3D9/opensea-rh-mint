//! Zero-gas A/B test of last-byte TLS pre-staging.

use crate::config::Config;
use crate::transport::{Endpoint, Ingress, PreEncryptOutcome};
use hdrhistogram::Histogram;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Synchronously spins to `target_unix_ns` and sends either the whole TLS 1.3
/// record or a pre-staged prefix + final byte. Returns the instant the final
/// byte push started (the fair A/B measurement origin).
#[cfg(unix)]
fn arm_and_send(
    ingress: &mut crate::transport::Ingress,
    prepared: &crate::transport::PreparedRecord,
    target_unix_ns: u64,
    lead_ms: u64,
    spin_lead_ms: u64,
    core_id: usize,
) -> anyhow::Result<Instant> {
    crate::runtime::pin_thread_to_core(core_id);

    let now_ns = crate::runtime::unix_now_ns();
    let target_instant =
        Instant::now() + Duration::from_nanos(target_unix_ns.saturating_sub(now_ns));

    let spin_precision = Duration::from_millis(spin_lead_ms.max(1));
    let can_prestage = lead_ms > 0
        && target_instant
            > Instant::now() + Duration::from_millis(lead_ms) + Duration::from_millis(2);

    if can_prestage {
        let prestage_instant = target_instant
            .checked_sub(Duration::from_millis(lead_ms))
            .unwrap_or(target_instant);
        // Prefix accuracy is not critical; never sleep between the prefix and
        // the last byte, or a nanosleep overshoot misses T.
        crate::runtime::sleep_then_spin_until(prestage_instant, Duration::from_millis(2));
        let (prefix, last_byte) = prepared.split_last_byte();
        ingress.send_raw(prefix, Instant::now() + Duration::from_millis(200))?;
        crate::runtime::sleep_then_spin_until(target_instant, spin_precision);
        let final_send_start = Instant::now();
        ingress.send_raw(last_byte, Instant::now() + Duration::from_millis(500))?;
        Ok(final_send_start)
    } else {
        crate::runtime::sleep_then_spin_until(target_instant, spin_precision);
        let final_send_start = Instant::now();
        ingress.send_raw(&prepared.bytes, Instant::now() + Duration::from_millis(500))?;
        Ok(final_send_start)
    }
}

/// Zero-gas A/B test of last-byte TLS pre-staging against the live Envoy.
///
/// Both arms use the same pre-encrypted TLS 1.3 record and differ only in TCP
/// fragmentation: the "full" arm pushes the record at the target instant, the
/// "staged" arm pushes all but the final AEAD byte `lead_ms` earlier.
pub(crate) async fn calibrate_prestage(
    config_path: &Path,
    lead_ms: u64,
    pairs: usize,
    offset_ms: i64,
) -> anyhow::Result<()> {
    println!("\n========================================================");
    println!("🧪 TLS PRE-STAGING A/B TEST (ZERO GAS)");
    println!("  Config: {}", config_path.display());
    println!("  Lead: {lead_ms} ms | Pairs: {pairs} | Offset: {offset_ms:+} ms");
    println!("  Probe: eth_sendRawTransaction(\"0x00\") — rejected at the RPC layer");
    println!("========================================================");

    if pairs == 0 {
        anyhow::bail!("--pairs must be >= 1");
    }

    let cfg = crate::config::Config::load(config_path)?;
    crate::runtime::lock_process_memory();

    let tls_config = crate::transport::Endpoint::tls_config()?;
    let (ingress, addr) = crate::transport::Endpoint::resolve(
        &cfg.network.sequencer_domain,
        cfg.network.selected_ingress_ip.as_deref(),
    )
    .await?;

    let body = "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"eth_sendRawTransaction\",\"params\":[\"0x00\"]}";
    let payload = crate::signer::format_raw_json_rpc_post(&cfg.network.sequencer_domain, body);

    println!("  Ingress: {ingress} ({addr})");
    let mut stream = crate::transport::Endpoint::connect(
        &cfg.network.sequencer_domain,
        addr,
        Arc::clone(&tls_config),
    )
    .await?;

    // Warm the connection and validate that the probe gets a response at all.
    stream.send_classic(&payload, Duration::from_millis(500))?;
    stream
        .receive(Duration::from_secs(2))
        .await
        .map_err(|e| anyhow::anyhow!("Warm-up probe failed: {e}"))?;
    println!("  ✅ Connection warm; starting interleaved A/B schedule...\n");

    let mut full_hist = Histogram::<u64>::new_with_bounds(1, 10_000_000, 3)?;
    let mut staged_hist = Histogram::<u64>::new_with_bounds(1, 10_000_000, 3)?;
    let mut full_failures = 0usize;
    let mut staged_failures = 0usize;

    let arm_ctx = PrestageArm {
        cfg: &cfg,
        tls: Arc::clone(&tls_config),
        addr,
        payload: &payload,
        lead_ms,
    };

    for pair in 0..pairs {
        let base_second = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() + 3;
        // Alternate which arm gets the first second of the pair so a monotonic
        // ingress trend cannot systematically favour one arm.
        let staged_first = pair % 2 == 1;

        for arm in 0..2u64 {
            let staged = if arm == 0 {
                staged_first
            } else {
                !staged_first
            };
            let target_second = base_second + arm;
            let target_unix_ns = (i128::from(target_second) * 1_000_000_000
                + i128::from(offset_ms) * 1_000_000) as u64;

            match arm_ctx.run(&mut stream, staged, target_unix_ns).await? {
                Ok(rtt_us) => {
                    let _ = if staged {
                        staged_hist.record(rtt_us)
                    } else {
                        full_hist.record(rtt_us)
                    };
                    print!(
                        "\r  Pair {:>3}/{pairs}  {} arm RTT: {:>6.2} ms   ",
                        pair + 1,
                        if staged { "staged" } else { "full  " },
                        rtt_us as f64 / 1000.0
                    );
                    let _ = std::io::stdout().flush();
                }
                Err(reason) => {
                    println!(
                        "\n  ⚠️ {} arm {reason}",
                        if staged { "staged" } else { "full" }
                    );
                    if staged {
                        staged_failures += 1;
                    } else {
                        full_failures += 1;
                    }
                }
            }
        }
    }
    println!("\n");

    print_prestage_report(
        &full_hist,
        &staged_hist,
        full_failures,
        staged_failures,
        lead_ms,
    );
    Ok(())
}

struct PrestageArm<'a> {
    cfg: &'a Config,
    tls: Arc<rustls::ClientConfig>,
    addr: std::net::SocketAddr,
    payload: &'a [u8],
    lead_ms: u64,
}

impl PrestageArm<'_> {
    /// Drops the (possibly desynchronized) stream and re-warms a fresh one.
    async fn reconnect(&self, stream: &mut Ingress) -> anyhow::Result<()> {
        *stream = Endpoint::connect(
            &self.cfg.network.sequencer_domain,
            self.addr,
            Arc::clone(&self.tls),
        )
        .await?;
        let _ = stream.warm(&self.cfg.network.sequencer_domain).await;
        Ok(())
    }

    /// Fires one arm at `target_unix_ns` and returns its RTT to first byte.
    async fn run(
        &self,
        stream: &mut Ingress,
        staged: bool,
        target_unix_ns: u64,
    ) -> anyhow::Result<Result<u64, String>> {
        // Re-encrypt with a fresh TLS record sequence number ~200ms early.
        let prep_at = target_unix_ns.saturating_sub(200_000_000);
        let now_ns = crate::runtime::unix_now_ns();
        if prep_at > now_ns {
            tokio::time::sleep(Duration::from_nanos(prep_at - now_ns)).await;
        }

        let prepared = match stream.preencrypt(self.payload) {
            PreEncryptOutcome::Ready(record) => record,
            PreEncryptOutcome::Fallback(reason) => {
                anyhow::bail!("Pre-staging requires a clean single TLS 1.3 record: {reason}")
            }
            PreEncryptOutcome::Poisoned(e) => {
                self.reconnect(stream).await?;
                return Ok(Err(format!("pre-encrypt failed ({e})")));
            }
        };

        // Leave 15ms for the scoped thread to spawn/pin, plus the lead.
        let spin_lead_ms = if staged { self.lead_ms + 15 } else { 15 };
        let arm_start_ns = target_unix_ns.saturating_sub(spin_lead_ms * 1_000_000);
        let now_ns = crate::runtime::unix_now_ns();
        if arm_start_ns > now_ns {
            tokio::time::sleep(Duration::from_nanos(arm_start_ns - now_ns)).await;
        }

        let core_id = self.cfg.timing.primary_core_id;
        let spin_lead_ms = self.cfg.timing.spin_lead_time_ms;
        let staged_lead = if staged { self.lead_ms } else { 0 };
        let send_result = std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    arm_and_send(
                        stream,
                        &prepared,
                        target_unix_ns,
                        staged_lead,
                        spin_lead_ms,
                        core_id,
                    )
                })
                .join()
        })
        .map_err(|_| anyhow::anyhow!("pre-stage arm thread panicked"))?;

        let final_send_start = match send_result {
            Ok(start) => start,
            Err(e) => {
                self.reconnect(stream).await?;
                return Ok(Err(format!("send failed: {e}")));
            }
        };

        match stream.receive(Duration::from_secs(2)).await {
            Ok(reply) => Ok(Ok(reply
                .first_byte_at
                .saturating_duration_since(final_send_start)
                .as_micros() as u64)),
            Err(e) => {
                self.reconnect(stream).await?;
                Ok(Err(format!("response failed: {e}")))
            }
        }
    }
}

fn print_prestage_report(
    full: &Histogram<u64>,
    staged: &Histogram<u64>,
    full_failures: usize,
    staged_failures: usize,
    lead_ms: u64,
) {
    let fmt = |h: &Histogram<u64>, q: f64| h.value_at_quantile(q) as f64 / 1000.0;
    println!("📊 PRE-STAGING A/B RESULT (time from final byte to first response byte)");
    println!("┌─────────────┬────────┬──────────┬──────────┬──────────┬──────────┐");
    println!("│ Arm         │ N      │ p50      │ p90      │ p99      │ Failures │");
    println!("├─────────────┼────────┼──────────┼──────────┼──────────┼──────────┤");
    println!(
        "│ Full record │ {:<6} │ {:>6.2}ms │ {:>6.2}ms │ {:>6.2}ms │ {:<8} │",
        full.len(),
        fmt(full, 0.50),
        fmt(full, 0.90),
        fmt(full, 0.99),
        full_failures
    );
    println!(
        "│ Pre-staged  │ {:<6} │ {:>6.2}ms │ {:>6.2}ms │ {:>6.2}ms │ {:<8} │",
        staged.len(),
        fmt(staged, 0.50),
        fmt(staged, 0.90),
        fmt(staged, 0.99),
        staged_failures
    );
    println!("└─────────────┴────────┴──────────┴──────────┴──────────┴──────────┘");

    let full_p90 = fmt(full, 0.90).max(0.001);
    let staged_p90 = fmt(staged, 0.90);
    let improvement = 1.0 - staged_p90 / full_p90;
    println!(
        "  p90 delta:         {:+.1}% (staged vs full)",
        improvement * 100.0
    );

    if staged.len() >= 20 && full.len() >= 20 && staged_failures == 0 && improvement > 0.05 {
        println!(
            "\n✅ VERDICT: ENABLE pre-staging — set timing.prestage_lead_ms = {lead_ms} (primary socket only)."
        );
    } else {
        println!(
            "\n❌ VERDICT: DO NOT ENABLE pre-staging from this sample.\n   Re-run at a congested offset (e.g. --offset-ms 0) with more pairs, or keep prestage_lead_ms = 0."
        );
    }
    println!(
        "   Note: this test schedules against whole-second boundaries. A positive result at offset 0\n   still needs one corroborating run at your calibrated S*.\n"
    );
}
