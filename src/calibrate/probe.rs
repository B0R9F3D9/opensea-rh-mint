//! Active RBD calibration: fire timestamped probes and bin the outcomes.

use super::artifact::print_transfer_matrix_table;
use super::artifact::{CalibrationArtifact, OffsetBucketStats, ProbeTrialResult};
use super::boundary::{BoundaryClassification, classify_boundary, edge_offset_ms};
use crate::transport::FeedSession;
use alloy::primitives::{Address, B256, U256};
use alloy::providers::{Provider, ProviderBuilder};
use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[derive(Clone, Copy)]
struct EdgeBin {
    center_ms: f64,
    samples: usize,
    hit_rate: f64,
    win_rate: f64,
    premature: usize,
}

struct ProbeFireResult {
    actual_send_unix_ns: u64,
    write_start: Instant,
    write_res: anyhow::Result<(Instant, Instant, Instant)>,
}

/// Spins and fires a probe on a dedicated short-lived OS thread, returning the
/// stream through a oneshot. The Tokio worker is never blocked at `SCHED_FIFO` and
/// never runs the spin loop, so the feed epoll driver cannot be starved during
/// the `prev_block_observed_offset_ms` measurement.
async fn fire_probe_on_thread(
    mut ingress: crate::transport::Ingress,
    prepared: Option<crate::transport::PreparedRecord>,
    payload: Vec<u8>,
    target_unix_ns: u64,
    core_id: usize,
    fifo_priority: Option<i32>,
) -> (
    Option<crate::transport::Ingress>,
    anyhow::Result<ProbeFireResult>,
) {
    let (tx, rx) = tokio::sync::oneshot::channel();

    let spawn_result = std::thread::Builder::new()
        .name("probe-fire".into())
        .spawn(move || {
            crate::runtime::pin_thread_to_core(core_id);
            if let Some(prio) = fifo_priority {
                crate::runtime::set_realtime_fifo(prio);
            }
            let now_ns = crate::runtime::unix_now_ns();
            let target_instant =
                Instant::now() + Duration::from_nanos(target_unix_ns.saturating_sub(now_ns));
            crate::runtime::spin_until(target_instant);

            let actual_send_unix_ns = crate::runtime::unix_now_ns();
            let write_start = Instant::now();

            let write_res = match prepared {
                Some(record) => ingress
                    .send_raw(&record.bytes, Instant::now() + Duration::from_millis(500))
                    .map(|(start, complete)| (start, complete, complete)),
                None => ingress.send_classic(&payload, Duration::from_millis(500)),
            };

            let _ = tx.send((
                ingress,
                ProbeFireResult {
                    actual_send_unix_ns,
                    write_start,
                    write_res,
                },
            ));
        });

    if let Err(e) = spawn_result {
        return (
            None,
            Err(anyhow::anyhow!("failed to spawn probe firing thread: {e}")),
        );
    }

    match rx.await {
        Ok((ingress, result)) => (Some(ingress), Ok(result)),
        Err(_) => (
            None,
            Err(anyhow::anyhow!("calibration firing thread panicked")),
        ),
    }
}

// One linear experiment driver: setup, RBD rounds, then the transfer function.
// Splitting it would thread ~15 mutable locals through a state struct.
#[allow(clippy::too_many_lines)]
pub(crate) async fn calibrate_probe(
    config_path: &Path,
    probes_per_bucket: usize,
    custom_offsets: Option<Vec<i64>>,
) -> anyhow::Result<Option<CalibrationArtifact>> {
    println!("\n========================================================");
    println!("🎯 ACTIVE INGRESS PROBE TIMING CALIBRATION (RBD DESIGN)");
    println!("  Config: {}", config_path.display());
    println!("  Probes per Offset Bucket: {probes_per_bucket}");
    println!("========================================================");

    let cfg = crate::config::Config::load(config_path)?;

    // mlockall is process-wide and safe from async context. CPU pinning and
    // SCHED_FIFO are applied only to the short-lived firing thread below, never
    // to a work-stealing Tokio worker.
    crate::runtime::lock_process_memory();

    let is_zero_key = cfg
        .wallet
        .private_key
        .trim_start_matches("0x")
        .chars()
        .all(|c| c == '0')
        || cfg.wallet.private_key.is_empty();
    if is_zero_key {
        println!(
            "\n⚠️ WARNING: Active probe calibration requires a funded wallet on Robinhood Chain."
        );
        println!("  To calibrate submission lead time using live probe transactions:");
        println!(
            "  1. Configure a funded private_key in config.toml or export ROBINHOOD_PRIVATE_KEY=<key>"
        );
        println!("  2. Run 'robinhood-mint-bot calibrate probe --probes {probes_per_bucket}'");
        println!("  (Cleanly aborting active probe calibration without funded credentials)\n");
        return Ok(None);
    }

    let rpc_url = cfg.network.read_rpc_url.parse()?;
    let provider = ProviderBuilder::new().connect_http(rpc_url);
    let wallet_signer = crate::signer::create_signer(&cfg.wallet.private_key)?;
    let wallet_addr = wallet_signer.address();

    let balance = provider.get_balance(wallet_addr).await?;
    println!("  Signer Address:   {wallet_addr}");
    println!(
        "  Signer Balance:   {} wei ({} ETH)",
        balance,
        alloy::primitives::utils::format_ether(balance)
    );

    if balance.is_zero() {
        println!("  ❌ Wallet balance is 0. Cannot submit probe transactions for calibration.");
        return Ok(None);
    }

    let mut current_nonce = provider.get_transaction_count(wallet_addr).await?;
    println!("  Starting Nonce:   {current_nonce}");

    // Harmonize Probe Gas Fees with Production via ArbGasInfo (0x6c)
    let arb_gas_info = crate::contracts::seadrop::IArbGasInfo::new(
        Address::from_str("0x000000000000000000000000000000000000006c")?,
        &provider,
    );
    let base_fee = match arb_gas_info.getPricesInWei().call().await {
        Ok(prices) => prices.perArbGasTotal.to::<u128>().max(10_000_000),
        Err(_) => 10_000_000,
    };
    let max_fee_per_gas = (base_fee as f64 * cfg.timing.base_fee_multiplier) as u128;
    let max_prio_fee = u128::from(cfg.timing.max_priority_fee_per_gas);

    println!("  Onchain Base Fee:        {base_fee} wei");
    println!(
        "  Effective Max Fee/Gas:   {max_fee_per_gas} wei (multiplier: {})",
        cfg.timing.base_fee_multiplier
    );
    println!("  Max Priority Fee:        {max_prio_fee} wei");

    // 1. Connect persistent, verified FeedSession
    let feed_session = FeedSession::connect_with_budget(
        &cfg.network.sequencer_feed_ws,
        cfg.network.chain_id,
        cfg.network.sequencer_signer_address,
        Duration::from_secs(15),
    )
    .await?;

    // 2. Connect primary ingress socket & record resolved IP (deterministic connection)
    let tls_config = crate::transport::Endpoint::tls_config()?;
    let (resolved_ingress_ip, target_socket_addr) = crate::transport::Endpoint::resolve(
        &cfg.network.sequencer_domain,
        cfg.network.selected_ingress_ip.as_deref(),
    )
    .await?;

    let mut primary_stream = crate::transport::Endpoint::connect(
        &cfg.network.sequencer_domain,
        target_socket_addr,
        Arc::clone(&tls_config),
    )
    .await?;
    println!(
        "  ✅ Warm Keep-Alive TLS socket deterministically connected to {target_socket_addr} ({resolved_ingress_ip})"
    );
    if let Err(e) = primary_stream
        .warm(&cfg.network.sequencer_domain)
        .await
        .map(|_| ())
    {
        println!("  ⚠️ Initial warm-up probe failed: {e}. Reconnecting a fresh socket...");
        primary_stream = crate::transport::Endpoint::connect(
            &cfg.network.sequencer_domain,
            target_socket_addr,
            Arc::clone(&tls_config),
        )
        .await?;
        primary_stream
            .warm(&cfg.network.sequencer_domain)
            .await
            .map(|_| ())?;
    }
    println!("  ✨ Socket warmed and clear (same lifecycle as production fire path)");

    let candidate_offsets = match custom_offsets {
        Some(offsets) if !offsets.is_empty() => offsets,
        _ => vec![-50, -25, -10, 0, 10, 25, 50],
    };
    let total_trials = candidate_offsets.len() * probes_per_bucket;
    let mut trials: Vec<ProbeTrialResult> = Vec::with_capacity(total_trials);
    let mut trial_num = 0;

    println!(
        "\n🚀 Beginning {total_trials} target-scheduled trials via Randomized Block Design (RBD)...\n"
    );

    // PRNG seed for block randomization
    let random_seed = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64;
    let mut rng_state = random_seed;

    for round in 1..=probes_per_bucket {
        let mut round_offsets = candidate_offsets.clone();
        // Fisher-Yates shuffle across candidate offsets for this trial block
        for i in (1..round_offsets.len()).rev() {
            rng_state = rng_state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            let j = (rng_state >> 33) as usize % (i + 1);
            round_offsets.swap(i, j);
        }

        for offset in round_offsets {
            trial_num += 1;
            println!(
                "--- [Trial {trial_num}/{total_trials}] Candidate Offset: {offset:+}ms (Round {round}/{probes_per_bucket}) ---"
            );

            // Schedule transmission relative to a concrete future second boundary with nanosecond precision
            let now_sec = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
            let target_second = now_sec + 2;
            let target_unix_ns =
                ((target_second as i64 * 1_000_000_000) + (offset * 1_000_000)) as u64;
            let target_ms = (target_unix_ns / 1_000_000) as i64;

            // Monitor exact target boundary transition sequence and the left
            // edge of the FIFO window (last block with timestamp T-1).
            let mut block_sub = feed_session.subscribe_blocks();
            let boundary_target_sec = target_second;
            let boundary_task = tokio::spawn(async move {
                let deadline = Instant::now() + Duration::from_secs(4);
                let mut prev_obs_ns: Option<u64> = None;
                while Instant::now() < deadline {
                    match block_sub.recv().await {
                        Ok(b) => {
                            if b.timestamp == boundary_target_sec.saturating_sub(1) {
                                prev_obs_ns = Some(b.observed_unix_ns);
                            }
                            if b.timestamp == boundary_target_sec {
                                return (
                                    Some(b.sequence_number),
                                    Some(b.timestamp),
                                    prev_obs_ns,
                                    Some(b.observed_unix_ns),
                                );
                            } else if b.timestamp > boundary_target_sec {
                                return (
                                    None,
                                    Some(b.timestamp),
                                    prev_obs_ns,
                                    Some(b.observed_unix_ns),
                                );
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                            tracing::warn!("Boundary observer lagged by {n} block(s)");
                        }
                    }
                }
                (None, None, prev_obs_ns, None)
            });

            // Build 0-value self-transfer transaction with exact production fee construction
            let tx = crate::signer::build_and_sign_eip1559_transaction(
                &wallet_signer,
                cfg.network.chain_id,
                current_nonce,
                wallet_addr,
                U256::ZERO,
                Vec::new(),
                21_000,
                max_fee_per_gas,
                max_prio_fee,
                &cfg.network.sequencer_domain,
            )?;

            // Register feed subscription and record pre-send generation
            let pre_send_generation = feed_session.health().generation;
            let feed_rx = feed_session.subscribe_tx(&tx.tx_hash).await;

            // Pre-encrypt on the cold path exactly like the production fire path.
            let prepared = match primary_stream.preencrypt(&tx.http_payload) {
                crate::transport::PreEncryptOutcome::Ready(record) => Some(record),
                crate::transport::PreEncryptOutcome::Fallback(reason) => {
                    println!(
                        "  ℹ️ Probe pre-encryption skipped ({reason}); using state-machine path"
                    );
                    None
                }
                crate::transport::PreEncryptOutcome::Poisoned(e) => {
                    // rustls may have advanced its sequence number; firing a
                    // classic record here would desynchronize the TLS stream.
                    println!(
                        "  🚨 Pre-encryption poisoned the probe stream ({e}); reconnecting and skipping this trial"
                    );
                    boundary_task.abort();
                    feed_session.unsubscribe_tx(&tx.tx_hash).await;
                    primary_stream = crate::transport::Endpoint::connect(
                        &cfg.network.sequencer_domain,
                        target_socket_addr,
                        Arc::clone(&tls_config),
                    )
                    .await?;
                    let _ = primary_stream
                        .warm(&cfg.network.sequencer_domain)
                        .await
                        .map(|_| ());
                    continue;
                }
            };

            // Compute wait time until target transmission with nanosecond precision
            let now_unix_ns = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64;
            if target_unix_ns > now_unix_ns {
                let wait_ns = target_unix_ns - now_unix_ns;
                // Sleep coarse, leaving 10ms for the short-lived firing thread
                // to spawn, pin and promote itself without a Tokio thread ever
                // running at SCHED_FIFO.
                if wait_ns > 10_000_000 {
                    tokio::time::sleep(Duration::from_nanos(wait_ns - 10_000_000)).await;
                }
            }

            let fifo_priority = if cfg.timing.enable_sched_fifo {
                Some(cfg.timing.sched_fifo_priority)
            } else {
                None
            };
            let core_id = cfg.timing.primary_core_id;

            // Hot spin + send on a dedicated OS thread; the async task awaits a
            // oneshot, so Tokio's epoll driver and the feed reader keep running.
            let (stream_back, fired) = fire_probe_on_thread(
                primary_stream,
                prepared,
                tx.http_payload.clone(),
                target_unix_ns,
                core_id,
                fifo_priority,
            )
            .await;

            primary_stream = if let Some(stream) = stream_back {
                stream
            } else {
                if let Err(e) = fired {
                    println!("  ⚠️ Firing thread failed ({e}); reconnecting socket");
                }
                boundary_task.abort();
                feed_session.unsubscribe_tx(&tx.tx_hash).await;
                primary_stream = crate::transport::Endpoint::connect(
                    &cfg.network.sequencer_domain,
                    target_socket_addr,
                    Arc::clone(&tls_config),
                )
                .await?;
                let _ = primary_stream
                    .warm(&cfg.network.sequencer_domain)
                    .await
                    .map(|_| ());
                continue;
            };

            let fired = match fired {
                Ok(fired) => fired,
                Err(e) => {
                    println!("  ⚠️ Firing result lost ({e}); reconnecting socket");
                    boundary_task.abort();
                    feed_session.unsubscribe_tx(&tx.tx_hash).await;
                    primary_stream = crate::transport::Endpoint::connect(
                        &cfg.network.sequencer_domain,
                        target_socket_addr,
                        Arc::clone(&tls_config),
                    )
                    .await?;
                    let _ = primary_stream
                        .warm(&cfg.network.sequencer_domain)
                        .await
                        .map(|_| ());
                    continue;
                }
            };
            let ProbeFireResult {
                actual_send_unix_ns,
                write_start,
                write_res,
            } = fired;
            let schedule_error_us = (actual_send_unix_ns as i64 - target_unix_ns as i64) / 1_000;

            let mut trial_res = ProbeTrialResult {
                candidate_offset_ms: offset,
                target_second,
                scheduled_at_unix_ms: target_ms,
                target_unix_ns,
                actual_send_unix_ns,
                write_complete_unix_ns: 0,
                schedule_error_us,
                boundary_target_sequence: None,
                boundary_classification: BoundaryClassification::FeedMissed,
                target_block_matched: false,
                ingress_accepted: false,
                ingress_rtt_us: None,
                ingress_error: None,
                socket_poisoned_reconnected: false,
                feed_observed: false,
                feed_latency_us: None,
                feed_block_sequence: None,
                feed_block_timestamp: None,
                feed_block_hash: None,
                feed_tx_index: None,
                feed_session_generation: pre_send_generation,
                feed_reconnected: false,
                feed_reorg_detected: false,
                receipt_found: false,
                receipt_status: None,
                reconciliation_passed: None,
                prev_block_observed_offset_ms: None,
            };

            let write_complete_unix_ns =
                SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64;
            trial_res.write_complete_unix_ns = write_complete_unix_ns;
            println!(
                "  Fired at unix_ns: {} (SchedErr: {:+}µs, write/flush: {:.2}ms)",
                actual_send_unix_ns,
                schedule_error_us,
                (write_complete_unix_ns.saturating_sub(actual_send_unix_ns)) as f64 / 1_000_000.0,
            );

            if let Err(e) = write_res {
                println!(
                    "  ❌ Socket write error: {e}. Marking connection poisoned, reconnecting..."
                );
                trial_res.ingress_error = Some(e.to_string());
                trial_res.socket_poisoned_reconnected = true;
                feed_session.unsubscribe_tx(&tx.tx_hash).await;
                if let Ok(new_stream) = crate::transport::Endpoint::connect(
                    &cfg.network.sequencer_domain,
                    target_socket_addr,
                    Arc::clone(&tls_config),
                )
                .await
                {
                    primary_stream = new_stream;
                    let _ = primary_stream
                        .warm(&cfg.network.sequencer_domain)
                        .await
                        .map(|_| ());
                    println!(
                        "  🔄 Successfully reconnected and re-warmed Keep-Alive TLS socket to {target_socket_addr}"
                    );
                }
                trials.push(trial_res);
                continue;
            }

            let http_resp_res = primary_stream.receive(Duration::from_secs(5)).await;
            let ingress_rtt_us = write_start.elapsed().as_micros() as u64;
            trial_res.ingress_rtt_us = Some(ingress_rtt_us);

            let http_resp = match http_resp_res {
                Ok(reply) => reply.response,
                Err(e) => {
                    println!(
                        "  ❌ Ingress read error/timeout: {e}. Marking connection poisoned, reconnecting..."
                    );
                    trial_res.ingress_error = Some(e.to_string());
                    trial_res.socket_poisoned_reconnected = true;
                    feed_session.unsubscribe_tx(&tx.tx_hash).await;
                    if let Ok(new_stream) = crate::transport::Endpoint::connect(
                        &cfg.network.sequencer_domain,
                        target_socket_addr,
                        Arc::clone(&tls_config),
                    )
                    .await
                    {
                        primary_stream = new_stream;
                        let _ = primary_stream
                            .warm(&cfg.network.sequencer_domain)
                            .await
                            .map(|_| ());
                        println!(
                            "  🔄 Successfully reconnected and re-warmed Keep-Alive TLS socket to {target_socket_addr}"
                        );
                    }
                    trials.push(trial_res);
                    continue;
                }
            };

            let parsed_result = http_resp.rpc_result::<String>();
            match parsed_result {
                Ok(_) => {
                    trial_res.ingress_accepted = true;
                    println!(
                        "  Ingress accepted in {:.2}ms (HTTP {})",
                        ingress_rtt_us as f64 / 1000.0,
                        http_resp.status_code
                    );
                }
                Err(e) => {
                    println!("  ⚠️ Sequencer rejected probe: {e}");
                    trial_res.ingress_error = Some(e.to_string());
                    if http_resp.status_code != 200
                        && let Ok(new_stream) = crate::transport::Endpoint::connect(
                            &cfg.network.sequencer_domain,
                            target_socket_addr,
                            Arc::clone(&tls_config),
                        )
                        .await
                    {
                        primary_stream = new_stream;
                        let _ = primary_stream
                            .warm(&cfg.network.sequencer_domain)
                            .await
                            .map(|_| ());
                    }
                }
            }

            // Await Feed observation
            if let Ok(Ok(obs)) = tokio::time::timeout(Duration::from_secs(5), feed_rx).await {
                let feed_lat = obs
                    .observed_at
                    .saturating_duration_since(write_start)
                    .as_micros() as u64;
                println!(
                    "  Feed observed in {:.2}ms: Block #{} (ts: {}, FIFO Rank #{})",
                    feed_lat as f64 / 1000.0,
                    obs.sequence_number,
                    obs.block_timestamp,
                    obs.feed_tx_index
                );
                trial_res.feed_observed = true;
                trial_res.feed_latency_us = Some(feed_lat);
                trial_res.feed_block_sequence = Some(obs.sequence_number);
                trial_res.feed_block_timestamp = Some(obs.block_timestamp);
                trial_res.feed_block_hash = Some(obs.block_hash);
                trial_res.feed_tx_index = Some(obs.feed_tx_index);
                trial_res.feed_session_generation = obs.session_generation;
                trial_res.feed_reconnected = obs.session_generation != pre_send_generation;
                trial_res.feed_reorg_detected =
                    obs.reorg_detected || feed_session.health().reorg_detected;
            } else {
                println!("  ⚠️ Feed observation timed out for probe.");
                feed_session.unsubscribe_tx(&tx.tx_hash).await;
            }

            // Classify target second boundary matching
            let (boundary_seq_opt, _, prev_obs_ns, _) =
                boundary_task.await.unwrap_or((None, None, None, None));
            trial_res.boundary_target_sequence = boundary_seq_opt;
            trial_res.prev_block_observed_offset_ms = prev_obs_ns.map(|ns| {
                (i128::from(ns) - i128::from(target_second) * 1_000_000_000) as f64 / 1_000_000.0
            });

            let (classification, matched) = classify_boundary(
                trial_res.feed_block_sequence,
                trial_res.feed_block_timestamp,
                target_second,
                boundary_seq_opt,
            );
            trial_res.boundary_classification = classification;
            trial_res.target_block_matched = matched;

            // Verify onchain receipt to settle nonce before next probe
            let tx_b256 = B256::from_slice(&hex::decode(tx.tx_hash.trim_start_matches("0x"))?);
            let poll_deadline = Instant::now() + Duration::from_secs(12);
            while Instant::now() < poll_deadline {
                if let Ok(Some(r)) = provider.get_transaction_receipt(tx_b256).await {
                    trial_res.receipt_found = true;
                    let status = r.status();
                    trial_res.receipt_status = Some(status);
                    if let (Some(feed_seq), Some(feed_idx), Some(feed_h)) = (
                        trial_res.feed_block_sequence,
                        trial_res.feed_tx_index,
                        &trial_res.feed_block_hash,
                    ) {
                        let rpc_block = r.block_number.unwrap_or(0);
                        let rpc_tx_idx = r.transaction_index.unwrap_or(0);
                        let rpc_hash = format!("0x{:x}", r.block_hash.unwrap_or_default());
                        let hash_match =
                            feed_h.is_empty() || feed_h.eq_ignore_ascii_case(&rpc_hash);
                        trial_res.reconciliation_passed = Some(
                            rpc_block == feed_seq
                                && rpc_tx_idx == feed_idx as u64 + 1
                                && hash_match,
                        );
                    }
                    break;
                }
                tokio::time::sleep(Duration::from_millis(150)).await;
            }

            // Nonce Lifecycle Invariant:
            if trial_res.receipt_found {
                current_nonce += 1;
            } else {
                let onchain_nonce = provider
                    .get_transaction_count(wallet_addr)
                    .await
                    .unwrap_or(current_nonce);
                if onchain_nonce > current_nonce {
                    println!(
                        "  ℹ️ Receipt query timed out, but onchain nonce advanced to {onchain_nonce}. Advancing current_nonce."
                    );
                    current_nonce = onchain_nonce;
                } else if trial_res.feed_observed {
                    println!(
                        "  ⏳ Transaction was observed in Feed but receipt query timed out. Waiting up to 10s for onchain settlement..."
                    );
                    let settle_deadline = Instant::now() + Duration::from_secs(10);
                    let mut settled = false;
                    while Instant::now() < settle_deadline {
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        if let Ok(n) = provider.get_transaction_count(wallet_addr).await
                            && n > current_nonce
                        {
                            current_nonce = n;
                            settled = true;
                            break;
                        }
                    }
                    if !settled {
                        println!(
                            "  ❌ Halting calibration: onchain nonce state indeterminate for accepted tx with nonce {current_nonce}. Aborting to prevent nonce collision."
                        );
                        return Ok(None);
                    }
                } else if !trial_res.ingress_accepted {
                    current_nonce = onchain_nonce;
                }
            }

            trials.push(trial_res);

            // Inter-trial spacing
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }

    // Compute Transfer Function Matrix by Bucket with full statistical distributions
    let mut bucket_stats = Vec::new();
    for &offset in &candidate_offsets {
        let bucket_trials: Vec<&ProbeTrialResult> = trials
            .iter()
            .filter(|t| t.candidate_offset_ms == offset)
            .collect();
        let total_attempts = bucket_trials.len();
        if total_attempts == 0 {
            continue;
        }

        let ingress_accepted_count = bucket_trials.iter().filter(|t| t.ingress_accepted).count();
        let p_accepted = ingress_accepted_count as f64 / total_attempts as f64;

        let feed_observed_count = bucket_trials.iter().filter(|t| t.feed_observed).count();
        let p_feed_given_accepted = if ingress_accepted_count > 0 {
            feed_observed_count as f64 / ingress_accepted_count as f64
        } else {
            0.0
        };

        let target_boundary_count = bucket_trials
            .iter()
            .filter(|t| t.target_block_matched)
            .count();
        let p_target_boundary_given_feed = if feed_observed_count > 0 {
            target_boundary_count as f64 / feed_observed_count as f64
        } else {
            0.0
        };

        let premature_count = bucket_trials
            .iter()
            .filter(|t| t.boundary_classification == BoundaryClassification::Premature)
            .count();
        let boundary_unresolved_count = bucket_trials
            .iter()
            .filter(|t| t.boundary_classification == BoundaryClassification::BoundaryUnresolved)
            .count();
        let intra_second_late_count = bucket_trials
            .iter()
            .filter(|t| t.boundary_classification == BoundaryClassification::IntraSecondLate)
            .count();
        let delayed_next_second_count = bucket_trials
            .iter()
            .filter(|t| t.boundary_classification == BoundaryClassification::DelayedNextSecond)
            .count();

        let rank0_observed_count = bucket_trials
            .iter()
            .filter(|t| t.feed_tx_index == Some(0))
            .count();
        let p_rank0_given_feed = if feed_observed_count > 0 {
            rank0_observed_count as f64 / feed_observed_count as f64
        } else {
            0.0
        };

        let p_rank0_unconditional = rank0_observed_count as f64 / total_attempts as f64;

        let rank_le1_matches = bucket_trials
            .iter()
            .filter(|t| t.feed_tx_index.is_some_and(|idx| idx <= 1))
            .count();
        let p_rank_le1_given_feed = if feed_observed_count > 0 {
            rank_le1_matches as f64 / feed_observed_count as f64
        } else {
            0.0
        };

        let receipt_found_count = bucket_trials.iter().filter(|t| t.receipt_found).count();
        let p_receipt_found_given_accepted = if ingress_accepted_count > 0 {
            receipt_found_count as f64 / ingress_accepted_count as f64
        } else {
            0.0
        };

        let receipt_success_count = bucket_trials
            .iter()
            .filter(|t| t.receipt_status == Some(true))
            .count();
        let p_receipt_success_given_accepted = if ingress_accepted_count > 0 {
            receipt_success_count as f64 / ingress_accepted_count as f64
        } else {
            0.0
        };
        let p_receipt_success_unconditional = receipt_success_count as f64 / total_attempts as f64;

        let reconciliation_passed_count = bucket_trials
            .iter()
            .filter(|t| t.reconciliation_passed == Some(true))
            .count();
        let p_reconciliation_given_receipt = if receipt_found_count > 0 {
            reconciliation_passed_count as f64 / receipt_found_count as f64
        } else {
            0.0
        };

        // Overall Win: Ingress Accepted AND Target Boundary Block AND FIFO Rank #0 AND Successful Receipt AND Reconciled AND No Reorg/Reconnect
        let overall_win_count = bucket_trials
            .iter()
            .filter(|t| {
                t.ingress_accepted
                    && t.target_block_matched
                    && t.feed_tx_index == Some(0)
                    && t.receipt_status == Some(true)
                    && t.reconciliation_passed == Some(true)
                    && !t.feed_reorg_detected
                    && !t.feed_reconnected
            })
            .count();
        let p_overall_win = overall_win_count as f64 / total_attempts as f64;

        let ingress_rtts: Vec<f64> = bucket_trials
            .iter()
            .filter_map(|t| t.ingress_rtt_us.map(|u| u as f64 / 1000.0))
            .collect();
        let mean_ingress = if ingress_rtts.is_empty() {
            0.0
        } else {
            ingress_rtts.iter().sum::<f64>() / ingress_rtts.len() as f64
        };

        let feed_lats: Vec<f64> = bucket_trials
            .iter()
            .filter_map(|t| t.feed_latency_us.map(|u| u as f64 / 1000.0))
            .collect();
        let mean_feed = if feed_lats.is_empty() {
            0.0
        } else {
            feed_lats.iter().sum::<f64>() / feed_lats.len() as f64
        };

        let sched_errors: Vec<f64> = bucket_trials
            .iter()
            .map(|t| t.schedule_error_us as f64)
            .collect();
        let mean_sched_err = if sched_errors.is_empty() {
            0.0
        } else {
            sched_errors.iter().sum::<f64>() / sched_errors.len() as f64
        };

        bucket_stats.push(OffsetBucketStats {
            offset_ms: offset,
            total_attempts,
            ingress_accepted_count,
            p_accepted,
            feed_observed_count,
            p_feed_given_accepted,
            target_boundary_count,
            p_target_boundary_given_feed,
            premature_count,
            boundary_unresolved_count,
            intra_second_late_count,
            delayed_next_second_count,
            rank0_observed_count,
            p_rank0_given_feed,
            p_rank0_unconditional,
            rank_le1_matches,
            p_rank_le1_given_feed,
            receipt_found_count,
            p_receipt_found_given_accepted,
            receipt_success_count,
            p_receipt_success_given_accepted,
            p_receipt_success_unconditional,
            reconciliation_passed_count,
            p_reconciliation_given_receipt,
            overall_win_count,
            p_overall_win,
            mean_ingress_rtt_ms: mean_ingress,
            mean_feed_latency_ms: mean_feed,
            mean_schedule_error_us: mean_sched_err,
        });
    }

    // Objective function: S* = argmax P(Overall Win | offset)
    // Tie-breaking: Highest P(Rank #0 | Feed), then lowest mean ingress RTT
    let best_bucket = bucket_stats
        .iter()
        .max_by(|a, b| match a.p_overall_win.partial_cmp(&b.p_overall_win) {
            Some(std::cmp::Ordering::Equal) | None => {
                match a.p_rank0_given_feed.partial_cmp(&b.p_rank0_given_feed) {
                    Some(std::cmp::Ordering::Equal) | None => b
                        .mean_ingress_rtt_ms
                        .partial_cmp(&a.mean_ingress_rtt_ms)
                        .unwrap_or(std::cmp::Ordering::Equal),
                    Some(ord) => ord,
                }
            }
            Some(ord) => ord,
        })
        .cloned();

    let optimal_offset = best_bucket.as_ref().map_or(0, |b| b.offset_ms);
    let p_overall_win_best = best_bucket.as_ref().map_or(0.0, |b| b.p_overall_win);
    let p_rank0_best = best_bucket.as_ref().map_or(0.0, |b| b.p_rank0_given_feed);
    let p_accepted_best = best_bucket.as_ref().map_or(0.0, |b| b.p_accepted);

    // Empirical left-edge offset. For every trial that saw the last block of
    // second T-1, `edge = fire - t_obs(prev_block)`. The FIFO window is roughly
    // [-L_eff, +period], so the *earliest* bin that still hits the target block
    // is the one with the best FIFO rank. Picking the most populated bin (or the
    // middle of the window) would voluntarily donate tens of ms of queue.
    let edge_samples: Vec<(f64, bool, bool, bool)> = trials
        .iter()
        .filter_map(|t| {
            let prev = t.prev_block_observed_offset_ms?;
            let edge_ms = edge_offset_ms(t.candidate_offset_ms, prev);
            let hit = t.target_block_matched;
            let win = hit && t.feed_tx_index == Some(0) && t.receipt_status == Some(true);
            let premature = t.boundary_classification == BoundaryClassification::Premature;
            Some((edge_ms, win, hit, premature))
        })
        .collect();

    let mut edge_bins: Vec<EdgeBin> = Vec::new();
    if edge_samples.len() >= 10 {
        // A fire-time offset can legitimately range from -L_eff (~-50ms) to
        // +period (~+100ms); scan wide enough to see the premature cliff.
        let mut edge_bin = -150.0f64;
        while edge_bin <= 125.0 {
            let bucket: Vec<&(f64, bool, bool, bool)> = edge_samples
                .iter()
                .filter(|(e, _, _, _)| *e >= edge_bin && *e < edge_bin + 5.0)
                .collect();
            if !bucket.is_empty() {
                let n = bucket.len();
                let hit_rate = bucket.iter().filter(|(_, _, h, _)| *h).count() as f64 / n as f64;
                let win_rate = bucket.iter().filter(|(_, w, _, _)| *w).count() as f64 / n as f64;
                let premature = bucket.iter().filter(|(_, _, _, p)| *p).count();
                edge_bins.push(EdgeBin {
                    center_ms: edge_bin + 2.5,
                    samples: n,
                    hit_rate,
                    win_rate,
                    premature,
                });
            }
            edge_bin += 5.0;
        }
    }

    let mut optimal_edge_offset_ms: Option<f64> = None;
    if !edge_bins.is_empty() {
        // 1) Earliest bin that practically always hits the target block with
        //    zero premature reverts.
        let mut chosen = edge_bins
            .iter()
            .filter(|b| b.samples >= 5 && b.hit_rate >= 0.95 && b.premature == 0)
            .min_by(|a, b| {
                a.center_ms
                    .partial_cmp(&b.center_ms)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .copied();

        // 2) Relax the hit-rate requirement if the sample was noisy.
        if chosen.is_none() {
            chosen = edge_bins
                .iter()
                .filter(|b| b.samples >= 5 && b.hit_rate >= 0.90 && b.premature == 0)
                .min_by(|a, b| {
                    a.center_ms
                        .partial_cmp(&b.center_ms)
                        .unwrap_or(std::cmp::Ordering::Equal)
                })
                .copied();
        }

        // 3) Last resort: best combined score, still preferring earlier bins on
        //    ties (score is quantized by the 5ms grid).
        if chosen.is_none() {
            chosen = edge_bins
                .iter()
                .filter(|b| b.samples >= 5)
                .max_by(|a, b| {
                    let sa = 0.6 * a.hit_rate + 0.4 * a.win_rate;
                    let sb = 0.6 * b.hit_rate + 0.4 * b.win_rate;
                    match sa.partial_cmp(&sb) {
                        Some(std::cmp::Ordering::Equal) | None => {
                            // Equal score: pick the EARLIER bin (min center).
                            b.center_ms
                                .partial_cmp(&a.center_ms)
                                .unwrap_or(std::cmp::Ordering::Equal)
                        }
                        Some(ord) => ord,
                    }
                })
                .copied();
        }

        if let Some(bin) = chosen {
            optimal_edge_offset_ms = Some(bin.center_ms);
            println!(
                "🎯 EMPIRICAL LEFT-EDGE OFFSET = {:+.2} ms after t_obs(last block before T)",
                bin.center_ms
            );
            println!(
                "   bin: n={}, hit={:.1}%, win={:.1}%, premature={} | total edge samples: {}",
                bin.samples,
                bin.hit_rate * 100.0,
                bin.win_rate * 100.0,
                bin.premature,
                edge_samples.len()
            );
            let passing: Vec<String> = edge_bins
                .iter()
                .filter(|b| b.samples >= 5 && b.hit_rate >= 0.90 && b.premature == 0)
                .map(|b| format!("{:+.1}({:.0}%)", b.center_ms, b.hit_rate * 100.0))
                .collect();
            if !passing.is_empty() {
                println!("   earliest-safe bins: {}", passing.join(", "));
            }
            println!("   Use it as timing.phase_delta_edge_ms for phase_mode = \"adjust\".\n");
        }
    }

    let artifact = CalibrationArtifact {
        generated_at_secs: SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs(),
        random_seed,
        chain_id: cfg.network.chain_id,
        sequencer_domain: cfg.network.sequencer_domain.clone(),
        resolved_ingress_ip,
        feed_ws_url: cfg.network.sequencer_feed_ws.clone(),
        feed_signer: cfg.network.sequencer_signer_address,
        total_attempts: trials.len(),
        optimal_offset_ms: optimal_offset,
        p_overall_win: p_overall_win_best,
        p_rank0_given_feed: p_rank0_best,
        p_accepted: p_accepted_best,
        candidate_offsets_ms: candidate_offsets,
        probes_per_bucket,
        cpu_core_id: cfg.timing.primary_core_id,
        base_fee_wei: base_fee,
        base_fee_multiplier: cfg.timing.base_fee_multiplier,
        max_priority_fee_per_gas: cfg.timing.max_priority_fee_per_gas,
        buckets: bucket_stats.clone(),
        optimal_edge_offset_ms,
        edge_sample_count: edge_samples.len(),
    };

    // Save artifact to calibration.json
    let artifact_json = serde_json::to_string_pretty(&artifact)?;
    std::fs::write("calibration.json", artifact_json)?;
    println!("💾 Exported empirical calibration artifact to calibration.json\n");

    print_transfer_matrix_table(&artifact);
    Ok(Some(artifact))
}
