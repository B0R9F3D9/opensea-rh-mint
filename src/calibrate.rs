use crate::transport::feed_decoder::{BroadcastMessage, parse_feed_frame, recover_signer};
pub use crate::transport::feed_session::{FeedObservation, FeedSession};
use alloy::eips::BlockNumberOrTag;
use alloy::primitives::{Address, B256, U256};
use alloy::providers::{Provider, ProviderBuilder};
use futures_util::StreamExt;
use hdrhistogram::Histogram;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::oneshot;
use tokio_tungstenite::connect_async;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct CapturedFrameRecord {
    pub received_at_ms: u128,
    pub payload: serde_json::Value,
}

pub async fn capture_feed(
    feed_ws_url: &str,
    output_path: &Path,
    count: usize,
) -> anyhow::Result<()> {
    println!("\n📡 CONNECTING TO SEQUENCER FEED: {feed_ws_url}");
    let (ws_stream, response) = connect_async(feed_ws_url)
        .await
        .map_err(|e| anyhow::anyhow!("WebSocket connection to feed failed: {e}"))?;

    println!("✅ Connected to feed! HTTP Status: {}", response.status());
    println!(
        "💾 Saving up to {count} raw broadcast frames to {}\n",
        output_path.display()
    );

    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(output_path)?;

    let mut read_stream = ws_stream;
    let mut captured = 0;
    let start = Instant::now();

    while let Some(msg_res) = read_stream.next().await {
        let msg = msg_res.map_err(|e| anyhow::anyhow!("Feed read error: {e}"))?;
        if msg.is_text() || msg.is_binary() {
            let data = msg.into_data();
            let now_ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();

            if let Ok(json_val) = serde_json::from_slice::<serde_json::Value>(&data) {
                let record = CapturedFrameRecord {
                    received_at_ms: now_ms,
                    payload: json_val,
                };
                let line = serde_json::to_string(&record)?;
                writeln!(file, "{line}")?;
                file.flush()?;

                captured += 1;
                print!(
                    "\r  Captured {captured}/{count} frames in {:.2}s...",
                    start.elapsed().as_secs_f64()
                );
                let _ = std::io::stdout().flush();

                if captured >= count {
                    break;
                }
            }
        }
    }

    println!(
        "\n\n🎉 Feed capture complete: {captured} frames saved to {}.\n",
        output_path.display()
    );
    Ok(())
}

pub fn verify_captured_feed_file(
    input_path: &Path,
    chain_id: u64,
    expected_signer: Address,
) -> anyhow::Result<()> {
    println!(
        "\n🔐 CRYPTOGRAPHIC VERIFICATION of {}",
        input_path.display()
    );
    println!("  Target Chain ID: {chain_id}");
    println!("  Expected BatchPoster Signer: {expected_signer}\n");

    let file = File::open(input_path)?;
    let reader = BufReader::new(file);

    let mut total_frames = 0;
    let mut total_messages = 0;
    let mut valid_signatures = 0;
    let mut invalid_signatures = 0;
    let mut missing_signatures = 0;

    for (line_idx, line) in reader.lines().enumerate() {
        let text = line?;
        if text.trim().is_empty() {
            continue;
        }

        total_frames += 1;
        let record: serde_json::Value = serde_json::from_str(&text)?;
        let frame_payload = record.get("payload").unwrap_or(&record);

        let broadcast: BroadcastMessage = match serde_json::from_value(frame_payload.clone()) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!("Line {line_idx}: Failed to parse BroadcastMessage: {e}");
                continue;
            }
        };

        if let Some(messages) = broadcast.messages {
            for msg in messages {
                total_messages += 1;
                if msg.signature_v2.is_none() {
                    missing_signatures += 1;
                    continue;
                }

                match recover_signer(&msg, chain_id) {
                    Ok(recovered) => {
                        if recovered == expected_signer {
                            valid_signatures += 1;
                        } else {
                            invalid_signatures += 1;
                            println!(
                                "  ❌ Signature mismatch on seq {}: recovered {}, expected {}",
                                msg.sequence_number, recovered, expected_signer
                            );
                        }
                    }
                    Err(e) => {
                        invalid_signatures += 1;
                        println!(
                            "  ❌ Signature recovery failed on seq {}: {e}",
                            msg.sequence_number
                        );
                    }
                }
            }
        }
    }

    println!("--------------------------------------------------------");
    println!("VERIFICATION SUMMARY:");
    println!("  Total Frames Processed:    {total_frames}");
    println!("  Total Messages Processed:  {total_messages}");
    println!("  ✅ Valid Signatures:       {valid_signatures}");
    println!("  ❌ Invalid Signatures:     {invalid_signatures}");
    println!("  ⚠️ Missing Signatures:     {missing_signatures}");
    println!("--------------------------------------------------------");

    if invalid_signatures == 0 && missing_signatures == 0 && valid_signatures > 0 {
        println!("✨ 100% CRYPTOGRAPHIC AUTHENTICITY CONFIRMED!\n");
        Ok(())
    } else {
        Err(anyhow::anyhow!(
            "Verification failed: {invalid_signatures} invalid, {missing_signatures} missing, {valid_signatures} valid"
        ))
    }
}

pub async fn reconcile_feed_against_rpc(
    input_path: &Path,
    rpc_url: &str,
    chain_id: u64,
    expected_signer: Address,
) -> anyhow::Result<()> {
    println!("\n🔍 RECONCILING CAPTURED FEED WITH RPC BLOCKS (CRYPTOGRAPHIC TRUST CHAIN ENFORCED)");
    println!("  Feed Source:     {}", input_path.display());
    println!("  RPC Node:        {}", rpc_url);
    println!("  Chain ID:        {}", chain_id);
    println!("  Expected Signer: {}\n", expected_signer);

    let rpc_url_parsed = rpc_url.parse()?;
    let provider = ProviderBuilder::new().connect_http(rpc_url_parsed);

    let file = File::open(input_path)?;
    let reader = BufReader::new(file);

    let mut blocks_reconciled = 0;
    let mut txs_reconciled = 0;
    let mut hash_mismatches = 0;
    let mut count_mismatches = 0;
    let mut tx_mismatches = 0;
    let mut auth_failures = 0;

    for (line_idx, line) in reader.lines().enumerate() {
        let text = line?;
        if text.trim().is_empty() {
            continue;
        }

        let record: serde_json::Value = serde_json::from_str(&text)?;
        let frame_payload = record.get("payload").unwrap_or(&record);

        // Enforce cryptographic trust chain on each frame
        let broadcast: BroadcastMessage = match serde_json::from_value(frame_payload.clone()) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!("Line {line_idx}: Failed to parse BroadcastMessage: {e}");
                continue;
            }
        };

        if let Some(ref messages) = broadcast.messages {
            let mut frame_authenticated = true;
            for msg in messages {
                if msg.signature_v2.is_none() {
                    println!(
                        "  ❌ Cryptographic trust violation on seq {}: missing signature_v2",
                        msg.sequence_number
                    );
                    frame_authenticated = false;
                    auth_failures += 1;
                    continue;
                }
                match recover_signer(msg, chain_id) {
                    Ok(recovered) if recovered == expected_signer => {}
                    Ok(recovered) => {
                        println!(
                            "  ❌ Cryptographic trust violation on seq {}: recovered {recovered}, expected {expected_signer}",
                            msg.sequence_number
                        );
                        frame_authenticated = false;
                        auth_failures += 1;
                    }
                    Err(e) => {
                        println!(
                            "  ❌ Cryptographic recovery failed on seq {}: {e}",
                            msg.sequence_number
                        );
                        frame_authenticated = false;
                        auth_failures += 1;
                    }
                }
            }
            if !frame_authenticated {
                println!(
                    "  ⚠️ Skipping unauthenticated frame at line {line_idx} due to cryptographic trust violation"
                );
                continue;
            }
        }

        let payload_bytes = serde_json::to_vec(frame_payload)?;
        let feed_blocks = match parse_feed_frame(&payload_bytes) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!("Line {line_idx}: Failed to decode feed frame: {e}");
                continue;
            }
        };

        for feed_block in feed_blocks {
            let seq = feed_block.sequence_number;

            // Query RPC for the same block number
            let rpc_block = match provider
                .get_block_by_number(BlockNumberOrTag::Number(seq))
                .await
            {
                Ok(Some(b)) => b,
                _ => {
                    println!("  ⚠️ Block {seq} not found on RPC yet, skipping");
                    continue;
                }
            };

            let rpc_hash = format!("0x{:x}", rpc_block.header.hash);
            if !feed_block.block_hash.is_empty()
                && !feed_block.block_hash.eq_ignore_ascii_case(&rpc_hash)
            {
                println!(
                    "  ❌ Block hash mismatch on seq {seq}: Feed={}, RPC={}",
                    feed_block.block_hash, rpc_hash
                );
                hash_mismatches += 1;
            }

            // Reconcile transactions:
            // Notice: In Arbitrum Nitro, the first transaction in an L2 block is ArbitrumInternalTx!
            // Therefore strictly: rpc_tx_count == feed_tx_count + 1
            let rpc_tx_hashes: Vec<String> = rpc_block
                .transactions
                .hashes()
                .map(|h| format!("0x{:x}", h))
                .collect();
            let rpc_tx_count = rpc_tx_hashes.len();
            let feed_tx_count = feed_block.transactions.len();

            if rpc_tx_count != feed_tx_count + 1 {
                println!(
                    "  ❌ Tx count mismatch on block {seq}: Feed has {feed_tx_count} txs, RPC has {rpc_tx_count} txs (expected {})",
                    feed_tx_count + 1
                );
                count_mismatches += 1;
            }

            for (feed_tx_idx, feed_tx_hash) in feed_block.transactions.iter().enumerate() {
                let expected_rpc_idx = feed_tx_idx + 1;
                if expected_rpc_idx < rpc_tx_count {
                    let rpc_tx_hash = &rpc_tx_hashes[expected_rpc_idx];
                    if !feed_tx_hash.eq_ignore_ascii_case(rpc_tx_hash) {
                        println!(
                            "  ❌ Tx mismatch on block {seq}, feed_idx {feed_tx_idx} (RPC {expected_rpc_idx}): Feed={feed_tx_hash}, RPC={rpc_tx_hash}"
                        );
                        tx_mismatches += 1;
                    } else {
                        txs_reconciled += 1;
                    }
                } else {
                    println!(
                        "  ❌ Tx missing from RPC block {seq} at expected index {expected_rpc_idx}: Feed={feed_tx_hash}"
                    );
                    tx_mismatches += 1;
                }
            }

            blocks_reconciled += 1;
            print!("\r  Reconciled {blocks_reconciled} blocks ({txs_reconciled} txs matched)...");
            let _ = std::io::stdout().flush();
        }
    }

    println!("\n\n--------------------------------------------------------");
    println!("RPC RECONCILIATION SUMMARY:");
    println!("  Total Blocks Reconciled:   {blocks_reconciled}");
    println!("  Total Transactions Match:  {txs_reconciled}");
    println!("  ❌ Hash Mismatches:        {hash_mismatches}");
    println!("  ❌ Count Mismatches:       {count_mismatches}");
    println!("  ❌ Transaction Mismatches: {tx_mismatches}");
    println!("  ❌ Auth Failures:          {auth_failures}");
    println!("--------------------------------------------------------");

    if hash_mismatches == 0
        && count_mismatches == 0
        && tx_mismatches == 0
        && auth_failures == 0
        && blocks_reconciled > 0
    {
        println!(
            "✨ 100% RECONCILIATION CONFIRMED: Cryptographic trust chain and sequential transactions match RPC ground truth!\n"
        );
        Ok(())
    } else {
        Err(anyhow::anyhow!(
            "Reconciliation discrepancies found: {hash_mismatches} hash mismatches, {count_mismatches} count mismatches, {tx_mismatches} tx mismatches, {auth_failures} auth failures"
        ))
    }
}

pub fn spawn_feed_observer(
    feed_ws_url: String,
    target_tx_hash: String,
    _send_instant: Instant,
) -> oneshot::Receiver<FeedObservation> {
    let (tx, rx) = oneshot::channel();

    tokio::spawn(async move {
        let (ws_stream, _) = match connect_async(&feed_ws_url).await {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!("Failed to connect background feed observer: {e}");
                return;
            }
        };

        let mut read_stream = ws_stream;
        let target_clean = target_tx_hash.trim().to_ascii_lowercase();

        while let Some(msg_res) = read_stream.next().await {
            if let Ok(msg) = msg_res
                && (msg.is_text() || msg.is_binary())
            {
                let data = msg.into_data();
                if let Ok(feed_blocks) = parse_feed_frame(&data) {
                    for block in feed_blocks {
                        for (idx, tx_hash) in block.transactions.iter().enumerate() {
                            if tx_hash.trim().to_ascii_lowercase() == target_clean {
                                let now = Instant::now();
                                let obs = FeedObservation {
                                    sequence_number: block.sequence_number,
                                    block_hash: block.block_hash,
                                    block_timestamp: block.timestamp,
                                    feed_tx_index: idx,
                                    total_txs_in_block: block.transactions.len(),
                                    observed_at: now,
                                    session_generation: 0,
                                    reorg_detected: false,
                                };
                                let _ = tx.send(obs);
                                return;
                            }
                        }
                    }
                }
            }
        }
    });

    rx
}

#[derive(Debug, Clone)]
pub struct StreamCalibrationReport {
    pub total_blocks_analyzed: usize,
    pub mean_inter_block_ms: f64,
    pub median_inter_block_ms: f64,
    pub p90_inter_block_ms: f64,
    pub p99_inter_block_ms: f64,
    pub mean_transport_age_ms: f64,
    pub median_transport_age_ms: f64,
    pub p90_transport_age_ms: f64,
    pub p99_transport_age_ms: f64,
    pub timestamp_advances: usize,
    pub sequence_gaps: usize,
    pub sequence_replays: usize,
}

pub async fn calibrate_stream(
    feed_ws_url: &str,
    chain_id: u64,
    expected_signer: Address,
    sample_blocks: usize,
) -> anyhow::Result<StreamCalibrationReport> {
    println!("\n========================================================");
    println!("⏱️ PASSIVE SEQUENCER FEED STREAM CALIBRATION");
    println!("  Feed Source: {feed_ws_url}");
    println!("  Target Chain ID: {chain_id}");
    println!("  Expected Signer: {expected_signer}");
    println!("  Sample Size: {sample_blocks} consecutive verified blocks");
    println!("========================================================");

    let session = FeedSession::connect(feed_ws_url, chain_id, expected_signer).await?;
    let mut block_rx = session.subscribe_blocks();

    println!("📊 Measuring stream arrival cadence and transport age distribution...\n");

    let mut interval_hist = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3)?;
    let mut age_hist = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3)?;

    let mut prev_arrival: Option<Instant> = None;
    let mut prev_seq: Option<u64> = None;
    let mut prev_ts: Option<u64> = None;

    let mut collected = 0;
    let mut timestamp_advances = 0;
    let mut sequence_gaps = 0;
    let mut sequence_replays = 0;

    while collected < sample_blocks {
        let block = match block_rx.recv().await {
            Ok(b) => b,
            Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                tracing::warn!("Receiver lagged by {n} frames");
                continue;
            }
            Err(_) => break,
        };

        let now_arrival = Instant::now();
        let now_sys_ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64;
        let block_ts_ms = (block.timestamp * 1000) as i64;

        if let Some(prev) = prev_arrival {
            let interval_us = now_arrival.duration_since(prev).as_micros() as u64;
            let _ = interval_hist.record(interval_us);
        }
        prev_arrival = Some(now_arrival);

        let age_ms = (now_sys_ms - block_ts_ms).max(0) as u64;
        let _ = age_hist.record(age_ms);

        if let Some(p_seq) = prev_seq {
            if block.sequence_number <= p_seq {
                sequence_replays += 1;
            } else if block.sequence_number > p_seq + 1 {
                sequence_gaps += 1;
            }
        }
        prev_seq = Some(block.sequence_number);

        if let Some(p_ts) = prev_ts
            && block.timestamp > p_ts
        {
            timestamp_advances += 1;
        }
        prev_ts = Some(block.timestamp);

        collected += 1;
        print!("\r  Progress: {collected}/{sample_blocks} live blocks analyzed...");
        let _ = std::io::stdout().flush();
    }

    println!("\n");

    let report = StreamCalibrationReport {
        total_blocks_analyzed: collected,
        mean_inter_block_ms: interval_hist.mean() / 1000.0,
        median_inter_block_ms: interval_hist.value_at_quantile(0.50) as f64 / 1000.0,
        p90_inter_block_ms: interval_hist.value_at_quantile(0.90) as f64 / 1000.0,
        p99_inter_block_ms: interval_hist.value_at_quantile(0.99) as f64 / 1000.0,
        mean_transport_age_ms: age_hist.mean(),
        median_transport_age_ms: age_hist.value_at_quantile(0.50) as f64,
        p90_transport_age_ms: age_hist.value_at_quantile(0.90) as f64,
        p99_transport_age_ms: age_hist.value_at_quantile(0.99) as f64,
        timestamp_advances,
        sequence_gaps,
        sequence_replays,
    };

    print_stream_table(&report);
    Ok(report)
}

fn print_stream_table(report: &StreamCalibrationReport) {
    println!("📊 PASSIVE SEQUENCER FEED STREAM REPORT");
    println!("┌────────────────────────────────────┬────────────────────┐");
    println!("│ Metric                             │ Measured Value     │");
    println!("├────────────────────────────────────┼────────────────────┤");
    println!(
        "│ Analyzed Live Blocks               │ {:>18} │",
        report.total_blocks_analyzed
    );
    println!(
        "│ Mean Inter-Block Arrival Cadence   │ {:>16.2}ms │",
        report.mean_inter_block_ms
    );
    println!(
        "│ Median Inter-Block Arrival (p50)   │ {:>16.2}ms │",
        report.median_inter_block_ms
    );
    println!(
        "│ p90 Inter-Block Arrival            │ {:>16.2}ms │",
        report.p90_inter_block_ms
    );
    println!(
        "│ p99 Inter-Block Arrival            │ {:>16.2}ms │",
        report.p99_inter_block_ms
    );
    println!(
        "│ Mean Feed Transport Age            │ {:>16.2}ms │",
        report.mean_transport_age_ms
    );
    println!(
        "│ Median Feed Transport Age (p50)    │ {:>16.2}ms │",
        report.median_transport_age_ms
    );
    println!(
        "│ p90 Feed Transport Age             │ {:>16.2}ms │",
        report.p90_transport_age_ms
    );
    println!(
        "│ p99 Feed Transport Age             │ {:>16.2}ms │",
        report.p99_transport_age_ms
    );
    println!(
        "│ Timestamp Step Changes             │ {:>18} │",
        report.timestamp_advances
    );
    println!(
        "│ Sequence Gaps Detected             │ {:>18} │",
        report.sequence_gaps
    );
    println!(
        "│ Sequence Replays Detected          │ {:>18} │",
        report.sequence_replays
    );
    println!("└────────────────────────────────────┴────────────────────┘");
    println!("ℹ️ Passive calibration reveals transport delivery age and block cadence.");
    println!("   Run 'calibrate probe' with funded credentials to derive optimal S*.\n");
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum BoundaryClassification {
    Premature,           // block_timestamp < target_second (too early, would revert onchain)
    ExactTargetBoundary, // first sequence of target_second
    IntraSecondLate,     // subsequent sequence within target_second
    DelayedNextSecond,   // block_timestamp > target_second
    BoundaryUnresolved,  // boundary_seq == None (first sequence not captured / missed in window)
    FeedMissed,          // not seen in feed
}

/// Classifies target second boundary matching with strict proof:
/// If boundary sequence was not observed in the live stream window, we CANNOT infer
/// whether this block was the boundary sequence or late; it is strictly BoundaryUnresolved.
pub fn classify_boundary(
    feed_block_sequence: Option<u64>,
    feed_block_timestamp: Option<u64>,
    target_second: u64,
    boundary_target_sequence: Option<u64>,
) -> (BoundaryClassification, bool) {
    match (feed_block_timestamp, feed_block_sequence) {
        (Some(feed_ts), Some(feed_seq)) => {
            if feed_ts < target_second {
                (BoundaryClassification::Premature, false)
            } else if feed_ts > target_second {
                (BoundaryClassification::DelayedNextSecond, false)
            } else {
                // feed_ts == target_second
                match boundary_target_sequence {
                    Some(b_seq) => {
                        if feed_seq == b_seq {
                            (BoundaryClassification::ExactTargetBoundary, true)
                        } else {
                            (BoundaryClassification::IntraSecondLate, false)
                        }
                    }
                    None => {
                        // Crucial fix: boundary sequence was not observed, cannot claim exact boundary
                        (BoundaryClassification::BoundaryUnresolved, false)
                    }
                }
            }
        }
        _ => (BoundaryClassification::FeedMissed, false),
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CalibrationArtifact {
    pub generated_at_secs: u64,
    pub random_seed: u64,
    pub chain_id: u64,
    pub sequencer_domain: String,
    pub resolved_ingress_ip: String,
    pub feed_ws_url: String,
    pub feed_signer: Address,
    pub total_attempts: usize,
    pub optimal_offset_ms: i64,
    pub p_overall_win: f64,
    pub p_rank0_given_feed: f64,
    pub p_accepted: f64,
    pub candidate_offsets_ms: Vec<i64>,
    pub probes_per_bucket: usize,
    pub cpu_core_id: usize,
    pub base_fee_wei: u128,
    pub base_fee_multiplier: f64,
    pub max_priority_fee_per_gas: u64,
    pub buckets: Vec<OffsetBucketStats>,
    /// Best empirical `t_fire - t_obs(last_block_before_T)` in milliseconds.
    /// Feed this into `timing.phase_delta_edge_ms` for `phase_mode = "adjust"`.
    #[serde(default)]
    pub optimal_edge_offset_ms: Option<f64>,
    /// Number of trials that contributed a previous-block observation.
    #[serde(default)]
    pub edge_sample_count: usize,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct OffsetBucketStats {
    pub offset_ms: i64,
    pub total_attempts: usize,
    pub ingress_accepted_count: usize,
    pub p_accepted: f64,
    pub feed_observed_count: usize,
    pub p_feed_given_accepted: f64,
    pub target_boundary_count: usize,
    pub p_target_boundary_given_feed: f64,
    pub premature_count: usize,
    pub boundary_unresolved_count: usize,
    pub intra_second_late_count: usize,
    pub delayed_next_second_count: usize,
    pub rank0_observed_count: usize,
    pub p_rank0_given_feed: f64,
    pub p_rank0_unconditional: f64,
    pub rank_le1_matches: usize,
    pub p_rank_le1_given_feed: f64,
    pub receipt_found_count: usize,
    pub p_receipt_found_given_accepted: f64,
    pub receipt_success_count: usize,
    pub p_receipt_success_given_accepted: f64,
    pub p_receipt_success_unconditional: f64,
    pub reconciliation_passed_count: usize,
    pub p_reconciliation_given_receipt: f64,
    pub overall_win_count: usize,
    pub p_overall_win: f64,
    pub mean_ingress_rtt_ms: f64,
    pub mean_feed_latency_ms: f64,
    pub mean_schedule_error_us: f64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ProbeTrialResult {
    pub candidate_offset_ms: i64,
    pub target_second: u64,
    pub scheduled_at_unix_ms: i64,
    pub target_unix_ns: u64,
    pub actual_send_unix_ns: u64,
    pub write_complete_unix_ns: u64,
    pub schedule_error_us: i64,
    pub boundary_target_sequence: Option<u64>,
    pub boundary_classification: BoundaryClassification,
    pub target_block_matched: bool,
    pub ingress_accepted: bool,
    pub ingress_rtt_us: Option<u64>,
    pub ingress_error: Option<String>,
    pub socket_poisoned_reconnected: bool,
    pub feed_observed: bool,
    pub feed_latency_us: Option<u64>,
    pub feed_block_sequence: Option<u64>,
    pub feed_block_timestamp: Option<u64>,
    pub feed_block_hash: Option<String>,
    pub feed_tx_index: Option<usize>,
    pub feed_session_generation: u64,
    pub feed_reconnected: bool,
    pub feed_reorg_detected: bool,
    pub receipt_found: bool,
    pub receipt_status: Option<bool>,
    pub reconciliation_passed: Option<bool>,
    /// `t_obs(last block before target_second) - target_second`, in milliseconds.
    /// Always negative: the left edge of the FIFO window precedes T.
    #[serde(default)]
    pub prev_block_observed_offset_ms: Option<f64>,
}

/// Same `0x00` warm-up probe used by the production race, so calibration and
/// firing share an identical socket lifecycle (fresh TLS session -> drained probe).
async fn warm_ingress_socket(
    stream: &mut tokio_rustls::client::TlsStream<tokio::net::TcpStream>,
    domain: &str,
) -> anyhow::Result<()> {
    let payload = crate::signer::format_raw_json_rpc_post(
        domain,
        "{\"jsonrpc\":\"2.0\",\"id\":999,\"method\":\"eth_sendRawTransaction\",\"params\":[\"0x00\"]}",
    );
    crate::transport::execution::fast_write_and_flush(
        stream,
        &payload,
        Duration::from_millis(500),
    )?;
    crate::transport::execution::drain_http_response(stream, Duration::from_secs(2)).await?;
    Ok(())
}

/// Fire-time offset relative to the observed left edge of the target FIFO
/// window. Both inputs are expressed relative to the target second `T`:
/// `fire = T + candidate_offset`, `left_edge = T + prev_observed_offset`.
fn edge_offset_ms(candidate_offset_ms: i64, prev_block_observed_offset_ms: f64) -> f64 {
    candidate_offset_ms as f64 - prev_block_observed_offset_ms
}

struct ProbeFireResult {
    actual_send_unix_ns: u64,
    write_start: Instant,
    write_res: anyhow::Result<(Instant, Instant, Instant)>,
}

/// Spins and fires a probe on a dedicated short-lived OS thread, returning the
/// stream through a oneshot. The Tokio worker is never blocked at SCHED_FIFO and
/// never runs the spin loop, so the feed epoll driver cannot be starved during
/// the `prev_block_observed_offset_ms` measurement.
async fn fire_probe_on_thread(
    mut stream: tokio_rustls::client::TlsStream<tokio::net::TcpStream>,
    prepared: Option<crate::transport::prepared_tls::PreparedRecord>,
    payload: Vec<u8>,
    target_unix_ns: u64,
    core_id: usize,
    fifo_priority: Option<i32>,
) -> (
    Option<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>,
    anyhow::Result<ProbeFireResult>,
) {
    let (tx, rx) = tokio::sync::oneshot::channel();

    let spawn_result = std::thread::Builder::new()
        .name("probe-fire".into())
        .spawn(move || {
            crate::transport::execution::pin_thread_to_core(core_id);
            if let Some(prio) = fifo_priority {
                crate::transport::execution::set_realtime_fifo(prio);
            }
            let now_ns = crate::transport::execution::unix_now_ns();
            let target_instant =
                Instant::now() + Duration::from_nanos(target_unix_ns.saturating_sub(now_ns));
            crate::transport::execution::spin_until(target_instant);

            let actual_send_unix_ns = crate::transport::execution::unix_now_ns();
            let write_start = Instant::now();

            #[cfg(unix)]
            let write_res = match prepared {
                Some(record) => {
                    use std::os::fd::AsRawFd;
                    let fd = stream.get_ref().0.as_raw_fd();
                    crate::transport::execution::raw_send_all(
                        fd,
                        &record.bytes,
                        Instant::now() + Duration::from_millis(500),
                    )
                    .map(|(start, complete)| (start, complete, complete))
                }
                None => crate::transport::execution::fast_write_and_flush(
                    &mut stream,
                    &payload,
                    Duration::from_millis(500),
                ),
            };
            #[cfg(not(unix))]
            let write_res = crate::transport::execution::fast_write_and_flush(
                &mut stream,
                &payload,
                Duration::from_millis(500),
            );

            let _ = tx.send((
                stream,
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
        Ok((stream, result)) => (Some(stream), Ok(result)),
        Err(_) => (
            None,
            Err(anyhow::anyhow!("calibration firing thread panicked")),
        ),
    }
}

pub async fn calibrate_probe(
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
    crate::transport::execution::lock_process_memory();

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
    let max_prio_fee = cfg.timing.max_priority_fee_per_gas as u128;

    println!("  Onchain Base Fee:        {base_fee} wei");
    println!(
        "  Effective Max Fee/Gas:   {max_fee_per_gas} wei (multiplier: {})",
        cfg.timing.base_fee_multiplier
    );
    println!("  Max Priority Fee:        {max_prio_fee} wei");

    // 1. Connect persistent, verified FeedSession
    let feed_session = FeedSession::connect(
        &cfg.network.sequencer_feed_ws,
        cfg.network.chain_id,
        cfg.network.sequencer_signer_address,
    )
    .await?;

    // 2. Connect primary ingress socket & record resolved IP (deterministic connection)
    let tls_config = crate::transport::socket::create_tls_config()?;
    let (resolved_ingress_ip, target_socket_addr) =
        crate::transport::socket::resolve_pinned_or_dns(
            &cfg.network.sequencer_domain,
            cfg.network.selected_ingress_ip.as_deref(),
        )
        .await?;

    let mut primary_stream = crate::transport::socket::connect_tls_to_addr(
        &cfg.network.sequencer_domain,
        target_socket_addr,
        Arc::clone(&tls_config),
    )
    .await?;
    println!(
        "  ✅ Warm Keep-Alive TLS socket deterministically connected to {target_socket_addr} ({resolved_ingress_ip})"
    );
    if let Err(e) = warm_ingress_socket(&mut primary_stream, &cfg.network.sequencer_domain).await {
        println!("  ⚠️ Initial warm-up probe failed: {e}. Reconnecting a fresh socket...");
        primary_stream = crate::transport::socket::connect_tls_to_addr(
            &cfg.network.sequencer_domain,
            target_socket_addr,
            Arc::clone(&tls_config),
        )
        .await?;
        warm_ingress_socket(&mut primary_stream, &cfg.network.sequencer_domain).await?;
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
            rng_state = rng_state.wrapping_mul(6364136223846793005).wrapping_add(1);
            let j = (rng_state >> 33) as usize % (i + 1);
            round_offsets.swap(i, j);
        }

        for offset in round_offsets {
            trial_num += 1;
            println!(
                "--- [Trial {trial_num}/{total_trials}] Candidate Offset: {:+}ms (Round {round}/{probes_per_bucket}) ---",
                offset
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
            let pre_send_generation = feed_session.session_generation();
            let feed_rx = feed_session.subscribe_tx(&tx.tx_hash).await;

            // Pre-encrypt on the cold path exactly like the production fire path.
            let prepared = match crate::transport::prepared_tls::preencrypt_request(
                &mut primary_stream,
                &tx.http_payload,
            ) {
                crate::transport::prepared_tls::PreEncryptOutcome::Ready(record) => Some(record),
                crate::transport::prepared_tls::PreEncryptOutcome::Fallback(reason) => {
                    println!(
                        "  ℹ️ Probe pre-encryption skipped ({reason}); using state-machine path"
                    );
                    None
                }
                crate::transport::prepared_tls::PreEncryptOutcome::Poisoned(e) => {
                    // rustls may have advanced its sequence number; firing a
                    // classic record here would desynchronize the TLS stream.
                    println!(
                        "  🚨 Pre-encryption poisoned the probe stream ({e}); reconnecting and skipping this trial"
                    );
                    boundary_task.abort();
                    feed_session.unsubscribe_tx(&tx.tx_hash).await;
                    primary_stream = crate::transport::socket::connect_tls_to_addr(
                        &cfg.network.sequencer_domain,
                        target_socket_addr,
                        Arc::clone(&tls_config),
                    )
                    .await?;
                    let _ = warm_ingress_socket(&mut primary_stream, &cfg.network.sequencer_domain)
                        .await;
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

            primary_stream = match stream_back {
                Some(stream) => stream,
                None => {
                    if let Err(e) = fired {
                        println!("  ⚠️ Firing thread failed ({e}); reconnecting socket");
                    }
                    boundary_task.abort();
                    feed_session.unsubscribe_tx(&tx.tx_hash).await;
                    primary_stream = crate::transport::socket::connect_tls_to_addr(
                        &cfg.network.sequencer_domain,
                        target_socket_addr,
                        Arc::clone(&tls_config),
                    )
                    .await?;
                    let _ = warm_ingress_socket(&mut primary_stream, &cfg.network.sequencer_domain)
                        .await;
                    continue;
                }
            };

            let fired = match fired {
                Ok(fired) => fired,
                Err(e) => {
                    println!("  ⚠️ Firing result lost ({e}); reconnecting socket");
                    boundary_task.abort();
                    feed_session.unsubscribe_tx(&tx.tx_hash).await;
                    primary_stream = crate::transport::socket::connect_tls_to_addr(
                        &cfg.network.sequencer_domain,
                        target_socket_addr,
                        Arc::clone(&tls_config),
                    )
                    .await?;
                    let _ = warm_ingress_socket(&mut primary_stream, &cfg.network.sequencer_domain)
                        .await;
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
                if let Ok(new_stream) = crate::transport::socket::connect_tls_to_addr(
                    &cfg.network.sequencer_domain,
                    target_socket_addr,
                    Arc::clone(&tls_config),
                )
                .await
                {
                    primary_stream = new_stream;
                    let _ = warm_ingress_socket(&mut primary_stream, &cfg.network.sequencer_domain)
                        .await;
                    println!(
                        "  🔄 Successfully reconnected and re-warmed Keep-Alive TLS socket to {target_socket_addr}"
                    );
                }
                trials.push(trial_res);
                continue;
            }

            let http_resp_res = crate::transport::execution::drain_http_response(
                &mut primary_stream,
                Duration::from_secs(5),
            )
            .await;
            let ingress_rtt_us = write_start.elapsed().as_micros() as u64;
            trial_res.ingress_rtt_us = Some(ingress_rtt_us);

            let http_resp = match http_resp_res {
                Ok(resp) => resp,
                Err(e) => {
                    println!(
                        "  ❌ Ingress read error/timeout: {e}. Marking connection poisoned, reconnecting..."
                    );
                    trial_res.ingress_error = Some(e.to_string());
                    trial_res.socket_poisoned_reconnected = true;
                    feed_session.unsubscribe_tx(&tx.tx_hash).await;
                    if let Ok(new_stream) = crate::transport::socket::connect_tls_to_addr(
                        &cfg.network.sequencer_domain,
                        target_socket_addr,
                        Arc::clone(&tls_config),
                    )
                    .await
                    {
                        primary_stream = new_stream;
                        let _ =
                            warm_ingress_socket(&mut primary_stream, &cfg.network.sequencer_domain)
                                .await;
                        println!(
                            "  🔄 Successfully reconnected and re-warmed Keep-Alive TLS socket to {target_socket_addr}"
                        );
                    }
                    trials.push(trial_res);
                    continue;
                }
            };

            let parsed_result =
                crate::transport::response::parse_json_rpc_result::<String>(&http_resp.body);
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
                        && let Ok(new_stream) = crate::transport::socket::connect_tls_to_addr(
                            &cfg.network.sequencer_domain,
                            target_socket_addr,
                            Arc::clone(&tls_config),
                        )
                        .await
                    {
                        primary_stream = new_stream;
                        let _ =
                            warm_ingress_socket(&mut primary_stream, &cfg.network.sequencer_domain)
                                .await;
                    }
                }
            }

            // Await Feed observation
            match tokio::time::timeout(Duration::from_secs(5), feed_rx).await {
                Ok(Ok(obs)) => {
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
                        obs.reorg_detected || feed_session.reorg_detected();
                }
                _ => {
                    println!("  ⚠️ Feed observation timed out for probe.");
                    feed_session.unsubscribe_tx(&tx.tx_hash).await;
                }
            }

            // Classify target second boundary matching
            let (boundary_seq_opt, _, prev_obs_ns, _) =
                boundary_task.await.unwrap_or((None, None, None, None));
            trial_res.boundary_target_sequence = boundary_seq_opt;
            trial_res.prev_block_observed_offset_ms = prev_obs_ns.map(|ns| {
                (ns as i128 - target_second as i128 * 1_000_000_000) as f64 / 1_000_000.0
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
            .filter(|t| t.feed_tx_index.map(|idx| idx <= 1).unwrap_or(false))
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
        let mean_ingress = if !ingress_rtts.is_empty() {
            ingress_rtts.iter().sum::<f64>() / ingress_rtts.len() as f64
        } else {
            0.0
        };

        let feed_lats: Vec<f64> = bucket_trials
            .iter()
            .filter_map(|t| t.feed_latency_us.map(|u| u as f64 / 1000.0))
            .collect();
        let mean_feed = if !feed_lats.is_empty() {
            feed_lats.iter().sum::<f64>() / feed_lats.len() as f64
        } else {
            0.0
        };

        let sched_errors: Vec<f64> = bucket_trials
            .iter()
            .map(|t| t.schedule_error_us as f64)
            .collect();
        let mean_sched_err = if !sched_errors.is_empty() {
            sched_errors.iter().sum::<f64>() / sched_errors.len() as f64
        } else {
            0.0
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

    let optimal_offset = best_bucket.as_ref().map(|b| b.offset_ms).unwrap_or(0);
    let p_overall_win_best = best_bucket.as_ref().map(|b| b.p_overall_win).unwrap_or(0.0);
    let p_rank0_best = best_bucket
        .as_ref()
        .map(|b| b.p_rank0_given_feed)
        .unwrap_or(0.0);
    let p_accepted_best = best_bucket.as_ref().map(|b| b.p_accepted).unwrap_or(0.0);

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

    #[derive(Clone, Copy)]
    struct EdgeBin {
        center_ms: f64,
        samples: usize,
        hit_rate: f64,
        win_rate: f64,
        premature: usize,
    }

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

/// Synchronously spins to `target_unix_ns` and sends either the whole TLS 1.3
/// record or a pre-staged prefix + final byte. Returns the instant the final
/// byte push started (the fair A/B measurement origin).
#[cfg(unix)]
fn arm_and_send(
    stream: &mut tokio_rustls::client::TlsStream<tokio::net::TcpStream>,
    prepared: &crate::transport::prepared_tls::PreparedRecord,
    target_unix_ns: u64,
    lead_ms: u64,
    spin_lead_ms: u64,
    core_id: usize,
) -> anyhow::Result<Instant> {
    use std::os::fd::AsRawFd;
    crate::transport::execution::pin_thread_to_core(core_id);

    let now_ns = crate::transport::execution::unix_now_ns();
    let target_instant =
        Instant::now() + Duration::from_nanos(target_unix_ns.saturating_sub(now_ns));
    let fd = stream.get_ref().0.as_raw_fd();

    let spin_precision = Duration::from_millis(spin_lead_ms.max(1));
    let can_prestage = lead_ms > 0
        && target_instant
            > Instant::now() + Duration::from_millis(lead_ms) + Duration::from_millis(2);

    if can_prestage {
        let prestage_instant = target_instant - Duration::from_millis(lead_ms);
        // Prefix accuracy is not critical; never sleep between the prefix and
        // the last byte, or a nanosleep overshoot misses T.
        crate::transport::execution::sleep_then_spin_until(
            prestage_instant,
            Duration::from_millis(2),
        );
        let (prefix, last_byte) = prepared.split_last_byte();
        crate::transport::execution::raw_send_all(
            fd,
            prefix,
            Instant::now() + Duration::from_millis(200),
        )?;
        crate::transport::execution::sleep_then_spin_until(target_instant, spin_precision);
        let final_send_start = Instant::now();
        crate::transport::execution::raw_send_all(
            fd,
            last_byte,
            Instant::now() + Duration::from_millis(500),
        )?;
        Ok(final_send_start)
    } else {
        crate::transport::execution::sleep_then_spin_until(target_instant, spin_precision);
        let final_send_start = Instant::now();
        crate::transport::execution::raw_send_all(
            fd,
            &prepared.bytes,
            Instant::now() + Duration::from_millis(500),
        )?;
        Ok(final_send_start)
    }
}

/// Zero-gas A/B test of last-byte TLS pre-staging against the live Envoy.
///
/// Both arms use the same pre-encrypted TLS 1.3 record and differ only in TCP
/// fragmentation: the "full" arm pushes the record at the target instant, the
/// "staged" arm pushes all but the final AEAD byte `lead_ms` earlier.
pub async fn calibrate_prestage(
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
    crate::transport::execution::lock_process_memory();

    let tls_config = crate::transport::socket::create_tls_config()?;
    let (ingress, addr) = crate::transport::socket::resolve_pinned_or_dns(
        &cfg.network.sequencer_domain,
        cfg.network.selected_ingress_ip.as_deref(),
    )
    .await?;

    let body = "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"eth_sendRawTransaction\",\"params\":[\"0x00\"]}";
    let payload = crate::signer::format_raw_json_rpc_post(&cfg.network.sequencer_domain, body);

    println!("  Ingress: {ingress} ({addr})");
    let mut stream = crate::transport::socket::connect_tls_to_addr(
        &cfg.network.sequencer_domain,
        addr,
        Arc::clone(&tls_config),
    )
    .await?;

    // Warm the connection and validate that the probe gets a response at all.
    crate::transport::execution::fast_write_and_flush(
        &mut stream,
        &payload,
        Duration::from_millis(500),
    )?;
    crate::transport::execution::drain_http_response(&mut stream, Duration::from_secs(2))
        .await
        .map_err(|e| anyhow::anyhow!("Warm-up probe failed: {e}"))?;
    println!("  ✅ Connection warm; starting interleaved A/B schedule...\n");

    let mut full_hist = Histogram::<u64>::new_with_bounds(1, 10_000_000, 3)?;
    let mut staged_hist = Histogram::<u64>::new_with_bounds(1, 10_000_000, 3)?;
    let mut full_failures = 0usize;
    let mut staged_failures = 0usize;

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
            let target_unix_ns =
                (target_second as i128 * 1_000_000_000 + offset_ms as i128 * 1_000_000) as u64;

            // Re-encrypt with a fresh TLS record sequence number ~200ms early.
            let prep_at = target_unix_ns.saturating_sub(200_000_000);
            let now_ns = crate::transport::execution::unix_now_ns();
            if prep_at > now_ns {
                tokio::time::sleep(Duration::from_nanos(prep_at - now_ns)).await;
            }

            let prepared =
                match crate::transport::prepared_tls::preencrypt_request(&mut stream, &payload) {
                    crate::transport::prepared_tls::PreEncryptOutcome::Ready(record) => record,
                    crate::transport::prepared_tls::PreEncryptOutcome::Fallback(reason) => {
                        anyhow::bail!(
                            "Pre-staging requires a clean single TLS 1.3 record: {reason}"
                        )
                    }
                    crate::transport::prepared_tls::PreEncryptOutcome::Poisoned(e) => {
                        println!("  ⚠️ pre-encrypt failed ({e}); reconnecting socket");
                        if staged {
                            staged_failures += 1;
                        } else {
                            full_failures += 1;
                        }
                        stream = crate::transport::socket::connect_tls_to_addr(
                            &cfg.network.sequencer_domain,
                            addr,
                            Arc::clone(&tls_config),
                        )
                        .await?;
                        let _ =
                            warm_ingress_socket(&mut stream, &cfg.network.sequencer_domain).await;
                        continue;
                    }
                };

            // Leave 15ms for the scoped thread to spawn/pin, plus the lead.
            let spin_lead_ms = if staged { lead_ms + 15 } else { 15 };
            let arm_start_ns = target_unix_ns.saturating_sub(spin_lead_ms * 1_000_000);
            let now_ns = crate::transport::execution::unix_now_ns();
            if arm_start_ns > now_ns {
                tokio::time::sleep(Duration::from_nanos(arm_start_ns - now_ns)).await;
            }

            let core_id = cfg.timing.primary_core_id;
            let spin_lead_ms = cfg.timing.spin_lead_time_ms;
            let staged_lead = if staged { lead_ms } else { 0 };
            let send_result = std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        arm_and_send(
                            &mut stream,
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
                    println!(
                        "  ⚠️ {} arm send failed: {e}",
                        if staged { "staged" } else { "full" }
                    );
                    if staged {
                        staged_failures += 1;
                    } else {
                        full_failures += 1;
                    }
                    stream = crate::transport::socket::connect_tls_to_addr(
                        &cfg.network.sequencer_domain,
                        addr,
                        Arc::clone(&tls_config),
                    )
                    .await?;
                    let _ = warm_ingress_socket(&mut stream, &cfg.network.sequencer_domain).await;
                    continue;
                }
            };

            match crate::transport::execution::drain_http_response_timed(
                &mut stream,
                Duration::from_secs(2),
            )
            .await
            {
                Ok((_resp, first_byte_at)) => {
                    let rtt_us = first_byte_at
                        .saturating_duration_since(final_send_start)
                        .as_micros() as u64;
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
                    use std::io::Write;
                    let _ = std::io::stdout().flush();
                }
                Err(e) => {
                    println!(
                        "\n  ⚠️ {} arm response failed: {e}",
                        if staged { "staged" } else { "full" }
                    );
                    if staged {
                        staged_failures += 1;
                    } else {
                        full_failures += 1;
                    }
                    stream = crate::transport::socket::connect_tls_to_addr(
                        &cfg.network.sequencer_domain,
                        addr,
                        Arc::clone(&tls_config),
                    )
                    .await?;
                    let _ = warm_ingress_socket(&mut stream, &cfg.network.sequencer_domain).await;
                }
            }
        }
    }
    println!("\n");

    let fmt = |h: &Histogram<u64>, q: f64| h.value_at_quantile(q) as f64 / 1000.0;
    println!("📊 PRE-STAGING A/B RESULT (time from final byte to first response byte)");
    println!("┌─────────────┬────────┬──────────┬──────────┬──────────┬──────────┐");
    println!("│ Arm         │ N      │ p50      │ p90      │ p99      │ Failures │");
    println!("├─────────────┼────────┼──────────┼──────────┼──────────┼──────────┤");
    println!(
        "│ Full record │ {:<6} │ {:>6.2}ms │ {:>6.2}ms │ {:>6.2}ms │ {:<8} │",
        full_hist.len(),
        fmt(&full_hist, 0.50),
        fmt(&full_hist, 0.90),
        fmt(&full_hist, 0.99),
        full_failures
    );
    println!(
        "│ Pre-staged  │ {:<6} │ {:>6.2}ms │ {:>6.2}ms │ {:>6.2}ms │ {:<8} │",
        staged_hist.len(),
        fmt(&staged_hist, 0.50),
        fmt(&staged_hist, 0.90),
        fmt(&staged_hist, 0.99),
        staged_failures
    );
    println!("└─────────────┴────────┴──────────┴──────────┴──────────┴──────────┘");

    let full_p90 = fmt(&full_hist, 0.90).max(0.001);
    let staged_p90 = fmt(&staged_hist, 0.90);
    let improvement = 1.0 - staged_p90 / full_p90;
    println!(
        "  p90 delta:         {:+.1}% (staged vs full)",
        improvement * 100.0
    );

    if staged_hist.len() >= 20
        && full_hist.len() >= 20
        && staged_failures == 0
        && improvement > 0.05
    {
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

    Ok(())
}

fn print_transfer_matrix_table(artifact: &CalibrationArtifact) {
    println!("📊 EMPIRICAL TRANSFER FUNCTION MATRIX (S* OBJECTIVE OPTIMIZATION)");
    println!(
        "┌─────────────┬─────────┬──────────────┬──────────────┬──────────────┬──────────────┬──────────────┬──────────────┬──────────────┐"
    );
    println!(
        "│ Offset (ms) │ Att/Acc │ P(Accept)    │ P(Bound|Feed)│ P(Rank0|Feed)│ P(RecOK|Acc) │ P(Win All)   │ Mean Ingress │ SchedErr(µs) │"
    );
    println!(
        "├─────────────┼─────────┼──────────────┼──────────────┼──────────────┼──────────────┼──────────────┼──────────────┼──────────────┤"
    );
    for b in &artifact.buckets {
        println!(
            "│ {:>11} │ {:>3}/{:<3} │ {:>11.1}% │ {:>11.1}% │ {:>11.1}% │ {:>11.1}% │ {:>11.1}% │ {:>10.2}ms │ {:>+11.1}µs │",
            format!("{:+}", b.offset_ms),
            b.total_attempts,
            b.ingress_accepted_count,
            b.p_accepted * 100.0,
            b.p_target_boundary_given_feed * 100.0,
            b.p_rank0_given_feed * 100.0,
            b.p_receipt_success_given_accepted * 100.0,
            b.p_overall_win * 100.0,
            b.mean_ingress_rtt_ms,
            b.mean_schedule_error_us
        );
        if b.boundary_unresolved_count > 0 {
            println!(
                "  ⚠️ Warning: Bucket {:+}ms had {} unresolved boundary sequence(s)",
                b.offset_ms, b.boundary_unresolved_count
            );
        }
    }
    println!(
        "└─────────────┴─────────┴──────────────┴──────────────┴──────────────┴──────────────┴──────────────┴──────────────┴──────────────┘"
    );
    println!(
        "🎯 EMPIRICAL OPTIMAL LEAD TIME S* = {:+} ms (P(Win All): {:.1}%, P(Rank0|Feed): {:.1}%, P(Bound|Feed): {:.1}%, P(Accept): {:.1}%)\n",
        artifact.optimal_offset_ms,
        artifact.p_overall_win * 100.0,
        artifact.p_rank0_given_feed * 100.0,
        artifact
            .buckets
            .iter()
            .find(|b| b.offset_ms == artifact.optimal_offset_ms)
            .map(|b| b.p_target_boundary_given_feed * 100.0)
            .unwrap_or(0.0),
        artifact.p_accepted * 100.0
    );
}

pub async fn verify_l1_sequencer(
    l1_rpc_url: &str,
    inbox_address: Address,
    sequencer_signer: Address,
) -> anyhow::Result<bool> {
    println!("\n========================================================");
    println!("⛓️ ONCHAIN ETHEREUM L1 SEQUENCER INBOX VERIFICATION");
    println!("  L1 RPC URL:              {l1_rpc_url}");
    println!("  L1 SequencerInbox:       {inbox_address}");
    println!("  Sequencer Signer:        {sequencer_signer}");
    println!("========================================================");

    let l1_provider = ProviderBuilder::new().connect_http(l1_rpc_url.parse()?);
    let inbox = crate::contracts::l1::ISequencerInbox::new(inbox_address, &l1_provider);

    println!("📡 Querying ISequencerInbox.isBatchPoster({sequencer_signer}) on Ethereum L1...");
    let res = inbox.isBatchPoster(sequencer_signer).call().await?;
    let is_batch_poster = res;

    println!("--------------------------------------------------------");
    println!("  Result: isBatchPoster = {is_batch_poster}");
    if is_batch_poster {
        println!(
            "  ✅ VERIFIED: Signer {sequencer_signer} is an AUTHORIZED BatchPoster in the configured Ethereum L1 SequencerInbox contract ({inbox_address})!"
        );
        println!("✨ Cryptographic root of trust successfully anchored to Ethereum Mainnet.\n");
        Ok(true)
    } else {
        println!("  ❌ FAILED: Signer {sequencer_signer} is NOT an authorized BatchPoster on L1!");
        Err(anyhow::anyhow!(
            "Signer {} is not authorized on L1 SequencerInbox {}",
            sequencer_signer,
            inbox_address
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edge_offset_is_fire_minus_left_edge() {
        // Fire at T+5ms, left edge observed at T-80ms -> the shot is 85ms after
        // the FIFO window opened.
        assert!((edge_offset_ms(5, -80.0) - 85.0).abs() < 1e-9);
        // Both relative to T: offset - prev_offset.
        assert!((edge_offset_ms(-10, -90.0) - 80.0).abs() < 1e-9);
        assert!((edge_offset_ms(0, -2.5) - 2.5).abs() < 1e-9);
    }

    #[test]
    fn test_classify_boundary_exact() {
        let (class, matched) =
            classify_boundary(Some(100), Some(1700000002), 1700000002, Some(100));
        assert_eq!(class, BoundaryClassification::ExactTargetBoundary);
        assert!(matched);
    }

    #[test]
    fn test_classify_boundary_intra_second_late() {
        let (class, matched) =
            classify_boundary(Some(105), Some(1700000002), 1700000002, Some(100));
        assert_eq!(class, BoundaryClassification::IntraSecondLate);
        assert!(!matched);
    }

    #[test]
    fn test_classify_boundary_premature() {
        let (class, matched) = classify_boundary(Some(99), Some(1700000001), 1700000002, Some(100));
        assert_eq!(class, BoundaryClassification::Premature);
        assert!(!matched);
    }

    #[test]
    fn test_classify_boundary_delayed_next_second() {
        let (class, matched) =
            classify_boundary(Some(110), Some(1700000003), 1700000002, Some(100));
        assert_eq!(class, BoundaryClassification::DelayedNextSecond);
        assert!(!matched);
    }

    #[test]
    fn test_classify_boundary_unresolved_when_boundary_seq_none() {
        // When feed timestamp matches target second but boundary sequence was NOT observed:
        // Must be classified as BoundaryUnresolved and matched MUST be false!
        let (class, matched) = classify_boundary(Some(100), Some(1700000002), 1700000002, None);
        assert_eq!(class, BoundaryClassification::BoundaryUnresolved);
        assert!(!matched);
    }

    #[test]
    fn test_classify_boundary_feed_missed() {
        let (class, matched) = classify_boundary(None, None, 1700000002, Some(100));
        assert_eq!(class, BoundaryClassification::FeedMissed);
        assert!(!matched);
    }

    #[test]
    fn test_schedule_error_calculation() {
        let target_second: u64 = 1700000002;
        let offset_ms: i64 = -15;
        let target_unix_ns =
            ((target_second as i64 * 1_000_000_000) + (offset_ms * 1_000_000)) as u64;
        assert_eq!(target_unix_ns, 1700000001985000000);

        // Fired 25,000 ns (25 µs) late:
        let actual_send_unix_ns = target_unix_ns + 25_000;
        let schedule_error_us = (actual_send_unix_ns as i64 - target_unix_ns as i64) / 1_000;
        assert_eq!(schedule_error_us, 25);

        // Fired 10,000 ns (10 µs) early:
        let actual_send_early = target_unix_ns - 10_000;
        let schedule_error_early = (actual_send_early as i64 - target_unix_ns as i64) / 1_000;
        assert_eq!(schedule_error_early, -10);
    }
}
