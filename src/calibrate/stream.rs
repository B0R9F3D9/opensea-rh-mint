//! Passive stream calibration: cadence and transport-age distribution.

use crate::transport::FeedSession;
use alloy::primitives::Address;
use hdrhistogram::Histogram;
use std::io::Write;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone)]
pub(crate) struct StreamCalibrationReport {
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

pub(crate) async fn calibrate_stream(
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

    let session = FeedSession::connect_with_budget(
        feed_ws_url,
        chain_id,
        expected_signer,
        Duration::from_secs(15),
    )
    .await?;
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
