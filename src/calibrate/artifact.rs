//! Calibration artifact: the persisted transfer function and its report table.

use super::boundary::BoundaryClassification;
use alloy::primitives::Address;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct CalibrationArtifact {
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
pub(crate) struct OffsetBucketStats {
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

// A probe outcome is a flat report row; splitting the flags would not help.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct ProbeTrialResult {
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

pub(super) fn print_transfer_matrix_table(artifact: &CalibrationArtifact) {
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
            .map_or(0.0, |b| b.p_target_boundary_given_feed * 100.0),
        artifact.p_accepted * 100.0
    );
}
