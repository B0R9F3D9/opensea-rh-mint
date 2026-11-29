#![deny(clippy::print_stdout, clippy::print_stderr)]
#![allow(clippy::inline_always)] // bounded spin loops: inlining is the point

//! Closed-loop block-clock estimator for the Arbitrum Nitro sequencer feed.
//!
//! Nitro stamps each block with `uint64(time.Now().Unix())`, so 9-10 consecutive
//! blocks share the same `timestamp` second. The first block with
//! `timestamp >= T` is the target block of a drop that opens at second `T`.
//!
//! A transaction is included in that block if it arrives after the *previous*
//! block was sealed and before the target block is sealed:
//!
//! ```text
//!   ( B_last<T , B_T ]          FIFO window of the target block
//! ```
//!
//! The left edge matters: a transaction that arrives at `T + 1ms` sits behind
//! everyone who arrived at `T - 80ms`. The tracker therefore predicts
//! `t_obs_prev` — the observation time of `B_last<T` — and the firing thread
//! targets `t_obs_prev + delta_edge`, where `delta_edge` is one empirical
//! constant absorbing feed latency, upstream one-way delay and clock skew.
//!
//! Everything is expressed in *observation space*. To choose the correct block
//! index `k` we must know `L_eff = feed_latency + clock_skew`; a hardcoded guess
//! makes `k` off by one whole block (~100ms) and reverts the mint. `L_eff` is
//! bracketed from every clean second-boundary transition:
//!
//! ```text
//!   b_prev < s   =>   L_eff >  o_prev - s
//!   b_curr >= s  =>   L_eff <= o_curr - s
//! ```
//!
//! Intersecting the bounds over a 6s window gives a live estimate. We use the
//! upper bound (never round `k` down) because a late block costs 100ms, while a
//! down-rounded `k` burns the nonce in a `T-1` block.

use crate::transport::feed_decoder::DecodedFeedBlock;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

const MIN_VALID_DELTAS: usize = 5;
const MIN_SAMPLES: usize = 12;
const MIN_TRANSITIONS: usize = 2;
const DELTA_MIN_NS: u64 = 50_000_000; // 50ms: below this it is a TCP burst artifact
const DELTA_MAX_NS: u64 = 200_000_000; // 200ms: above this it is a feed gap
const MAX_PERIOD_MAD_RATIO: f64 = 0.03;
const MAX_BOUND_CROSS_NS: i128 = 5_000_000; // tolerated feed-jitter crossing of the bounds
const MAX_BRACKET_RATIO: f64 = 1.05; // intersection width must not exceed one period
const MAX_FEED_LATENCY_NS: i128 = 2_000_000_000; // >2s skew/latency is unusable

#[derive(Debug, Clone)]
pub(crate) struct PhaseSample {
    pub sequence_number: u64,
    pub timestamp: u64,
    pub observed_at: Instant,
    pub observed_unix_ns: u64,
}

impl PhaseSample {
    pub(crate) fn from_block(block: &DecodedFeedBlock) -> Self {
        Self {
            sequence_number: block.sequence_number,
            timestamp: block.timestamp,
            observed_at: block.observed_at,
            observed_unix_ns: block.observed_unix_ns,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PhaseInvalid {
    NoSamples,
    StaleLastBlock,
    FutureLastBlock,
    InsufficientDeltas,
    UnstablePeriod,
    NoSecondBoundary,
    InconsistentLatencyBounds,
    OutOfRange,
}

impl std::fmt::Display for PhaseInvalid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            PhaseInvalid::NoSamples => "no feed samples",
            PhaseInvalid::StaleLastBlock => "last block is not in second T-1",
            PhaseInvalid::FutureLastBlock => "last block is already at/after T",
            PhaseInvalid::InsufficientDeltas => "not enough clean inter-block deltas",
            PhaseInvalid::UnstablePeriod => "block period is unstable (bursty feed)",
            PhaseInvalid::NoSecondBoundary => "not enough clean second-boundary transitions",
            PhaseInvalid::InconsistentLatencyBounds => {
                "feed-latency bounds are inconsistent (clock step or reorg?)"
            }
            PhaseInvalid::OutOfRange => "latency bracket is wider than one block period",
        })
    }
}

#[derive(Debug, Clone)]
pub(crate) struct PhaseEstimate {
    pub valid: bool,
    pub invalid_reason: Option<PhaseInvalid>,
    pub period_ms: f64,
    pub period_mad_ms: f64,
    pub samples: usize,
    /// Number of clean `timestamp: s-1 -> s` transitions used to bracket `L_eff`.
    pub boundary_transitions: usize,
    /// Block index implied by the lower latency bound.
    pub k_lower: u64,
    /// Block index implied by the upper latency bound (the one used to fire).
    pub k_upper: u64,
    /// Conservative `L_eff` used for `k` (upper bound of the bracket).
    pub feed_latency_ms: f64,
    pub feed_latency_lower_ms: f64,
    pub feed_latency_upper_ms: f64,
    pub confidence: f64,
    /// Predicted observation time (UNIX ns) of the first block with
    /// `timestamp == target_ts`.
    pub predicted_crossing_unix_ns: u64,
    /// Predicted observation time (UNIX ns) of the LAST block before
    /// `target_ts`: `t_obs_prev`, the left edge of the FIFO window.
    pub predicted_prev_unix_ns: u64,
    /// `predicted_crossing_unix_ns - target_ts * 1e9`, in milliseconds.
    /// Observation space (includes `L_eff`).
    pub crossing_phase_ms: f64,
}

impl PhaseEstimate {
    /// Absolute UNIX-ns fire time for a given `delta_edge` constant.
    pub(crate) fn fire_unix_ns(&self, delta_edge_ms: f64) -> u64 {
        (i128::from(self.predicted_prev_unix_ns) + (delta_edge_ms * 1_000_000.0) as i128)
            .clamp(0, i128::from(u64::MAX)) as u64
    }
}

/// Collapses `[lower, upper]` latency bounds into a signed interval. A small
/// crossing (<= 5ms) is normal WebSocket jitter; a larger one means the feed or
/// the clock is inconsistent.
fn collapse_latency_bounds(lower_ns: i128, upper_ns: i128) -> Option<(i128, i128)> {
    if lower_ns - upper_ns > MAX_BOUND_CROSS_NS {
        return None;
    }
    Some((lower_ns.min(upper_ns), lower_ns.max(upper_ns)))
}

pub(crate) struct PhaseTracker {
    samples: VecDeque<PhaseSample>,
    window: Duration,
}

struct WindowScan {
    deltas: Vec<u64>,
    gap_seen: bool,
    transitions: usize,
    l_lower_ns: i128,
    l_upper_ns: i128,
}

struct InvalidCtx {
    reason: PhaseInvalid,
    samples: usize,
    period_ms: f64,
    mad_ms: f64,
    transitions: usize,
    latency_lower_ms: f64,
    latency_upper_ms: f64,
}

/// Median block period and median absolute deviation of the clean deltas.
fn period_stats(deltas: &mut [u64]) -> (f64, f64, f64) {
    deltas.sort_unstable();
    let period_ns = deltas[deltas.len() / 2] as f64;
    let mut deviations: Vec<f64> = deltas
        .iter()
        .map(|d| (*d as f64 - period_ns).abs())
        .collect();
    deviations.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let mad_ns = deviations[deviations.len() / 2];
    (period_ns, mad_ns, mad_ns / period_ns)
}

impl PhaseTracker {
    pub(crate) fn new(window: Duration) -> Self {
        Self {
            samples: VecDeque::with_capacity(256),
            window,
        }
    }

    /// Appends one block, ignoring replays/duplicates that a feed reconnect can
    /// deliver out of order.
    pub(crate) fn push_block(&mut self, block: &DecodedFeedBlock) {
        let sample = PhaseSample::from_block(block);
        if let Some(last) = self.samples.back()
            && sample.sequence_number <= last.sequence_number
        {
            return;
        }
        self.samples.push_back(sample);

        // Drop samples older than the window, but keep the newest one even if it
        // is already stale: a stale estimate is rejected, an empty window loses
        // the diagnosis. If the machine uptime is shorter than the window, there
        // is nothing to evict yet.
        if let Some(cutoff) = Instant::now().checked_sub(self.window) {
            while self.samples.len() > 1
                && self
                    .samples
                    .front()
                    .is_some_and(|front| front.observed_at < cutoff)
            {
                self.samples.pop_front();
            }
        }
    }

    /// Number of retained samples (tests only).
    #[cfg(test)]
    pub(crate) fn sample_count(&self) -> usize {
        self.samples.len()
    }

    pub(crate) fn estimate(&self, target_ts: u64) -> PhaseEstimate {
        self.estimate_at(target_ts)
    }

    /// Estimates the block-clock phase for the second `target_ts`.
    ///
    /// Fires off the *left edge* of the FIFO window: the first block built at or
    /// after `T`. `k` is derived from the conservative upper latency bound, and
    /// an ambiguous `k` caps confidence so `adjust` keeps the static `S*`.
    pub(crate) fn estimate_at(&self, target_ts: u64) -> PhaseEstimate {
        let invalid = |ctx: InvalidCtx| Self::invalid(&ctx, target_ts);

        let Some(last) = self.samples.back() else {
            return invalid(InvalidCtx::empty(PhaseInvalid::NoSamples));
        };
        if last.timestamp + 1 < target_ts {
            return invalid(InvalidCtx::empty(PhaseInvalid::StaleLastBlock));
        }
        if last.timestamp >= target_ts {
            return invalid(InvalidCtx::empty(PhaseInvalid::FutureLastBlock));
        }

        let mut scan = self.scan_window();
        if scan.deltas.len() < MIN_VALID_DELTAS {
            return invalid(InvalidCtx {
                reason: PhaseInvalid::InsufficientDeltas,
                samples: self.samples.len(),
                transitions: scan.transitions,
                ..InvalidCtx::default()
            });
        }

        let (period_ns, mad_ns, mad_ratio) = period_stats(&mut scan.deltas);
        let ctx = InvalidCtx {
            reason: PhaseInvalid::UnstablePeriod,
            samples: self.samples.len(),
            period_ms: period_ns / 1_000_000.0,
            mad_ms: mad_ns / 1_000_000.0,
            transitions: scan.transitions,
            latency_lower_ms: 0.0,
            latency_upper_ms: 0.0,
        };
        if mad_ratio > MAX_PERIOD_MAD_RATIO {
            return invalid(ctx);
        }
        if scan.transitions < MIN_TRANSITIONS {
            return invalid(InvalidCtx {
                reason: PhaseInvalid::NoSecondBoundary,
                ..ctx
            });
        }

        // A couple of ms of WebSocket jitter can make max(lower) exceed
        // min(upper). Collapse to a signed interval; reject a real inconsistency.
        let Some((l_min_ns, l_max_ns)) = collapse_latency_bounds(scan.l_lower_ns, scan.l_upper_ns)
        else {
            return invalid(InvalidCtx {
                reason: PhaseInvalid::InconsistentLatencyBounds,
                latency_lower_ms: scan.l_lower_ns as f64 / 1e6,
                latency_upper_ms: scan.l_upper_ns as f64 / 1e6,
                ..ctx
            });
        };
        let bracket_ns = l_max_ns - l_min_ns;
        let bracket_ctx = InvalidCtx {
            reason: PhaseInvalid::OutOfRange,
            latency_lower_ms: l_min_ns as f64 / 1e6,
            latency_upper_ms: l_max_ns as f64 / 1e6,
            ..ctx
        };
        if bracket_ns as f64 > period_ns * MAX_BRACKET_RATIO
            || l_max_ns.abs() > MAX_FEED_LATENCY_NS
            || l_min_ns.abs() > MAX_FEED_LATENCY_NS
        {
            return invalid(bracket_ctx);
        }

        let (k_lower, k_upper, crossing_unix_ns, prev_unix_ns) =
            predict_crossing(last, target_ts, period_ns, l_min_ns, l_max_ns);
        // If the latency bracket straddles a block boundary, `k` is ambiguous by
        // one whole block. Keep `adjust` on the static S* in that case.
        let k_ambiguous = k_lower != k_upper;
        let confidence = confidence_for(&ConfidenceInput {
            samples: self.samples.len(),
            mad_ratio,
            gap_seen: scan.gap_seen,
            transitions: scan.transitions,
            bracket_ns,
            k_ambiguous,
        });
        let second_edge_ns = i128::from(target_ts) * 1_000_000_000;
        let crossing_phase_ms = (crossing_unix_ns - second_edge_ns) as f64 / 1e6;

        PhaseEstimate {
            valid: true,
            invalid_reason: None,
            period_ms: period_ns / 1_000_000.0,
            period_mad_ms: mad_ns / 1_000_000.0,
            samples: self.samples.len(),
            boundary_transitions: scan.transitions,
            k_lower,
            k_upper,
            feed_latency_ms: l_max_ns as f64 / 1e6,
            feed_latency_lower_ms: l_min_ns as f64 / 1e6,
            feed_latency_upper_ms: l_max_ns as f64 / 1e6,
            confidence,
            predicted_crossing_unix_ns: crossing_unix_ns as u64,
            predicted_prev_unix_ns: prev_unix_ns as u64,
            crossing_phase_ms,
        }
    }

    /// One pass over the window: robust deltas plus the `L_eff` bracket.
    fn scan_window(&self) -> WindowScan {
        let mut scan = WindowScan {
            deltas: Vec::with_capacity(self.samples.len()),
            gap_seen: false,
            transitions: 0,
            l_lower_ns: i128::MIN,
            l_upper_ns: i128::MAX,
        };
        let mut prev: Option<&PhaseSample> = None;

        for sample in &self.samples {
            let Some(p) = prev else {
                prev = Some(sample);
                continue;
            };
            if sample.sequence_number != p.sequence_number + 1 {
                scan.gap_seen = true;
                prev = Some(sample);
                continue;
            }

            let delta = sample.observed_unix_ns.saturating_sub(p.observed_unix_ns);
            // Only clean, non-batched consecutive blocks may contribute either
            // to the period or to the `L_eff` bracket. A frame delayed into the
            // next TCP burst would otherwise inflate a bound by tens of ms.
            if (DELTA_MIN_NS..=DELTA_MAX_NS).contains(&delta) {
                scan.deltas.push(delta);
                if sample.timestamp == p.timestamp + 1 {
                    let boundary_ns = i128::from(sample.timestamp) * 1_000_000_000;
                    scan.l_lower_ns = scan
                        .l_lower_ns
                        .max(i128::from(p.observed_unix_ns) - boundary_ns);
                    scan.l_upper_ns = scan
                        .l_upper_ns
                        .min(i128::from(sample.observed_unix_ns) - boundary_ns);
                    scan.transitions += 1;
                }
            }
            prev = Some(sample);
        }
        scan
    }

    /// Builds an invalid estimate while keeping the monotonic/unix anchors sane.
    fn invalid(ctx: &InvalidCtx, target_ts: u64) -> PhaseEstimate {
        let boundary_ns = target_ts * 1_000_000_000;
        let wall_now_ns = crate::runtime::unix_now_ns();
        PhaseEstimate {
            valid: false,
            invalid_reason: Some(ctx.reason),
            period_ms: ctx.period_ms,
            period_mad_ms: ctx.mad_ms,
            samples: ctx.samples,
            boundary_transitions: ctx.transitions,
            k_lower: 0,
            k_upper: 0,
            feed_latency_ms: 0.0,
            feed_latency_lower_ms: ctx.latency_lower_ms,
            feed_latency_upper_ms: ctx.latency_upper_ms,
            confidence: 0.0,
            predicted_crossing_unix_ns: boundary_ns.max(wall_now_ns),
            predicted_prev_unix_ns: boundary_ns.max(wall_now_ns),
            crossing_phase_ms: 0.0,
        }
    }
}

impl Default for InvalidCtx {
    fn default() -> Self {
        Self {
            reason: PhaseInvalid::NoSamples,
            samples: 0,
            period_ms: 0.0,
            mad_ms: 0.0,
            transitions: 0,
            latency_lower_ms: 0.0,
            latency_upper_ms: 0.0,
        }
    }
}

impl InvalidCtx {
    fn empty(reason: PhaseInvalid) -> Self {
        Self {
            reason,
            ..Self::default()
        }
    }
}

struct ConfidenceInput {
    samples: usize,
    mad_ratio: f64,
    gap_seen: bool,
    transitions: usize,
    bracket_ns: i128,
    k_ambiguous: bool,
}

/// Confidence in [0, 1]; an ambiguous `k` caps it below the `adjust` threshold.
fn confidence_for(input: &ConfidenceInput) -> f64 {
    let mut confidence = 0.30f64;
    if input.samples >= MIN_SAMPLES {
        confidence += 0.15;
    }
    if input.mad_ratio < 0.015 {
        confidence += 0.20;
    } else {
        confidence += 0.08;
    }
    if !input.gap_seen {
        confidence += 0.15;
    }
    if input.transitions >= 3 && input.bracket_ns <= 40_000_000 {
        confidence += 0.15;
    } else {
        confidence += 0.05;
    }
    if input.k_ambiguous {
        confidence = confidence.min(0.55);
    } else {
        confidence += 0.10;
    }
    confidence.clamp(0.0, 1.0)
}

/// `(k_lower, k_upper, crossing_unix_ns, prev_unix_ns)` for the target second.
fn predict_crossing(
    last: &PhaseSample,
    target_ts: u64,
    period_ns: f64,
    l_min_ns: i128,
    l_max_ns: i128,
) -> (u64, u64, i128, i128) {
    let boundary_ns = i128::from(target_ts) * 1_000_000_000;
    let remaining_base_ns = boundary_ns - i128::from(last.observed_unix_ns);
    let k_lower = ((remaining_base_ns + l_min_ns).max(0) as f64 / period_ns)
        .ceil()
        .max(1.0);
    let k_upper = ((remaining_base_ns + l_max_ns).max(0) as f64 / period_ns)
        .ceil()
        .max(1.0);
    let k_ns = (k_upper * period_ns) as i128;
    let crossing_unix_ns = i128::from(last.observed_unix_ns) + k_ns;
    let prev_unix_ns = crossing_unix_ns - period_ns as i128;
    (
        k_lower as u64,
        k_upper as u64,
        crossing_unix_ns,
        prev_unix_ns,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    const P_NS: u64 = 102_600_000; // 102.6ms -> ~26ms phase drift per second
    const FEED_LATENCY_NS: u64 = 2_000_000;

    struct SyntheticBuilder {
        start_build_ns: u64,
        period_ns: u64,
        feed_latency_ns: u64,
        blocks: Vec<DecodedFeedBlock>,
    }

    impl SyntheticBuilder {
        fn new(start_build_unix_ns: u64) -> Self {
            Self {
                start_build_ns: start_build_unix_ns,
                period_ns: P_NS,
                feed_latency_ns: FEED_LATENCY_NS,
                blocks: Vec::new(),
            }
        }

        fn with_period(mut self, period_ns: u64) -> Self {
            self.period_ns = period_ns;
            self
        }

        fn with_feed_latency(mut self, latency_ns: u64) -> Self {
            self.feed_latency_ns = latency_ns;
            self
        }

        fn with_blocks(mut self, count: u64) -> Self {
            let base_instant = Instant::now();
            for i in 0..count {
                let build_ns = self.start_build_ns + i * self.period_ns;
                self.blocks.push(DecodedFeedBlock {
                    sequence_number: 1_000 + i,
                    block_number: 1_000 + i,
                    block_hash: format!("0x{i:064x}"),
                    timestamp: build_ns / 1_000_000_000,
                    delayed_messages_read: 0,
                    transactions: Vec::new(),
                    observed_at: base_instant
                        + Duration::from_nanos(i * self.period_ns + self.feed_latency_ns),
                    observed_unix_ns: build_ns + self.feed_latency_ns,
                });
            }
            self
        }

        fn build(self) -> Vec<DecodedFeedBlock> {
            self.blocks
        }
    }

    fn tracker_with(blocks: &[DecodedFeedBlock]) -> PhaseTracker {
        let mut tracker = PhaseTracker::new(Duration::from_secs(60));
        for b in blocks {
            tracker.push_block(b);
        }
        tracker
    }

    #[test]
    fn predicts_left_edge_of_target_window() {
        // Start mid-second so the series wraps the second boundary several times.
        let start = 1_700_000_000_400_000_000u64;
        let blocks = SyntheticBuilder::new(start).with_blocks(80).build();
        let tracker = tracker_with(&blocks);
        let last = blocks.last().unwrap();
        let target_ts = last.timestamp + 1;

        let est = tracker.estimate(target_ts);
        assert!(
            est.valid,
            "expected valid estimate, got {:?}",
            est.invalid_reason
        );
        assert!(
            (est.period_ms - 102.6).abs() < 1.0,
            "period {}",
            est.period_ms
        );

        // Ground truth: the last block whose build time is still < target second.
        let boundary_ns = target_ts * 1_000_000_000;
        let mut j = blocks.len() as u64 - 1;
        while start + (j + 1) * P_NS < boundary_ns {
            j += 1;
        }
        let truth_prev_obs = start + j * P_NS + FEED_LATENCY_NS;

        let error_ms =
            (i128::from(est.predicted_prev_unix_ns) - i128::from(truth_prev_obs)) as f64 / 1e6;
        assert!(
            error_ms.abs() < 1.5,
            "left-edge prediction error {error_ms:.2}ms"
        );
        assert!(est.confidence > 0.6, "confidence {}", est.confidence);
    }

    /// Reproduces the 30-35ms feed-latency counterexample: with a hardcoded
    /// 3ms bias the estimator rounds `k` DOWN by one whole block and fires into
    /// a `T-1` block (guaranteed revert).
    #[test]
    fn predicts_with_35ms_feed_latency_and_late_window() {
        let target_ts = 1_700_000_000u64;
        let boundary_ns = target_ts * 1_000_000_000;
        let period = 100_000_000u64; // 100ms, no drift: worst case for the bracket
        let latency = 35_000_000u64;

        // Blocks at T-2005 .. T-305 (18 blocks, two clean second transitions).
        // The freeze point is T-300ms, so the tracker only sees up to T-305ms.
        let start = boundary_ns - 2_005_000_000;
        let blocks = SyntheticBuilder::new(start)
            .with_period(period)
            .with_feed_latency(latency)
            .with_blocks(18)
            .build();

        assert_eq!(blocks.last().unwrap().timestamp, target_ts - 1);
        let tracker = tracker_with(&blocks);
        let est = tracker.estimate(target_ts);

        assert!(
            est.valid,
            "expected valid estimate, got {:?}",
            est.invalid_reason
        );
        assert!(
            (est.period_ms - 100.0).abs() < 0.5,
            "period {}",
            est.period_ms
        );
        assert!(
            est.feed_latency_ms >= latency as f64 / 1e6,
            "L_eff must not underestimate the true feed latency, got {}",
            est.feed_latency_ms
        );

        // Ground truth: B_last<T is at T-5ms, observed at T+30ms.
        let truth_prev_obs = boundary_ns - 5_000_000 + latency;
        let error_ms =
            (i128::from(est.predicted_prev_unix_ns) - i128::from(truth_prev_obs)) as f64 / 1e6;
        assert!(
            error_ms.abs() < 1.5,
            "left-edge prediction with late window error {error_ms:.2}ms (old bug would be ~100ms)"
        );
        // This window is exactly the ambiguous case: the latency bracket can
        // round k down by one block, so `adjust` must fall back to static S*.
        assert!(
            est.k_lower < est.k_upper,
            "expected ambiguous k, got {}..{}",
            est.k_lower,
            est.k_upper
        );
        assert!(
            est.confidence < 0.60,
            "ambiguous k must keep adjust on static S*, confidence {}",
            est.confidence
        );
    }

    #[test]
    fn ignores_replayed_sequence_numbers() {
        let mut tracker = PhaseTracker::new(Duration::from_secs(60));
        let blocks = SyntheticBuilder::new(1_700_000_000_000_000_000)
            .with_blocks(4)
            .build();
        for block in &blocks {
            tracker.push_block(block);
        }
        assert_eq!(tracker.sample_count(), 4);

        // A feed reconnect can replay an already-seen block; it must not be
        // appended (that would fake a `gap_seen` and break `back()` monotonicity).
        tracker.push_block(&blocks[1]);
        tracker.push_block(&blocks[0]);
        assert_eq!(tracker.sample_count(), 4);
    }

    #[test]
    fn keeps_samples_when_uptime_is_shorter_than_window() {
        // A window longer than any plausible uptime makes `Instant::checked_sub`
        // return `None`; the tracker must keep every sample instead of evicting
        // all but the newest one.
        let mut tracker = PhaseTracker::new(Duration::from_hours(876_000));
        let blocks = SyntheticBuilder::new(1_700_000_000_000_000_000)
            .with_blocks(5)
            .build();
        for block in &blocks {
            tracker.push_block(block);
        }
        assert_eq!(tracker.sample_count(), 5);
    }

    #[test]
    fn tolerates_small_bound_cross_but_rejects_large() {
        let (lo, hi) = collapse_latency_bounds(10_000_000, 8_000_000)
            .expect("2ms jitter cross should be tolerated");
        assert_eq!((lo, hi), (8_000_000, 10_000_000));
        assert!(collapse_latency_bounds(10_000_000, 4_000_000).is_none());
        assert!(collapse_latency_bounds(10_000_000, 5_000_000).is_some());
    }

    #[test]
    fn ignores_burst_frames_when_estimating_period() {
        let start = 1_700_000_000_400_000_000u64;
        let mut blocks = SyntheticBuilder::new(start).with_blocks(60).build();
        // Add a burst of 4 frames that all arrive at the same instant.
        let burst_obs = blocks[30].observed_at + Duration::from_nanos(1);
        let burst_obs_ns = blocks[30].observed_unix_ns + 1;
        for (j, b) in blocks.iter_mut().skip(31).take(4).enumerate() {
            b.observed_at = burst_obs + Duration::from_nanos(j as u64);
            b.observed_unix_ns = burst_obs_ns + j as u64;
        }
        let tracker = tracker_with(&blocks);
        let target_ts = blocks.last().unwrap().timestamp + 1;
        let est = tracker.estimate(target_ts);
        assert!(est.valid, "{:?}", est.invalid_reason);
        assert!(
            (est.period_ms - 102.6).abs() < 1.5,
            "period {}",
            est.period_ms
        );
    }

    #[test]
    fn rejects_stale_feed() {
        let start = 1_700_000_000_400_000_000u64;
        let blocks = SyntheticBuilder::new(start).with_blocks(30).build();
        let tracker = tracker_with(&blocks);
        let last_ts = blocks.last().unwrap().timestamp;
        let est = tracker.estimate(last_ts + 5);
        assert!(!est.valid);
        assert_eq!(est.invalid_reason, Some(PhaseInvalid::StaleLastBlock));
    }

    #[test]
    fn rejects_feed_that_already_crossed_target() {
        let start = 1_700_000_000_400_000_000u64;
        let blocks = SyntheticBuilder::new(start).with_blocks(30).build();
        let tracker = tracker_with(&blocks);
        let last_ts = blocks.last().unwrap().timestamp;
        let est = tracker.estimate(last_ts);
        assert!(!est.valid);
        assert_eq!(est.invalid_reason, Some(PhaseInvalid::FutureLastBlock));
    }

    #[test]
    fn rejects_window_without_second_transitions() {
        // Only two blocks of a single second: no clean s-1 -> s transition.
        let start = 1_700_000_000_400_000_000u64;
        let blocks = SyntheticBuilder::new(start).with_blocks(2).build();
        let tracker = tracker_with(&blocks);
        let est = tracker.estimate(blocks.last().unwrap().timestamp + 1);
        assert!(!est.valid);
        assert_eq!(est.invalid_reason, Some(PhaseInvalid::InsufficientDeltas));
    }

    #[test]
    fn empty_tracker_is_invalid() {
        let tracker = PhaseTracker::new(Duration::from_secs(10));
        let est = tracker.estimate(1_700_000_000);
        assert!(!est.valid);
        assert_eq!(est.invalid_reason, Some(PhaseInvalid::NoSamples));
    }
}
