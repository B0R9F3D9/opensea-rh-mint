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
pub struct PhaseSample {
    pub sequence_number: u64,
    pub timestamp: u64,
    pub observed_at: Instant,
    pub observed_unix_ns: u64,
}

impl PhaseSample {
    pub fn from_block(block: &DecodedFeedBlock) -> Self {
        Self {
            sequence_number: block.sequence_number,
            timestamp: block.timestamp,
            observed_at: block.observed_at,
            observed_unix_ns: block.observed_unix_ns,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PhaseInvalid {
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
pub struct PhaseEstimate {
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
    /// Predicted observation time of the first block with `timestamp == target_ts`.
    pub predicted_crossing_at: Instant,
    pub predicted_crossing_unix_ns: u64,
    /// Predicted observation time of the LAST block before `target_ts`.
    /// This is `t_obs_prev`, the left edge of the FIFO window.
    pub predicted_prev_at: Instant,
    pub predicted_prev_unix_ns: u64,
    /// `predicted_crossing_unix_ns - target_ts * 1e9`, in milliseconds.
    /// Observation space (includes `L_eff`).
    pub crossing_phase_ms: f64,
}

impl PhaseEstimate {
    /// Absolute UNIX-ns fire time for a given `delta_edge` constant.
    pub fn fire_unix_ns(&self, delta_edge_ms: f64) -> u64 {
        (self.predicted_prev_unix_ns as i128 + (delta_edge_ms * 1_000_000.0) as i128)
            .clamp(0, u64::MAX as i128) as u64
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

pub struct PhaseTracker {
    samples: VecDeque<PhaseSample>,
    window: Duration,
}

impl PhaseTracker {
    pub fn new(window: Duration) -> Self {
        Self {
            samples: VecDeque::with_capacity(256),
            window,
        }
    }

    pub fn push_block(&mut self, block: &DecodedFeedBlock) {
        let sample = PhaseSample::from_block(block);

        // Ignore replays and out-of-order frames; the feed session already
        // guarantees monotonicity, this is a second line of defence.
        if let Some(last) = self.samples.back()
            && sample.sequence_number <= last.sequence_number
        {
            return;
        }

        self.samples.push_back(sample);
        let cutoff = Instant::now().checked_sub(self.window);
        if let Some(cutoff) = cutoff {
            while self
                .samples
                .front()
                .map(|s| s.observed_at < cutoff)
                .unwrap_or(false)
            {
                self.samples.pop_front();
            }
        }
    }

    pub fn len(&self) -> usize {
        self.samples.len()
    }

    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }

    pub fn estimate(&self, target_ts: u64) -> PhaseEstimate {
        self.estimate_at(target_ts, Instant::now())
    }

    pub fn estimate_at(&self, target_ts: u64, now: Instant) -> PhaseEstimate {
        let empty = |reason| self.invalid(reason, 0, 0.0, 0.0, 0, 0.0, 0.0, now, target_ts);

        let last = match self.samples.back() {
            Some(s) => s,
            None => return empty(PhaseInvalid::NoSamples),
        };

        if last.timestamp + 1 < target_ts {
            return empty(PhaseInvalid::StaleLastBlock);
        }
        if last.timestamp >= target_ts {
            return empty(PhaseInvalid::FutureLastBlock);
        }

        // One pass over the window:
        //  - robust block period from clean consecutive-sequence deltas,
        //  - L_eff bracket from clean second-boundary transitions.
        let mut deltas: Vec<u64> = Vec::with_capacity(self.samples.len());
        let mut prev: Option<&PhaseSample> = None;
        let mut gap_seen = false;
        let mut transitions = 0usize;
        let mut l_lower_ns = i128::MIN;
        let mut l_upper_ns = i128::MAX;

        for sample in &self.samples {
            if let Some(p) = prev {
                if sample.sequence_number != p.sequence_number + 1 {
                    gap_seen = true;
                } else {
                    let delta = sample.observed_unix_ns.saturating_sub(p.observed_unix_ns);
                    // Only clean, non-batched consecutive blocks may contribute
                    // either to the period or to the L_eff bracket. A frame
                    // delayed into the next TCP burst would otherwise inflate a
                    // bound by tens of ms.
                    if (DELTA_MIN_NS..=DELTA_MAX_NS).contains(&delta) {
                        deltas.push(delta);

                        if sample.timestamp == p.timestamp + 1 {
                            let boundary_ns = sample.timestamp as i128 * 1_000_000_000;
                            let lower = p.observed_unix_ns as i128 - boundary_ns;
                            let upper = sample.observed_unix_ns as i128 - boundary_ns;
                            l_lower_ns = l_lower_ns.max(lower);
                            l_upper_ns = l_upper_ns.min(upper);
                            transitions += 1;
                        }
                    }
                }
            }
            prev = Some(sample);
        }

        if deltas.len() < MIN_VALID_DELTAS {
            return self.invalid(
                PhaseInvalid::InsufficientDeltas,
                self.samples.len(),
                0.0,
                0.0,
                transitions,
                0.0,
                0.0,
                now,
                target_ts,
            );
        }

        deltas.sort_unstable();
        let period_ns = deltas[deltas.len() / 2] as f64;
        let mut deviations: Vec<f64> = deltas
            .iter()
            .map(|d| (*d as f64 - period_ns).abs())
            .collect();
        deviations.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let mad_ns = deviations[deviations.len() / 2];
        let mad_ratio = mad_ns / period_ns;

        if mad_ratio > MAX_PERIOD_MAD_RATIO {
            return self.invalid(
                PhaseInvalid::UnstablePeriod,
                self.samples.len(),
                period_ns / 1_000_000.0,
                mad_ns / 1_000_000.0,
                transitions,
                0.0,
                0.0,
                now,
                target_ts,
            );
        }

        if transitions < MIN_TRANSITIONS {
            return self.invalid(
                PhaseInvalid::NoSecondBoundary,
                self.samples.len(),
                period_ns / 1_000_000.0,
                mad_ns / 1_000_000.0,
                transitions,
                0.0,
                0.0,
                now,
                target_ts,
            );
        }
        // A couple of ms of WebSocket jitter can make max(lower) exceed
        // min(upper). Collapse to a signed interval; reject a real inconsistency.
        let (l_min_ns, l_max_ns) = match collapse_latency_bounds(l_lower_ns, l_upper_ns) {
            Some(bounds) => bounds,
            None => {
                return self.invalid(
                    PhaseInvalid::InconsistentLatencyBounds,
                    self.samples.len(),
                    period_ns / 1_000_000.0,
                    mad_ns / 1_000_000.0,
                    transitions,
                    l_lower_ns as f64 / 1e6,
                    l_upper_ns as f64 / 1e6,
                    now,
                    target_ts,
                );
            }
        };
        let bracket_ns = l_max_ns - l_min_ns;
        if bracket_ns as f64 > period_ns * MAX_BRACKET_RATIO
            || l_max_ns.abs() > MAX_FEED_LATENCY_NS
            || l_min_ns.abs() > MAX_FEED_LATENCY_NS
        {
            return self.invalid(
                PhaseInvalid::OutOfRange,
                self.samples.len(),
                period_ns / 1_000_000.0,
                mad_ns / 1_000_000.0,
                transitions,
                l_min_ns as f64 / 1e6,
                l_max_ns as f64 / 1e6,
                now,
                target_ts,
            );
        }

        // Conservative: use the upper bound so `k` can never round down. An
        // overestimate costs at most one block (late), an underestimate reverts.
        let feed_latency_ns = l_max_ns;

        let target_ns = target_ts as i128 * 1_000_000_000;
        let remaining_base_ns = target_ns - last.observed_unix_ns as i128;
        let k_lower = ((remaining_base_ns + l_min_ns).max(0) as f64 / period_ns)
            .ceil()
            .max(1.0);
        let k_upper = ((remaining_base_ns + l_max_ns).max(0) as f64 / period_ns)
            .ceil()
            .max(1.0);
        let k_ambiguous = k_lower != k_upper;
        let k = k_upper;
        let k_ns = (k * period_ns) as i128;

        let crossing_unix_ns = last.observed_unix_ns as i128 + k_ns;
        let prev_unix_ns = crossing_unix_ns - period_ns as i128;

        // Observation-space offset of the predicted crossing block.
        let crossing_phase_ms = (crossing_unix_ns - target_ns) as f64 / 1e6;

        let mut confidence = 0.30f64;
        if self.samples.len() >= MIN_SAMPLES {
            confidence += 0.15;
        }
        if mad_ratio < 0.015 {
            confidence += 0.20;
        } else {
            confidence += 0.08;
        }
        if !gap_seen {
            confidence += 0.15;
        }
        if transitions >= 3 && bracket_ns <= 40_000_000 {
            confidence += 0.15;
        } else {
            confidence += 0.05;
        }
        // If the latency bracket straddles a block boundary, `k` is ambiguous by
        // one whole block. Keep `adjust` on the static S* in that case.
        if k_ambiguous {
            confidence = confidence.min(0.55);
        } else {
            confidence += 0.10;
        }
        let confidence = confidence.clamp(0.0, 1.0);

        // Convert the absolute UNIX-ns predictions back to the local monotonic
        // clock using one wall-clock anchor, so both instants stay consistent.
        let unix_now = crate::transport::execution::unix_now_ns();
        let to_instant = |unix_ns: i128| {
            let delta = unix_ns.saturating_sub(unix_now as i128).max(0) as u64;
            now + Duration::from_nanos(delta)
        };

        PhaseEstimate {
            valid: true,
            invalid_reason: None,
            period_ms: period_ns / 1_000_000.0,
            period_mad_ms: mad_ns / 1_000_000.0,
            samples: self.samples.len(),
            boundary_transitions: transitions,
            k_lower: k_lower as u64,
            k_upper: k_upper as u64,
            feed_latency_ms: feed_latency_ns as f64 / 1e6,
            feed_latency_lower_ms: l_lower_ns as f64 / 1e6,
            feed_latency_upper_ms: l_upper_ns as f64 / 1e6,
            confidence,
            predicted_crossing_at: to_instant(crossing_unix_ns),
            predicted_crossing_unix_ns: crossing_unix_ns as u64,
            predicted_prev_at: to_instant(prev_unix_ns),
            predicted_prev_unix_ns: prev_unix_ns as u64,
            crossing_phase_ms,
        }
    }

    /// Builds an invalid estimate while keeping the monotonic/unix anchors sane.
    #[allow(clippy::too_many_arguments)]
    fn invalid(
        &self,
        reason: PhaseInvalid,
        samples: usize,
        period_ms: f64,
        mad_ms: f64,
        transitions: usize,
        latency_lower_ms: f64,
        latency_upper_ms: f64,
        now: Instant,
        target_ts: u64,
    ) -> PhaseEstimate {
        let target_ns = target_ts * 1_000_000_000;
        let unix_now = crate::transport::execution::unix_now_ns();
        PhaseEstimate {
            valid: false,
            invalid_reason: Some(reason),
            period_ms,
            period_mad_ms: mad_ms,
            samples,
            boundary_transitions: transitions,
            k_lower: 0,
            k_upper: 0,
            feed_latency_ms: 0.0,
            feed_latency_lower_ms: latency_lower_ms,
            feed_latency_upper_ms: latency_upper_ms,
            confidence: 0.0,
            predicted_crossing_at: now,
            predicted_crossing_unix_ns: target_ns.max(unix_now),
            predicted_prev_at: now,
            predicted_prev_unix_ns: target_ns.max(unix_now),
            crossing_phase_ms: 0.0,
        }
    }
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
        let target_ns = target_ts * 1_000_000_000;
        let mut j = blocks.len() as u64 - 1;
        while start + (j + 1) * P_NS < target_ns {
            j += 1;
        }
        let truth_prev_obs = start + j * P_NS + FEED_LATENCY_NS;

        let error_ms = (est.predicted_prev_unix_ns as i128 - truth_prev_obs as i128) as f64 / 1e6;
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
        let target_ns = target_ts * 1_000_000_000;
        let period = 100_000_000u64; // 100ms, no drift: worst case for the bracket
        let latency = 35_000_000u64;

        // Blocks at T-2005 .. T-305 (18 blocks, two clean second transitions).
        // The freeze point is T-300ms, so the tracker only sees up to T-305ms.
        let start = target_ns - 2_005_000_000;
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
        let truth_prev_obs = target_ns - 5_000_000 + latency;
        let error_ms = (est.predicted_prev_unix_ns as i128 - truth_prev_obs as i128) as f64 / 1e6;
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
