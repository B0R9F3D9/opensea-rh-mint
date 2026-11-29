//! Target-second boundary classification and the left-edge offset math.

/// Fire-time offset relative to the observed left edge of the target FIFO
/// window. Both inputs are expressed relative to the target second `T`:
/// `fire = T + candidate_offset`, `left_edge = T + prev_observed_offset`.
pub(super) fn edge_offset_ms(candidate_offset_ms: i64, prev_block_observed_offset_ms: f64) -> f64 {
    candidate_offset_ms as f64 - prev_block_observed_offset_ms
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) enum BoundaryClassification {
    Premature,           // block_timestamp < target_second (too early, would revert onchain)
    ExactTargetBoundary, // first sequence of target_second
    IntraSecondLate,     // subsequent sequence within target_second
    DelayedNextSecond,   // block_timestamp > target_second
    BoundaryUnresolved,  // boundary_seq == None (first sequence not captured / missed in window)
    FeedMissed,          // not seen in feed
}

/// Classifies target second boundary matching with strict proof:
/// If boundary sequence was not observed in the live stream window, we CANNOT infer
/// whether this block was the boundary sequence or late; it is strictly `BoundaryUnresolved`.
pub(crate) fn classify_boundary(
    feed_block_sequence: Option<u64>,
    feed_block_timestamp: Option<u64>,
    target_second: u64,
    boundary_target_sequence: Option<u64>,
) -> (BoundaryClassification, bool) {
    match (feed_block_timestamp, feed_block_sequence) {
        (Some(feed_ts), Some(feed_seq)) => match feed_ts.cmp(&target_second) {
            std::cmp::Ordering::Less => (BoundaryClassification::Premature, false),
            std::cmp::Ordering::Greater => (BoundaryClassification::DelayedNextSecond, false),
            std::cmp::Ordering::Equal => match boundary_target_sequence {
                Some(boundary_seq) if feed_seq == boundary_seq => {
                    (BoundaryClassification::ExactTargetBoundary, true)
                }
                Some(_) => (BoundaryClassification::IntraSecondLate, false),
                // Crucial fix: boundary sequence was not observed, cannot claim exact boundary
                None => (BoundaryClassification::BoundaryUnresolved, false),
            },
        },
        _ => (BoundaryClassification::FeedMissed, false),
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
            classify_boundary(Some(100), Some(1_700_000_002), 1_700_000_002, Some(100));
        assert_eq!(class, BoundaryClassification::ExactTargetBoundary);
        assert!(matched);
    }

    #[test]
    fn test_classify_boundary_intra_second_late() {
        let (class, matched) =
            classify_boundary(Some(105), Some(1_700_000_002), 1_700_000_002, Some(100));
        assert_eq!(class, BoundaryClassification::IntraSecondLate);
        assert!(!matched);
    }

    #[test]
    fn test_classify_boundary_premature() {
        let (class, matched) =
            classify_boundary(Some(99), Some(1_700_000_001), 1_700_000_002, Some(100));
        assert_eq!(class, BoundaryClassification::Premature);
        assert!(!matched);
    }

    #[test]
    fn test_classify_boundary_delayed_next_second() {
        let (class, matched) =
            classify_boundary(Some(110), Some(1_700_000_003), 1_700_000_002, Some(100));
        assert_eq!(class, BoundaryClassification::DelayedNextSecond);
        assert!(!matched);
    }

    #[test]
    fn test_classify_boundary_unresolved_when_boundary_seq_none() {
        // When feed timestamp matches target second but boundary sequence was NOT observed:
        // Must be classified as BoundaryUnresolved and matched MUST be false!
        let (class, matched) =
            classify_boundary(Some(100), Some(1_700_000_002), 1_700_000_002, None);
        assert_eq!(class, BoundaryClassification::BoundaryUnresolved);
        assert!(!matched);
    }

    #[test]
    fn test_classify_boundary_feed_missed() {
        let (class, matched) = classify_boundary(None, None, 1_700_000_002, Some(100));
        assert_eq!(class, BoundaryClassification::FeedMissed);
        assert!(!matched);
    }

    #[test]
    fn test_schedule_error_calculation() {
        let target_second: u64 = 1_700_000_002;
        let offset_ms: i64 = -15;
        let target_unix_ns =
            ((target_second as i64 * 1_000_000_000) + (offset_ms * 1_000_000)) as u64;
        assert_eq!(target_unix_ns, 1_700_000_001_985_000_000);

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
