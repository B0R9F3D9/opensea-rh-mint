//! Empirical timing calibration: passive stream analysis, active probes and
//! the pre-staging A/B test.

mod artifact;
mod boundary;
mod feed_tools;
mod prestage;
mod probe;
mod stream;

pub(crate) use artifact::CalibrationArtifact;
pub(crate) use feed_tools::{
    capture_feed, reconcile_feed_against_rpc, verify_captured_feed_file, verify_l1_sequencer,
};
pub(crate) use prestage::calibrate_prestage;
pub(crate) use probe::calibrate_probe;
pub(crate) use stream::calibrate_stream;
