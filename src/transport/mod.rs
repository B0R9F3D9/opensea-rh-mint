//! Sequencer ingress, feed and phase tracking behind four small facades.
//!
//! Every submodule here is private: the rest of the crate talks to
//! [`Endpoint`]/[`Ingress`] for the wire, [`FeedSession`]/[`FeedCodec`] for the
//! sequencer feed, [`PhaseTracker`] for block-clock estimation and
//! [`HttpResponse`] for JSON-RPC replies.

mod feed_decoder;
mod feed_session;
mod ingress;
mod phase;
mod prepared_tls;
mod response;

pub(crate) use feed_decoder::{DecodedFeedBlock, FeedCodec};
pub(crate) use feed_session::{FeedObservation, FeedSession};
pub(crate) use ingress::{Endpoint, FireTimings, Ingress};
pub(crate) use phase::{PhaseEstimate, PhaseTracker};
pub(crate) use prepared_tls::{PreEncryptOutcome, PreparedRecord};
pub(crate) use response::{HttpResponse, JsonRpcError, JsonRpcOutcome};
