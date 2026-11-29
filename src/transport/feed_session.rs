use crate::transport::feed_decoder::{
    BroadcastFeedMessage, BroadcastMessage, DecodedFeedBlock, decode_base64_or_hex,
    decode_l2_message, recover_signer,
};
use alloy::primitives::Address;
use futures_util::StreamExt;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, broadcast, oneshot};
use tokio_tungstenite::MaybeTlsStream;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;

/// Disables Nagle on the underlying feed TCP socket. `connect_async` builds the
/// socket internally, so the only portable hook is right after the handshake.
fn tune_feed_socket(
    ws: &tokio_tungstenite::WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>,
) {
    if let MaybeTlsStream::Rustls(tls) = ws.get_ref() {
        let tcp = tls.get_ref().0;
        let _ = socket2::SockRef::from(tcp).set_nodelay(true);
    }
}

#[derive(Debug, Clone)]
pub(crate) struct FeedObservation {
    pub sequence_number: u64,
    pub block_hash: String,
    pub block_timestamp: u64,
    pub feed_tx_index: usize,
    pub total_txs_in_block: usize,
    pub observed_at: Instant,
    pub session_generation: u64,
    pub reorg_detected: bool,
}

/// Liveness counters a caller may sample without touching the socket.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct FeedHealth {
    pub generation: u64,
    pub reorg_detected: bool,
}

pub(crate) struct FeedSession {
    pub feed_url: String,
    pub chain_id: u64,
    pub expected_signer: Address,
    tx_subscribers: Arc<Mutex<HashMap<String, oneshot::Sender<FeedObservation>>>>,
    block_sender: broadcast::Sender<DecodedFeedBlock>,
    session_generation: Arc<AtomicU64>,
    reorg_detected: Arc<AtomicBool>,
}

impl std::fmt::Debug for FeedSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FeedSession")
            .field("feed_url", &self.feed_url)
            .field("chain_id", &self.chain_id)
            .field("expected_signer", &self.expected_signer)
            .field(
                "generation",
                &self.session_generation.load(Ordering::SeqCst),
            )
            .finish_non_exhaustive()
    }
}

impl FeedSession {
    /// Bounds both the initial live-edge sync and the background reconnect task
    /// lifetime. On budget expiry the retry task is
    /// signalled to exit instead of hammering the endpoint forever.
    pub(crate) async fn connect_with_budget(
        feed_url: &str,
        chain_id: u64,
        expected_signer: Address,
        budget: Duration,
    ) -> anyhow::Result<Arc<Self>> {
        println!("📡 Connecting persistent FeedSession to: {feed_url}");

        let tx_subscribers = Arc::new(Mutex::new(HashMap::new()));
        let (block_sender, _) = broadcast::channel(2048);
        let state_handles = StateHandles {
            subs: Arc::clone(&tx_subscribers),
            block_sender: block_sender.clone(),
            is_live: Arc::new(AtomicBool::new(false)),
            session_generation: Arc::new(AtomicU64::new(0)),
            reorg_detected: Arc::new(AtomicBool::new(false)),
        };
        let shutdown = Arc::new(AtomicBool::new(false));

        let session = Arc::new(FeedSession {
            feed_url: feed_url.to_string(),
            chain_id,
            expected_signer,
            tx_subscribers: Arc::clone(&tx_subscribers),
            block_sender: block_sender.clone(),
            session_generation: Arc::clone(&state_handles.session_generation),
            reorg_detected: Arc::clone(&state_handles.reorg_detected),
        });

        let (ready_tx, ready_rx) = oneshot::channel();
        let mut ready_slot = Some(ready_tx);
        let ws_request = build_ws_request(feed_url)?;
        let feed_url_owned = feed_url.to_string();
        let shutdown_task = Arc::clone(&shutdown);

        tokio::spawn(async move {
            let mut connect_attempts = 0;
            loop {
                if shutdown_task.load(Ordering::SeqCst) {
                    return;
                }
                if connect_attempts > 0 {
                    state_handles
                        .session_generation
                        .fetch_add(1, Ordering::SeqCst);
                }
                connect_attempts += 1;

                let (ws_stream, response) = match connect_async(ws_request.clone()).await {
                    Ok(pair) => pair,
                    Err(e) => {
                        tracing::warn!(
                            "FeedSession WebSocket connect error: {e}. Retrying in 500ms..."
                        );
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        continue;
                    }
                };

                println!("  ✅ Feed WebSocket connected (HTTP {})", response.status());
                println!("  🔐 Active Signer Verification: {expected_signer}");
                println!("  🔄 Draining backlog replay to synchronize with live edge...");
                tune_feed_socket(&ws_stream);
                state_handles.is_live.store(false, Ordering::SeqCst);

                let mut decoder = FeedDecoder {
                    handles: &state_handles,
                    // Borrowed, not taken: a reconnect before live-edge sync
                    // must not close the caller's `ready_rx`.
                    ready: &mut ready_slot,
                    last_seq: None,
                    last_hash: None,
                    contiguous_live_blocks: 0,
                };

                let mut stream = ws_stream;
                while let Some(msg_res) = stream.next().await {
                    if shutdown_task.load(Ordering::Relaxed) {
                        return;
                    }
                    // Timestamp the frame BEFORE JSON parsing, Brotli decompression
                    // and ecrecover (~50-100us). This is the phase-tracker anchor.
                    let frame_received_at = Instant::now();
                    let frame_received_unix_ns = crate::runtime::unix_now_ns();

                    let Ok(msg) = msg_res else {
                        tracing::warn!("FeedSession WebSocket stream error");
                        break;
                    };
                    if !msg.is_text() && !msg.is_binary() {
                        continue;
                    }
                    let Ok(broadcast) =
                        serde_json::from_slice::<BroadcastMessage>(&msg.into_data())
                    else {
                        continue;
                    };
                    let Some(messages) = broadcast.messages else {
                        continue;
                    };

                    for feed_msg in &messages {
                        decoder
                            .process(
                                feed_msg,
                                chain_id,
                                expected_signer,
                                frame_received_at,
                                frame_received_unix_ns,
                            )
                            .await;
                    }
                }

                state_handles.is_live.store(false, Ordering::SeqCst);
                tracing::warn!(
                    "FeedSession disconnected from {feed_url_owned}. Reconnecting in 500ms..."
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        });

        // Await initial synchronization to live edge within the caller's budget.
        // On expiry, signal the background retry task to exit instead of leaving
        // it hammering the endpoint forever.
        match tokio::time::timeout(budget, ready_rx).await {
            Ok(Ok(())) => Ok(session),
            Ok(Err(_)) => {
                shutdown.store(true, Ordering::SeqCst);
                Err(anyhow::anyhow!(
                    "Feed synchronization channel closed unexpectedly"
                ))
            }
            Err(_) => {
                shutdown.store(true, Ordering::SeqCst);
                Err(anyhow::anyhow!(
                    "Timed out after {budget:?} waiting for Sequencer Feed to synchronize to live edge"
                ))
            }
        }
    }

    /// Subscribes to a specific transaction hash. When the transaction appears in a cryptographically
    /// verified feed block, the observation is sent immediately without WebSocket latency.
    pub(crate) async fn subscribe_tx(&self, tx_hash: &str) -> oneshot::Receiver<FeedObservation> {
        let (tx, rx) = oneshot::channel();
        let clean = tx_hash.trim().to_ascii_lowercase();
        self.tx_subscribers.lock().await.insert(clean, tx);
        rx
    }

    /// Unsubscribes from a transaction hash if observation timed out or was aborted.
    pub(crate) async fn unsubscribe_tx(&self, tx_hash: &str) {
        let clean = tx_hash.trim().to_ascii_lowercase();
        self.tx_subscribers.lock().await.remove(&clean);
    }

    /// Subscribes to the broadcast stream of all live decoded and verified blocks.
    pub(crate) fn subscribe_blocks(&self) -> broadcast::Receiver<DecodedFeedBlock> {
        self.block_sender.subscribe()
    }

    /// Current session generation (bumped on every reconnect) and reorg flag.
    pub(crate) fn health(&self) -> FeedHealth {
        FeedHealth {
            generation: self.session_generation.load(Ordering::SeqCst),
            reorg_detected: self.reorg_detected.load(Ordering::SeqCst),
        }
    }
}

/// Handles shared with the background WebSocket task.
struct StateHandles {
    subs: Arc<Mutex<HashMap<String, oneshot::Sender<FeedObservation>>>>,
    block_sender: broadcast::Sender<DecodedFeedBlock>,
    is_live: Arc<AtomicBool>,
    session_generation: Arc<AtomicU64>,
    reorg_detected: Arc<AtomicBool>,
}

/// Per-connection decoding state: signature check, sequence monotonicity,
/// reorg detection, live-edge synchronization and subscriber dispatch.
struct FeedDecoder<'a> {
    handles: &'a StateHandles,
    ready: &'a mut Option<oneshot::Sender<()>>,
    last_seq: Option<u64>,
    last_hash: Option<String>,
    contiguous_live_blocks: usize,
}

impl FeedDecoder<'_> {
    async fn process(
        &mut self,
        feed_msg: &BroadcastFeedMessage,
        chain_id: u64,
        expected_signer: Address,
        frame_received_at: Instant,
        frame_received_unix_ns: u64,
    ) {
        // 1. Cryptographic authentication: verify signatureV2 on EVERY frame.
        if feed_msg.signature_v2.is_none() {
            tracing::debug!(
                "Dropping unsigned feed message seq {}",
                feed_msg.sequence_number
            );
            return;
        }
        match recover_signer(feed_msg, chain_id) {
            Ok(recovered) if recovered == expected_signer => {}
            Ok(recovered) => {
                tracing::warn!(
                    "Feed signature mismatch on seq {}: got {}, expected {}",
                    feed_msg.sequence_number,
                    recovered,
                    expected_signer
                );
                return;
            }
            Err(e) => {
                tracing::warn!(
                    "Failed to recover signature on seq {}: {e}",
                    feed_msg.sequence_number
                );
                return;
            }
        }

        let decoded = decode_block(feed_msg, frame_received_at, frame_received_unix_ns);
        if !self.accept_sequence(&decoded) {
            return;
        }
        if !self.synced_to_live_edge(&decoded) {
            return;
        }

        let _ = self.handles.block_sender.send(decoded.clone());
        self.dispatch_to_subscribers(&decoded, frame_received_at)
            .await;
    }

    /// Returns true when the block is new and strictly newer than the last one.
    fn accept_sequence(&mut self, block: &DecodedFeedBlock) -> bool {
        let Some(prev) = self.last_seq else {
            self.contiguous_live_blocks = 1;
            self.last_seq = Some(block.sequence_number);
            self.last_hash = Some(block.block_hash.clone());
            return true;
        };

        if block.sequence_number < prev {
            tracing::debug!(
                "Ignoring replay/out-of-order frame: seq {} < prev {}",
                block.sequence_number,
                prev
            );
            return false;
        }
        if block.sequence_number == prev {
            if let Some(ref prev_hash) = self.last_hash
                && !block.block_hash.is_empty()
                && !prev_hash.is_empty()
                && !block.block_hash.eq_ignore_ascii_case(prev_hash)
            {
                tracing::error!(
                    "🚨 CRITICAL REORG DETECTED on seq {}: block hash replaced from {} to {}",
                    prev,
                    prev_hash,
                    block.block_hash
                );
                self.handles.reorg_detected.store(true, Ordering::SeqCst);
            }
            return false;
        }
        if block.sequence_number > prev + 1 {
            tracing::warn!(
                "⚠️ Sequence gap detected: missed {} block(s) between #{} and #{}",
                block.sequence_number - prev - 1,
                prev,
                block.sequence_number
            );
            self.contiguous_live_blocks = 0;
        } else {
            self.contiguous_live_blocks += 1;
        }
        self.last_seq = Some(block.sequence_number);
        self.last_hash = Some(block.block_hash.clone());
        true
    }

    /// Reports whether the stream is at the live edge (3 contiguous, <3s old).
    fn synced_to_live_edge(&mut self, block: &DecodedFeedBlock) -> bool {
        if self.handles.is_live.load(Ordering::Relaxed) {
            return true;
        }
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        let block_ms = (block.timestamp * 1000) as i64;
        if (now_ms - block_ms).abs() >= 3_000 || self.contiguous_live_blocks < 3 {
            return false;
        }
        self.handles.is_live.store(true, Ordering::SeqCst);
        println!(
            "  ✨ Synchronized to live feed edge (Seq #{}, Block Timestamp: {})",
            block.sequence_number, block.timestamp
        );
        if let Some(tx) = self.ready.take() {
            let _ = tx.send(());
        }
        true
    }

    async fn dispatch_to_subscribers(&self, block: &DecodedFeedBlock, arrival: Instant) {
        let mut subs = self.handles.subs.lock().await;
        subs.retain(|_, sender| !sender.is_closed());
        if subs.is_empty() || block.transactions.is_empty() {
            return;
        }
        for (idx, tx_hash) in block.transactions.iter().enumerate() {
            let clean = tx_hash.trim().to_ascii_lowercase();
            if let Some(sender) = subs.remove(&clean) {
                let _ = sender.send(FeedObservation {
                    sequence_number: block.sequence_number,
                    block_hash: block.block_hash.clone(),
                    block_timestamp: block.timestamp,
                    feed_tx_index: idx,
                    total_txs_in_block: block.transactions.len(),
                    observed_at: arrival,
                    session_generation: self.handles.session_generation.load(Ordering::SeqCst),
                    reorg_detected: self.handles.reorg_detected.load(Ordering::SeqCst),
                });
            }
        }
    }
}

/// Builds the WebSocket upgrade request with the browser UA.
///
/// Cloudflare-fronted endpoints reject the bare tungstenite handshake with
/// 400/403, so we present the same UA used by every HTTP POST.
fn build_ws_request(
    feed_url: &str,
) -> anyhow::Result<tokio_tungstenite::tungstenite::handshake::client::Request> {
    let mut request = feed_url
        .into_client_request()
        .map_err(|e| anyhow::anyhow!("Invalid feed WebSocket URL '{feed_url}': {e}"))?;
    request.headers_mut().insert(
        "User-Agent",
        HeaderValue::from_static(crate::signer::BROWSER_USER_AGENT),
    );
    Ok(request)
}

fn decode_block(
    feed_msg: &BroadcastFeedMessage,
    observed_at: Instant,
    observed_unix_ns: u64,
) -> DecodedFeedBlock {
    let header = &feed_msg.message.message.header;
    let mut tx_hashes = Vec::new();
    if let Some(ref l2_raw) = feed_msg.message.message.l2_msg
        && let Ok(l2_bytes) = decode_base64_or_hex(l2_raw)
        && let Ok(txs) = decode_l2_message(&l2_bytes, 0)
    {
        tx_hashes = txs;
    }
    let block = DecodedFeedBlock {
        sequence_number: feed_msg.sequence_number,
        block_number: header.block_number.unwrap_or(feed_msg.sequence_number),
        block_hash: feed_msg.block_hash.clone().unwrap_or_default(),
        timestamp: header.timestamp.unwrap_or(0),
        delayed_messages_read: feed_msg.message.delayed_messages_read.unwrap_or(0),
        transactions: tx_hashes,
        observed_at,
        observed_unix_ns,
    };
    tracing::debug!(
        "Feed block seq={} number={} delayed_messages_read={} txs={}",
        block.sequence_number,
        block.block_number,
        block.delayed_messages_read,
        block.transactions.len()
    );
    block
}
