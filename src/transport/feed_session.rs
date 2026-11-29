use crate::transport::feed_decoder::{
    BroadcastMessage, DecodedFeedBlock, decode_base64_or_hex, decode_l2_message, recover_signer,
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
pub struct FeedObservation {
    pub sequence_number: u64,
    pub block_hash: String,
    pub block_timestamp: u64,
    pub feed_tx_index: usize,
    pub total_txs_in_block: usize,
    pub observed_at: Instant,
    pub session_generation: u64,
    pub reorg_detected: bool,
}

pub struct FeedSession {
    pub feed_url: String,
    pub chain_id: u64,
    pub expected_signer: Address,
    tx_subscribers: Arc<Mutex<HashMap<String, oneshot::Sender<FeedObservation>>>>,
    block_sender: broadcast::Sender<DecodedFeedBlock>,
    is_live: Arc<AtomicBool>,
    session_generation: Arc<AtomicU64>,
    reconnect_count: Arc<AtomicU64>,
    reorg_detected: Arc<AtomicBool>,
    shutdown: Arc<AtomicBool>,
}

impl FeedSession {
    /// Connects to the Sequencer Feed, cryptographically verifies frames against expected_signer,
    /// drains historical replay backlog until the live stream is reached, and returns a warm, active session.
    pub async fn connect(
        feed_url: &str,
        chain_id: u64,
        expected_signer: Address,
    ) -> anyhow::Result<Arc<Self>> {
        Self::connect_with_budget(feed_url, chain_id, expected_signer, Duration::from_secs(15))
            .await
    }

    /// Same as [`connect`], but bounds both the initial live-edge sync and the
    /// background reconnect task lifetime. On budget expiry the retry task is
    /// signalled to exit instead of hammering the endpoint forever.
    pub async fn connect_with_budget(
        feed_url: &str,
        chain_id: u64,
        expected_signer: Address,
        budget: Duration,
    ) -> anyhow::Result<Arc<Self>> {
        println!("📡 Connecting persistent FeedSession to: {feed_url}");

        let tx_subscribers = Arc::new(Mutex::new(HashMap::new()));
        let (block_sender, _) = broadcast::channel(2048);
        let is_live = Arc::new(AtomicBool::new(false));
        let session_generation = Arc::new(AtomicU64::new(0));
        let reconnect_count = Arc::new(AtomicU64::new(0));
        let reorg_detected = Arc::new(AtomicBool::new(false));
        let shutdown = Arc::new(AtomicBool::new(false));

        let session = Arc::new(FeedSession {
            feed_url: feed_url.to_string(),
            chain_id,
            expected_signer,
            tx_subscribers: Arc::clone(&tx_subscribers),
            block_sender: block_sender.clone(),
            is_live: Arc::clone(&is_live),
            session_generation: Arc::clone(&session_generation),
            reconnect_count: Arc::clone(&reconnect_count),
            reorg_detected: Arc::clone(&reorg_detected),
            shutdown: Arc::clone(&shutdown),
        });

        let (ready_tx, ready_rx) = oneshot::channel();
        let mut ready_tx_opt = Some(ready_tx);

        let feed_url_str = feed_url.to_string();

        // Cloudflare-fronted endpoints reject the bare tungstenite handshake
        // with 400/403. Present the same browser UA used by every HTTP POST.
        let mut ws_request = feed_url_str
            .clone()
            .into_client_request()
            .map_err(|e| anyhow::anyhow!("Invalid feed WebSocket URL '{feed_url}': {e}"))?;
        ws_request.headers_mut().insert(
            "User-Agent",
            HeaderValue::from_static(crate::transport::socket::BROWSER_USER_AGENT),
        );

        let is_live_clone = Arc::clone(&is_live);
        let subs_clone = Arc::clone(&tx_subscribers);
        let block_sender_clone = block_sender;
        let session_gen_clone = Arc::clone(&session_generation);
        let reconnect_cnt_clone = Arc::clone(&reconnect_count);
        let reorg_detected_clone = Arc::clone(&reorg_detected);
        let shutdown_clone = Arc::clone(&shutdown);

        tokio::spawn(async move {
            let mut connect_attempts = 0;
            loop {
                if shutdown_clone.load(Ordering::SeqCst) {
                    return;
                }
                if connect_attempts > 0 {
                    session_gen_clone.fetch_add(1, Ordering::SeqCst);
                    reconnect_cnt_clone.fetch_add(1, Ordering::SeqCst);
                }
                connect_attempts += 1;

                let ws_res = connect_async(ws_request.clone()).await;
                let (ws_stream, response) = match ws_res {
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

                is_live_clone.store(false, Ordering::SeqCst);
                let mut contiguous_live_blocks = 0;
                let mut last_seq: Option<u64> = None;
                let mut last_hash: Option<String> = None;

                let mut stream = ws_stream;
                while let Some(msg_res) = stream.next().await {
                    if shutdown_clone.load(Ordering::Relaxed) {
                        return;
                    }
                    // Timestamp the frame BEFORE JSON parsing, Brotli decompression
                    // and ecrecover (~50-100us). This is the phase-tracker anchor.
                    let frame_received_at = Instant::now();
                    let frame_received_unix_ns = crate::transport::execution::unix_now_ns();

                    let msg = match msg_res {
                        Ok(m) => m,
                        Err(e) => {
                            tracing::warn!("FeedSession WebSocket stream error: {e}");
                            break;
                        }
                    };

                    if !msg.is_text() && !msg.is_binary() {
                        continue;
                    }

                    let data = msg.into_data();
                    let broadcast: BroadcastMessage = match serde_json::from_slice(&data) {
                        Ok(b) => b,
                        Err(_) => continue,
                    };

                    let messages = match broadcast.messages {
                        Some(m) => m,
                        None => continue,
                    };

                    for feed_msg in messages {
                        // 1. Cryptographic Authentication: Verify signatureV2 on EVERY frame
                        if feed_msg.signature_v2.is_none() {
                            tracing::debug!(
                                "Dropping unsigned feed message seq {}",
                                feed_msg.sequence_number
                            );
                            continue;
                        }

                        match recover_signer(&feed_msg, chain_id) {
                            Ok(recovered) => {
                                if recovered != expected_signer {
                                    tracing::warn!(
                                        "Feed signature mismatch on seq {}: got {}, expected {}",
                                        feed_msg.sequence_number,
                                        recovered,
                                        expected_signer
                                    );
                                    continue;
                                }
                            }
                            Err(e) => {
                                tracing::warn!(
                                    "Failed to recover signature on seq {}: {e}",
                                    feed_msg.sequence_number
                                );
                                continue;
                            }
                        }

                        // 2. Decode L2 Messages
                        let header = &feed_msg.message.message.header;
                        let block_ts = header.timestamp.unwrap_or(0);
                        let mut tx_hashes = Vec::new();

                        if let Some(ref l2_raw) = feed_msg.message.message.l2_msg
                            && let Ok(l2_bytes) = decode_base64_or_hex(l2_raw)
                            && let Ok(txs) = decode_l2_message(&l2_bytes, 0)
                        {
                            tx_hashes = txs;
                        }

                        let decoded_block = DecodedFeedBlock {
                            sequence_number: feed_msg.sequence_number,
                            block_number: header.block_number.unwrap_or(feed_msg.sequence_number),
                            block_hash: feed_msg.block_hash.clone().unwrap_or_default(),
                            timestamp: block_ts,
                            delayed_messages_read: feed_msg
                                .message
                                .delayed_messages_read
                                .unwrap_or(0),
                            transactions: tx_hashes,
                            observed_at: frame_received_at,
                            observed_unix_ns: frame_received_unix_ns,
                        };

                        // 3. Sequence Monotonicity, Replay & Reorg Detection
                        if let Some(prev) = last_seq {
                            if decoded_block.sequence_number < prev {
                                tracing::debug!(
                                    "Ignoring replay/out-of-order frame: seq {} < prev {}",
                                    decoded_block.sequence_number,
                                    prev
                                );
                                continue;
                            } else if decoded_block.sequence_number == prev {
                                if let Some(ref prev_h) = last_hash
                                    && !decoded_block.block_hash.is_empty()
                                    && !prev_h.is_empty()
                                    && !decoded_block.block_hash.eq_ignore_ascii_case(prev_h)
                                {
                                    tracing::error!(
                                        "🚨 CRITICAL REORG DETECTED on seq {}: block hash replaced from {} to {}",
                                        prev,
                                        prev_h,
                                        decoded_block.block_hash
                                    );
                                    reorg_detected_clone.store(true, Ordering::SeqCst);
                                }
                                continue;
                            } else if decoded_block.sequence_number > prev + 1 {
                                let gap = decoded_block.sequence_number - prev - 1;
                                tracing::warn!(
                                    "⚠️ Sequence gap detected: missed {} block(s) between #{} and #{}",
                                    gap,
                                    prev,
                                    decoded_block.sequence_number
                                );
                                contiguous_live_blocks = 0;
                            } else {
                                contiguous_live_blocks += 1;
                            }
                        } else {
                            contiguous_live_blocks = 1;
                        }
                        last_seq = Some(decoded_block.sequence_number);
                        last_hash = Some(decoded_block.block_hash.clone());

                        // 4. Multi-Frame Live Edge Synchronization
                        let now_sys_ms = SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_millis() as i64;
                        let block_ts_ms = (block_ts * 1000) as i64;
                        let time_diff = (now_sys_ms - block_ts_ms).abs();

                        if !is_live_clone.load(Ordering::Relaxed) {
                            if time_diff < 3_000 && contiguous_live_blocks >= 3 {
                                is_live_clone.store(true, Ordering::SeqCst);
                                println!(
                                    "  ✨ Synchronized to live feed edge (Seq #{}, Block Timestamp: {block_ts})",
                                    decoded_block.sequence_number
                                );
                                if let Some(tx) = ready_tx_opt.take() {
                                    let _ = tx.send(());
                                }
                            } else {
                                continue;
                            }
                        }

                        let arrival_instant = frame_received_at;

                        // 5. Dispatch to block subscribers
                        let _ = block_sender_clone.send(decoded_block.clone());

                        // 6. Match transaction subscribers & prune closed
                        let mut subs = subs_clone.lock().await;
                        subs.retain(|_, sender| !sender.is_closed());

                        if !subs.is_empty() && !decoded_block.transactions.is_empty() {
                            for (idx, tx_hash) in decoded_block.transactions.iter().enumerate() {
                                let clean = tx_hash.trim().to_ascii_lowercase();
                                if let Some(sender) = subs.remove(&clean) {
                                    let obs = FeedObservation {
                                        sequence_number: decoded_block.sequence_number,
                                        block_hash: decoded_block.block_hash.clone(),
                                        block_timestamp: decoded_block.timestamp,
                                        feed_tx_index: idx,
                                        total_txs_in_block: decoded_block.transactions.len(),
                                        observed_at: arrival_instant,
                                        session_generation: session_gen_clone
                                            .load(Ordering::SeqCst),
                                        reorg_detected: reorg_detected_clone.load(Ordering::SeqCst),
                                    };
                                    let _ = sender.send(obs);
                                }
                            }
                        }
                    }
                }

                is_live_clone.store(false, Ordering::SeqCst);
                tracing::warn!(
                    "FeedSession disconnected from {feed_url_str}. Reconnecting in 500ms..."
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
                    "Timed out after {:?} waiting for Sequencer Feed to synchronize to live edge",
                    budget
                ))
            }
        }
    }

    /// Stops the background WebSocket task (idempotent).
    pub fn shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
    }

    /// Checks if the feed session has completed backlog replay and is actively processing live blocks.
    pub fn is_live(&self) -> bool {
        self.is_live.load(Ordering::SeqCst)
    }

    /// Subscribes to a specific transaction hash. When the transaction appears in a cryptographically
    /// verified feed block, the observation is sent immediately without WebSocket latency.
    pub async fn subscribe_tx(&self, tx_hash: &str) -> oneshot::Receiver<FeedObservation> {
        let (tx, rx) = oneshot::channel();
        let clean = tx_hash.trim().to_ascii_lowercase();
        self.tx_subscribers.lock().await.insert(clean, tx);
        rx
    }

    /// Unsubscribes from a transaction hash if observation timed out or was aborted.
    pub async fn unsubscribe_tx(&self, tx_hash: &str) {
        let clean = tx_hash.trim().to_ascii_lowercase();
        self.tx_subscribers.lock().await.remove(&clean);
    }

    /// Subscribes to the broadcast stream of all live decoded and verified blocks.
    pub fn subscribe_blocks(&self) -> broadcast::Receiver<DecodedFeedBlock> {
        self.block_sender.subscribe()
    }

    /// Returns the current session generation (incremented on each reconnect).
    pub fn session_generation(&self) -> u64 {
        self.session_generation.load(Ordering::SeqCst)
    }

    /// Returns the total number of reconnects since initial connection.
    pub fn reconnect_count(&self) -> u64 {
        self.reconnect_count.load(Ordering::SeqCst)
    }

    /// Returns true if a critical reorg event was detected during this session.
    pub fn reorg_detected(&self) -> bool {
        self.reorg_detected.load(Ordering::SeqCst)
    }
}
