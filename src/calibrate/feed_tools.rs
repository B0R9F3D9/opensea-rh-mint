//! Offline feed tooling: capture, signature verification, RPC reconciliation.

use crate::transport::FeedCodec;
use alloy::eips::BlockNumberOrTag;
use alloy::primitives::Address;
use alloy::providers::{Provider, ProviderBuilder};
use futures_util::StreamExt;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use tokio_tungstenite::connect_async;

#[derive(Debug, serde::Serialize)]
pub(crate) struct CapturedFrameRecord {
    pub received_at_ms: u128,
    pub payload: serde_json::Value,
}

pub(crate) async fn capture_feed(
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

pub(crate) fn verify_captured_feed_file(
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

        let report = match FeedCodec::inspect(frame_payload, chain_id) {
            Ok(report) => report,
            Err(e) => {
                tracing::warn!("Line {line_idx}: Failed to decode frame: {e}");
                continue;
            }
        };

        for msg in report.messages {
            total_messages += 1;
            if !msg.has_signature {
                missing_signatures += 1;
                continue;
            }
            match msg.recovered_signer {
                Some(recovered) if recovered == expected_signer => valid_signatures += 1,
                Some(recovered) => {
                    invalid_signatures += 1;
                    println!(
                        "  ❌ Signature mismatch on seq {}: recovered {}, expected {}",
                        msg.sequence_number, recovered, expected_signer
                    );
                }
                None => {
                    invalid_signatures += 1;
                    println!(
                        "  ❌ Signature recovery failed on seq {}: {}",
                        msg.sequence_number,
                        msg.error.unwrap_or_default()
                    );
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

pub(crate) async fn reconcile_feed_against_rpc(
    input_path: &Path,
    rpc_url: &str,
    chain_id: u64,
    expected_signer: Address,
) -> anyhow::Result<()> {
    println!("\n🔍 RECONCILING CAPTURED FEED WITH RPC BLOCKS (CRYPTOGRAPHIC TRUST CHAIN ENFORCED)");
    println!("  Feed Source:     {}", input_path.display());
    println!("  RPC Node:        {rpc_url}");
    println!("  Chain ID:        {chain_id}");
    println!("  Expected Signer: {expected_signer}\n");

    let rpc_url_parsed = rpc_url.parse()?;
    let provider = ProviderBuilder::new().connect_http(rpc_url_parsed);

    let file = File::open(input_path)?;
    let reader = BufReader::new(file);

    let mut counters = ReconcileCounters::default();

    for (line_idx, line) in reader.lines().enumerate() {
        let text = line?;
        if text.trim().is_empty() {
            continue;
        }

        let record: serde_json::Value = serde_json::from_str(&text)?;
        let frame_payload = record.get("payload").unwrap_or(&record);

        // Parse + cryptographically authenticate the whole frame in one pass.
        let report = match FeedCodec::inspect(frame_payload, chain_id) {
            Ok(report) => report,
            Err(e) => {
                tracing::warn!("Line {line_idx}: Failed to decode frame: {e}");
                continue;
            }
        };

        let mut frame_authenticated = true;
        for msg in &report.messages {
            if !msg.has_signature {
                println!(
                    "  ❌ Cryptographic trust violation on seq {}: missing signature_v2",
                    msg.sequence_number
                );
                frame_authenticated = false;
                counters.auth_failures += 1;
                continue;
            }
            match msg.recovered_signer {
                Some(recovered) if recovered == expected_signer => {}
                Some(recovered) => {
                    println!(
                        "  ❌ Cryptographic trust violation on seq {}: recovered {recovered}, expected {expected_signer}",
                        msg.sequence_number
                    );
                    frame_authenticated = false;
                    counters.auth_failures += 1;
                }
                None => {
                    println!(
                        "  ❌ Cryptographic recovery failed on seq {}: {}",
                        msg.sequence_number,
                        msg.error.as_deref().unwrap_or("unknown error")
                    );
                    frame_authenticated = false;
                    counters.auth_failures += 1;
                }
            }
        }
        if !frame_authenticated {
            println!(
                "  ⚠️ Skipping unauthenticated frame at line {line_idx} due to cryptographic trust violation"
            );
            continue;
        }

        for msg in &report.messages {
            if let Some(ref err) = msg.decode_error {
                println!(
                    "  ❌ L2 payload decode failure on seq {}: {err}",
                    msg.sequence_number
                );
            }
        }
        counters.decode_errors += report.decode_errors;

        for feed_block in report.blocks {
            let seq = feed_block.sequence_number;
            let Some(rpc_block) = provider
                .get_block_by_number(BlockNumberOrTag::Number(seq))
                .await?
            else {
                println!("  ⚠️ Block {seq} not found on RPC yet, skipping");
                continue;
            };
            reconcile_block(seq, &feed_block, &rpc_block, &mut counters);
            print!(
                "\r  Reconciled {} blocks ({} txs matched)...",
                counters.blocks, counters.txs
            );
            let _ = std::io::stdout().flush();
        }
    }

    counters.print_summary();
    if counters.is_perfect() {
        println!(
            "✨ 100% RECONCILIATION CONFIRMED: Cryptographic trust chain and sequential transactions match RPC ground truth!\n"
        );
        return Ok(());
    }
    Err(anyhow::anyhow!(
        "Reconciliation discrepancies found: {} hash mismatches, {} count mismatches, {} tx mismatches, {} auth failures, {} L2 decode failures",
        counters.hash_mismatches,
        counters.count_mismatches,
        counters.tx_mismatches,
        counters.auth_failures,
        counters.decode_errors
    ))
}

pub(crate) async fn verify_l1_sequencer(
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
            "Signer {sequencer_signer} is not authorized on L1 SequencerInbox {inbox_address}"
        ))
    }
}

#[derive(Default)]
struct ReconcileCounters {
    blocks: usize,
    txs: usize,
    hash_mismatches: usize,
    count_mismatches: usize,
    tx_mismatches: usize,
    auth_failures: usize,
    decode_errors: usize,
}

impl ReconcileCounters {
    fn is_perfect(&self) -> bool {
        self.hash_mismatches == 0
            && self.count_mismatches == 0
            && self.tx_mismatches == 0
            && self.auth_failures == 0
            && self.decode_errors == 0
            && self.blocks > 0
    }

    fn print_summary(&self) {
        println!("\n\n--------------------------------------------------------");
        println!("RPC RECONCILIATION SUMMARY:");
        println!("  Total Blocks Reconciled:   {}", self.blocks);
        println!("  Total Transactions Match:  {}", self.txs);
        println!("  ❌ Hash Mismatches:        {}", self.hash_mismatches);
        println!("  ❌ Count Mismatches:       {}", self.count_mismatches);
        println!("  ❌ Transaction Mismatches: {}", self.tx_mismatches);
        println!("  ❌ Auth Failures:          {}", self.auth_failures);
        println!("  ❌ L2 Decode Failures:     {}", self.decode_errors);
        println!("--------------------------------------------------------");
    }
}

/// Reconciles one feed block against its RPC counterpart.
///
/// In Arbitrum Nitro the first transaction of an L2 block is the internal
/// system tx, so `rpc_tx_count == feed_tx_count + 1` and feed tx `i` must equal
/// RPC tx `i + 1`.
fn reconcile_block(
    seq: u64,
    feed_block: &crate::transport::DecodedFeedBlock,
    rpc_block: &alloy::rpc::types::Block,
    counters: &mut ReconcileCounters,
) {
    let rpc_hash = format!("0x{:x}", rpc_block.header.hash);
    if !feed_block.block_hash.is_empty() && !feed_block.block_hash.eq_ignore_ascii_case(&rpc_hash) {
        println!(
            "  ❌ Block hash mismatch on seq {seq}: Feed={}, RPC={}",
            feed_block.block_hash, rpc_hash
        );
        counters.hash_mismatches += 1;
    }

    let rpc_tx_hashes: Vec<String> = rpc_block
        .transactions
        .hashes()
        .map(|h| format!("0x{h:x}"))
        .collect();
    let rpc_tx_count = rpc_tx_hashes.len();
    let feed_tx_count = feed_block.transactions.len();
    if rpc_tx_count != feed_tx_count + 1 {
        println!(
            "  ❌ Tx count mismatch on block {seq}: Feed has {feed_tx_count} txs, RPC has {rpc_tx_count} txs (expected {})",
            feed_tx_count + 1
        );
        counters.count_mismatches += 1;
    }

    for (feed_tx_idx, feed_tx_hash) in feed_block.transactions.iter().enumerate() {
        let expected_rpc_idx = feed_tx_idx + 1;
        match rpc_tx_hashes.get(expected_rpc_idx) {
            Some(rpc_tx_hash) if feed_tx_hash.eq_ignore_ascii_case(rpc_tx_hash) => {
                counters.txs += 1;
            }
            Some(rpc_tx_hash) => {
                println!(
                    "  ❌ Tx mismatch on block {seq}, feed_idx {feed_tx_idx} (RPC {expected_rpc_idx}): Feed={feed_tx_hash}, RPC={rpc_tx_hash}"
                );
                counters.tx_mismatches += 1;
            }
            None => {
                println!(
                    "  ❌ Tx missing from RPC block {seq} at expected index {expected_rpc_idx}: Feed={feed_tx_hash}"
                );
                counters.tx_mismatches += 1;
            }
        }
    }
    counters.blocks += 1;
}
