use alloy::consensus::TxEnvelope;
use alloy::primitives::{Address, B256, keccak256};
use alloy_rlp::Decodable;
use base64::Engine;
use k256::ecdsa::{RecoveryId, Signature as K256Signature, VerifyingKey};
use serde::{Deserialize, Serialize};
use std::io::Read;
use std::time::Instant;

pub(crate) const FEED_PREFIX: &[u8] = b"Arbitrum Nitro Feed:";
#[cfg(test)]
pub(crate) const MAINNET_CHAIN_ID: u64 = 4663;
pub(crate) const L2_BATCH: u8 = 3;
pub(crate) const L2_SIGNED_TX: u8 = 4;
pub(crate) const MAX_BATCH_DEPTH: usize = 16;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(super) struct BroadcastMessage {
    pub(super) version: Option<u32>,
    pub(super) messages: Option<Vec<BroadcastFeedMessage>>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(super) struct BroadcastFeedMessage {
    #[serde(rename = "sequenceNumber")]
    pub(super) sequence_number: u64,
    #[serde(rename = "blockHash")]
    pub(super) block_hash: Option<String>,
    #[serde(rename = "blockMetadata")]
    pub(super) block_metadata: Option<String>,
    #[serde(rename = "signatureV2")]
    pub(super) signature_v2: Option<serde_json::Value>,
    pub(super) message: MessageEnvelope,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(super) struct MessageEnvelope {
    pub(super) message: InnerMessage,
    #[serde(rename = "delayedMessagesRead")]
    pub(super) delayed_messages_read: Option<u64>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(super) struct InnerMessage {
    pub(super) header: MessageHeader,
    #[serde(rename = "l2Msg")]
    pub(super) l2_msg: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(super) struct MessageHeader {
    pub(super) kind: u8,
    pub(super) sender: Option<String>,
    #[serde(rename = "blockNumber")]
    pub(super) block_number: Option<u64>,
    pub(super) timestamp: Option<u64>,
    #[serde(rename = "requestId")]
    pub(super) request_id: Option<String>,
    #[serde(rename = "baseFeeL1")]
    pub(super) base_fee_l1: Option<u128>,
}

#[derive(Debug, Clone)]
pub(crate) struct DecodedFeedBlock {
    pub sequence_number: u64,
    pub block_number: u64,
    pub block_hash: String,
    pub timestamp: u64,
    pub delayed_messages_read: u64,
    pub transactions: Vec<String>, // Decoded tx hashes in order
    /// Local monotonic instant taken immediately after the WebSocket frame was
    /// received, before JSON parsing, Brotli decompression and ecrecover.
    pub observed_at: Instant,
    /// Same instant expressed as UNIX nanoseconds (for calibration math).
    pub observed_unix_ns: u64,
}

/// One signed message inside a broadcast frame, as seen by the feed tools.
#[derive(Debug, Clone)]
pub(crate) struct FrameMessage {
    pub sequence_number: u64,
    pub has_signature: bool,
    /// `Some` only when a signature was present and recovered successfully.
    pub recovered_signer: Option<Address>,
    /// Recovery failure, if any.
    pub error: Option<String>,
    /// L2 payload decode failure (the signature check still ran).
    pub decode_error: Option<String>,
}

/// Everything the offline feed tools need from one raw broadcast frame:
/// per-message signature state plus the decoded L2 blocks.
#[derive(Debug)]
pub(crate) struct FrameReport {
    pub messages: Vec<FrameMessage>,
    pub blocks: Vec<DecodedFeedBlock>,
    /// Number of messages whose `l2Msg` failed to decode.
    pub decode_errors: usize,
}

/// Stateless decoder/verifier for raw `Arbitrum Nitro Feed` frames.
#[derive(Debug)]
pub(crate) struct FeedCodec;

impl FeedCodec {
    /// Parses one frame, recovers every `signatureV2` signer and decodes the L2
    /// messages.
    ///
    /// Signature verification always runs, even when the L2 payload is corrupt:
    /// a bad `l2Msg` must never hide an invalid signer. Only a malformed frame
    /// JSON is a hard error.
    pub(crate) fn inspect(
        payload: &serde_json::Value,
        chain_id: u64,
    ) -> anyhow::Result<FrameReport> {
        let broadcast: BroadcastMessage = serde_json::from_value(payload.clone())
            .map_err(|e| anyhow::anyhow!("Failed to parse BroadcastMessage JSON: {e}"))?;

        let mut messages = Vec::new();
        let mut blocks = Vec::new();
        let mut decode_errors = 0usize;

        for feed_msg in broadcast.messages.iter().flatten() {
            let has_signature = feed_msg.signature_v2.is_some();
            let (recovered_signer, error) = if has_signature {
                match recover_signer(feed_msg, chain_id) {
                    Ok(address) => (Some(address), None),
                    Err(e) => (None, Some(e.to_string())),
                }
            } else {
                (None, None)
            };

            let header = &feed_msg.message.message.header;
            let mut tx_hashes = Vec::new();
            let mut decode_error = None;
            if let Some(ref l2_raw) = feed_msg.message.message.l2_msg {
                match decode_base64_or_hex(l2_raw)
                    .and_then(|l2_bytes| decode_l2_message(&l2_bytes, 0))
                {
                    Ok(txs) => tx_hashes = txs,
                    Err(e) => {
                        decode_errors += 1;
                        decode_error = Some(e.to_string());
                    }
                }
            }

            let decoded_ok = decode_error.is_none();
            messages.push(FrameMessage {
                sequence_number: feed_msg.sequence_number,
                has_signature,
                recovered_signer,
                error,
                decode_error,
            });
            if decoded_ok {
                blocks.push(DecodedFeedBlock {
                    sequence_number: feed_msg.sequence_number,
                    block_number: header.block_number.unwrap_or(0),
                    block_hash: feed_msg.block_hash.clone().unwrap_or_default(),
                    timestamp: header.timestamp.unwrap_or(0),
                    delayed_messages_read: feed_msg.message.delayed_messages_read.unwrap_or(0),
                    transactions: tx_hashes,
                    observed_at: Instant::now(),
                    observed_unix_ns: crate::runtime::unix_now_ns(),
                });
            }
        }

        Ok(FrameReport {
            messages,
            blocks,
            decode_errors,
        })
    }
}

/// Computes minimal big-endian bytes (Go's `big.Int.Bytes()`: no leading zeroes, empty for zero).
fn minimal_big_int_bytes(value: u128) -> Vec<u8> {
    if value == 0 {
        return Vec::new();
    }
    let full = value.to_be_bytes();
    let start = full.iter().position(|&b| b != 0).unwrap_or(full.len());
    full[start..].to_vec()
}

/// Constructs the exact preimage bytes hashed by the sequencer.
fn signature_payload(entry: &BroadcastFeedMessage, chain_id: u64) -> anyhow::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(512);
    out.extend_from_slice(FEED_PREFIX);
    out.extend_from_slice(&chain_id.to_be_bytes());
    out.extend_from_slice(&entry.sequence_number.to_be_bytes());

    if let Some(ref bh) = entry.block_hash {
        let clean = bh.trim_start_matches("0x");
        if !clean.is_empty() {
            let bytes = hex::decode(clean)
                .map_err(|e| anyhow::anyhow!("Invalid blockHash hex in feed message: {e}"))?;
            out.extend_from_slice(&bytes);
        }
    }

    if let Some(ref meta) = entry.block_metadata
        && !meta.is_empty()
    {
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(meta)
            .map_err(|e| anyhow::anyhow!("Invalid blockMetadata base64: {e}"))?;
        out.extend_from_slice(&bytes);
    }

    out.extend_from_slice(
        &entry
            .message
            .delayed_messages_read
            .unwrap_or(0)
            .to_be_bytes(),
    );

    let header = &entry.message.message.header;
    out.push(header.kind);

    let sender_hex = header
        .sender
        .as_deref()
        .unwrap_or("")
        .trim_start_matches("0x");
    let sender_bytes = if sender_hex.is_empty() {
        Vec::new()
    } else {
        hex::decode(sender_hex)
            .map_err(|e| anyhow::anyhow!("Invalid sender hex in feed header: {e}"))?
    };
    out.extend_from_slice(&sender_bytes);

    out.extend_from_slice(&header.block_number.unwrap_or(0).to_be_bytes());
    out.extend_from_slice(&header.timestamp.unwrap_or(0).to_be_bytes());

    if let Some(ref req_id) = header.request_id {
        let clean = req_id.trim_start_matches("0x");
        if !clean.is_empty() {
            let bytes = hex::decode(clean)
                .map_err(|e| anyhow::anyhow!("Invalid requestId hex in feed header: {e}"))?;
            out.extend_from_slice(&bytes);
        }
    }

    if let Some(base_fee) = header.base_fee_l1 {
        let min_bytes = minimal_big_int_bytes(base_fee);
        out.extend_from_slice(&min_bytes);
    }

    if let Some(ref l2_raw) = entry.message.message.l2_msg {
        let l2_bytes = decode_base64_or_hex(l2_raw)?;
        out.extend_from_slice(&l2_bytes);
    }

    Ok(out)
}

fn signature_hash(entry: &BroadcastFeedMessage, chain_id: u64) -> anyhow::Result<B256> {
    let payload = signature_payload(entry, chain_id)?;
    Ok(keccak256(&payload))
}

pub(super) fn recover_signer(
    entry: &BroadcastFeedMessage,
    chain_id: u64,
) -> anyhow::Result<Address> {
    let sig_value = entry
        .signature_v2
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("Missing signatureV2 in feed message"))?;

    let sig_bytes = match sig_value {
        serde_json::Value::String(s) => base64::engine::general_purpose::STANDARD
            .decode(s)
            .map_err(|e| anyhow::anyhow!("Invalid signatureV2 base64: {e}"))?,
        serde_json::Value::Object(map) => {
            let r_str = map
                .get("r")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim_start_matches("0x");
            let s_str = map
                .get("s")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim_start_matches("0x");
            let v_val = map
                .get("v")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0) as u8;

            let mut bytes = Vec::with_capacity(65);
            let r = hex::decode(r_str)?;
            let s = hex::decode(s_str)?;
            bytes.extend_from_slice(&r);
            bytes.extend_from_slice(&s);
            bytes.push(v_val);
            bytes
        }
        _ => return Err(anyhow::anyhow!("Unsupported signatureV2 format")),
    };

    if sig_bytes.len() != 65 {
        return Err(anyhow::anyhow!(
            "Invalid signature length: {}",
            sig_bytes.len()
        ));
    }

    let mut v = sig_bytes[64];
    if (27..=30).contains(&v) {
        v -= 27;
    } else if v > 3 {
        return Err(anyhow::anyhow!("Invalid recovery ID v: {v}"));
    }

    let recid = RecoveryId::try_from(v).map_err(|e| anyhow::anyhow!("Invalid RecoveryId: {e}"))?;
    let signature = K256Signature::from_slice(&sig_bytes[..64])
        .map_err(|e| anyhow::anyhow!("Invalid ECDSA signature: {e}"))?;

    let hash = signature_hash(entry, chain_id)?;
    let verifying_key = VerifyingKey::recover_from_prehash(hash.as_slice(), &signature, recid)
        .map_err(|e| anyhow::anyhow!("ECDSA public key recovery failed: {e}"))?;

    let uncompressed = verifying_key.to_encoded_point(false);
    let pub_bytes = uncompressed.as_bytes();
    if pub_bytes.len() < 65 || pub_bytes[0] != 0x04 {
        return Err(anyhow::anyhow!("Malformed uncompressed public key"));
    }

    let address_hash = keccak256(&pub_bytes[1..]);
    Ok(Address::from_slice(&address_hash[12..32]))
}

pub(super) fn decode_base64_or_hex(raw: &str) -> anyhow::Result<Vec<u8>> {
    let trimmed = raw.trim();
    if let Some(hex_body) = trimmed.strip_prefix("0x") {
        return Ok(hex::decode(hex_body)?);
    }
    // Attempt standard base64 decoding
    base64::engine::general_purpose::STANDARD
        .decode(trimmed)
        .map_err(|e| anyhow::anyhow!("Failed base64 decode: {e}"))
}

pub(super) fn decode_l2_message(payload: &[u8], depth: usize) -> anyhow::Result<Vec<String>> {
    if payload.is_empty() {
        return Ok(Vec::new());
    }

    // Nitro compression check: if payload[0] == 0x01, Brotli compressed
    let decompressed_payload;
    let data = if payload.len() > 1 && payload[0] == 0x01 {
        let mut decompressed = Vec::new();
        brotli::Decompressor::new(&payload[1..], 4096)
            .read_to_end(&mut decompressed)
            .map_err(|e| anyhow::anyhow!("Brotli decompression error: {e}"))?;
        decompressed_payload = decompressed;
        &decompressed_payload[..]
    } else {
        payload
    };

    if data.is_empty() {
        return Ok(Vec::new());
    }

    let kind = data[0];
    let body = &data[1..];

    if kind == L2_SIGNED_TX {
        let mut slice = body;
        let tx = TxEnvelope::decode(&mut slice)
            .map_err(|e| anyhow::anyhow!("Failed to decode TxEnvelope: {e}"))?;
        return Ok(vec![format!("0x{}", hex::encode(tx.tx_hash()))]);
    }

    if kind == L2_BATCH {
        if depth >= MAX_BATCH_DEPTH {
            return Ok(Vec::new());
        }

        let mut txs = Vec::new();
        let mut offset = 0;
        let size = body.len();

        while offset + 8 <= size {
            let length = u64::from_be_bytes(body[offset..offset + 8].try_into()?) as usize;
            offset += 8;
            if length == 0 || offset + length > size {
                break;
            }
            let nested = &body[offset..offset + length];
            let mut nested_txs = decode_l2_message(nested, depth + 1)?;
            txs.append(&mut nested_txs);
            offset += length;
        }

        return Ok(txs);
    }

    // Fallback: If neither batch nor signed tx header, attempt sequential RLP decoding directly
    let mut txs = Vec::new();
    let mut slice = data;
    while !slice.is_empty() {
        match TxEnvelope::decode(&mut slice) {
            Ok(tx) => {
                txs.push(format!("0x{}", hex::encode(tx.tx_hash())));
            }
            Err(_) => break,
        }
    }

    Ok(txs)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn test_verified_message_signature_recovery() {
        let content = include_str!("../../tests/fixtures/verified_message.json");
        let msg: BroadcastFeedMessage =
            serde_json::from_str(content).expect("Should parse message");

        let expected_signer =
            Address::from_str("0xDaa526086787d9DEbE1D7F3FFdb1fE50cf8687F4").expect("Valid address");

        let recovered = recover_signer(&msg, MAINNET_CHAIN_ID).expect("Should recover signer");
        assert_eq!(
            recovered, expected_signer,
            "Recovered signer must match SequencerInbox BatchPoster!"
        );
    }

    #[test]
    fn test_verified_message_decoding() {
        let content = include_str!("../../tests/fixtures/verified_message.json");
        let frame_json = format!("{{\"version\":1,\"messages\":[{content}]}}");
        let frame: serde_json::Value =
            serde_json::from_str(&frame_json).expect("Frame JSON should parse");

        let report = FeedCodec::inspect(&frame, MAINNET_CHAIN_ID).expect("Should parse frame");
        assert_eq!(report.messages.len(), 1);
        assert!(report.messages[0].recovered_signer.is_some());
        let blocks = report.blocks;
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].sequence_number, 20_842_309);
        assert_eq!(
            blocks[0].block_hash,
            "0x665fa5e651d0c66da7978cf5a07b751c71589472fa7b13508a36f9edf9ef3911"
        );
        assert_eq!(blocks[0].delayed_messages_read, 68519);
        assert!(
            !blocks[0].transactions.is_empty(),
            "Must decode transactions in batch"
        );
    }
}
