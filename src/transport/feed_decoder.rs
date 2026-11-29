use alloy::consensus::TxEnvelope;
use alloy::primitives::{Address, B256, keccak256};
use alloy_rlp::Decodable;
use base64::Engine;
use k256::ecdsa::{RecoveryId, Signature as K256Signature, VerifyingKey};
use serde::{Deserialize, Serialize};
use std::io::Read;
use std::time::Instant;

pub const FEED_PREFIX: &[u8] = b"Arbitrum Nitro Feed:";
pub const MAINNET_CHAIN_ID: u64 = 4663;
pub const L2_BATCH: u8 = 3;
pub const L2_SIGNED_TX: u8 = 4;
pub const MAX_BATCH_DEPTH: usize = 16;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct BroadcastMessage {
    pub version: Option<u32>,
    pub messages: Option<Vec<BroadcastFeedMessage>>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct BroadcastFeedMessage {
    #[serde(rename = "sequenceNumber")]
    pub sequence_number: u64,
    #[serde(rename = "blockHash")]
    pub block_hash: Option<String>,
    #[serde(rename = "blockMetadata")]
    pub block_metadata: Option<String>,
    #[serde(rename = "signatureV2")]
    pub signature_v2: Option<serde_json::Value>,
    pub message: MessageEnvelope,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MessageEnvelope {
    pub message: InnerMessage,
    #[serde(rename = "delayedMessagesRead")]
    pub delayed_messages_read: Option<u64>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct InnerMessage {
    pub header: MessageHeader,
    #[serde(rename = "l2Msg")]
    pub l2_msg: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MessageHeader {
    pub kind: u8,
    pub sender: Option<String>,
    #[serde(rename = "blockNumber")]
    pub block_number: Option<u64>,
    pub timestamp: Option<u64>,
    #[serde(rename = "requestId")]
    pub request_id: Option<String>,
    #[serde(rename = "baseFeeL1")]
    pub base_fee_l1: Option<u128>,
}

#[derive(Debug, Clone)]
pub struct DecodedFeedBlock {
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

/// Computes minimal big-endian bytes (Go's big.Int.Bytes(): no leading zeroes, empty for zero).
fn minimal_big_int_bytes(value: u128) -> Vec<u8> {
    if value == 0 {
        return Vec::new();
    }
    let full = value.to_be_bytes();
    let start = full.iter().position(|&b| b != 0).unwrap_or(full.len());
    full[start..].to_vec()
}

/// Constructs the exact preimage bytes hashed by the sequencer.
pub fn signature_payload(entry: &BroadcastFeedMessage, chain_id: u64) -> anyhow::Result<Vec<u8>> {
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
    let sender_bytes = if !sender_hex.is_empty() {
        hex::decode(sender_hex)
            .map_err(|e| anyhow::anyhow!("Invalid sender hex in feed header: {e}"))?
    } else {
        Vec::new()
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

pub fn signature_hash(entry: &BroadcastFeedMessage, chain_id: u64) -> anyhow::Result<B256> {
    let payload = signature_payload(entry, chain_id)?;
    Ok(keccak256(&payload))
}

pub fn recover_signer(entry: &BroadcastFeedMessage, chain_id: u64) -> anyhow::Result<Address> {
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
            let v_val = map.get("v").and_then(|v| v.as_u64()).unwrap_or(0) as u8;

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

pub fn decode_base64_or_hex(raw: &str) -> anyhow::Result<Vec<u8>> {
    let trimmed = raw.trim();
    if let Some(hex_body) = trimmed.strip_prefix("0x") {
        return Ok(hex::decode(hex_body)?);
    }
    // Attempt standard base64 decoding
    base64::engine::general_purpose::STANDARD
        .decode(trimmed)
        .map_err(|e| anyhow::anyhow!("Failed base64 decode: {e}"))
}

pub fn parse_feed_frame(payload: &[u8]) -> anyhow::Result<Vec<DecodedFeedBlock>> {
    let broadcast: BroadcastMessage = serde_json::from_slice(payload)
        .map_err(|e| anyhow::anyhow!("Failed to parse BroadcastMessage JSON: {e}"))?;

    let mut blocks = Vec::new();
    let messages = match broadcast.messages {
        Some(m) => m,
        None => return Ok(blocks),
    };

    for feed_msg in messages {
        let header = &feed_msg.message.message.header;
        let mut tx_hashes = Vec::new();

        if let Some(ref l2_raw) = feed_msg.message.message.l2_msg {
            let l2_bytes = decode_base64_or_hex(l2_raw)?;
            tx_hashes = decode_l2_message(&l2_bytes, 0)?;
        }

        blocks.push(DecodedFeedBlock {
            sequence_number: feed_msg.sequence_number,
            block_number: header.block_number.unwrap_or(0),
            block_hash: feed_msg.block_hash.clone().unwrap_or_default(),
            timestamp: header.timestamp.unwrap_or(0),
            delayed_messages_read: feed_msg.message.delayed_messages_read.unwrap_or(0),
            transactions: tx_hashes,
            observed_at: Instant::now(),
            observed_unix_ns: crate::transport::execution::unix_now_ns(),
        });
    }

    Ok(blocks)
}

pub fn decode_l2_message(payload: &[u8], depth: usize) -> anyhow::Result<Vec<String>> {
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
        let frame_json = format!("{{\"version\":1,\"messages\":[{}]}}", content);

        let blocks = parse_feed_frame(frame_json.as_bytes()).expect("Should parse frame");
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].sequence_number, 20842309);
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
