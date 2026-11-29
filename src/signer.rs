use alloy::consensus::{SignableTransaction, TxEip1559, TxEnvelope};
use alloy::network::TxSignerSync;
use alloy::network::eip2718::Encodable2718;
use alloy::primitives::{Address, Bytes, TxKind, U256};
use alloy::signers::local::PrivateKeySigner;
use std::str::FromStr;

#[derive(Debug, Clone)]
pub(crate) struct PreparedTransaction {
    pub tx_hash: String,
    pub raw_rlp: Vec<u8>,
    pub http_payload: Vec<u8>,
}

/// Browser User-Agent used on every HTTP request. Some AWS WAF rules reject
/// the default rustls/reqwest fingerprints, so we present a Chrome UA.
pub(crate) const BROWSER_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36";

pub(crate) fn create_signer(private_key_hex: &str) -> anyhow::Result<PrivateKeySigner> {
    let clean = private_key_hex.trim().trim_start_matches("0x");
    if clean.is_empty() || clean.chars().all(|c| c == '0') {
        return Err(anyhow::anyhow!(
            "Private key is empty or template. Configure a valid key in config.toml or set ROBINHOOD_PRIVATE_KEY."
        ));
    }
    PrivateKeySigner::from_str(clean)
        .map_err(|e| anyhow::anyhow!("Failed to parse private key: {e}"))
}

#[allow(clippy::too_many_arguments)] // a flat, typed transaction builder reads better than a params struct
pub(crate) fn build_and_sign_eip1559_transaction(
    signer: &PrivateKeySigner,
    chain_id: u64,
    nonce: u64,
    to: Address,
    value: U256,
    calldata: Vec<u8>,
    gas_limit: u64,
    max_fee_per_gas: u128,
    max_priority_fee_per_gas: u128,
    host_domain: &str,
) -> anyhow::Result<PreparedTransaction> {
    let mut tx = TxEip1559 {
        chain_id,
        nonce,
        gas_limit,
        max_fee_per_gas,
        max_priority_fee_per_gas,
        to: TxKind::Call(to),
        value,
        access_list: alloy::eips::eip2930::AccessList::default(),
        input: Bytes::from(calldata),
    };

    let sig = signer
        .sign_transaction_sync(&mut tx)
        .map_err(|e| anyhow::anyhow!("Transaction signing failed: {e}"))?;

    let tx_envelope: TxEnvelope = tx.into_signed(sig).into();
    let tx_hash = format!("0x{}", hex::encode(tx_envelope.tx_hash()));

    let mut raw_rlp = Vec::new();
    tx_envelope.encode_2718(&mut raw_rlp);

    let raw_hex = format!("0x{}", hex::encode(&raw_rlp));
    let json_rpc = format!(
        "{{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"eth_sendRawTransaction\",\"params\":[\"{raw_hex}\"]}}"
    );

    let http_payload = format!(
        "POST / HTTP/1.1\r\n\
         Host: {host_domain}\r\n\
         User-Agent: {}\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Connection: keep-alive\r\n\
         \r\n\
         {json_rpc}",
        BROWSER_USER_AGENT,
        json_rpc.len()
    )
    .into_bytes();

    Ok(PreparedTransaction {
        tx_hash,
        raw_rlp,
        http_payload,
    })
}

pub(crate) fn format_raw_json_rpc_post(host_domain: &str, json_body: &str) -> Vec<u8> {
    format!(
        "POST / HTTP/1.1\r\n\
         Host: {host_domain}\r\n\
         User-Agent: {}\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Connection: keep-alive\r\n\
         \r\n\
         {json_body}",
        BROWSER_USER_AGENT,
        json_body.len()
    )
    .into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sign_eip1559_transaction() {
        let dummy_key = "0x0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let signer = create_signer(dummy_key).unwrap();

        let prepared = build_and_sign_eip1559_transaction(
            &signer,
            4663,
            0,
            Address::ZERO,
            U256::ZERO,
            vec![1, 2, 3, 4],
            300_000,
            100_000_000,
            20_000_000,
            "sequencer.mainnet.chain.robinhood.com",
        )
        .unwrap();

        assert!(prepared.tx_hash.starts_with("0x"));
        assert_eq!(prepared.tx_hash.len(), 66);
        assert_ne!(prepared.raw_rlp, [] as [u8; 0]);

        let wire_str = String::from_utf8(prepared.http_payload).unwrap();
        assert!(wire_str.contains("POST / HTTP/1.1"));
        assert!(wire_str.contains("Host: sequencer.mainnet.chain.robinhood.com"));
        assert!(wire_str.contains("eth_sendRawTransaction"));
    }
}
