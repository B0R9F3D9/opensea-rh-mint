use rustls::ProtocolVersion;
use std::io::Write;
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;

/// A fully encrypted TLS 1.3 application-data record, ready to be pushed to the
/// socket with a single `send()` syscall at fire time.
#[derive(Debug, Clone)]
pub struct PreparedRecord {
    pub bytes: Vec<u8>,
    pub plaintext_len: usize,
}

impl PreparedRecord {
    /// Splits the record into the pre-staged prefix and the final byte(s).
    ///
    /// A TLS 1.3 record is authenticated with an AEAD tag spread over the whole
    /// record, so the server cannot decrypt anything until the very last byte
    /// arrives. Sending `prefix` early only warms the kernel receive buffer and
    /// the Envoy HTTP parser; it does not leak the request.
    pub fn split_last_byte(&self) -> (&[u8], &[u8]) {
        let split = self.bytes.len().saturating_sub(1);
        self.bytes.split_at(split)
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }
}

/// Maximum plaintext that fits one TLS 1.3 record without fragmentation.
/// A larger payload would be split by rustls into multiple records, which the
/// single-record pre-staging splitter cannot handle.
pub const MAX_SINGLE_RECORD_PLAINTEXT: usize = 16_000;

/// Result of cold-path pre-encryption.
#[derive(Debug)]
pub enum PreEncryptOutcome {
    /// One TLS 1.3 application-data record, ready for a raw send.
    Ready(PreparedRecord),
    /// Nothing was written and the stream is clean: use the classic
    /// `fast_write_and_flush` path (TLS 1.2, pending control frame, oversize).
    Fallback(&'static str),
    /// `rustls` may already have advanced its sequence number; this stream must
    /// not be used again.
    Poisoned(anyhow::Error),
}

/// Encrypts `payload` into a single TLS 1.3 application-data record on the cold
/// path, so the hot path performs zero crypto and zero allocation.
///
/// Only errors *after* `conn.writer().write_all()` are reported as `Poisoned`.
/// Every precondition failure leaves the TLS state untouched and returns
/// `Fallback`, so the caller may still use the classic state-machine path.
pub fn preencrypt_request(stream: &mut TlsStream<TcpStream>, payload: &[u8]) -> PreEncryptOutcome {
    let (_, conn) = stream.get_mut();

    if payload.len() > MAX_SINGLE_RECORD_PLAINTEXT {
        return PreEncryptOutcome::Fallback(
            "payload exceeds the single-record pre-encryption limit",
        );
    }
    if conn.is_handshaking() {
        return PreEncryptOutcome::Fallback("TLS handshake still in progress");
    }
    if conn.protocol_version() != Some(ProtocolVersion::TLSv1_3) {
        return PreEncryptOutcome::Fallback("negotiated protocol is not TLS 1.3");
    }
    // Control frames (KeyUpdate, alerts) would be interleaved with the payload
    // record. Fall back to the state machine, which sequences them correctly.
    if conn.wants_write() {
        return PreEncryptOutcome::Fallback("pending outbound TLS control frame");
    }

    if let Err(e) = conn.writer().write_all(payload) {
        return PreEncryptOutcome::Poisoned(anyhow::anyhow!(
            "TLS plaintext buffering failed (stream poisoned): {e}"
        ));
    }

    let mut bytes = Vec::with_capacity(payload.len() + 64);
    while conn.wants_write() {
        if let Err(e) = conn.write_tls(&mut bytes) {
            return PreEncryptOutcome::Poisoned(anyhow::anyhow!(
                "TLS record encryption failed (stream poisoned): {e}"
            ));
        }
    }

    if let Err(e) = validate_single_record(&bytes, payload.len()) {
        return PreEncryptOutcome::Poisoned(e);
    }

    PreEncryptOutcome::Ready(PreparedRecord {
        bytes,
        plaintext_len: payload.len(),
    })
}

/// Asserts the buffer is exactly one TLS 1.3 application-data record whose
/// advertised length matches the buffer, and whose ciphertext length matches
/// `plaintext + inner_content_type + AEAD tag`.
fn validate_single_record(bytes: &[u8], plaintext_len: usize) -> anyhow::Result<()> {
    anyhow::ensure!(
        bytes.len() >= 5,
        "pre-encrypted TLS buffer is shorter than a record header"
    );
    anyhow::ensure!(
        bytes[0] == 0x17 && bytes[1] == 0x03 && bytes[2] == 0x03,
        "pre-encrypted buffer is not a TLS 1.3 application-data record (got {:02x?})",
        &bytes[..3]
    );

    let record_len = u16::from_be_bytes([bytes[3], bytes[4]]) as usize;
    anyhow::ensure!(
        5 + record_len == bytes.len(),
        "pre-encrypted buffer contains {} byte(s) after the first record (expected exactly one record)",
        bytes.len().saturating_sub(5 + record_len)
    );

    // 1 byte inner content type + 16 byte AEAD tag.
    anyhow::ensure!(
        record_len == plaintext_len + 17,
        "unexpected TLS record ciphertext length {record_len} for {plaintext_len} plaintext byte(s)"
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_non_tls_record() {
        let buf = [0x16u8, 0x03, 0x03, 0x00, 0x05, 0, 0, 0, 0, 0];
        assert!(validate_single_record(&buf, 0).is_err());
    }

    #[test]
    fn rejects_trailing_record() {
        // One valid application-data record (len = 1 + 17) plus one stray byte.
        let mut buf = vec![0x17u8, 0x03, 0x03, 0x00, 0x12];
        buf.extend(std::iter::repeat_n(0u8, 18));
        buf.push(0xAA);
        assert!(validate_single_record(&buf, 1).is_err());
    }

    #[test]
    fn accepts_single_well_formed_record() {
        let plaintext_len = 950usize;
        let record_len = plaintext_len + 17;
        let mut buf = vec![0x17u8, 0x03, 0x03];
        buf.extend_from_slice(&(record_len as u16).to_be_bytes());
        buf.extend(std::iter::repeat_n(0u8, record_len));
        assert!(validate_single_record(&buf, plaintext_len).is_ok());
    }

    #[test]
    fn split_keeps_every_byte() {
        let record = PreparedRecord {
            bytes: vec![1, 2, 3, 4, 5],
            plaintext_len: 1,
        };
        let (prefix, last) = record.split_last_byte();
        assert_eq!(prefix, &[1, 2, 3, 4]);
        assert_eq!(last, &[5]);
    }
}
