#![deny(clippy::print_stdout, clippy::print_stderr)]
#![allow(clippy::inline_always)] // bounded spin loops: inlining is the point

use serde::Deserialize;

#[derive(Debug, Clone)]
pub(crate) struct HttpResponse {
    pub(crate) status_code: u16,
    pub(crate) body: Vec<u8>,
}

#[derive(Debug, Deserialize)]
struct JsonRpcResponse<T> {
    pub result: Option<T>,
    pub error: Option<JsonRpcError>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct JsonRpcError {
    pub code: i64,
    pub message: String,
    pub data: Option<serde_json::Value>,
}

#[derive(Debug, Clone)]
pub(crate) enum JsonRpcOutcome<T> {
    Success(T),
    Error(JsonRpcError),
}

#[derive(Debug, Default)]
pub(super) struct ResponseParser {
    buffer: Vec<u8>,
}

impl ResponseParser {
    pub(crate) fn new() -> Self {
        Self {
            buffer: Vec::with_capacity(4096),
        }
    }

    pub(crate) fn feed(&mut self, chunk: &[u8]) {
        self.buffer.extend_from_slice(chunk);
    }

    /// Attempts to parse a complete HTTP/1.1 response from the accumulated buffer.
    /// Returns Ok(Some(HttpResponse)) if a complete response has been received.
    /// Returns Ok(None) if more bytes are needed.
    pub(crate) fn try_parse(&mut self) -> anyhow::Result<Option<HttpResponse>> {
        let mut headers = [httparse::EMPTY_HEADER; 64];
        let mut res = httparse::Response::new(&mut headers);

        let httparse::Status::Complete(status) = res.parse(&self.buffer)? else {
            return Ok(None);
        };

        let status_code = res.code.unwrap_or(0);

        let mut content_length = None;
        let mut is_chunked = false;
        for h in res.headers.iter() {
            if h.name.eq_ignore_ascii_case("content-length") {
                if let Ok(s) = std::str::from_utf8(h.value)
                    && let Ok(cl) = s.trim().parse::<usize>()
                {
                    content_length = Some(cl);
                }
            } else if h.name.eq_ignore_ascii_case("transfer-encoding")
                && let Ok(s) = std::str::from_utf8(h.value)
                && s.trim().eq_ignore_ascii_case("chunked")
            {
                is_chunked = true;
            }
        }

        if is_chunked {
            let mut offset = status;
            let mut body = Vec::new();
            loop {
                let remaining = &self.buffer[offset..];
                let Some(crlf_pos) = remaining.windows(2).position(|w| w == b"\r\n") else {
                    return Ok(None);
                };

                let size_str = match std::str::from_utf8(&remaining[..crlf_pos]) {
                    Ok(s) => s.trim(),
                    Err(_) => return Err(anyhow::anyhow!("Invalid chunk size encoding")),
                };

                let size_clean = size_str.split(';').next().unwrap_or("").trim();
                let chunk_size = match usize::from_str_radix(size_clean, 16) {
                    Ok(sz) => sz,
                    Err(e) => {
                        return Err(anyhow::anyhow!("Invalid chunk size '{size_clean}': {e}"));
                    }
                };

                let chunk_data_start = offset + crlf_pos + 2;
                if chunk_size == 0 {
                    // Terminal chunk
                    let trailer_slice = &self.buffer[chunk_data_start..];
                    if trailer_slice.len() < 2 {
                        return Ok(None);
                    }
                    if &trailer_slice[..2] == b"\r\n" {
                        let total_consumed = chunk_data_start + 2;
                        self.buffer.drain(..total_consumed);
                        return Ok(Some(HttpResponse { status_code, body }));
                    } else if let Some(trailer_end) =
                        trailer_slice.windows(4).position(|w| w == b"\r\n\r\n")
                    {
                        let total_consumed = chunk_data_start + trailer_end + 4;
                        self.buffer.drain(..total_consumed);
                        return Ok(Some(HttpResponse { status_code, body }));
                    }
                    return Ok(None);
                }

                let chunk_data_end = chunk_data_start + chunk_size;
                if self.buffer.len() < chunk_data_end + 2 {
                    return Ok(None);
                }

                body.extend_from_slice(&self.buffer[chunk_data_start..chunk_data_end]);
                offset = chunk_data_end + 2;
            }
        } else if let Some(cl) = content_length {
            let total_needed = status + cl;
            if self.buffer.len() < total_needed {
                return Ok(None);
            }
            let body = self.buffer[status..total_needed].to_vec();
            // Drain consumed bytes from the buffer
            self.buffer.drain(..total_needed);
            Ok(Some(HttpResponse { status_code, body }))
        } else {
            // If there's no Content-Length and body is empty or end-of-stream
            let body = self.buffer[status..].to_vec();
            self.buffer.clear();
            Ok(Some(HttpResponse { status_code, body }))
        }
    }
}

impl HttpResponse {
    /// Parses the body as a JSON-RPC envelope, returning the result or error arm.
    pub(crate) fn rpc_outcome<T: for<'de> Deserialize<'de>>(
        &self,
    ) -> anyhow::Result<JsonRpcOutcome<T>> {
        let resp: JsonRpcResponse<T> = serde_json::from_slice(&self.body).map_err(|e| {
            anyhow::anyhow!(
                "Failed to parse JSON-RPC response: {e}. Raw: {}",
                String::from_utf8_lossy(&self.body)
            )
        })?;

        if let Some(err) = resp.error {
            return Ok(JsonRpcOutcome::Error(err));
        }
        if let Some(res) = resp.result {
            return Ok(JsonRpcOutcome::Success(res));
        }
        Err(anyhow::anyhow!(
            "JSON-RPC response contained neither result nor error"
        ))
    }

    /// Parses the body and unwraps the `result` field, mapping a JSON-RPC error
    /// to an `Err`.
    pub(crate) fn rpc_result<T: for<'de> Deserialize<'de>>(&self) -> anyhow::Result<T> {
        let resp: JsonRpcResponse<T> = serde_json::from_slice(&self.body).map_err(|e| {
            anyhow::anyhow!(
                "Failed to parse JSON-RPC response: {e}. Raw: {}",
                String::from_utf8_lossy(&self.body)
            )
        })?;

        if let Some(err) = resp.error {
            return Err(anyhow::anyhow!(
                "JSON-RPC error (code {}): {}{}",
                err.code,
                err.message,
                err.data.map_or_default(|d| format!(" data: {d}"))
            ));
        }
        resp.result
            .ok_or_else(|| anyhow::anyhow!("JSON-RPC response contained neither result nor error"))
    }
}

impl JsonRpcError {
    /// RPCs that report a duplicate submission for the same nonce are benign:
    /// the transaction is already in the pool, which is a successful outcome
    /// for a racing mint.
    pub(crate) fn is_benign_duplicate(&self, tx_nonce: u64) -> bool {
        let msg = self.message.to_ascii_lowercase();
        if msg.contains("already known")
            || msg.contains("known transaction")
            || msg.contains("transaction already in pool")
            || msg.contains("tx already in mempool")
        {
            return true;
        }
        if msg.contains("nonce too low") {
            let expected_needle = format!("tx: {tx_nonce} state: {}", tx_nonce + 1);
            if msg.contains(&expected_needle) {
                return true;
            }
            if msg.contains(&format!("tx: {tx_nonce}")) {
                return true;
            }
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn http(body: &[u8]) -> HttpResponse {
        HttpResponse {
            status_code: 200,
            body: body.to_vec(),
        }
    }

    #[test]
    fn test_parse_complete_http_response() {
        let mut parser = ResponseParser::new();
        let wire = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 18\r\n\r\n{\"result\":\"0x123\"}";
        parser.feed(wire);

        let resp = parser.try_parse().unwrap().expect("Should be complete");
        assert_eq!(resp.status_code, 200);
        assert_eq!(resp.body, b"{\"result\":\"0x123\"}");
        assert_eq!(resp.rpc_result::<String>().unwrap(), "0x123");
    }

    #[test]
    fn test_parse_partial_http_response() {
        let mut parser = ResponseParser::new();
        parser.feed(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n12345");
        assert!(parser.try_parse().unwrap().is_none());

        parser.feed(b"67890");
        let resp = parser.try_parse().unwrap().expect("Should be complete");
        assert_eq!(resp.body, b"1234567890");
    }

    #[test]
    fn test_parse_chunked_http_response() {
        let mut parser = ResponseParser::new();
        let wire = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n";
        parser.feed(wire);

        let resp = parser.try_parse().unwrap().expect("Should be complete");
        assert_eq!(resp.status_code, 200);
        assert_eq!(resp.body, b"hello world");
    }

    #[test]
    fn test_parse_json_rpc_outcome_success_and_error() {
        let ok = http(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"0xabc123\"}");
        match ok.rpc_outcome::<String>().unwrap() {
            JsonRpcOutcome::Success(s) => assert_eq!(s, "0xabc123"),
            JsonRpcOutcome::Error(_) => panic!("Expected success"),
        }

        let err_body = b"{\"jsonrpc\":\"2.0\",\"id\":1,\"error\":{\"code\":-32000,\"message\":\"nonce too low: address 0xd1d9, tx: 420 state: 421\"}}";
        match http(err_body).rpc_outcome::<String>().unwrap() {
            JsonRpcOutcome::Success(_) => panic!("Expected error"),
            JsonRpcOutcome::Error(err) => {
                assert_eq!(err.code, -32000);
                assert!(err.is_benign_duplicate(420));
                assert!(!err.is_benign_duplicate(421));
            }
        }
    }
}
