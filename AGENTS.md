# AGENTS.md — Robinhood Chain SeaDrop HFT Mint Bot

Microsecond-engineered Rust bot for competitive NFT minting on Robinhood Chain (Arbitrum Orbit/Nitro L2, Chain ID `4663`). Dual-Fire parallel dispatch across isolated CPU cores with 5-stage onchain verification.

---

## Build & Test

```bash
make build        # Release binary with target-cpu=native, LTO fat, codegen-units=1, panic=unwind
make test         # 36 unit tests (crypto, timing, boundary, feed_decoder, phase tracker, pre-staging, HTTP parsing)
make lint         # fmt --check + clippy --all-targets -D warnings (the quality gate)
make verify       # lint + test + deslop-please architectural lints
make check        # Fast syntax/type check (cargo check)
make setcap       # Linux only: CAP_NET_ADMIN, CAP_SYS_NICE, CAP_IPC_LOCK on binary
make help         # Full command reference
```

RUSTFLAGS defaults to `-C target-cpu=native` (set in Makefile). Never run `cargo build` directly for release — always use `make build`.

Lints live in `Cargo.toml` (`[lints.rust]` + `[lints.clippy]`) and `clippy.toml`, so `cargo check`, `cargo clippy` and rust-analyzer all enforce them. `dead_code`, `unreachable_pub`, `unwrap_used`, `expect_used`, `panic`, `undocumented_unsafe_blocks` are **deny**: production code must return `Result`, every `unsafe` block needs a `// SAFETY:` comment, and any unused item fails the build. Tests are exempt from the unwrap/expect/panic bans via `clippy.toml`.

## CLI Subcommands

| Command | Purpose | Requires wallet? |
|---|---|---|
| `run` | Production mint race with 5-stage verification | Yes |
| `calibrate` / `calibrate probe` | Active RBD calibration (sends micro-txs) | Yes |
| `calibrate stream` | Passive feed stream analysis (0 gas) | No |
| `calibrate prestage` | Zero-gas A/B test of last-byte TLS pre-staging | No |
| `benchmark` | Multi-route Envoy ingress latency test + `RECOMMENDED` IPs | No |
| `recon` | Pre-flight contract inspection & simulation | No |
| `verify-l1` | Check sequencer signer on Ethereum L1 | No |
| `capture` / `verify` / `reconcile` | Feed frame capture, ECDSA verify, RPC reconcile | No |

## Architecture

```
src/
  main.rs          # CLI entry (clap) + command routing only
  runtime.rs       # mlockall, CPU pinning, SCHED_FIFO, unix_now_ns, bounded spins, padded atomics
  race/
    mod.rs         # prepare -> feed -> ingress -> dispatch orchestration
    worker.rs      # Warm per-route firing worker (owns its socket, self-timed)
    stages.rs      # Stages 2-5: JSON-RPC receipt, feed conf, onchain receipt, dashboard
  config.rs        # TOML config loader, env var override (ROBINHOOD_PRIVATE_KEY)
  recon.rs         # Onchain pre-flight: startTime, fee recipients, gas, simulation
  calibrate/
    mod.rs         # Facade: calibrate_probe / calibrate_stream / calibrate_prestage / feed tools
    boundary.rs    # Target-second boundary classification + left-edge offset math
    artifact.rs    # CalibrationArtifact + transfer-function report table
    probe.rs       # Active RBD calibration (fire timestamped probes)
    prestage.rs    # Zero-gas last-byte pre-staging A/B test
    stream.rs      # Passive stream cadence / transport age analysis
    feed_tools.rs  # Capture, ECDSA verify, RPC reconcile, L1 signer check
  benchmark.rs     # Keep-Alive HTTP ingress tail-latency benchmark
  signer.rs        # EIP-1559 tx construction, signing, RLP encoding
  contracts/
    seadrop.rs     # SeaDrop ABI, ERC-721, mint encoding, transfer log parsing
    l1.rs          # Ethereum L1 SequencerInbox ABI (isBatchPoster check)
  transport/
    mod.rs         # Facade: Endpoint, Ingress, FeedSession, PhaseTracker, HttpResponse
    ingress.rs     # DNS/TLS setup, TCP tuning, warm probe, preencrypt, raw send, response drain
    prepared_tls.rs # PreparedRecord + single TLS 1.3 record validation
    phase.rs       # Feed block-clock estimator (left edge B_last<T, not T)
    feed_decoder.rs # Nitro frame decode + ecrecover (FeedCodec::inspect)
    feed_session.rs # Persistent WebSocket feed session with auto-reconnect, frame-arrival timestamp
    response.rs    # HTTP/1.1 response parser (Content-Length + Chunked) + JSON-RPC helpers
scripts/
  setup_aws_hft.sh          # Base OS/toolchain/sysctl tuning (safe, no reboot)
  apply_kernel_isolation.sh # Opt-in GRUB isolcpus + IRQ/XPS (requires reboot)
  map_az.sh                 # ZoneName <-> ZoneId map + per-AZ benchmark helper
  deploy.sh                 # rsync + remote setup + native build
tests/fixtures/
  verified_message.json  # Real Nitro feed frame for feed_decoder tests
```

**Data flow**: `config.toml` → `recon` (onchain state) → `calibrate` (empirical offset) → `signer` (pre-sign tx) → `race` (dual-fire dispatch) → `transport` (wire)

Both `transport` and `calibrate` are **deep modules**: every submodule is private and only a handful of facades are re-exported. `transport` exposes `Endpoint`/`Ingress`, `FeedSession`/`FeedCodec`, `PhaseTracker` and `HttpResponse`; `calibrate` exposes the CLI entry points. Keep it that way — `deslop-please` fails on shallow modules and files over 2000 lines.

## Gotchas an Agent Would Miss

- **rustls provider**: `rustls::crypto::ring::default_provider().install_default()` must be the very first line of `main()` before any TLS operation. Moving or removing it breaks all network calls.
- **calibration.json**: Auto-generated by `make calibrate`. Consumed at runtime by `make run` to override `submission_offset_ms`. Stale if >24h or mismatched chain/domain/feed/**ingress IP** (normalized `ip:443` on both sides). Do not hand-edit.
- **Private key safety**: `config.toml` ships with empty zero-key. Real key must come from `ROBINHOOD_PRIVATE_KEY` env var. Never commit real keys.
- **Rust edition 2024**: The `edition = "2024"` in Cargo.toml is unusual. Some `clippy` or `rustc` behaviors differ from 2021.
- **HT sibling danger**: `primary_core_id` and `fallback_core_id` must be on different physical cores (check `lscpu -e` CORE column). Same physical core = 30-50% perf degradation during spin-wait.
- **Envoy idle_timeout**: HTTP sockets open at T-5s to avoid 30-60s server-side disconnect. The feed WebSocket opens at T-15s because it carries traffic every ~100ms and needs a full phase-drift cycle.
- **Feed cadence**: Inter-block intervals in stream output (~0.19-0.25ms) reflect TCP burst read speed, not actual block production rate.
- **No coordinator spin**: the coordinator only publishes `final_target_unix_ns` + `armed` at T-300ms. Each isolated worker converts to `Instant`, sleeps, spins and fires. Never move the spin back to Core 0.
- **Pre-staging ownership**: the primary worker owns its socket end-to-end. Never `dup(fd)` or send the prefix from another thread/core — that races the final AEAD byte and breaks TLS.
- **Pre-encryption outcomes**: `Ready` = one `0x17 0x03 0x03` record; `Fallback` = a clean stream (TLS 1.2, pending control frame, oversize) may still use `fast_write_and_flush`; `Poisoned` = rustls state advanced, never reuse that stream.
- **Phase math**: target `t_obs(last block of second T-1) + phase_delta_edge_ms`, not `predicted_phase - mean_phase`. The FIFO window opens at `B_last<T`, not at `T`. `L_eff` is bracketed from clean second-boundary transitions (jitter cross <=5ms tolerated) and `k` uses the upper bound; if the bracket straddles a block boundary (`k_lower != k_upper`), confidence is capped below 0.60 so `adjust` keeps static S*. `phase_mode = "adjust"` refuses to run while `phase_delta_edge_ms` is absent (not calibrated).
- **SCHED_FIFO safety**: every realtime spin has a hard deadline (`armed` 10s, trigger past target fires immediately). Without bounds, `sched_rt_runtime_us=-1` + a lost trigger wedges the machine.
- **GRUB on AWS Ubuntu**: write to `/etc/default/grub.d/99-hft-isolation.cfg`; `/etc/default/grub` is overwritten by `50-cloudimg-settings.cfg`. Requires reboot.
- **macOS builds**: `libc::MSG_NOSIGNAL` does not exist there (cfg-gated to 0, `SO_NOSIGPIPE` is set on the socket instead).

## HFT Constraints (Hot Path Rules)

**Forbidden on critical path:**
- Dynamic allocations: `format!`, `String`, `Vec::push`, `Box::new`, `HashMap`
- Blocking sync: `Mutex`, `RwLock`, `parking_lot`, `std::sync::mpsc`
- Async await at trigger moment (Tokio scheduler adds 15-80μs jitter)
- System I/O: `println!`, `eprintln!`, `log::info!` on hot path
- Text protocols: JSON/XML parsing at dispatch time
- Integer modulo with non-power-of-2 (use `x & (N - 1)`)

**Required patterns:**
- Lock-Free SPSC ring buffers (power-of-2 size) for IPC
- `#[repr(align(64))]` or 56-byte padding on shared atomics (false sharing prevention)
- `std::hint::spin_loop()` in all busy-wait loops
- `mlockall(MCL_CURRENT | MCL_FUTURE)` at init
- `core_affinity` pinning to distinct physical cores
- `#[cold]` + `#[inline(never)]` on error/unreachable paths
- Pre-computed binary message buffers (zero work at trigger time)
- Structure of Arrays (SoA) over Array of Structures for cache locality
