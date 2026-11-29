pub mod benchmark;
pub mod calibrate;
pub mod config;
pub mod contracts;
pub mod recon;
pub mod signer;
pub mod transport;

use alloy::primitives::{Address, B256, U256};
use alloy::providers::{Provider, ProviderBuilder};
use clap::{Parser, Subcommand};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;

#[derive(Parser)]
#[command(name = "robinhood-mint-bot")]
#[command(about = "Microsecond-engineered empirical NFT mint bot for Robinhood Chain & SeaDrop", long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Capture raw Sequencer Feed broadcast frames to disk (Milestone 1)
    Capture {
        #[arg(short, long, default_value = "captured_feed.jsonl")]
        output: PathBuf,
        #[arg(short, long, default_value_t = 50)]
        count: usize,
        #[arg(long, default_value = "wss://feed.mainnet.chain.robinhood.com")]
        feed_url: String,
    },

    /// Cryptographically verify signatureV2 on captured feed frames (Milestone 1)
    Verify {
        #[arg(short, long, default_value = "captured_feed.jsonl")]
        input: PathBuf,
        #[arg(long, default_value_t = 4663)]
        chain_id: u64,
        #[arg(long, default_value = "0xDaa526086787d9DEbE1D7F3FFdb1fE50cf8687F4")]
        signer: String,
    },

    /// Reconcile decoded feed transactions against standard RPC blocks (Milestone 2)
    Reconcile {
        #[arg(short, long, default_value = "captured_feed.jsonl")]
        input: PathBuf,
        #[arg(long, default_value = "https://rpc.mainnet.chain.robinhood.com")]
        rpc_url: String,
        #[arg(long, default_value_t = 4663)]
        chain_id: u64,
        #[arg(long, default_value = "0xDaa526086787d9DEbE1D7F3FFdb1fE50cf8687F4")]
        signer: String,
    },

    /// Run warm Keep-Alive HTTP POST ingress tail latency benchmark (Milestone 3)
    Benchmark {
        #[arg(short, long, default_value = "config.toml")]
        config: PathBuf,
        #[arg(short, long, default_value_t = 1000)]
        samples: u32,
        #[arg(long)]
        provider_rpc: Option<String>,
    },

    /// Calibrate submission timing empirically (Milestone 4)
    Calibrate {
        #[command(subcommand)]
        mode: Option<CalibrateMode>,
        #[arg(short, long, default_value = "config.toml")]
        config: PathBuf,
        #[arg(short, long, default_value_t = 5, alias = "probes-per-offset")]
        probes: usize,
        #[arg(long, value_delimiter = ',', allow_hyphen_values = true)]
        offsets: Option<Vec<i64>>,
    },

    /// Verify Sequencer signer authorization on Ethereum L1 SequencerInbox (Milestone 1 Anchoring)
    VerifyL1 {
        #[arg(short, long, default_value = "config.toml")]
        config: PathBuf,
    },

    /// Perform onchain state inspection, fee whitelist check, and simulation (Phase E Pre-flight)
    Recon {
        #[arg(short, long, default_value = "config.toml")]
        config: PathBuf,
    },

    /// Execute the production race with 5-Stage Verification (Milestone 5)
    Run {
        #[arg(short, long, default_value = "config.toml")]
        config: PathBuf,
    },
}

#[derive(Subcommand)]
enum CalibrateMode {
    /// Passive stream calibration measuring inter-block interval and lead/lag (0 gas cost)
    Stream {
        #[arg(short, long, default_value = "config.toml")]
        config: PathBuf,
        #[arg(short, long, default_value_t = 50)]
        samples: usize,
        #[arg(long, default_value = "wss://feed.mainnet.chain.robinhood.com")]
        feed_url: String,
    },

    /// Active probe calibration with micro-transactions (requires funded wallet)
    Probe {
        #[arg(short, long, default_value = "config.toml")]
        config: PathBuf,
        #[arg(short, long, default_value_t = 5, alias = "probes-per-offset")]
        probes: usize,
        #[arg(long, value_delimiter = ',', allow_hyphen_values = true)]
        offsets: Option<Vec<i64>>,
    },

    /// Zero-gas A/B test of last-byte TLS pre-staging against the live Envoy ingress
    Prestage {
        #[arg(short, long, default_value = "config.toml")]
        config: PathBuf,
        /// How many milliseconds before the target instant the prefix is pushed.
        #[arg(long, default_value_t = 25)]
        lead_ms: u64,
        /// Number of interleaved A/B pairs (each pair = 2 scheduled sends).
        #[arg(long, default_value_t = 50)]
        pairs: usize,
        /// Offset from the whole-second boundary used to reproduce ingress storms.
        #[arg(long, allow_hyphen_values = true, default_value_t = 0)]
        offset_ms: i64,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // CRITICAL: Must be the very first line of main to register default crypto provider for rustls 0.23!
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("Failed to install rustls ring crypto provider");

    // Initialize structured tracing subscriber
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    match cli.command {
        Commands::Capture {
            output,
            count,
            feed_url,
        } => {
            calibrate::capture_feed(&feed_url, &output, count).await?;
        }

        Commands::Verify {
            input,
            chain_id,
            signer,
        } => {
            let expected_signer = Address::from_str(&signer)?;
            calibrate::verify_captured_feed_file(&input, chain_id, expected_signer)?;
        }

        Commands::Reconcile {
            input,
            rpc_url,
            chain_id,
            signer,
        } => {
            let expected_signer = Address::from_str(&signer)?;
            calibrate::reconcile_feed_against_rpc(&input, &rpc_url, chain_id, expected_signer)
                .await?;
        }

        Commands::Benchmark {
            config,
            samples,
            provider_rpc,
        } => {
            let cfg = config::Config::load(&config)?;
            benchmark::run_multi_route_benchmark(
                &cfg.network.sequencer_domain,
                443,
                samples,
                provider_rpc.as_deref(),
            )
            .await?;
        }

        Commands::Calibrate {
            mode,
            config,
            probes,
            offsets,
        } => match mode {
            Some(CalibrateMode::Stream {
                config,
                samples,
                feed_url,
            }) => {
                let cfg = config::Config::load(&config)?;
                calibrate::calibrate_stream(
                    &feed_url,
                    cfg.network.chain_id,
                    cfg.network.sequencer_signer_address,
                    samples,
                )
                .await?;
            }
            Some(CalibrateMode::Probe {
                config,
                probes,
                offsets: probe_offsets,
            }) => {
                calibrate::calibrate_probe(&config, probes, probe_offsets).await?;
            }
            Some(CalibrateMode::Prestage {
                config,
                lead_ms,
                pairs,
                offset_ms,
            }) => {
                calibrate::calibrate_prestage(&config, lead_ms, pairs, offset_ms).await?;
            }
            None => {
                calibrate::calibrate_probe(&config, probes, offsets).await?;
            }
        },

        Commands::VerifyL1 { config } => {
            let cfg = config::Config::load(&config)?;
            let l1_rpc = cfg
                .network
                .l1_rpc_url
                .as_deref()
                .unwrap_or("https://eth.llamarpc.com");
            let inbox_addr = cfg.network.l1_sequencer_inbox.unwrap_or(Address::from_str(
                "0xBd0D173EEb87D57A09521c24388a12789F33ba96",
            )?);
            calibrate::verify_l1_sequencer(
                l1_rpc,
                inbox_addr,
                cfg.network.sequencer_signer_address,
            )
            .await?;
        }

        Commands::Recon { config } => {
            let cfg = config::Config::load(&config)?;
            recon::run_recon(&cfg).await?;
        }

        Commands::Run { config } => {
            run_production_race(&config).await?;
        }
    }

    Ok(())
}

/// Prints the chrony system-time offset and warns when a wall-clock step could
/// invalidate a sub-millisecond S* calibration. Linux only; a no-op on macOS.
fn warn_clock_offset() {
    #[cfg(target_os = "linux")]
    {
        let output = std::process::Command::new("chronyc")
            .arg("tracking")
            .output();
        if let Ok(output) = output {
            let text = String::from_utf8_lossy(&output.stdout);
            for line in text.lines() {
                if !line.trim_start().starts_with("System time") {
                    continue;
                }
                println!("🕒 {line}");
                if let Some(rest) = line.split(':').nth(1) {
                    let secs = rest
                        .trim()
                        .split_whitespace()
                        .next()
                        .and_then(|v| v.parse::<f64>().ok());
                    if let Some(secs) = secs {
                        let ms = secs * 1000.0;
                        if ms.abs() > 2.0 {
                            println!(
                                "🚨 Clock offset {ms:+.3} ms exceeds 2 ms. Recalibrate S* or fix chrony before racing."
                            );
                        }
                    }
                }
                break;
            }
        }
    }
}

/// `(send_start, send_done, flush_done)` captured inside the firing worker.
type FireTimings = (Instant, Instant, Instant);

/// Outcome returned by a warm firing worker thread: the TLS stream (for the
/// post-fire response drain) plus the write timings (or the failure reason).
struct WorkerOutcome {
    stream: TlsStream<TcpStream>,
    result: anyhow::Result<FireTimings>,
}

/// Result forwarded from a bridge thread. Keeps a panicking worker from
/// wedging the oneshot channel (which would hang the whole race).
enum FireOutcome {
    Fired(Box<WorkerOutcome>),
    Panicked(String),
}

/// Resolves the primary/fallback ingress endpoints, canonicalizing bare IPs to
/// `ip:443` and refusing to silently collapse Dual-Fire onto a single IP.
async fn resolve_ingress_pair(
    cfg: &config::Config,
) -> anyhow::Result<(
    (String, std::net::SocketAddr),
    Option<(String, std::net::SocketAddr)>,
)> {
    let primary = transport::socket::resolve_pinned_or_dns(
        &cfg.network.sequencer_domain,
        cfg.network.selected_ingress_ip.as_deref(),
    )
    .await?;
    if cfg.network.selected_ingress_ip.is_none() {
        println!(
            "  No selected_ingress_ip configured. Resolved primary via DNS: {}",
            primary.0
        );
    }

    let fallback = match cfg.network.fallback_ingress_ip.as_deref() {
        Some(raw) => {
            let endpoint =
                transport::socket::resolve_pinned_or_dns(&cfg.network.sequencer_domain, Some(raw))
                    .await?;
            if endpoint.1 == primary.1 {
                println!(
                    "  ⚠️ fallback_ingress_ip equals selected_ingress_ip ({}). Dual-Fire is degraded to a single IP; run 'benchmark' and pin a second Envoy IP.",
                    endpoint.0
                );
                None
            } else {
                Some(endpoint)
            }
        }
        None => {
            println!(
                "  ⚠️ fallback_ingress_ip is not configured. Dual-Fire will hit the SAME IP as primary; run 'benchmark' and pin a second Envoy IP."
            );
            None
        }
    };

    Ok((primary, fallback))
}

/// Warm firing worker. Owns its socket end-to-end: sleeps, spins, optionally
/// pre-stages the TLS record prefix and pushes the final byte, all on one
/// isolated core with strictly sequential writes (no fd sharing, no XPS races).
#[allow(clippy::too_many_arguments)]
fn spawn_firing_worker(
    name: &'static str,
    core_id: usize,
    fifo_priority: Option<i32>,
    mut stream: TlsStream<TcpStream>,
    prepared: Option<transport::prepared_tls::PreparedRecord>,
    poisoned: bool,
    payload: Arc<[u8]>,
    prestage_lead_ms: u64,
    spin_lead_ms: u64,
    target: Arc<transport::execution::AlignedAtomicU64>,
    armed: Arc<transport::execution::AlignedAtomicBool>,
) -> anyhow::Result<std::thread::JoinHandle<WorkerOutcome>> {
    std::thread::Builder::new()
        .name(name.into())
        .spawn(move || {
            if poisoned {
                return WorkerOutcome {
                    stream,
                    result: Err(anyhow::anyhow!(
                        "{name} TLS stream was poisoned during pre-encryption; refusing to send a desynchronized record"
                    )),
                };
            }

            transport::execution::pin_thread_to_core(core_id);
            if let Some(prio) = fifo_priority {
                transport::execution::set_realtime_fifo(prio);
            }

            let armed_deadline = Instant::now() + Duration::from_secs(10);
            while !armed.load(Ordering::Acquire) {
                if Instant::now() >= armed_deadline {
                    return WorkerOutcome {
                        stream,
                        result: Err(anyhow::anyhow!(
                            "{name} was not armed within 10s; aborting bounded realtime wait"
                        )),
                    };
                }
                std::thread::sleep(Duration::from_micros(100));
            }

            let target_unix_ns = target.load(Ordering::Acquire);
            if target_unix_ns == 0 {
                return WorkerOutcome {
                    stream,
                    result: Err(anyhow::anyhow!("{name} fire target was never published")),
                };
            }

            let now_unix_ns = transport::execution::unix_now_ns();
            if target_unix_ns > now_unix_ns + 120_000_000_000 {
                return WorkerOutcome {
                    stream,
                    result: Err(anyhow::anyhow!(
                        "{name} fire target is more than 120s in the future; check clock sync"
                    )),
                };
            }
            let target_instant =
                Instant::now() + Duration::from_nanos(target_unix_ns.saturating_sub(now_unix_ns));

            #[cfg(unix)]
            let fd = {
                use std::os::fd::AsRawFd;
                stream.get_ref().0.as_raw_fd()
            };
            let spin_precision = Duration::from_millis(spin_lead_ms.max(1));

            if let Some(prepared) = prepared {
                let lead = Duration::from_millis(prestage_lead_ms);
                let can_prestage = prestage_lead_ms > 0
                    && target_instant > Instant::now() + lead + Duration::from_millis(2);

                if can_prestage {
                    let prestage_instant = target_instant - lead;
                    // The prefix does not need microsecond accuracy; the final
                    // byte does. Never sleep between the prefix and the last byte:
                    // a nanosleep overshoot on a virtualized core would miss T.
                    transport::execution::sleep_then_spin_until(
                        prestage_instant,
                        Duration::from_millis(2),
                    );
                    let (prefix, last_byte) = prepared.split_last_byte();
                    #[cfg(unix)]
                    if let Err(e) = transport::execution::raw_send_all(
                        fd,
                        prefix,
                        Instant::now() + Duration::from_millis(200),
                    ) {
                        return WorkerOutcome {
                            stream,
                            result: Err(anyhow::anyhow!(
                                "{name} pre-stage prefix send failed: {e}"
                            )),
                        };
                    }
                    transport::execution::sleep_then_spin_until(
                        target_instant,
                        spin_precision,
                    );
                    #[cfg(unix)]
                    {
                        let result = transport::execution::raw_send_all(
                            fd,
                            last_byte,
                            Instant::now() + Duration::from_millis(500),
                        )
                        .map(|(start, complete)| (start, complete, complete));
                        return WorkerOutcome { stream, result };
                    }
                    #[cfg(not(unix))]
                    {
                        let _ = (prefix, last_byte);
                    }
                }

                transport::execution::sleep_then_spin_until(
                    target_instant,
                    spin_precision,
                );
                #[cfg(unix)]
                {
                    let result = transport::execution::raw_send_all(
                        fd,
                        &prepared.bytes,
                        Instant::now() + Duration::from_millis(500),
                    )
                    .map(|(start, complete)| (start, complete, complete));
                    return WorkerOutcome { stream, result };
                }
            }

            // Classic TLS state-machine path (TLS 1.2, pre-encryption refused,
            // or a socket that was reconnected after the warmup probe).
            transport::execution::sleep_then_spin_until(target_instant, spin_precision);
            let result = transport::execution::fast_write_and_flush(
                &mut stream,
                &payload,
                Duration::from_millis(500),
            );
            WorkerOutcome { stream, result }
        })
        .map_err(|e| anyhow::anyhow!("Failed to spawn {name}: {e}"))
}

async fn run_production_race(config_path: &Path) -> anyhow::Result<()> {
    println!("\n========================================================");
    println!("🏁 STARTING PRODUCTION MINT RACE (5-STAGE VERIFICATION)");
    println!("========================================================");

    let cfg = config::Config::load(config_path)?;
    warn_clock_offset();

    // 0. Pin coordinator thread to Core 0 (or distinct from primary/fallback worker cores)
    // to eliminate Core Starvation / OS thread migration during the hot trigger window
    let coord_core = if cfg.timing.primary_core_id == 0 || cfg.timing.fallback_core_id == 0 {
        3
    } else {
        0
    };
    transport::execution::pin_thread_to_core(coord_core);

    // 1. Lock memory pages to prevent swap/page faults
    transport::execution::lock_process_memory();

    // 2. Perform Onchain Pre-flight Reconnaissance
    let recon_data = recon::run_recon(&cfg).await?;

    let is_zero_key = cfg
        .wallet
        .private_key
        .trim_start_matches("0x")
        .chars()
        .all(|c| c == '0');
    if is_zero_key {
        println!("\n⚠️ WARNING: config.toml contains template private key (all zeros).");
        println!("  To submit live transactions, configure a funded private_key in config.toml.");
        println!("  Aborting live execution before dispatch.");
        return Ok(());
    }

    let rpc_url = cfg.network.read_rpc_url.parse()?;
    let provider = ProviderBuilder::new().connect_http(rpc_url);
    let wallet_signer = signer::create_signer(&cfg.wallet.private_key)?;
    let wallet_addr = wallet_signer.address();

    // Check for fresh empirical calibration artifact (calibration.json)
    let mut submission_offset_ms = cfg.timing.submission_offset_ms;
    let mut calibration_source = "config.toml".to_string();
    let mut calib_p_rank0 = 0.0;
    let mut calib_samples = 0;

    let calib_file = Path::new("calibration.json");
    if calib_file.exists()
        && let Ok(content) = std::fs::read_to_string(calib_file)
        && let Ok(calib) = serde_json::from_str::<calibrate::CalibrationArtifact>(&content)
    {
        let now_secs = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        let age_secs = now_secs.saturating_sub(calib.generated_at_secs);
        let is_fresh = age_secs < 86400; // < 24 hours
        let matches_chain = calib.chain_id == cfg.network.chain_id;
        let matches_domain = calib
            .sequencer_domain
            .eq_ignore_ascii_case(&cfg.network.sequencer_domain);
        let matches_feed = calib
            .feed_ws_url
            .eq_ignore_ascii_case(&cfg.network.sequencer_feed_ws);
        let artifact_ingress = config::normalize_ingress_endpoint(&calib.resolved_ingress_ip);
        let config_ingress = cfg.network.selected_ingress_ip.clone();
        let matches_ingress = match (&artifact_ingress, &config_ingress) {
            (Some(a), Some(c)) => a.eq_ignore_ascii_case(c),
            _ => true,
        };

        if is_fresh && matches_chain && matches_domain && matches_feed && matches_ingress {
            submission_offset_ms = calib.optimal_offset_ms;
            calib_p_rank0 = calib.p_rank0_given_feed;
            calib_samples = calib.total_attempts;
            calibration_source = format!(
                "calibration.json (age: {}s, P(win): {:.1}%, P(r0|feed): {:.1}%)",
                age_secs,
                calib.p_overall_win * 100.0,
                calib.p_rank0_given_feed * 100.0
            );

            println!("\n📊 AUTO-LOADED CALIBRATION ARTIFACT (calibration.json):");
            println!("  Artifact Age:            {age_secs}s (< 24h fresh)");
            println!("  Artifact Random Seed:    {}", calib.random_seed);
            println!("  Ingress Route:           {}", calib.resolved_ingress_ip);
            println!(
                "  Optimal Offset (S*):     {:>+4} ms",
                calib.optimal_offset_ms
            );
            println!(
                "  P(Overall Win) at S*:    {:.1}%",
                calib.p_overall_win * 100.0
            );
            println!(
                "  P(Rank0|Feed) at S*:     {:.1}%",
                calib.p_rank0_given_feed * 100.0
            );
            println!(
                "  P(Ingress Accept) at S*: {:.1}%",
                calib.p_accepted * 100.0
            );
            println!("  Total Probe Trials:      {}", calib.total_attempts);
            if let Some(edge) = calib.optimal_edge_offset_ms {
                println!("  Optimal Edge Offset:     {edge:+.2} ms after t_obs(prev block)");
            }
            println!(
                "  -> Overriding submission offset: {} ms -> {} ms\n",
                cfg.timing.submission_offset_ms, submission_offset_ms
            );
        } else if !matches_ingress {
            println!(
                "\n⚠️ Ignored calibration.json: ingress route mismatch (artifact {} vs config {}). Re-run 'calibrate probe' on the pinned IP.",
                calib.resolved_ingress_ip,
                config_ingress.unwrap_or_else(|| "<dns>".to_string())
            );
        } else if !matches_chain || !matches_domain || !matches_feed {
            println!(
                "\n⚠️ Ignored calibration.json: Configuration mismatch (chain: {}/{}, domain: {}/{}, feed: {}/{})",
                calib.chain_id,
                cfg.network.chain_id,
                calib.sequencer_domain,
                cfg.network.sequencer_domain,
                calib.feed_ws_url,
                cfg.network.sequencer_feed_ws
            );
        } else {
            println!(
                "\n⚠️ Ignored calibration.json: Artifact is stale ({age_secs}s old >= 24h). Using config.toml offset."
            );
        }
    }

    // Determine target drop timestamp
    let target_ts = if cfg.timing.target_timestamp != 0 {
        cfg.timing.target_timestamp
    } else {
        recon_data.start_time
    };

    let static_target_unix_ns =
        ((target_ts as i64 * 1_000_000_000) + (submission_offset_ms * 1_000_000)) as u64;

    println!("🎯 TARGET LAUNCH PARAMETERS:");
    println!("  Target Timestamp:        {target_ts}");
    println!(
        "  Submission Offset (S*):  {:>+4} ms (Source: {calibration_source})",
        submission_offset_ms
    );
    println!(
        "  Spin Lead Time:          {} ms",
        cfg.timing.spin_lead_time_ms
    );
    println!("  Primary CPU Core:        {}", cfg.timing.primary_core_id);
    println!("  Fallback CPU Core:       {}", cfg.timing.fallback_core_id);
    println!("  Dual-Fire Enabled:       {}", cfg.timing.enable_dual_fire);
    println!("  Phase Mode:              {}", cfg.timing.phase_mode);
    println!(
        "  Phase Delta Edge:        {}",
        cfg.timing
            .phase_delta_edge_ms
            .map(|v| format!("{v:+.2} ms"))
            .unwrap_or_else(|| "not calibrated (adjust disabled)".to_string())
    );
    println!(
        "  Pre-Stage Lead:          {} ms",
        cfg.timing.prestage_lead_ms
    );
    println!(
        "  SCHED_FIFO:              {} (priority {})",
        cfg.timing.enable_sched_fifo, cfg.timing.sched_fifo_priority
    );

    // 3. Pre-flight Gas & Nonce calculation
    let nonce = provider.get_transaction_count(wallet_addr).await?;
    println!("  Current Wallet Nonce:    {nonce}");

    let base_fee = recon_data.gas_price_per_arb_gas_total.to::<u128>();
    let max_fee_per_gas = (base_fee as f64 * cfg.timing.base_fee_multiplier) as u128;
    let max_prio_fee = cfg.timing.max_priority_fee_per_gas;

    println!("  Base Fee Total:          {base_fee} wei");
    println!(
        "  Max Fee Per Gas:         {max_fee_per_gas} wei (multiplier: {})",
        cfg.timing.base_fee_multiplier
    );
    println!("  Max Priority Fee:        {max_prio_fee} wei");

    // 4. Pre-encode and Pre-sign Transaction
    let mint_val = recon_data.mint_price * U256::from(cfg.drop.quantity);
    let calldata = contracts::seadrop::encode_mint_public_calldata(
        cfg.drop.nft_contract,
        recon_data.safe_fee_recipient,
        Address::ZERO,
        cfg.drop.quantity,
    );

    let prepared_tx = signer::build_and_sign_eip1559_transaction(
        &wallet_signer,
        cfg.network.chain_id,
        nonce,
        cfg.drop.seadrop_address,
        mint_val,
        calldata,
        cfg.timing.gas_limit,
        max_fee_per_gas,
        max_prio_fee as u128,
        &cfg.network.sequencer_domain,
    )?;

    println!("\n🔑 PRE-SIGNED TRANSACTION DETAILS:");
    println!("  Tx Hash:                 {}", prepared_tx.tx_hash);
    println!(
        "  RLP Bytes:               {} bytes",
        prepared_tx.raw_rlp.len()
    );
    println!(
        "  HTTP Wire Payload:       {} bytes",
        prepared_tx.http_payload.len()
    );

    let payload_arc: Arc<[u8]> = Arc::from(prepared_tx.http_payload.clone().into_boxed_slice());

    // 5. Connect the live feed EARLY (T - 15s). The phase tracker needs a full
    // drift cycle (~4s) before the target second; connecting at T-5s leaves
    // barely 2s after backlog replay.
    let now_sec = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    if target_ts > now_sec + 15 {
        let sleep_before_feed = Duration::from_secs(target_ts - now_sec - 15);
        println!(
            "⏳ Drop starts in {}s. Sleeping for {:?} before connecting the live feed...",
            target_ts - now_sec,
            sleep_before_feed
        );
        tokio::time::sleep(sleep_before_feed).await;
    }

    println!(
        "\n📡 CONNECTING LIVE SEQUENCER FEED SESSION EARLY (PHASE TRACKER + STAGE 3 OBSERVER)..."
    );
    println!(
        "  Feed WebSocket:          {}",
        cfg.network.sequencer_feed_ws
    );
    println!(
        "  Expected Signer:         {}",
        cfg.network.sequencer_signer_address
    );
    let feed_connect_budget = target_ts
        .saturating_sub(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())
        .saturating_sub(6)
        .clamp(2, 30);
    let feed_session = match transport::feed_session::FeedSession::connect_with_budget(
        &cfg.network.sequencer_feed_ws,
        cfg.network.chain_id,
        cfg.network.sequencer_signer_address,
        Duration::from_secs(feed_connect_budget),
    )
    .await
    {
        Ok(session) => Some(session),
        Err(e) => {
            println!("  ⚠️ Feed connect failed: {e}. Phase tracker disabled; firing on static S*.");
            None
        }
    };

    let feed_rx = if let Some(ref session) = feed_session {
        println!("  Tracking Target Hash:    {}", prepared_tx.tx_hash);
        Some(session.subscribe_tx(&prepared_tx.tx_hash).await)
    } else {
        None
    };

    // Dedicated phase-tracker thread pinned to the coordinator core. It only
    // reads the broadcast feed and pushes samples; it never touches the hot path.
    let phase_state = Arc::new(std::sync::Mutex::new(transport::phase::PhaseTracker::new(
        Duration::from_secs(10),
    )));
    let phase_stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let phase_thread = if let Some(ref session) = feed_session {
        let mut block_rx = session.subscribe_blocks();
        let state = Arc::clone(&phase_state);
        let stop = Arc::clone(&phase_stop);
        std::thread::Builder::new()
            .name("feed-phase-tracker".into())
            .spawn(move || {
                transport::execution::pin_thread_to_core(coord_core);
                loop {
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    match block_rx.blocking_recv() {
                        Ok(block) => {
                            if let Ok(mut tracker) = state.lock() {
                                tracker.push_block(&block);
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                            tracing::warn!("Phase tracker lagged by {n} block(s)");
                        }
                        Err(_) => break,
                    }
                }
            })
            .ok()
    } else {
        None
    };

    // 6. Pre-flight wait: if the drop is more than 5s away, sleep BEFORE opening
    // sockets. This protects them from Envoy's idle_timeout (30-60s).
    let now_sec = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    if target_ts > now_sec + 5 {
        let sleep_before_warmup = Duration::from_secs(target_ts - now_sec - 5);
        println!(
            "⏳ Drop starts in {}s. Sleeping for {:?} before opening sockets...",
            target_ts - now_sec,
            sleep_before_warmup
        );
        tokio::time::sleep(sleep_before_warmup).await;
    }

    // 7. Pre-warm Ingress TCP/TLS Connections at T - 5s
    println!("\n⚡ CONNECTING DIRECT SEQUENCER INGRESS SOCKETS (T - 5s)...");
    let tls_config = transport::socket::create_tls_config()?;
    let ((primary_ingress, primary_addr), fallback_endpoint) = resolve_ingress_pair(&cfg).await?;

    let mut primary_stream = transport::socket::connect_tls_to_addr(
        &cfg.network.sequencer_domain,
        primary_addr,
        Arc::clone(&tls_config),
    )
    .await?;
    println!(
        "  ✅ Primary Ingress Socket deterministically connected to {primary_addr} ({primary_ingress}) (ALPN http/1.1)"
    );

    let mut fallback_stream = if cfg.timing.enable_dual_fire {
        let fallback_addr = fallback_endpoint
            .as_ref()
            .map(|(_, addr)| *addr)
            .unwrap_or(primary_addr);
        let stream = transport::socket::connect_tls_to_addr(
            &cfg.network.sequencer_domain,
            fallback_addr,
            Arc::clone(&tls_config),
        )
        .await
        .ok();
        if stream.is_some() {
            println!(
                "  ✅ Fallback Ingress Socket connected for Dual-Fire to {fallback_addr} ({})",
                fallback_endpoint
                    .as_ref()
                    .map(|(label, _)| label.as_str())
                    .unwrap_or("same IP as primary")
            );
        }
        stream
    } else {
        None
    };

    // 8. Pre-fire safe socket verification at T - 4s (using eth_sendRawTransaction "0x00")
    println!("🔥 Executing safe socket pre-warming at T - 4s (eth_sendRawTransaction '0x00')...");
    let warmup_probe = signer::format_raw_json_rpc_post(
        &cfg.network.sequencer_domain,
        "{\"jsonrpc\":\"2.0\",\"id\":999,\"method\":\"eth_sendRawTransaction\",\"params\":[\"0x00\"]}",
    );
    let _ = transport::execution::fast_write_and_flush(
        &mut primary_stream,
        &warmup_probe,
        Duration::from_millis(500),
    )?;
    let warmup_resp =
        transport::execution::drain_http_response(&mut primary_stream, Duration::from_secs(2))
            .await?;
    println!(
        "  ✅ Primary warmup probe completed: HTTP {}",
        warmup_resp.status_code
    );

    if let Some(ref mut fallback) = fallback_stream {
        let _ = transport::execution::fast_write_and_flush(
            fallback,
            &warmup_probe,
            Duration::from_millis(500),
        )?;
        let fb_warmup_resp =
            transport::execution::drain_http_response(fallback, Duration::from_secs(2)).await?;
        println!(
            "  ✅ Fallback warmup probe completed: HTTP {}",
            fb_warmup_resp.status_code
        );
    }
    println!("✨ Channels verified and clear by T - 3s (zero socket traffic until fire trigger)");

    // 9. Pre-encrypt the exact HTTP request into one TLS 1.3 record on the cold
    // path. Zero crypto, zero allocation and zero state-machine work at fire time.
    let mut primary_poisoned = false;
    let primary_prepared = match transport::prepared_tls::preencrypt_request(
        &mut primary_stream,
        &payload_arc,
    ) {
        transport::prepared_tls::PreEncryptOutcome::Ready(record) => {
            println!(
                "  🔐 Primary request pre-encrypted into one TLS 1.3 record ({} bytes)",
                record.len()
            );
            Some(record)
        }
        transport::prepared_tls::PreEncryptOutcome::Fallback(reason) => {
            println!(
                "  ℹ️ Primary pre-encryption skipped ({reason}); using state-machine write path"
            );
            None
        }
        transport::prepared_tls::PreEncryptOutcome::Poisoned(e) => {
            // The rustls sequence number already advanced; firing a classic
            // record on this stream would desynchronize it.
            println!(
                "  🚨 Primary pre-encryption poisoned the TLS stream ({e}); this socket will not fire"
            );
            primary_poisoned = true;
            None
        }
    };
    let mut fallback_poisoned = false;
    let fallback_prepared = match fallback_stream.as_mut() {
        Some(stream) => match transport::prepared_tls::preencrypt_request(stream, &payload_arc) {
            transport::prepared_tls::PreEncryptOutcome::Ready(record) => {
                println!(
                    "  🔐 Fallback request pre-encrypted into one TLS 1.3 record ({} bytes)",
                    record.len()
                );
                Some(record)
            }
            transport::prepared_tls::PreEncryptOutcome::Fallback(reason) => {
                println!(
                    "  ℹ️ Fallback pre-encryption skipped ({reason}); using state-machine write path"
                );
                None
            }
            transport::prepared_tls::PreEncryptOutcome::Poisoned(e) => {
                println!(
                    "  🚨 Fallback pre-encryption poisoned the TLS stream ({e}); this socket will not fire"
                );
                fallback_poisoned = true;
                None
            }
        },
        None => None,
    };

    if primary_poisoned && (fallback_stream.is_none() || fallback_poisoned) {
        anyhow::bail!(
            "Pre-encryption poisoned every armed ingress stream; refusing to fire a desynchronized TLS record"
        );
    }

    // 10. Pre-spawn warm worker threads on the cold path.
    let payload_primary = Arc::clone(&payload_arc);
    let payload_fallback = Arc::clone(&payload_arc);
    let core_primary = cfg.timing.primary_core_id;
    let core_fallback = cfg.timing.fallback_core_id;
    let fifo_priority = if cfg.timing.enable_sched_fifo {
        Some(cfg.timing.sched_fifo_priority)
    } else {
        None
    };

    let armed = Arc::new(transport::execution::AlignedAtomicBool::new(false));
    let target_atomic = Arc::new(transport::execution::AlignedAtomicU64::new(0));
    let (tx_primary, rx_primary) = tokio::sync::oneshot::channel();
    let (tx_fallback, rx_fallback) = tokio::sync::oneshot::channel();

    let primary_handle = spawn_firing_worker(
        "hft-worker-primary",
        core_primary,
        fifo_priority,
        primary_stream,
        primary_prepared,
        primary_poisoned,
        payload_primary,
        cfg.timing.prestage_lead_ms,
        cfg.timing.spin_lead_time_ms,
        Arc::clone(&target_atomic),
        Arc::clone(&armed),
    )?;
    println!(
        "  🔥 Primary OS worker thread warm & pinned to CPU core {core_primary} (self-timed, no coordinator spin)"
    );

    let fallback_handle = if let Some(fallback_s) = fallback_stream {
        let handle = spawn_firing_worker(
            "hft-worker-fallback",
            core_fallback,
            fifo_priority,
            fallback_s,
            fallback_prepared,
            fallback_poisoned,
            payload_fallback,
            0, // never pre-stage the insurance shot
            cfg.timing.spin_lead_time_ms,
            Arc::clone(&target_atomic),
            Arc::clone(&armed),
        )?;
        println!(
            "  🔥 Fallback OS worker thread warm & pinned to CPU core {core_fallback} (self-timed, full-record shot)"
        );
        Some(handle)
    } else {
        None
    };
    let fallback_spawned = fallback_handle.is_some();

    // Move the worker handles into bridge threads that forward the outcome into
    // Tokio oneshot channels (JoinHandle itself is not pollable).
    std::thread::Builder::new()
        .name("hft-primary-bridge".into())
        .spawn(move || {
            let outcome = match primary_handle.join() {
                Ok(outcome) => FireOutcome::Fired(Box::new(outcome)),
                Err(_) => FireOutcome::Panicked("primary firing thread panicked".to_string()),
            };
            let _ = tx_primary.send(outcome);
        })?;
    if let Some(handle) = fallback_handle {
        std::thread::Builder::new()
            .name("hft-fallback-bridge".into())
            .spawn(move || {
                let outcome = match handle.join() {
                    Ok(outcome) => FireOutcome::Fired(Box::new(outcome)),
                    Err(_) => FireOutcome::Panicked("fallback firing thread panicked".to_string()),
                };
                let _ = tx_fallback.send(outcome);
            })?;
    }

    // =========================================================================
    // STAGE 1: PHASE FREEZE + ATOMIC TARGET PUBLICATION (NO COORDINATOR SPIN)
    // =========================================================================
    let freeze_lead_ms = cfg
        .timing
        .phase_freeze_lead_ms
        .max(cfg.timing.prestage_lead_ms + cfg.timing.spin_lead_time_ms + 150);
    let freeze_unix_ns = static_target_unix_ns.saturating_sub(freeze_lead_ms * 1_000_000);
    let now_ns = transport::execution::unix_now_ns();
    let freeze_is_late = freeze_unix_ns <= now_ns;
    if !freeze_is_late {
        let wait = Duration::from_nanos(freeze_unix_ns - now_ns);
        println!(
            "  ⏳ Freezing phase estimate in {:.3}s (T - {}ms)...",
            wait.as_secs_f64(),
            freeze_lead_ms
        );
        tokio::time::sleep(wait).await;
    }

    let mut final_target_unix_ns = static_target_unix_ns;
    let mut phase_applied = false;
    if freeze_is_late {
        println!(
            "\n⚠️ Phase freeze point already passed (started too late). Firing on static S* only."
        );
        if static_target_unix_ns <= transport::execution::unix_now_ns() {
            println!(
                "🚨 Static target is already in the past — the shot will be sent immediately and may be late."
            );
        }
    } else if cfg.timing.phase_mode != config::PhaseMode::Off {
        let estimate = phase_state
            .lock()
            .map(|tracker| tracker.estimate(target_ts))
            .ok();

        match estimate {
            Some(est) if est.valid => {
                let delta_edge_ms = cfg.timing.phase_delta_edge_ms.unwrap_or(0.0);
                let candidate_ns = est.fire_unix_ns(delta_edge_ms);

                // Never allow a phase prediction to fire before the left edge of
                // the window: arriving before B_last<T burns the nonce in a T-1
                // block. Allow a small positive overshoot so a late window can
                // still be saved from a negative static S* (premature revert).
                let target_ns = target_ts * 1_000_000_000;
                let period_floor_ns = (est.period_ms * 1_000_000.0) as u64 + 5_000_000;
                let lower = static_target_unix_ns
                    .saturating_sub(120_000_000)
                    .max(target_ns.saturating_sub(period_floor_ns))
                    .min(static_target_unix_ns);
                let upper = static_target_unix_ns.max(target_ns + 20_000_000);
                let clamped_ns = candidate_ns.clamp(lower, upper);
                println!("\n🧭 PHASE TRACKER ({} mode):", cfg.timing.phase_mode);
                println!(
                    "  Period:                  {:.3} ms (MAD {:.2} ms, {} samples)",
                    est.period_ms, est.period_mad_ms, est.samples
                );
                println!(
                    "  L_eff (feed+skew):       {:.3} ms  [bounds {:.3} .. {:.3}, {} transitions]",
                    est.feed_latency_ms,
                    est.feed_latency_lower_ms,
                    est.feed_latency_upper_ms,
                    est.boundary_transitions
                );
                println!(
                    "  Predicted crossing (obs):{:+.3} ms vs T",
                    est.crossing_phase_ms
                );
                println!(
                    "  Target block index k:    {}..{} ({})",
                    est.k_lower,
                    est.k_upper,
                    if est.k_lower == est.k_upper {
                        "unambiguous"
                    } else {
                        "ambiguous -> static S*"
                    }
                );
                println!(
                    "  t_obs(prev block):       {:+.3} ms after T",
                    (est.predicted_prev_unix_ns as i128 - target_ts as i128 * 1_000_000_000) as f64
                        / 1e6
                );
                println!(
                    "  Phase fire (delta {:+.2}ms): {:+.3} ms vs T+S*",
                    delta_edge_ms,
                    (clamped_ns as i128 - static_target_unix_ns as i128) as f64 / 1e6
                );
                println!("  Confidence:              {:.2}", est.confidence);

                let edge_uncalibrated = cfg.timing.phase_delta_edge_ms.is_none();
                if cfg.timing.phase_mode == config::PhaseMode::Adjust
                    && est.confidence >= 0.60
                    && !edge_uncalibrated
                {
                    final_target_unix_ns = clamped_ns;
                    phase_applied = true;
                    println!("  ✅ Applied phase-derived fire target");
                } else if cfg.timing.phase_mode == config::PhaseMode::Adjust && edge_uncalibrated {
                    println!(
                        "  🚨 phase_mode=adjust refused: phase_delta_edge_ms is not calibrated. Copy optimal_edge_offset_ms from calibration.json first."
                    );
                } else {
                    println!("  ℹ️ Static S* retained (report-only or low confidence)");
                }
            }
            Some(est) => {
                println!(
                    "\n🧭 PHASE TRACKER: estimate rejected ({}) — firing on static S*",
                    est.invalid_reason
                        .map(|r| r.to_string())
                        .unwrap_or_else(|| "unknown".to_string())
                );
            }
            None => println!("\n🧭 PHASE TRACKER: unavailable — firing on static S*"),
        }
    }

    println!("\n⏱️ NANOSECOND TIMING SCHEDULE:");
    println!(
        "  Static target (T+S*):    {} ns ({:+}ms)",
        static_target_unix_ns, submission_offset_ms
    );
    println!(
        "  Final worker target:     {} ns ({:+.3}ms vs T+S*, phase {})",
        final_target_unix_ns,
        (final_target_unix_ns as i128 - static_target_unix_ns as i128) as f64 / 1e6,
        if phase_applied { "ON" } else { "off" }
    );

    // Publish the absolute target, then arm. Release/Acquire pairing guarantees
    // workers see the target before they observe `armed == true`.
    target_atomic.store(final_target_unix_ns, Ordering::Release);
    armed.store(true, Ordering::Release);

    println!(
        "\n🚀 [STAGE 1/5] ARMED: isolated workers own the spin-wait, coordinator is off the firing path..."
    );

    let mut primary_stream: Option<TlsStream<TcpStream>> = None;
    let mut primary_res: anyhow::Result<FireTimings> =
        Err(anyhow::anyhow!("primary worker did not report"));
    match rx_primary.await {
        Ok(FireOutcome::Fired(outcome)) => {
            let WorkerOutcome { stream, result } = *outcome;
            primary_stream = Some(stream);
            primary_res = result;
        }
        Ok(FireOutcome::Panicked(reason)) => {
            println!("  ⚠️ {reason}; continuing on fallback if it fired");
        }
        Err(_) => {
            println!(
                "  ⚠️ Primary firing bridge closed unexpectedly; continuing on fallback if it fired"
            );
        }
    }

    let mut fallback_tuple: Option<(TlsStream<TcpStream>, anyhow::Result<FireTimings>)> = None;
    if fallback_spawned {
        match rx_fallback.await {
            Ok(FireOutcome::Fired(outcome)) => {
                let WorkerOutcome { stream, result } = *outcome;
                fallback_tuple = Some((stream, result));
            }
            Ok(FireOutcome::Panicked(reason)) => {
                println!("  ⚠️ {reason}; continuing on primary if it fired");
            }
            Err(_) => {
                println!(
                    "  ⚠️ Fallback firing bridge closed unexpectedly; continuing on primary if it fired"
                );
            }
        }
    }

    if primary_stream.is_none() && fallback_tuple.is_none() {
        anyhow::bail!("Both primary and fallback firing workers failed before dispatch");
    }
    let primary_dispatch_failed = primary_stream.is_none();

    let (write_start, write_dur, flush_dur) = match (&primary_res, &fallback_tuple) {
        (Ok((ws1, wc1, fc1)), Some((_, Ok((ws2, wc2, fc2))))) => {
            let ws = (*ws1).min(*ws2);
            let wd = wc1
                .saturating_duration_since(*ws1)
                .min(wc2.saturating_duration_since(*ws2));
            let fd = fc1
                .saturating_duration_since(*wc1)
                .min(fc2.saturating_duration_since(*wc2));
            (ws, wd, fd)
        }
        (Ok((ws, wc, fc)), _) => (
            *ws,
            wc.saturating_duration_since(*ws),
            fc.saturating_duration_since(*wc),
        ),
        (_, Some((_, Ok((ws, wc, fc))))) => (
            *ws,
            wc.saturating_duration_since(*ws),
            fc.saturating_duration_since(*wc),
        ),
        _ => anyhow::bail!("Both Primary and Fallback socket writes failed!"),
    };

    // Phase tracker is no longer needed once the shot is out.
    phase_stop.store(true, Ordering::Relaxed);

    println!(
        "  ✅ [Stage 1 Complete] Dispatched in parallel (write: {:?}, flush: {:?})",
        write_dur, flush_dur
    );

    // =========================================================================
    // STAGE 2: JSON-RPC RECEIPT
    // =========================================================================
    println!("\n📨 [STAGE 2/5] DRAINING SEQUENCER JSON-RPC RESPONSE...");
    let primary_write_ok = !primary_dispatch_failed && primary_res.is_ok();
    let fallback_write_ok = fallback_tuple.as_ref().is_some_and(|(_, r)| r.is_ok());

    let primary_drain_fut = async {
        if primary_write_ok {
            match primary_stream.as_mut() {
                Some(stream) => {
                    transport::execution::drain_http_response(stream, Duration::from_secs(5))
                        .await
                        .ok()
                }
                None => None,
            }
        } else {
            None
        }
    };

    let fallback_drain_fut = async {
        if fallback_write_ok {
            if let Some((ref mut fb_stream, _)) = fallback_tuple {
                transport::execution::drain_http_response(fb_stream, Duration::from_secs(5))
                    .await
                    .ok()
            } else {
                None
            }
        } else {
            None
        }
    };

    let (primary_http_resp, fallback_http_resp) =
        tokio::join!(primary_drain_fut, fallback_drain_fut);

    let primary_outcome = primary_http_resp
        .as_ref()
        .and_then(|resp| transport::response::parse_json_rpc_outcome::<String>(&resp.body).ok());
    let fallback_outcome = fallback_http_resp
        .as_ref()
        .and_then(|resp| transport::response::parse_json_rpc_outcome::<String>(&resp.body).ok());

    let mut accepted_hash = None;
    let mut accepted_http_status = 200u16;

    // Check if Primary succeeded
    if let Some(transport::response::JsonRpcOutcome::Success(ref hash)) = primary_outcome {
        accepted_hash = Some(hash.clone());
        if let Some(ref resp) = primary_http_resp {
            accepted_http_status = resp.status_code;
        }
        println!("  ✅ Primary Ingress: Accepted Tx Hash: {hash} (HTTP {accepted_http_status})");
    }

    // Check if Fallback succeeded
    if let Some(transport::response::JsonRpcOutcome::Success(ref hash)) = fallback_outcome {
        if accepted_hash.is_none() {
            accepted_hash = Some(hash.clone());
            if let Some(ref resp) = fallback_http_resp {
                accepted_http_status = resp.status_code;
            }
            println!(
                "  ✅ Fallback Ingress: Accepted Tx Hash: {hash} (HTTP {accepted_http_status})"
            );
        } else {
            println!("  ✅ Fallback Ingress: Also Accepted Tx Hash: {hash}");
        }
    }

    // Inspect secondary errors / duplicate notices
    if accepted_hash.is_some() {
        if let Some(transport::response::JsonRpcOutcome::Error(ref err)) = primary_outcome {
            println!(
                "  ℹ️ Primary Ingress duplicate notice: {} (harmless; sibling accepted)",
                err.message
            );
        }
        if let Some(transport::response::JsonRpcOutcome::Error(ref err)) = fallback_outcome {
            println!(
                "  ℹ️ Fallback Ingress duplicate notice: {} (harmless; sibling accepted)",
                err.message
            );
        }
    } else {
        // Neither returned Success! Check for benign duplicate / nonce advance
        let pri_err = primary_outcome.as_ref().and_then(|o| match o {
            transport::response::JsonRpcOutcome::Error(e) => Some(e),
            _ => None,
        });
        let fb_err = fallback_outcome.as_ref().and_then(|o| match o {
            transport::response::JsonRpcOutcome::Error(e) => Some(e),
            _ => None,
        });

        if let Some(err) =
            pri_err.filter(|e| transport::response::is_benign_duplicate_error(e, nonce))
        {
            println!(
                "  ℹ️ Primary Ingress reported nonce advance: {} (harmless duplicate)",
                err.message
            );
            accepted_hash = Some(prepared_tx.tx_hash.clone());
        } else if let Some(err) =
            fb_err.filter(|e| transport::response::is_benign_duplicate_error(e, nonce))
        {
            println!(
                "  ℹ️ Fallback Ingress reported nonce advance: {} (harmless duplicate)",
                err.message
            );
            accepted_hash = Some(prepared_tx.tx_hash.clone());
        } else {
            // Real fatal errors on all streams
            let mut err_msgs = Vec::new();
            if let Some(transport::response::JsonRpcOutcome::Error(e)) = primary_outcome {
                err_msgs.push(format!("Primary: {}", e.message));
            } else if primary_dispatch_failed {
                err_msgs.push("Primary: worker failed before dispatch".to_string());
            } else if primary_http_resp.is_none() && primary_write_ok {
                err_msgs.push("Primary: Timed out waiting for response".to_string());
            }
            if let Some(transport::response::JsonRpcOutcome::Error(e)) = fallback_outcome {
                err_msgs.push(format!("Fallback: {}", e.message));
            } else if fallback_http_resp.is_none() && fallback_write_ok {
                err_msgs.push("Fallback: Timed out waiting for response".to_string());
            }
            anyhow::bail!(
                "Sequencer rejected transaction on all ingress routes: {}",
                err_msgs.join(" | ")
            );
        }
    }

    let parsed_hash = accepted_hash.unwrap_or_else(|| prepared_tx.tx_hash.clone());
    println!("  ✅ [Stage 2 Complete] Sequencer Ingress Verified Tx Hash: {parsed_hash}");

    // =========================================================================
    // STAGE 3: SEQUENCED (FEED OBSERVATION & FIFO RANKING)
    // =========================================================================
    println!("\n📡 [STAGE 3/5] MONITORING SEQUENCER FEED FOR SOFT CONFIRMATION...");
    let feed_timeout = Duration::from_secs(10);
    let feed_obs = match feed_rx {
        Some(rx) => match tokio::time::timeout(feed_timeout, rx).await {
            Ok(Ok(obs)) => {
                let feed_arrival = obs.observed_at.saturating_duration_since(write_start);
                println!("  ✅ [Stage 3 Complete] SOFT CONFIRMATION IN SEQUENCER FEED!");
                println!("    Block Sequence:       #{}", obs.sequence_number);
                println!("    Block Hash:           {}", obs.block_hash);
                println!(
                    "    Block Timestamp:      {} (Target: {}, Delta: {:+}s)",
                    obs.block_timestamp,
                    target_ts,
                    obs.block_timestamp as i64 - target_ts as i64
                );
                println!(
                    "    FIFO Position:        #{} of {} txs in block",
                    obs.feed_tx_index, obs.total_txs_in_block
                );
                if obs.feed_tx_index == 0 {
                    println!(
                        "    🏆 FIRST USER TRANSACTION IN SEQUENCER BLOCK (Normalized FIFO Rank #0, onchain RPC index #1)!"
                    );
                } else {
                    println!(
                        "    ℹ️ Feed Block Position: User Tx #{} (Normalized FIFO Rank #{}, expected onchain RPC index #{})",
                        obs.feed_tx_index,
                        obs.feed_tx_index,
                        obs.feed_tx_index + 1
                    );
                }
                println!(
                    "    Feed Arrival Delay:   {:?} after write_start",
                    feed_arrival
                );
                Some(obs)
            }
            Ok(Err(_)) => {
                println!("  ⚠️ Feed observer channel closed unexpectedly.");
                None
            }
            Err(_) => {
                println!(
                    "  ⚠️ Timed out waiting for Sequencer Feed soft confirmation (10s). Proceeding to Stage 4."
                );
                None
            }
        },
        None => {
            println!("  ⚠️ No live feed session this run; skipping soft confirmation.");
            None
        }
    };

    // Phase tracker is no longer needed once the shot is out. Detach it instead
    // of joining: `blocking_recv` cannot be interrupted, and a dead feed would
    // otherwise hang the post-fire verification stages.
    phase_stop.store(true, Ordering::Relaxed);
    drop(phase_thread);

    // =========================================================================
    // STAGE 4: EXECUTED (ONCHAIN RECEIPT & RECONCILIATION)
    // =========================================================================
    println!("\n⛓️ [STAGE 4/5] POLLING FOR ONCHAIN TRANSACTION RECEIPT...");
    let tx_b256 = B256::from_str(&prepared_tx.tx_hash)?;
    let mut receipt = None;
    let poll_deadline = Instant::now() + Duration::from_secs(20);

    while Instant::now() < poll_deadline {
        if let Ok(Some(r)) = provider.get_transaction_receipt(tx_b256).await {
            receipt = Some(r);
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    let mut reconciliation_passed = false;

    if let Some(ref rcpt) = receipt {
        let status = rcpt.status();
        let rpc_tx_idx = rcpt.transaction_index.unwrap_or(0);
        let rpc_block_num = rcpt.block_number.unwrap_or(0);
        let rpc_block_hash = rcpt.block_hash.unwrap_or_default();

        println!("  Receipt Status:       {:?}", status);
        println!("  Block Number:         {}", rpc_block_num);
        println!("  Block Hash:           {:#x}", rpc_block_hash);
        println!("  Transaction Index:    {}", rpc_tx_idx);
        println!("  Gas Used:             {}", rcpt.gas_used);

        // Tri-Invariant Reconciliation Verification
        if let Some(ref obs) = feed_obs {
            let inv_block = rpc_block_num == obs.sequence_number;
            let expected_rpc_idx = obs.feed_tx_index as u64 + 1;
            let inv_index = rpc_tx_idx == expected_rpc_idx;
            let rpc_hash_str = format!("{rpc_block_hash:#x}").to_ascii_lowercase();
            let feed_hash_str = obs.block_hash.trim().to_ascii_lowercase();
            let inv_hash = rpc_hash_str == feed_hash_str;

            println!("\n  🔍 TRI-INVARIANT RECONCILIATION VERIFICATION:");
            println!(
                "    [Invariant 1] Block Number: RPC #{} vs Feed #{} -> {}",
                rpc_block_num,
                obs.sequence_number,
                if inv_block {
                    "MATCH ✅"
                } else {
                    "MISMATCH ❌"
                }
            );
            println!(
                "    [Invariant 2] Tx Index:     RPC #{} vs Feed (idx+1) #{} -> {}",
                rpc_tx_idx,
                expected_rpc_idx,
                if inv_index {
                    "MATCH ✅"
                } else {
                    "MISMATCH ❌"
                }
            );
            println!(
                "    [Invariant 3] Block Hash:   RPC {} vs Feed {} -> {}",
                rpc_hash_str,
                feed_hash_str,
                if inv_hash {
                    "MATCH ✅"
                } else {
                    "MISMATCH ❌"
                }
            );

            reconciliation_passed = inv_block && inv_index && inv_hash;
            if reconciliation_passed {
                println!("  ✅ [Reconciliation Complete] All 3 Stage 4 Invariants Fully Verified!");
            } else {
                println!(
                    "  ⚠️ [Reconciliation Alert] Discrepancies detected between RPC and Feed invariants!"
                );
            }
        }

        if status {
            println!("  ✅ [Stage 4 Complete] Transaction Executed Successfully (status=1)!");
        } else {
            println!("  ❌ [Stage 4 Reverted] Transaction Reverted onchain!");
        }
    } else {
        println!("  ⚠️ Timed out waiting for receipt after 20s. Check explorer.");
    }

    // =========================================================================
    // STAGE 5: VERIFIED (BALANCE INVENTORY & TRANSFER LOG PROOF) & RACE DASHBOARD
    // =========================================================================
    println!("\n🏆 [STAGE 5/5] VERIFYING WALLET NFT INVENTORY & TRANSFER LOG PROOFS...");
    let minted_token_ids = if let Some(ref rcpt) = receipt {
        contracts::seadrop::parse_mint_transfers(
            rcpt.inner.logs(),
            cfg.drop.nft_contract,
            wallet_addr,
        )
    } else {
        Vec::new()
    };
    if !minted_token_ids.is_empty() {
        println!(
            "  🎉 Verified ERC-721 Transfer Logs: {} NFT(s) minted directly to minter:",
            minted_token_ids.len()
        );
        for tid in &minted_token_ids {
            println!("    - Token ID: #{tid}");
        }
    }

    let erc721 = contracts::seadrop::IERC721::new(cfg.drop.nft_contract, &provider);
    let new_balance = erc721
        .balanceOf(wallet_addr)
        .call()
        .await
        .unwrap_or(U256::ZERO);
    let minted_count = new_balance.saturating_sub(recon_data.current_nft_balance);
    println!("  Previous NFT Balance: {}", recon_data.current_nft_balance);
    println!("  New NFT Balance:      {}", new_balance);

    if new_balance > recon_data.current_nft_balance || !minted_token_ids.is_empty() {
        println!(
            "  🎉 [Stage 5 Complete] SUCCESS! Verified {} NFT(s) for {}",
            minted_token_ids.len().max(minted_count.to::<usize>()),
            wallet_addr
        );
    } else {
        println!("  ⚠️ NFT balance did not increase and no Transfer logs found.");
    }

    // ASCII Race Telemetry & FIFO Ranking Dashboard
    println!("\n╔══════════════════════════════════════════════════════════════════════════════╗");
    println!("║                   🏁 RACE TELEMETRY & FIFO RANKING DASHBOARD                 ║");
    println!("╠══════════════════════════════════════════════════════════════════════════════╣");
    println!("║ Parameter                  │ Result                                          ║");
    println!("╟────────────────────────────┼─────────────────────────────────────────────────╢");
    println!("║ Target Drop Timestamp      │ {:<47} ║", target_ts);
    println!(
        "║ Submission Offset (S*)     │ {:<47} ║",
        format!(
            "{:>+4} ms (src: {})",
            submission_offset_ms,
            if calib_samples > 0 {
                format!("calib P(r0)={:.0}%", calib_p_rank0 * 100.0)
            } else {
                "config".to_string()
            }
        )
    );
    println!(
        "║ Stage 1 (Transport Write)  │ {:<47} ║",
        format!("write: {:?}, flush: {:?}", write_dur, flush_dur)
    );
    println!(
        "║ Stage 2 (Sequencer Ingress)│ {:<47} ║",
        format!(
            "HTTP {} (Accepted in {:?})",
            accepted_http_status,
            write_start.elapsed()
        )
    );
    if let Some(ref obs) = feed_obs {
        let feed_delta = obs.observed_at.saturating_duration_since(write_start);
        println!(
            "║ Stage 3 (Feed Soft Conf)   │ {:<47} ║",
            format!("Block #{} (Delay: {:?})", obs.sequence_number, feed_delta)
        );
        println!(
            "║   FIFO Block Position      │ {:<47} ║",
            format!(
                "Index #{} (Winning Rank: {})",
                obs.feed_tx_index,
                if obs.feed_tx_index == 0 {
                    "YES #0 🏆"
                } else {
                    "NO"
                }
            )
        );
        println!(
            "║   Block Timestamp          │ {:<47} ║",
            format!(
                "{} (Target: {}, Delta: {:+}s)",
                obs.block_timestamp,
                target_ts,
                obs.block_timestamp as i64 - target_ts as i64
            )
        );
    } else {
        println!(
            "║ Stage 3 (Feed Soft Conf)   │ {:<47} ║",
            "Timed out / Not Observed"
        );
    }
    if let Some(ref rcpt) = receipt {
        println!(
            "║ Stage 4 (Onchain Executed) │ {:<47} ║",
            format!(
                "Block #{} | Gas: {} | Status: {}",
                rcpt.block_number.unwrap_or(0),
                rcpt.gas_used,
                if rcpt.status() { "SUCCESS" } else { "REVERT" }
            )
        );
        println!(
            "║   Reconciliation Match     │ {:<47} ║",
            format!(
                "Tri-Invariant: {}",
                if reconciliation_passed {
                    "3/3 INVARIANTS PASS ✅"
                } else {
                    "MISMATCH / INCOMPLETE"
                }
            )
        );
    } else {
        println!(
            "║ Stage 4 (Onchain Executed) │ {:<47} ║",
            "Timeout waiting for receipt"
        );
    }
    println!(
        "║ Stage 5 (NFT Inventory)    │ {:<47} ║",
        format!(
            "Pre: {} -> Post: {} (Tokens: {})",
            recon_data.current_nft_balance,
            new_balance,
            if !minted_token_ids.is_empty() {
                format!("{:?}", minted_token_ids)
            } else {
                format!("{}", minted_count)
            }
        )
    );
    println!("╚══════════════════════════════════════════════════════════════════════════════╝\n");

    println!("🏁 RACE WORKFLOW FINISHED.\n");
    Ok(())
}
