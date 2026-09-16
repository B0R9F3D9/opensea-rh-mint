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
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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

async fn run_production_race(config_path: &Path) -> anyhow::Result<()> {
    println!("\n========================================================");
    println!("🏁 STARTING PRODUCTION MINT RACE (5-STAGE VERIFICATION)");
    println!("========================================================");

    let cfg = config::Config::load(config_path)?;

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
    if calib_file.exists() {
        if let Ok(content) = std::fs::read_to_string(calib_file) {
            if let Ok(calib) = serde_json::from_str::<calibrate::CalibrationArtifact>(&content) {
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

                if is_fresh && matches_chain && matches_domain && matches_feed {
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
                    println!(
                        "  -> Overriding submission offset: {} ms -> {} ms\n",
                        cfg.timing.submission_offset_ms, submission_offset_ms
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
        }
    }

    // Determine target drop timestamp
    let target_ts = if cfg.timing.target_timestamp != 0 {
        cfg.timing.target_timestamp
    } else {
        recon_data.start_time
    };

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

    // 5. Pre-flight wait: If drop starts more than 5 seconds in the future, sleep BEFORE opening sockets!
    // This protects the sockets from Envoy's idle_timeout (30-60s) which would otherwise disconnect or poison them.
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

    // 6. Pre-warm Ingress TCP/TLS Connections at T - 5s
    println!("\n⚡ CONNECTING DIRECT SEQUENCER INGRESS SOCKETS (T - 5s)...");
    let tls_config = transport::socket::create_tls_config()?;
    let (target_ingress_ip, target_socket_addr) = if let Some(ref ip) =
        cfg.network.selected_ingress_ip
    {
        if let Ok(addr) = ip.parse() {
            (ip.clone(), addr)
        } else {
            println!(
                "  ⚠️ WARNING: selected_ingress_ip '{}' is not a valid IP address. Falling back to DNS resolution.",
                ip
            );
            let ips =
                transport::socket::resolve_domain_ips(&cfg.network.sequencer_domain, 443).await?;
            let ip_addr = ips
                .first()
                .copied()
                .ok_or_else(|| anyhow::anyhow!("No IP resolved for domain"))?;
            (ip_addr.ip().to_string(), ip_addr)
        }
    } else {
        println!("  No selected_ingress_ip configured. Resolving via DNS...");
        let ips = transport::socket::resolve_domain_ips(&cfg.network.sequencer_domain, 443).await?;
        let ip_addr = ips
            .first()
            .copied()
            .ok_or_else(|| anyhow::anyhow!("No IP resolved for domain"))?;
        (ip_addr.ip().to_string(), ip_addr)
    };

    let mut primary_stream = transport::socket::connect_tls_to_addr(
        &cfg.network.sequencer_domain,
        target_socket_addr,
        Arc::clone(&tls_config),
    )
    .await?;
    println!(
        "  ✅ Primary Ingress Socket deterministically connected to {target_socket_addr} ({target_ingress_ip}) (ALPN http/1.1)"
    );

    let mut fallback_stream = if cfg.timing.enable_dual_fire {
        let stream = transport::socket::connect_tls_to_addr(
            &cfg.network.sequencer_domain,
            target_socket_addr,
            Arc::clone(&tls_config),
        )
        .await
        .ok();
        if stream.is_some() {
            println!("  ✅ Fallback Ingress Socket connected for Dual-Fire");
        }
        stream
    } else {
        None
    };

    // 7. Connect Persistent Feed Session & Pre-register Observer
    println!("\n📡 CONNECTING LIVE SEQUENCER FEED SESSION (STAGE 3 OBSERVER)...");
    println!(
        "  Feed WebSocket:          {}",
        cfg.network.sequencer_feed_ws
    );
    println!(
        "  Expected Signer:         {}",
        cfg.network.sequencer_signer_address
    );
    let feed_session = transport::feed_session::FeedSession::connect(
        &cfg.network.sequencer_feed_ws,
        cfg.network.chain_id,
        cfg.network.sequencer_signer_address,
    )
    .await?;
    println!("  Tracking Target Hash:    {}", prepared_tx.tx_hash);
    let feed_rx = feed_session.subscribe_tx(&prepared_tx.tx_hash).await;

    // Pre-fire safe socket verification at T - 4s (using eth_sendRawTransaction "0x00")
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

    // Pre-spawn Warm Worker Threads on Cold Path (T - 3s)
    let payload_arc: Arc<[u8]> = Arc::from(prepared_tx.http_payload.into_boxed_slice());
    let payload_primary = Arc::clone(&payload_arc);
    let core_primary = cfg.timing.primary_core_id;
    let core_fallback = cfg.timing.fallback_core_id;

    let armed = Arc::new(transport::execution::AlignedAtomicBool::new(false));
    let trigger = Arc::new(transport::execution::AlignedAtomicBool::new(false));

    let (tx_primary, rx_primary) = tokio::sync::oneshot::channel();
    let (tx_fallback, rx_fallback) = tokio::sync::oneshot::channel();

    let armed_pri = Arc::clone(&armed);
    let trigger_pri = Arc::clone(&trigger);

    std::thread::Builder::new()
        .name("hft-worker-primary".into())
        .spawn(move || {
            transport::execution::pin_thread_to_core(core_primary);
            // Cold path wait until arming phase (T - spin_lead_time_ms)
            while !armed_pri.load(std::sync::atomic::Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(1));
            }
            // Hot spin-wait on 64-byte aligned atomic flag (zero vDSO / clock overhead)
            while !trigger_pri.load(std::sync::atomic::Ordering::Acquire) {
                std::hint::spin_loop();
            }
            let res = transport::execution::fast_write_and_flush(
                &mut primary_stream,
                &payload_primary,
                Duration::from_millis(500),
            );
            let _ = tx_primary.send((primary_stream, res));
        })
        .map_err(|e| anyhow::anyhow!("Failed to spawn warm primary firing OS thread: {e}"))?;
    println!("  🔥 Primary OS worker thread warm & pinned to CPU core {core_primary} (awaiting trigger)");

    let fallback_spawned = if let Some(mut fallback_s) = fallback_stream {
        let armed_fb = Arc::clone(&armed);
        let trigger_fb = Arc::clone(&trigger);
        let payload_fb = Arc::clone(&payload_arc);

        std::thread::Builder::new()
            .name("hft-worker-fallback".into())
            .spawn(move || {
                transport::execution::pin_thread_to_core(core_fallback);
                while !armed_fb.load(std::sync::atomic::Ordering::Acquire) {
                    std::thread::sleep(Duration::from_millis(1));
                }
                while !trigger_fb.load(std::sync::atomic::Ordering::Acquire) {
                    std::hint::spin_loop();
                }
                let res = transport::execution::fast_write_and_flush(
                    &mut fallback_s,
                    &payload_fb,
                    Duration::from_millis(500),
                );
                let _ = tx_fallback.send((fallback_s, res));
            })
            .map_err(|e| anyhow::anyhow!("Failed to spawn warm fallback firing OS thread: {e}"))?;
        println!("  🔥 Fallback OS worker thread warm & pinned to CPU core {core_fallback} (awaiting trigger)");
        true
    } else {
        false
    };

    let target_unix_ns = ((target_ts as i64 * 1_000_000_000) + (submission_offset_ms * 1_000_000)) as u64;
    let now_unix_ns = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64;
    let wait_ns = target_unix_ns.saturating_sub(now_unix_ns);

    println!("\n⏱️ NANOSECOND TIMING SCHEDULE:");
    println!("  Current Time (Unix ns):  {now_unix_ns} ns");
    println!("  Scheduled Target (ns):   {target_unix_ns} ns (Offset: {:+}ms)", submission_offset_ms);
    println!(
        "  Time Remaining:          {:.3} ms ({:.2}s)",
        wait_ns as f64 / 1_000_000.0,
        wait_ns as f64 / 1_000_000_000.0
    );

    let spin_lead_ns = (cfg.timing.spin_lead_time_ms as u64) * 1_000_000;
    // Arm workers 100ms before spin-lead to guarantee they wake up from sleep(1ms) well before trigger
    let arm_lead_ns = spin_lead_ns + 100_000_000;

    if target_unix_ns > now_unix_ns + arm_lead_ns {
        let coarse_sleep = Duration::from_nanos(target_unix_ns - now_unix_ns - arm_lead_ns);
        println!("  Sleeping coarsely for {:?} before arming worker cores...", coarse_sleep);
        tokio::time::sleep(coarse_sleep).await;
    }

    // =========================================================================
    // STAGE 1: TRANSPORT SUBMISSION (PARALLEL DUAL-FIRE ENGINE)
    // =========================================================================
    println!("\n🚀 [STAGE 1/5] ARMING WORKERS & FIRING TRANSACTION VIA ATOMIC TRIGGER...");
    // 1. Arm worker threads early: guarantees wake-up from sleep(1ms) and hot spin entry
    armed.store(true, std::sync::atomic::Ordering::Release);

    // 2. Coarse sleep the remaining window until spin_lead_ns before target
    let now_after_arm = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64;
    if target_unix_ns > now_after_arm + spin_lead_ns {
        let pre_spin_sleep = Duration::from_nanos(target_unix_ns - now_after_arm - spin_lead_ns);
        tokio::time::sleep(pre_spin_sleep).await;
    }

    // Crucial HFT fix: Tokio work-stealing scheduler can resume the task on an arbitrary thread.
    // Explicitly pin the active thread to coord_core (Core 0) right before the hot spin-loop.
    transport::execution::pin_thread_to_core(coord_core);

    // 3. Precision spin-wait on target instant (coordinator on Core 0)
    let now_before_spin = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64;
    if target_unix_ns > now_before_spin {
        let target_inst = Instant::now() + Duration::from_nanos(target_unix_ns - now_before_spin);
        while Instant::now() < target_inst {
            std::hint::spin_loop();
        }
    }

    // 4. ZERO-COST TRIGGER: flips 64-byte aligned atomic line; pre-warmed workers fire in 15-30 ns!
    trigger.store(true, std::sync::atomic::Ordering::Release);

    let (mut primary_stream, primary_res) = rx_primary
        .await
        .map_err(|_| anyhow::anyhow!("Primary firing thread panicked"))?;

    let mut fallback_tuple = if fallback_spawned {
        rx_fallback.await.ok()
    } else {
        None
    };

    let (write_start, write_dur, flush_dur) = match (&primary_res, &fallback_tuple) {
        (Ok((ws1, wc1, fc1)), Some((_, Ok((ws2, wc2, fc2))))) => {
            let ws = (*ws1).min(*ws2);
            let wd = wc1.saturating_duration_since(*ws1).min(wc2.saturating_duration_since(*ws2));
            let fd = fc1.saturating_duration_since(*wc1).min(fc2.saturating_duration_since(*wc2));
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

    println!(
        "  ✅ [Stage 1 Complete] Dispatched in parallel (write: {:?}, flush: {:?})",
        write_dur, flush_dur
    );

    // =========================================================================
    // STAGE 2: JSON-RPC RECEIPT
    // =========================================================================
    println!("\n📨 [STAGE 2/5] DRAINING SEQUENCER JSON-RPC RESPONSE...");
    let primary_write_ok = primary_res.is_ok();
    let fallback_write_ok = fallback_tuple.as_ref().map_or(false, |(_, r)| r.is_ok());

    let primary_drain_fut = async {
        if primary_write_ok {
            transport::execution::drain_http_response(&mut primary_stream, Duration::from_secs(5)).await.ok()
        } else {
            None
        }
    };

    let fallback_drain_fut = async {
        if fallback_write_ok {
            if let Some((ref mut fb_stream, _)) = fallback_tuple {
                transport::execution::drain_http_response(fb_stream, Duration::from_secs(5)).await.ok()
            } else {
                None
            }
        } else {
            None
        }
    };

    let (primary_http_resp, fallback_http_resp) = tokio::join!(primary_drain_fut, fallback_drain_fut);

    let primary_outcome = primary_http_resp.as_ref().and_then(|resp| {
        transport::response::parse_json_rpc_outcome::<String>(&resp.body).ok()
    });
    let fallback_outcome = fallback_http_resp.as_ref().and_then(|resp| {
        transport::response::parse_json_rpc_outcome::<String>(&resp.body).ok()
    });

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
            println!("  ✅ Fallback Ingress: Accepted Tx Hash: {hash} (HTTP {accepted_http_status})");
        } else {
            println!("  ✅ Fallback Ingress: Also Accepted Tx Hash: {hash}");
        }
    }

    // Inspect secondary errors / duplicate notices
    if accepted_hash.is_some() {
        if let Some(transport::response::JsonRpcOutcome::Error(ref err)) = primary_outcome {
            println!("  ℹ️ Primary Ingress duplicate notice: {} (harmless; sibling accepted)", err.message);
        }
        if let Some(transport::response::JsonRpcOutcome::Error(ref err)) = fallback_outcome {
            println!("  ℹ️ Fallback Ingress duplicate notice: {} (harmless; sibling accepted)", err.message);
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

        if let Some(err) = pri_err.filter(|e| transport::response::is_benign_duplicate_error(e, nonce)) {
            println!("  ℹ️ Primary Ingress reported nonce advance: {} (harmless duplicate)", err.message);
            accepted_hash = Some(prepared_tx.tx_hash.clone());
        } else if let Some(err) = fb_err.filter(|e| transport::response::is_benign_duplicate_error(e, nonce)) {
            println!("  ℹ️ Fallback Ingress reported nonce advance: {} (harmless duplicate)", err.message);
            accepted_hash = Some(prepared_tx.tx_hash.clone());
        } else {
            // Real fatal errors on all streams
            let mut err_msgs = Vec::new();
            if let Some(transport::response::JsonRpcOutcome::Error(e)) = primary_outcome {
                err_msgs.push(format!("Primary: {}", e.message));
            } else if primary_http_resp.is_none() && primary_write_ok {
                err_msgs.push("Primary: Timed out waiting for response".to_string());
            }
            if let Some(transport::response::JsonRpcOutcome::Error(e)) = fallback_outcome {
                err_msgs.push(format!("Fallback: {}", e.message));
            } else if fallback_http_resp.is_none() && fallback_write_ok {
                err_msgs.push("Fallback: Timed out waiting for response".to_string());
            }
            anyhow::bail!("Sequencer rejected transaction on all ingress routes: {}", err_msgs.join(" | "));
        }
    }

    let parsed_hash = accepted_hash.unwrap_or_else(|| prepared_tx.tx_hash.clone());
    println!("  ✅ [Stage 2 Complete] Sequencer Ingress Verified Tx Hash: {parsed_hash}");

    // =========================================================================
    // STAGE 3: SEQUENCED (FEED OBSERVATION & FIFO RANKING)
    // =========================================================================
    println!("\n📡 [STAGE 3/5] MONITORING SEQUENCER FEED FOR SOFT CONFIRMATION...");
    let feed_timeout = Duration::from_secs(10);
    let feed_obs = match tokio::time::timeout(feed_timeout, feed_rx).await {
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
    };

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
