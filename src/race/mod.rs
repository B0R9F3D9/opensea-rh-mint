//! Production mint race: prepare → connect feed → warm ingress → dispatch →
//! verify. The coordinator never spins; isolated workers own the trigger.

mod stages;
mod worker;

use crate::config::{self, Config};
use crate::runtime;
use crate::transport::{self, Ingress, PreEncryptOutcome, PreparedRecord};
use crate::{contracts, recon, signer};
use alloy::primitives::{Address, U256};
use alloy::providers::{Provider, ProviderBuilder};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::oneshot;

/// Everything the pipeline needs that is known before the first socket opens.
pub(crate) struct RacePlan {
    pub(crate) cfg: Config,
    pub(crate) target_ts: u64,
    pub(crate) static_target_unix_ns: u64,
    pub(crate) submission_offset_ms: i64,
    pub(crate) calib_p_rank0: f64,
    pub(crate) calib_samples: usize,
    pub(crate) prepared_tx: signer::PreparedTransaction,
    pub(crate) wallet_addr: Address,
    pub(crate) nonce: u64,
    pub(crate) recon: recon::ReconResult,
    pub(crate) coord_core: usize,
    pub(crate) payload: Arc<[u8]>,
}

struct FeedHandles {
    rx: Option<oneshot::Receiver<transport::FeedObservation>>,
    phase: Arc<std::sync::Mutex<transport::PhaseTracker>>,
    stop: Arc<AtomicBool>,
}

impl FeedHandles {
    fn take_rx(&mut self) -> Option<oneshot::Receiver<transport::FeedObservation>> {
        self.rx.take()
    }
}

/// Both ingress sockets after warm-up and cold-path pre-encryption.
struct ArmedIngress {
    primary: Ingress,
    fallback: Option<Ingress>,
    primary_prepared: Option<PreparedRecord>,
    fallback_prepared: Option<PreparedRecord>,
    primary_poisoned: bool,
    fallback_poisoned: bool,
}

struct WorkerHandles {
    rx_primary: oneshot::Receiver<worker::FireOutcome>,
    rx_fallback: oneshot::Receiver<worker::FireOutcome>,
    armed: Arc<runtime::AlignedAtomicBool>,
    target: Arc<runtime::AlignedAtomicU64>,
    fallback_spawned: bool,
}

/// Result of stage 1: the sockets back, their write timings, and the shot time.
struct Dispatch {
    primary: Option<Ingress>,
    primary_res: anyhow::Result<transport::FireTimings>,
    fallback: Option<(Ingress, anyhow::Result<transport::FireTimings>)>,
    write_start: Instant,
    write_dur: Duration,
    flush_dur: Duration,
    primary_dispatch_failed: bool,
}

pub(crate) async fn run(config_path: &Path) -> anyhow::Result<()> {
    println!("\n========================================================");
    println!("🏁 STARTING PRODUCTION MINT RACE (5-STAGE VERIFICATION)");
    println!("========================================================");

    let Some((plan, provider)) = prepare(config_path).await? else {
        return Ok(());
    };

    let mut feed = connect_feed(&plan).await;
    let armed = open_ingress(&plan).await?;
    let workers = spawn_workers(&plan, armed)?;
    let dispatch = freeze_and_dispatch(&plan, &feed, workers).await?;

    // The phase tracker is no longer needed once the shot is out.
    feed.stop.store(true, Ordering::Relaxed);
    stages::verify(&plan, &provider, &mut feed, dispatch).await
}

/// Loads config, pins the coordinator, runs recon and pre-signs the mint.
async fn prepare(config_path: &Path) -> anyhow::Result<Option<(RacePlan, impl Provider)>> {
    let cfg = Config::load(config_path)?;
    warn_clock_offset();

    // Core 0 (or 3 when a worker already owns 0) runs only the coordinator.
    let coord_core = if cfg.timing.primary_core_id == 0 || cfg.timing.fallback_core_id == 0 {
        3
    } else {
        0
    };
    runtime::pin_thread_to_core(coord_core);
    runtime::lock_process_memory();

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
        return Ok(None);
    }

    let provider = ProviderBuilder::new().connect_http(cfg.network.read_rpc_url.parse()?);
    let wallet_signer = signer::create_signer(&cfg.wallet.private_key)?;
    let wallet_addr = wallet_signer.address();

    let pick = load_calibration(&cfg);
    let target_ts = if cfg.timing.target_timestamp != 0 {
        cfg.timing.target_timestamp
    } else {
        recon_data.start_time
    };
    let static_target_unix_ns =
        ((target_ts as i64 * 1_000_000_000) + (pick.offset_ms * 1_000_000)) as u64;

    print_launch_params(&cfg, &pick, target_ts, coord_core);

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

    let prepared_tx = sign_mint_tx(
        &cfg,
        &recon_data,
        &wallet_signer,
        nonce,
        max_fee_per_gas,
        max_prio_fee,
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
    let payload: Arc<[u8]> = Arc::from(prepared_tx.http_payload.clone().into_boxed_slice());

    Ok(Some((
        RacePlan {
            cfg,
            target_ts,
            static_target_unix_ns,
            submission_offset_ms: pick.offset_ms,
            calib_p_rank0: pick.p_rank0,
            calib_samples: pick.samples,
            prepared_tx,
            wallet_addr,
            nonce,
            recon: recon_data,
            coord_core,
            payload,
        },
        provider,
    )))
}

fn sign_mint_tx(
    cfg: &Config,
    recon_data: &recon::ReconResult,
    wallet_signer: &alloy::signers::local::PrivateKeySigner,
    nonce: u64,
    max_fee_per_gas: u128,
    max_prio_fee: u64,
) -> anyhow::Result<signer::PreparedTransaction> {
    let mint_val = recon_data.mint_price * U256::from(cfg.drop.quantity);
    let calldata = contracts::seadrop::encode_mint_public_calldata(
        cfg.drop.nft_contract,
        recon_data.safe_fee_recipient,
        Address::ZERO,
        cfg.drop.quantity,
    );
    signer::build_and_sign_eip1559_transaction(
        wallet_signer,
        cfg.network.chain_id,
        nonce,
        cfg.drop.seadrop_address,
        mint_val,
        calldata,
        cfg.timing.gas_limit,
        max_fee_per_gas,
        u128::from(max_prio_fee),
        &cfg.network.sequencer_domain,
    )
}

fn print_launch_params(cfg: &Config, pick: &CalibrationPick, target_ts: u64, coord_core: usize) {
    println!("🎯 TARGET LAUNCH PARAMETERS:");
    println!("  Target Timestamp:        {target_ts}");
    println!(
        "  Submission Offset (S*):  {:>+4} ms (Source: {})",
        pick.offset_ms, pick.source
    );
    println!(
        "  Spin Lead Time:          {} ms",
        cfg.timing.spin_lead_time_ms
    );
    println!("  Primary CPU Core:        {}", cfg.timing.primary_core_id);
    println!("  Fallback CPU Core:       {}", cfg.timing.fallback_core_id);
    println!("  Coordinator CPU Core:    {coord_core}");
    println!("  Dual-Fire Enabled:       {}", cfg.timing.enable_dual_fire);
    println!("  Phase Mode:              {}", cfg.timing.phase_mode);
    println!(
        "  Phase Delta Edge:        {}",
        cfg.timing.phase_delta_edge_ms.map_or_else(
            || "not calibrated (adjust disabled)".to_string(),
            |v| format!("{v:+.2} ms")
        )
    );
    println!(
        "  Pre-Stage Lead:          {} ms",
        cfg.timing.prestage_lead_ms
    );
    println!(
        "  SCHED_FIFO:              {} (priority {})",
        cfg.timing.enable_sched_fifo, cfg.timing.sched_fifo_priority
    );
}

/// Opens the sequencer feed early (T - 15s) and starts the phase tracker.
async fn connect_feed(plan: &RacePlan) -> FeedHandles {
    let now_sec = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    if plan.target_ts > now_sec + 15 {
        let sleep_before_feed = Duration::from_secs(plan.target_ts - now_sec - 15);
        println!(
            "⏳ Drop starts in {}s. Sleeping for {:?} before connecting the live feed...",
            plan.target_ts - now_sec,
            sleep_before_feed
        );
        tokio::time::sleep(sleep_before_feed).await;
    }

    println!(
        "\n📡 CONNECTING LIVE SEQUENCER FEED SESSION EARLY (PHASE TRACKER + STAGE 3 OBSERVER)..."
    );
    println!(
        "  Feed WebSocket:          {}",
        plan.cfg.network.sequencer_feed_ws
    );
    println!(
        "  Expected Signer:         {}",
        plan.cfg.network.sequencer_signer_address
    );
    let budget = plan
        .target_ts
        .saturating_sub(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_secs()),
        )
        .saturating_sub(6)
        .clamp(2, 30);
    let session = match transport::FeedSession::connect_with_budget(
        &plan.cfg.network.sequencer_feed_ws,
        plan.cfg.network.chain_id,
        plan.cfg.network.sequencer_signer_address,
        Duration::from_secs(budget),
    )
    .await
    {
        Ok(session) => Some(session),
        Err(e) => {
            println!("  ⚠️ Feed connect failed: {e}. Phase tracker disabled; firing on static S*.");
            None
        }
    };

    let rx = match session {
        Some(ref session) => {
            println!("  Tracking Target Hash:    {}", plan.prepared_tx.tx_hash);
            Some(session.subscribe_tx(&plan.prepared_tx.tx_hash).await)
        }
        None => None,
    };

    let phase = Arc::new(std::sync::Mutex::new(transport::PhaseTracker::new(
        Duration::from_secs(10),
    )));
    let stop = Arc::new(AtomicBool::new(false));
    if let Some(ref session) = session {
        let mut block_rx = session.subscribe_blocks();
        let state = Arc::clone(&phase);
        let stop_clone = Arc::clone(&stop);
        let core = plan.coord_core;
        // Detached on purpose: `blocking_recv` cannot be interrupted, and the
        // flag plus feed closure are the only shutdown paths we need.
        let _ = std::thread::Builder::new()
            .name("feed-phase-tracker".into())
            .spawn(move || {
                runtime::pin_thread_to_core(core);
                loop {
                    if stop_clone.load(Ordering::Relaxed) {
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
            });
    }

    FeedHandles { rx, phase, stop }
}

/// Waits out Envoy's idle timeout, then opens, warms and pre-encrypts both
/// ingress sockets (T - 5s .. T - 3s).
async fn open_ingress(plan: &RacePlan) -> anyhow::Result<ArmedIngress> {
    let now_sec = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    if plan.target_ts > now_sec + 5 {
        let sleep_before_warmup = Duration::from_secs(plan.target_ts - now_sec - 5);
        println!(
            "⏳ Drop starts in {}s. Sleeping for {:?} before opening sockets...",
            plan.target_ts - now_sec,
            sleep_before_warmup
        );
        tokio::time::sleep(sleep_before_warmup).await;
    }

    println!("\n⚡ CONNECTING DIRECT SEQUENCER INGRESS SOCKETS (T - 5s)...");
    let tls_config = transport::Endpoint::tls_config()?;
    let ((primary_label, primary_addr), fallback_endpoint) =
        resolve_ingress_pair(&plan.cfg).await?;

    let mut primary = transport::Endpoint::connect(
        &plan.cfg.network.sequencer_domain,
        primary_addr,
        Arc::clone(&tls_config),
    )
    .await?;
    println!(
        "  ✅ Primary Ingress Socket deterministically connected to {primary_addr} ({primary_label}) (ALPN http/1.1)"
    );

    let mut fallback = if plan.cfg.timing.enable_dual_fire {
        let fallback_addr = fallback_endpoint
            .as_ref()
            .map_or(primary_addr, |(_, addr)| *addr);
        let stream = transport::Endpoint::connect(
            &plan.cfg.network.sequencer_domain,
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
                    .map_or("same IP as primary", |(label, _)| label.as_str())
            );
        }
        stream
    } else {
        None
    };

    warm_sockets(plan, &mut primary, fallback.as_mut()).await?;

    let (primary_prepared, primary_poisoned) = preencrypt(&mut primary, &plan.payload, "Primary");
    let (fallback_prepared, fallback_poisoned) = match fallback {
        Some(ref mut stream) => {
            let (record, poisoned) = preencrypt(stream, &plan.payload, "Fallback");
            (record, poisoned)
        }
        None => (None, false),
    };

    if primary_poisoned && (fallback.is_none() || fallback_poisoned) {
        anyhow::bail!(
            "Pre-encryption poisoned every armed ingress stream; refusing to fire a desynchronized TLS record"
        );
    }

    Ok(ArmedIngress {
        primary,
        fallback,
        primary_prepared,
        fallback_prepared,
        primary_poisoned,
        fallback_poisoned,
    })
}

/// T - 4s: one `eth_sendRawTransaction "0x00"` round-trip per socket.
async fn warm_sockets(
    plan: &RacePlan,
    primary: &mut Ingress,
    mut fallback: Option<&mut Ingress>,
) -> anyhow::Result<()> {
    println!("🔥 Executing safe socket pre-warming at T - 4s (eth_sendRawTransaction '0x00')...");
    let domain = &plan.cfg.network.sequencer_domain;
    let warmup = primary.warm(domain).await?;
    println!(
        "  ✅ Primary warmup probe completed: HTTP {}",
        warmup.status_code
    );

    if let Some(stream) = fallback.as_mut() {
        let fb_warmup = stream.warm(domain).await?;
        println!(
            "  ✅ Fallback warmup probe completed: HTTP {}",
            fb_warmup.status_code
        );
    }
    println!("✨ Channels verified and clear by T - 3s (zero socket traffic until fire trigger)");
    Ok(())
}

/// Cold-path pre-encryption into one TLS 1.3 record.
fn preencrypt(
    ingress: &mut Ingress,
    payload: &[u8],
    label: &str,
) -> (Option<PreparedRecord>, bool) {
    match ingress.preencrypt(payload) {
        PreEncryptOutcome::Ready(record) => {
            println!(
                "  🔐 {label} request pre-encrypted into one TLS 1.3 record ({} bytes)",
                record.bytes.len()
            );
            (Some(record), false)
        }
        PreEncryptOutcome::Fallback(reason) => {
            println!(
                "  ℹ️ {label} pre-encryption skipped ({reason}); using state-machine write path"
            );
            (None, false)
        }
        PreEncryptOutcome::Poisoned(e) => {
            // The rustls sequence number already advanced; firing a classic
            // record on this stream would desynchronize it.
            println!(
                "  🚨 {label} pre-encryption poisoned the TLS stream ({e}); this socket will not fire"
            );
            (None, true)
        }
    }
}

/// Pre-spawns both warm workers and bridges their join handles into oneshots.
fn spawn_workers(plan: &RacePlan, armed: ArmedIngress) -> anyhow::Result<WorkerHandles> {
    let fifo_priority = plan
        .cfg
        .timing
        .enable_sched_fifo
        .then_some(plan.cfg.timing.sched_fifo_priority);
    let armed_flag = Arc::new(runtime::AlignedAtomicBool::new(false));
    let target = Arc::new(runtime::AlignedAtomicU64::new(0));
    let (tx_primary, rx_primary) = oneshot::channel();
    let (tx_fallback, rx_fallback) = oneshot::channel();

    let primary_handle = worker::spawn(
        worker::WorkerSpec {
            name: "hft-worker-primary",
            core_id: plan.cfg.timing.primary_core_id,
            fifo_priority,
            prepared: armed.primary_prepared,
            poisoned: armed.primary_poisoned,
            payload: Arc::clone(&plan.payload),
            prestage_lead_ms: plan.cfg.timing.prestage_lead_ms,
            spin_lead_ms: plan.cfg.timing.spin_lead_time_ms,
            target: Arc::clone(&target),
            armed: Arc::clone(&armed_flag),
        },
        armed.primary,
    )?;
    println!(
        "  🔥 Primary OS worker thread warm & pinned to CPU core {} (self-timed, no coordinator spin)",
        plan.cfg.timing.primary_core_id
    );

    let fallback_handle = armed.fallback.map(|stream| {
        worker::spawn(
            worker::WorkerSpec {
                name: "hft-worker-fallback",
                core_id: plan.cfg.timing.fallback_core_id,
                fifo_priority,
                prepared: armed.fallback_prepared,
                poisoned: armed.fallback_poisoned,
                payload: Arc::clone(&plan.payload),
                // never pre-stage the insurance shot
                prestage_lead_ms: 0,
                spin_lead_ms: plan.cfg.timing.spin_lead_time_ms,
                target: Arc::clone(&target),
                armed: Arc::clone(&armed_flag),
            },
            stream,
        )
    });
    let fallback_handle = match fallback_handle {
        Some(handle) => {
            let handle = handle?;
            println!(
                "  🔥 Fallback OS worker thread warm & pinned to CPU core {} (self-timed, full-record shot)",
                plan.cfg.timing.fallback_core_id
            );
            Some(handle)
        }
        None => None,
    };
    let fallback_spawned = fallback_handle.is_some();

    std::thread::Builder::new()
        .name("hft-primary-bridge".into())
        .spawn(move || {
            let outcome = match primary_handle.join() {
                Ok(outcome) => worker::FireOutcome::Fired(Box::new(outcome)),
                Err(_) => worker::FireOutcome::Panicked("primary firing thread panicked".into()),
            };
            let _ = tx_primary.send(outcome);
        })?;
    if let Some(handle) = fallback_handle {
        std::thread::Builder::new()
            .name("hft-fallback-bridge".into())
            .spawn(move || {
                let outcome = match handle.join() {
                    Ok(outcome) => worker::FireOutcome::Fired(Box::new(outcome)),
                    Err(_) => {
                        worker::FireOutcome::Panicked("fallback firing thread panicked".into())
                    }
                };
                let _ = tx_fallback.send(outcome);
            })?;
    }

    Ok(WorkerHandles {
        rx_primary,
        rx_fallback,
        armed: armed_flag,
        target,
        fallback_spawned,
    })
}

/// Freezes the phase estimate at T - `freeze_lead`, publishes the final target,
/// arms the workers and collects their dispatch results.
async fn freeze_and_dispatch(
    plan: &RacePlan,
    feed: &FeedHandles,
    workers: WorkerHandles,
) -> anyhow::Result<Dispatch> {
    let freeze_lead_ms = plan
        .cfg
        .timing
        .phase_freeze_lead_ms
        .max(plan.cfg.timing.prestage_lead_ms + plan.cfg.timing.spin_lead_time_ms + 150);
    let freeze_unix_ns = plan
        .static_target_unix_ns
        .saturating_sub(freeze_lead_ms * 1_000_000);
    let now_ns = runtime::unix_now_ns();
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

    let (final_target_unix_ns, phase_applied) =
        phase_target(plan, feed, freeze_is_late).unwrap_or((plan.static_target_unix_ns, false));

    println!("\n⏱️ NANOSECOND TIMING SCHEDULE:");
    println!(
        "  Static target (T+S*):    {} ns ({:+}ms)",
        plan.static_target_unix_ns, plan.submission_offset_ms
    );
    println!(
        "  Final worker target:     {} ns ({:+.3}ms vs T+S*, phase {})",
        final_target_unix_ns,
        (i128::from(final_target_unix_ns) - i128::from(plan.static_target_unix_ns)) as f64 / 1e6,
        if phase_applied { "ON" } else { "off" }
    );

    // Publish the absolute target, then arm. Release/Acquire pairing guarantees
    // workers see the target before they observe `armed == true`.
    workers
        .target
        .store(final_target_unix_ns, Ordering::Release);
    workers.armed.store(true, Ordering::Release);

    println!(
        "\n🚀 [STAGE 1/5] ARMED: isolated workers own the spin-wait, coordinator is off the firing path..."
    );

    let (primary, primary_res) = await_primary(workers.rx_primary).await;
    let fallback = if workers.fallback_spawned {
        await_fallback(workers.rx_fallback).await
    } else {
        None
    };

    if primary.is_none() && fallback.is_none() {
        anyhow::bail!("Both primary and fallback firing workers failed before dispatch");
    }
    let primary_dispatch_failed = primary.is_none();

    let (write_start, write_dur, flush_dur) = pick_timings(Some(&primary_res), fallback.as_ref())?;
    println!(
        "  ✅ [Stage 1 Complete] Dispatched in parallel (write: {write_dur:?}, flush: {flush_dur:?})"
    );

    Ok(Dispatch {
        primary,
        primary_res,
        fallback,
        write_start,
        write_dur,
        flush_dur,
        primary_dispatch_failed,
    })
}

/// Returns `(final_target, phase_applied)` or `None` when the phase is unusable.
fn phase_target(plan: &RacePlan, feed: &FeedHandles, freeze_is_late: bool) -> Option<(u64, bool)> {
    if freeze_is_late {
        println!(
            "\n⚠️ Phase freeze point already passed (started too late). Firing on static S* only."
        );
        if plan.static_target_unix_ns <= runtime::unix_now_ns() {
            println!(
                "🚨 Static target is already in the past — the shot will be sent immediately and may be late."
            );
        }
        return None;
    }
    if plan.cfg.timing.phase_mode == config::PhaseMode::Off {
        return None;
    }

    let estimate = feed
        .phase
        .lock()
        .map(|tracker| tracker.estimate(plan.target_ts))
        .ok();

    match estimate {
        Some(est) if est.valid => apply_estimate(plan, &est),
        Some(est) => {
            println!(
                "\n🧭 PHASE TRACKER: estimate rejected ({}) — firing on static S*",
                est.invalid_reason
                    .map_or_else(|| "unknown".to_string(), |r| r.to_string())
            );
            None
        }
        None => {
            println!("\n🧭 PHASE TRACKER: unavailable — firing on static S*");
            None
        }
    }
}

/// Applies the phase estimate when confidence and calibration allow it.
fn apply_estimate(plan: &RacePlan, est: &transport::PhaseEstimate) -> Option<(u64, bool)> {
    let delta_edge_ms = plan.cfg.timing.phase_delta_edge_ms.unwrap_or(0.0);
    let candidate_ns = est.fire_unix_ns(delta_edge_ms);

    // Never allow a phase prediction to fire before the left edge of the
    // window: arriving before B_last<T burns the nonce in a T-1 block. Allow a
    // small positive overshoot so a late window can still be saved from a
    // negative static S* (premature revert).
    let target_ns = plan.target_ts * 1_000_000_000;
    let period_floor_ns = (est.period_ms * 1_000_000.0) as u64 + 5_000_000;
    let lower = plan
        .static_target_unix_ns
        .saturating_sub(120_000_000)
        .max(target_ns.saturating_sub(period_floor_ns))
        .min(plan.static_target_unix_ns);
    let upper = plan.static_target_unix_ns.max(target_ns + 20_000_000);
    let clamped_ns = candidate_ns.clamp(lower, upper);

    println!("\n🧭 PHASE TRACKER ({} mode):", plan.cfg.timing.phase_mode);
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
        "  Predicted crossing (obs):{:+.3} ms vs T (unix {})",
        est.crossing_phase_ms, est.predicted_crossing_unix_ns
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
        (i128::from(est.predicted_prev_unix_ns) - i128::from(plan.target_ts) * 1_000_000_000)
            as f64
            / 1e6
    );
    println!(
        "  Phase fire (delta {:+.2}ms): {:+.3} ms vs T+S*",
        delta_edge_ms,
        (i128::from(clamped_ns) - i128::from(plan.static_target_unix_ns)) as f64 / 1e6
    );
    println!("  Confidence:              {:.2}", est.confidence);

    let edge_uncalibrated = plan.cfg.timing.phase_delta_edge_ms.is_none();
    if plan.cfg.timing.phase_mode == config::PhaseMode::Adjust
        && est.confidence >= 0.60
        && !edge_uncalibrated
    {
        println!("  ✅ Applied phase-derived fire target");
        Some((clamped_ns, true))
    } else if plan.cfg.timing.phase_mode == config::PhaseMode::Adjust && edge_uncalibrated {
        println!(
            "  🚨 phase_mode=adjust refused: phase_delta_edge_ms is not calibrated. Copy optimal_edge_offset_ms from calibration.json first."
        );
        None
    } else {
        println!("  ℹ️ Static S* retained (report-only or low confidence)");
        None
    }
}

async fn await_primary(
    rx: oneshot::Receiver<worker::FireOutcome>,
) -> (Option<Ingress>, anyhow::Result<transport::FireTimings>) {
    match rx.await {
        Ok(worker::FireOutcome::Fired(outcome)) => {
            let worker::WorkerOutcome { ingress, result } = *outcome;
            (Some(ingress), result)
        }
        Ok(worker::FireOutcome::Panicked(reason)) => {
            println!("  ⚠️ {reason}; continuing on fallback if it fired");
            (None, Err(anyhow::anyhow!("primary worker panicked")))
        }
        Err(_) => {
            println!(
                "  ⚠️ Primary firing bridge closed unexpectedly; continuing on fallback if it fired"
            );
            (None, Err(anyhow::anyhow!("primary bridge closed")))
        }
    }
}

async fn await_fallback(
    rx: oneshot::Receiver<worker::FireOutcome>,
) -> Option<(Ingress, anyhow::Result<transport::FireTimings>)> {
    match rx.await {
        Ok(worker::FireOutcome::Fired(outcome)) => {
            let worker::WorkerOutcome { ingress, result } = *outcome;
            Some((ingress, result))
        }
        Ok(worker::FireOutcome::Panicked(reason)) => {
            println!("  ⚠️ {reason}; continuing on primary if it fired");
            None
        }
        Err(_) => {
            println!(
                "  ⚠️ Fallback firing bridge closed unexpectedly; continuing on primary if it fired"
            );
            None
        }
    }
}

fn pick_timings(
    primary: Option<&anyhow::Result<transport::FireTimings>>,
    fallback: Option<&(Ingress, anyhow::Result<transport::FireTimings>)>,
) -> anyhow::Result<(Instant, Duration, Duration)> {
    let primary = primary.ok_or_else(|| anyhow::anyhow!("primary worker never reported"))?;
    match (primary, fallback) {
        (Ok((ws1, wc1, fc1)), Some((_, Ok((ws2, wc2, fc2))))) => Ok((
            (*ws1).min(*ws2),
            wc1.saturating_duration_since(*ws1)
                .min(wc2.saturating_duration_since(*ws2)),
            fc1.saturating_duration_since(*wc1)
                .min(fc2.saturating_duration_since(*wc2)),
        )),
        (Ok((ws, wc, fc)), _) | (Err(_), Some((_, Ok((ws, wc, fc))))) => Ok((
            *ws,
            wc.saturating_duration_since(*ws),
            fc.saturating_duration_since(*wc),
        )),
        (Err(_), None | Some((_, Err(_)))) => {
            anyhow::bail!("Both Primary and Fallback socket writes failed!")
        }
    }
}

/// Resolves both ingress endpoints, canonicalizing bare IPs to `ip:443` and
/// refusing to silently collapse Dual-Fire onto one IP.
async fn resolve_ingress_pair(
    cfg: &Config,
) -> anyhow::Result<(
    (String, std::net::SocketAddr),
    Option<(String, std::net::SocketAddr)>,
)> {
    let primary = transport::Endpoint::resolve(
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

    let fallback = if let Some(raw) = cfg.network.fallback_ingress_ip.as_deref() {
        let endpoint =
            transport::Endpoint::resolve(&cfg.network.sequencer_domain, Some(raw)).await?;
        if endpoint.1 == primary.1 {
            println!(
                "  ⚠️ fallback_ingress_ip equals selected_ingress_ip ({}). Dual-Fire is degraded to a single IP; run 'benchmark' and pin a second Envoy IP.",
                endpoint.0
            );
            None
        } else {
            Some(endpoint)
        }
    } else {
        println!(
            "  ⚠️ fallback_ingress_ip is not configured. Dual-Fire will hit the SAME IP as primary; run 'benchmark' and pin a second Envoy IP."
        );
        None
    };
    Ok((primary, fallback))
}

struct CalibrationPick {
    offset_ms: i64,
    source: String,
    p_rank0: f64,
    samples: usize,
}

/// Uses `calibration.json` only when it is fresh and matches chain/domain/feed/
/// ingress route; otherwise keeps the static config offset.
fn load_calibration(cfg: &Config) -> CalibrationPick {
    let mut pick = CalibrationPick {
        offset_ms: cfg.timing.submission_offset_ms,
        source: "config.toml".to_string(),
        p_rank0: 0.0,
        samples: 0,
    };

    let calib_file = Path::new("calibration.json");
    if !calib_file.exists() {
        return pick;
    }
    let Ok(content) = std::fs::read_to_string(calib_file) else {
        return pick;
    };
    let Ok(calib) = serde_json::from_str::<crate::calibrate::CalibrationArtifact>(&content) else {
        return pick;
    };

    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let age_secs = now_secs.saturating_sub(calib.generated_at_secs);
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

    if age_secs < 86400 && matches_chain && matches_domain && matches_feed && matches_ingress {
        pick = CalibrationPick {
            offset_ms: calib.optimal_offset_ms,
            source: format!(
                "calibration.json (age: {}s, P(win): {:.1}%, P(r0|feed): {:.1}%)",
                age_secs,
                calib.p_overall_win * 100.0,
                calib.p_rank0_given_feed * 100.0
            ),
            p_rank0: calib.p_rank0_given_feed,
            samples: calib.total_attempts,
        };
        print_calibration(&calib, age_secs, cfg.timing.submission_offset_ms);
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
    pick
}

fn print_calibration(
    calib: &crate::calibrate::CalibrationArtifact,
    age_secs: u64,
    config_offset_ms: i64,
) {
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
        "  -> Overriding submission offset: {config_offset_ms} ms -> {} ms\n",
        calib.optimal_offset_ms
    );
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
            }
        }
    }
}
