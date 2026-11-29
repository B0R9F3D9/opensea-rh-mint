//! Stages 2-5: sequencer receipt, feed confirmation, onchain receipt,
//! inventory proof and the telemetry dashboard.

use super::{Dispatch, FeedHandles, RacePlan};
use crate::contracts;
use crate::transport::{FeedObservation, HttpResponse, JsonRpcOutcome};
use alloy::primitives::{B256, U256};
use alloy::providers::Provider;
use alloy::rpc::types::TransactionReceipt;
use std::str::FromStr;
use std::time::{Duration, Instant};

/// Stage 2 result: an accepted hash (or a benign duplicate) plus its HTTP code.
struct Stage2 {
    accepted_http_status: u16,
    parsed_hash: String,
}

/// Stage 4 result: the receipt (if any) and the tri-invariant verdict.
struct Stage4 {
    receipt: Option<TransactionReceipt>,
    reconciliation_passed: bool,
}

pub(super) async fn verify(
    plan: &RacePlan,
    provider: &impl Provider,
    feed: &mut FeedHandles,
    mut dispatch: Dispatch,
) -> anyhow::Result<()> {
    let stage2 = stage2_ingress(plan, &mut dispatch).await?;
    let feed_obs = stage3_feed(plan, feed.take_rx(), dispatch.write_start).await;
    let stage4 = stage4_receipt(plan, provider, feed_obs.as_ref()).await?;
    stage5_dashboard(
        plan,
        provider,
        Dashboard {
            target_ts: plan.target_ts,
            stage2: &stage2,
            stage4: &stage4,
            feed_obs: &feed_obs,
            write_start: dispatch.write_start,
            write_dur: dispatch.write_dur,
            flush_dur: dispatch.flush_dur,
        },
    )
    .await
}

/// Drains both JSON-RPC replies and decides whether the sequencer accepted.
async fn stage2_ingress(plan: &RacePlan, dispatch: &mut Dispatch) -> anyhow::Result<Stage2> {
    println!("\n📨 [STAGE 2/5] DRAINING SEQUENCER JSON-RPC RESPONSE...");
    let primary_write_ok = !dispatch.primary_dispatch_failed && dispatch.primary_res.is_ok();
    let fallback_write_ok = dispatch
        .fallback
        .as_ref()
        .is_some_and(|(_, result)| result.is_ok());

    let primary_fut = drain(dispatch.primary.as_mut(), primary_write_ok);
    let fallback_stream = dispatch.fallback.as_mut().map(|(stream, _)| stream);
    let fallback_fut = drain(fallback_stream, fallback_write_ok);
    let (primary_http, fallback_http) = tokio::join!(primary_fut, fallback_fut);

    let primary_outcome = primary_http
        .as_ref()
        .and_then(|resp| resp.rpc_outcome::<String>().ok());
    let fallback_outcome = fallback_http
        .as_ref()
        .and_then(|resp| resp.rpc_outcome::<String>().ok());

    let accepted = resolve_acceptance(
        plan,
        dispatch,
        primary_outcome.as_ref(),
        fallback_outcome.as_ref(),
        primary_http.as_ref(),
        fallback_http.as_ref(),
        primary_write_ok,
        fallback_write_ok,
    )?;
    println!(
        "  ✅ [Stage 2 Complete] Sequencer Ingress Verified Tx Hash: {}",
        accepted.parsed_hash
    );
    Ok(accepted)
}

async fn drain(
    stream: Option<&mut crate::transport::Ingress>,
    armed: bool,
) -> Option<HttpResponse> {
    if !armed {
        return None;
    }
    let stream = stream?;
    stream
        .receive(Duration::from_secs(5))
        .await
        .ok()
        .map(|reply| reply.response)
}

#[allow(clippy::too_many_arguments)]
fn resolve_acceptance(
    plan: &RacePlan,
    dispatch: &Dispatch,
    primary: Option<&JsonRpcOutcome<String>>,
    fallback: Option<&JsonRpcOutcome<String>>,
    primary_http: Option<&HttpResponse>,
    fallback_http: Option<&HttpResponse>,
    primary_write_ok: bool,
    fallback_write_ok: bool,
) -> anyhow::Result<Stage2> {
    let mut accepted_hash = None;
    let mut accepted_http_status = 200u16;

    if let Some(JsonRpcOutcome::Success(hash)) = primary {
        accepted_hash = Some(hash.clone());
        if let Some(resp) = primary_http {
            accepted_http_status = resp.status_code;
        }
        println!("  ✅ Primary Ingress: Accepted Tx Hash: {hash} (HTTP {accepted_http_status})");
    }
    if let Some(JsonRpcOutcome::Success(hash)) = fallback {
        if accepted_hash.is_none() {
            accepted_hash = Some(hash.clone());
            if let Some(resp) = fallback_http {
                accepted_http_status = resp.status_code;
            }
            println!(
                "  ✅ Fallback Ingress: Accepted Tx Hash: {hash} (HTTP {accepted_http_status})"
            );
        } else {
            println!("  ✅ Fallback Ingress: Also Accepted Tx Hash: {hash}");
        }
    }

    if accepted_hash.is_some() {
        for (label, outcome) in [("Primary", primary), ("Fallback", fallback)] {
            if let Some(JsonRpcOutcome::Error(err)) = outcome {
                println!(
                    "  ℹ️ {label} Ingress duplicate notice: {} (harmless; sibling accepted)",
                    err.message
                );
            }
        }
        return Ok(Stage2 {
            accepted_http_status,
            parsed_hash: accepted_hash.unwrap_or_else(|| plan.prepared_tx.tx_hash.clone()),
        });
    }

    // Neither returned Success: a benign duplicate / nonce advance still means
    // the transaction is in the pool, which is a win for a racing mint.
    let pri_err = error_of(primary);
    let fb_err = error_of(fallback);
    if let Some(err) = pri_err.filter(|e| e.is_benign_duplicate(plan.nonce)) {
        println!(
            "  ℹ️ Primary Ingress reported nonce advance: {} (harmless duplicate)",
            err.message
        );
        return Ok(Stage2 {
            accepted_http_status,
            parsed_hash: plan.prepared_tx.tx_hash.clone(),
        });
    }
    if let Some(err) = fb_err.filter(|e| e.is_benign_duplicate(plan.nonce)) {
        println!(
            "  ℹ️ Fallback Ingress reported nonce advance: {} (harmless duplicate)",
            err.message
        );
        return Ok(Stage2 {
            accepted_http_status,
            parsed_hash: plan.prepared_tx.tx_hash.clone(),
        });
    }

    let mut err_msgs = Vec::new();
    if let Some(JsonRpcOutcome::Error(e)) = primary {
        err_msgs.push(format!("Primary: {}", e.message));
    } else if dispatch.primary_dispatch_failed {
        err_msgs.push("Primary: worker failed before dispatch".to_string());
    } else if primary_http.is_none() && primary_write_ok {
        err_msgs.push("Primary: Timed out waiting for response".to_string());
    }
    if let Some(JsonRpcOutcome::Error(e)) = fallback {
        err_msgs.push(format!("Fallback: {}", e.message));
    } else if fallback_http.is_none() && fallback_write_ok {
        err_msgs.push("Fallback: Timed out waiting for response".to_string());
    }
    anyhow::bail!(
        "Sequencer rejected transaction on all ingress routes: {}",
        err_msgs.join(" | ")
    )
}

fn error_of(outcome: Option<&JsonRpcOutcome<String>>) -> Option<&crate::transport::JsonRpcError> {
    match outcome {
        Some(JsonRpcOutcome::Error(err)) => Some(err),
        _ => None,
    }
}

/// Stage 3: wait for the soft confirmation in the sequencer feed.
async fn stage3_feed(
    plan: &RacePlan,
    rx: Option<tokio::sync::oneshot::Receiver<FeedObservation>>,
    write_start: Instant,
) -> Option<FeedObservation> {
    println!("\n📡 [STAGE 3/5] MONITORING SEQUENCER FEED FOR SOFT CONFIRMATION...");
    let Some(rx) = rx else {
        println!("  ⚠️ No live feed session this run; skipping soft confirmation.");
        return None;
    };
    match tokio::time::timeout(Duration::from_secs(10), rx).await {
        Ok(Ok(obs)) => {
            print_feed_observation(plan, &obs, write_start);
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
    }
}

fn print_feed_observation(plan: &RacePlan, obs: &FeedObservation, write_start: Instant) {
    let feed_arrival = obs.observed_at.saturating_duration_since(write_start);
    println!("  ✅ [Stage 3 Complete] SOFT CONFIRMATION IN SEQUENCER FEED!");
    println!("    Block Sequence:       #{}", obs.sequence_number);
    println!("    Block Hash:           {}", obs.block_hash);
    println!(
        "    Block Timestamp:      {} (Target: {}, Delta: {:+}s)",
        obs.block_timestamp,
        plan.target_ts,
        obs.block_timestamp as i64 - plan.target_ts as i64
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
    println!("    Feed Arrival Delay:   {feed_arrival:?} after write_start");
}

/// Stage 4: poll for the receipt and reconcile it against the feed.
async fn stage4_receipt(
    plan: &RacePlan,
    provider: &impl Provider,
    feed_obs: Option<&FeedObservation>,
) -> anyhow::Result<Stage4> {
    println!("\n⛓️ [STAGE 4/5] POLLING FOR ONCHAIN TRANSACTION RECEIPT...");
    let tx_b256 = B256::from_str(&plan.prepared_tx.tx_hash)?;
    let mut receipt = None;
    let poll_deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < poll_deadline {
        if let Ok(Some(r)) = provider.get_transaction_receipt(tx_b256).await {
            receipt = Some(r);
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    let Some(ref rcpt) = receipt else {
        println!("  ⚠️ Timed out waiting for receipt after 20s. Check explorer.");
        return Ok(Stage4 {
            receipt: None,
            reconciliation_passed: false,
        });
    };

    let status = rcpt.status();
    println!("  Receipt Status:       {status:?}");
    println!("  Block Number:         {}", rcpt.block_number.unwrap_or(0));
    println!(
        "  Block Hash:           {:#x}",
        rcpt.block_hash.unwrap_or_default()
    );
    println!(
        "  Transaction Index:    {}",
        rcpt.transaction_index.unwrap_or(0)
    );
    println!("  Gas Used:             {}", rcpt.gas_used);

    let reconciliation_passed = feed_obs.is_some_and(|obs| reconcile(rcpt, obs));
    if status {
        println!("  ✅ [Stage 4 Complete] Transaction Executed Successfully (status=1)!");
    } else {
        println!("  ❌ [Stage 4 Reverted] Transaction Reverted onchain!");
    }
    Ok(Stage4 {
        receipt,
        reconciliation_passed,
    })
}

/// Tri-invariant reconciliation: block number, tx index and block hash.
fn reconcile(rcpt: &TransactionReceipt, obs: &FeedObservation) -> bool {
    let rpc_block_num = rcpt.block_number.unwrap_or(0);
    let rpc_tx_idx = rcpt.transaction_index.unwrap_or(0);
    let rpc_block_hash = rcpt.block_hash.unwrap_or_default();
    let expected_rpc_idx = obs.feed_tx_index as u64 + 1;

    let inv_block = rpc_block_num == obs.sequence_number;
    let inv_index = rpc_tx_idx == expected_rpc_idx;
    let rpc_hash_str = format!("{rpc_block_hash:#x}").to_ascii_lowercase();
    let feed_hash_str = obs.block_hash.trim().to_ascii_lowercase();
    let inv_hash = rpc_hash_str == feed_hash_str;

    println!("\n  🔍 TRI-INVARIANT RECONCILIATION VERIFICATION:");
    println!(
        "    [Invariant 1] Block Number: RPC #{} vs Feed #{} -> {}",
        rpc_block_num,
        obs.sequence_number,
        verdict(inv_block)
    );
    println!(
        "    [Invariant 2] Tx Index:     RPC #{} vs Feed (idx+1) #{} -> {}",
        rpc_tx_idx,
        expected_rpc_idx,
        verdict(inv_index)
    );
    println!(
        "    [Invariant 3] Block Hash:   RPC {} vs Feed {} -> {}",
        rpc_hash_str,
        feed_hash_str,
        verdict(inv_hash)
    );

    let passed = inv_block && inv_index && inv_hash;
    if passed {
        println!("  ✅ [Reconciliation Complete] All 3 Stage 4 Invariants Fully Verified!");
    } else {
        println!(
            "  ⚠️ [Reconciliation Alert] Discrepancies detected between RPC and Feed invariants!"
        );
    }
    passed
}

fn verdict(ok: bool) -> &'static str {
    if ok { "MATCH ✅" } else { "MISMATCH ❌" }
}

struct Dashboard<'a> {
    target_ts: u64,
    stage2: &'a Stage2,
    stage4: &'a Stage4,
    feed_obs: &'a Option<FeedObservation>,
    write_start: Instant,
    write_dur: Duration,
    flush_dur: Duration,
}

/// Stage 5: prove the inventory change and print the race dashboard.
async fn stage5_dashboard(
    plan: &RacePlan,
    provider: &impl Provider,
    view: Dashboard<'_>,
) -> anyhow::Result<()> {
    println!("\n🏆 [STAGE 5/5] VERIFYING WALLET NFT INVENTORY & TRANSFER LOG PROOFS...");
    let minted_token_ids = view.stage4.receipt.as_ref().map_or_else(Vec::new, |rcpt| {
        contracts::seadrop::parse_mint_transfers(
            rcpt.inner.logs(),
            plan.cfg.drop.nft_contract,
            plan.wallet_addr,
        )
    });
    if !minted_token_ids.is_empty() {
        println!(
            "  🎉 Verified ERC-721 Transfer Logs: {} NFT(s) minted directly to minter:",
            minted_token_ids.len()
        );
        for tid in &minted_token_ids {
            println!("    - Token ID: #{tid}");
        }
    }

    let erc721 = contracts::seadrop::IERC721::new(plan.cfg.drop.nft_contract, provider);
    let new_balance = erc721
        .balanceOf(plan.wallet_addr)
        .call()
        .await
        .unwrap_or(U256::ZERO);
    let minted_count = new_balance.saturating_sub(plan.recon.current_nft_balance);
    println!("  Previous NFT Balance: {}", plan.recon.current_nft_balance);
    println!("  New NFT Balance:      {new_balance}");

    if new_balance > plan.recon.current_nft_balance || !minted_token_ids.is_empty() {
        println!(
            "  🎉 [Stage 5 Complete] SUCCESS! Verified {} NFT(s) for {}",
            minted_token_ids.len().max(minted_count.to::<usize>()),
            plan.wallet_addr
        );
    } else {
        println!("  ⚠️ NFT balance did not increase and no Transfer logs found.");
    }

    print_dashboard(plan, &view, new_balance, &minted_token_ids, minted_count);
    println!("🏁 RACE WORKFLOW FINISHED.\n");
    Ok(())
}

fn print_dashboard(
    plan: &RacePlan,
    view: &Dashboard<'_>,
    new_balance: U256,
    minted_token_ids: &[U256],
    minted_count: U256,
) {
    println!("\n╔══════════════════════════════════════════════════════════════════════════════╗");
    println!("║                   🏁 RACE TELEMETRY & FIFO RANKING DASHBOARD                 ║");
    println!("╠══════════════════════════════════════════════════════════════════════════════╣");
    println!("║ Parameter                  │ Result                                          ║");
    println!("╟────────────────────────────┼─────────────────────────────────────────────────╢");
    println!("║ Target Drop Timestamp      │ {:<47} ║", plan.target_ts);
    println!(
        "║ Submission Offset (S*)     │ {:<47} ║",
        format!(
            "{:>+4} ms (src: {})",
            plan.submission_offset_ms,
            if plan.calib_samples > 0 {
                format!("calib P(r0)={:.0}%", plan.calib_p_rank0 * 100.0)
            } else {
                "config".to_string()
            }
        )
    );
    println!(
        "║ Stage 1 (Transport Write)  │ {:<47} ║",
        format!("write: {:?}, flush: {:?}", view.write_dur, view.flush_dur)
    );
    println!(
        "║ Stage 2 (Sequencer Ingress)│ {:<47} ║",
        format!(
            "HTTP {} (Accepted in {:?})",
            view.stage2.accepted_http_status,
            view.write_start.elapsed()
        )
    );
    print_dashboard_feed(view);
    print_dashboard_receipt(view);
    println!(
        "║ Stage 5 (NFT Inventory)    │ {:<47} ║",
        format!(
            "Pre: {} -> Post: {} (Tokens: {})",
            plan.recon.current_nft_balance,
            new_balance,
            if minted_token_ids.is_empty() {
                format!("{minted_count}")
            } else {
                format!("{minted_token_ids:?}")
            }
        )
    );
    println!("╚══════════════════════════════════════════════════════════════════════════════╝\n");
}

fn print_dashboard_feed(view: &Dashboard<'_>) {
    let Some(obs) = view.feed_obs else {
        println!(
            "║ Stage 3 (Feed Soft Conf)   │ {:<47} ║",
            "Timed out / Not Observed"
        );
        return;
    };
    let feed_delta = obs.observed_at.saturating_duration_since(view.write_start);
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
            view.target_ts,
            obs.block_timestamp as i64 - view.target_ts as i64
        )
    );
}

fn print_dashboard_receipt(view: &Dashboard<'_>) {
    let Some(rcpt) = view.stage4.receipt.as_ref() else {
        println!(
            "║ Stage 4 (Onchain Executed) │ {:<47} ║",
            "Timeout waiting for receipt"
        );
        return;
    };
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
            if view.stage4.reconciliation_passed {
                "3/3 INVARIANTS PASS ✅"
            } else {
                "MISMATCH / INCOMPLETE"
            }
        )
    );
}
