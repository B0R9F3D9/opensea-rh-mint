use crate::config::Config;
use crate::contracts::seadrop::{
    ARB_GAS_INFO_ADDRESS, IArbGasInfo, IERC721, ISeaDrop, encode_mint_public_calldata,
};
use crate::signer::create_signer;
use alloy::primitives::{Address, U256};
use alloy::providers::{Provider, ProviderBuilder};
use alloy::rpc::types::TransactionRequest;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug)]
pub(crate) struct ReconResult {
    pub mint_price: U256,
    pub start_time: u64,
    pub current_nft_balance: U256,
    pub gas_price_per_arb_gas_total: U256,
    pub safe_fee_recipient: Address,
}

pub(crate) async fn run_recon(config: &Config) -> anyhow::Result<ReconResult> {
    println!("\n🔍 EXECUTING PRE-FLIGHT RECONNAISSANCE");
    println!("  RPC Node:        {}", config.network.read_rpc_url);
    println!("  SeaDrop:         {}", config.drop.seadrop_address);
    println!("  NFT Contract:    {}", config.drop.nft_contract);

    let rpc_url = config.network.read_rpc_url.parse()?;
    let provider = ProviderBuilder::new().connect_http(rpc_url);

    // 1. Resolve Wallet Address
    let (wallet_address, is_template) = if let Ok(s) = create_signer(&config.wallet.private_key) {
        (s.address(), false)
    } else {
        let dummy =
            create_signer("0x0000000000000000000000000000000000000000000000000000000000000001")?;
        (dummy.address(), true)
    };
    if is_template {
        println!(
            "  Wallet Address:  {wallet_address} (TEMPLATE / DRY-RUN KEY - configure funded key in config.toml)"
        );
    } else {
        println!("  Wallet Address:  {wallet_address}");
    }

    // 2. Query SeaDrop.getPublicDrop
    let seadrop_contract = ISeaDrop::new(config.drop.seadrop_address, &provider);
    let public_drop = seadrop_contract
        .getPublicDrop(config.drop.nft_contract)
        .call()
        .await?;
    let pd = public_drop;
    let mint_price_u256 = U256::from(pd.mintPrice.to::<u128>());
    let start_time_u64 = pd.startTime.to::<u64>();
    let end_time_u64 = pd.endTime.to::<u64>();

    let now_sec = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    println!("\n📋 PUBLIC DROP CONFIGURATION:");
    println!(
        "  Mint Price:              {} wei ({} ETH)",
        mint_price_u256,
        alloy::primitives::utils::format_ether(mint_price_u256)
    );
    println!(
        "  Start Time:              {} (in {}s / {}m)",
        start_time_u64,
        start_time_u64.saturating_sub(now_sec),
        start_time_u64.saturating_sub(now_sec) / 60
    );
    println!("  End Time:                {end_time_u64}");
    println!("  Max Per Wallet:          {}", pd.maxTotalMintableByWallet);
    println!("  Restrict Fee Recipients: {}", pd.restrictFeeRecipients);

    // 3. Query Allowed Fee Recipients
    let allowed_recipients = seadrop_contract
        .getAllowedFeeRecipients(config.drop.nft_contract)
        .call()
        .await?;
    println!("  Allowed Recipients ({}):", allowed_recipients.len());
    for (i, r) in allowed_recipients.iter().enumerate() {
        println!("    [{i}] {r}");
    }

    let safe_fee_recipient = pick_fee_recipient(
        config.drop.fee_recipient,
        pd.restrictFeeRecipients,
        &allowed_recipients,
    )?;

    // 4. Query Existing NFT Balance
    let erc721_contract = IERC721::new(config.drop.nft_contract, &provider);
    let current_nft_balance = erc721_contract
        .balanceOf(wallet_address)
        .call()
        .await
        .unwrap_or(U256::ZERO);
    println!("  Current NFT Balance:     {current_nft_balance}");

    // 5. Query ArbGasInfo Prices
    let arb_gas_info = IArbGasInfo::new(ARB_GAS_INFO_ADDRESS, &provider);
    let gas_prices = arb_gas_info.getPricesInWei().call().await?;

    let base_fee = gas_prices.perArbGasTotal.to::<u128>();
    let max_fee_per_gas = (base_fee as f64 * config.timing.base_fee_multiplier) as u128;
    println!("\n⛽ ARBITRUM GAS INFO (0x6c):");
    println!("  perL2Tx:                 {} wei", gas_prices.perL2Tx);
    println!(
        "  perL1CalldataByte:       {} wei",
        gas_prices.perL1CalldataByte
    );
    println!("  perArbGasTotal (Base):   {base_fee} wei");
    println!(
        "  Effective Max Fee/Gas:   {} wei (multiplier: {})",
        max_fee_per_gas, config.timing.base_fee_multiplier
    );

    let required_mint_val = mint_price_u256 * U256::from(config.drop.quantity);
    print_balance_check(
        &provider,
        wallet_address,
        config,
        required_mint_val,
        max_fee_per_gas,
    )
    .await?;

    simulate_mint(
        &provider,
        config,
        wallet_address,
        safe_fee_recipient,
        required_mint_val,
        start_time_u64,
        now_sec,
    )
    .await;

    println!("--------------------------------------------------------\n");

    Ok(ReconResult {
        mint_price: mint_price_u256,
        start_time: start_time_u64,
        current_nft_balance,
        gas_price_per_arb_gas_total: gas_prices.perArbGasTotal,
        safe_fee_recipient,
    })
}

/// Defends against a fee recipient that the drop would reject.
fn pick_fee_recipient(
    configured: Address,
    restrict: bool,
    allowed: &[Address],
) -> anyhow::Result<Address> {
    if !restrict || allowed.contains(&configured) {
        return Ok(configured);
    }
    let Some(&first) = allowed.first() else {
        anyhow::bail!("restrictFeeRecipients is true but allowedFeeRecipients is empty!");
    };
    println!(
        "  ⚠️ WARNING: Configured fee recipient {configured} NOT in allowed list! Auto-defending: using allowed recipient {first}"
    );
    Ok(first)
}

/// Pre-flight `eth_call`; a revert before `startTime` is expected and benign.
#[allow(clippy::too_many_arguments)]
async fn simulate_mint(
    provider: &impl Provider,
    config: &Config,
    wallet_address: Address,
    safe_fee_recipient: Address,
    value: U256,
    start_time: u64,
    now_sec: u64,
) {
    println!("\n🧪 SIMULATING TRANSACTION VIA ETH_CALL:");
    let calldata = encode_mint_public_calldata(
        config.drop.nft_contract,
        safe_fee_recipient,
        Address::ZERO,
        config.drop.quantity,
    );
    let tx_req = TransactionRequest::default()
        .from(wallet_address)
        .to(config.drop.seadrop_address)
        .input(calldata.into())
        .value(value);

    match provider.call(tx_req).await {
        Ok(_) => {
            println!(
                "  ✅ eth_call simulation succeeded! Contract accepted call with zero revert."
            );
        }
        Err(e) if now_sec < start_time => {
            println!(
                "  ℹ️ Simulation reverted as expected because drop has not started yet (startTime={start_time}): {e}"
            );
        }
        Err(e) => println!("  ⚠️ Simulation reverted: {e}"),
    }
}

/// Reports whether the wallet can pay for mint + gas at the effective max fee.
async fn print_balance_check(
    provider: &impl Provider,
    wallet: Address,
    config: &Config,
    mint_value: U256,
    max_fee_per_gas: u128,
) -> anyhow::Result<()> {
    let balance = provider.get_balance(wallet).await?;
    let estimated_gas_cost = U256::from(config.timing.gas_limit) * U256::from(max_fee_per_gas);
    let total_required = mint_value + estimated_gas_cost;

    println!("\n💰 WALLET BALANCE CHECK:");
    println!(
        "  Current Balance:         {} wei ({} ETH)",
        balance,
        alloy::primitives::utils::format_ether(balance)
    );
    println!(
        "  Required For Mint + Gas: {} wei ({} ETH)",
        total_required,
        alloy::primitives::utils::format_ether(total_required)
    );
    if balance < total_required {
        println!(
            "  ❌ INSUFFICIENT FUNDS: Wallet needs at least {} ETH",
            alloy::primitives::utils::format_ether(total_required)
        );
    } else {
        println!(
            "  ✅ Funds sufficient for quantity {}",
            config.drop.quantity
        );
    }
    Ok(())
}
