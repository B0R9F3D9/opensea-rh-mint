use alloy::primitives::Address;
use serde::Deserialize;
use std::fs;
use std::path::Path;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub network: NetworkConfig,
    pub wallet: WalletConfig,
    pub drop: DropConfig,
    pub timing: TimingConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct NetworkConfig {
    pub chain_id: u64,
    pub sequencer_domain: String,
    pub sequencer_feed_ws: String,
    pub read_rpc_url: String,
    pub sequencer_signer_address: Address,
    pub l1_rpc_url: Option<String>,
    pub l1_sequencer_inbox: Option<Address>,
    pub selected_ingress_ip: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct WalletConfig {
    pub private_key: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct DropConfig {
    pub seadrop_address: Address,
    pub nft_contract: Address,
    pub fee_recipient: Address,
    pub quantity: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TimingConfig {
    pub target_timestamp: u64,
    pub submission_offset_ms: i64,
    pub spin_lead_time_ms: u64,
    pub gas_limit: u64,
    pub base_fee_multiplier: f64,
    #[serde(default)]
    pub max_priority_fee_per_gas: u64,
    #[serde(alias = "core_id", default = "default_primary_core")]
    pub primary_core_id: usize,
    #[serde(default = "default_fallback_core")]
    pub fallback_core_id: usize,
    pub enable_dual_fire: bool,
}

fn default_primary_core() -> usize {
    1
}

fn default_fallback_core() -> usize {
    2
}

impl Config {
    pub fn load<P: AsRef<Path>>(path: P) -> anyhow::Result<Self> {
        let content = fs::read_to_string(path.as_ref())
            .map_err(|e| anyhow::anyhow!("Failed to read config file {}: {e}", path.as_ref().display()))?;
        let mut config: Config = toml::from_str(&content)
            .map_err(|e| anyhow::anyhow!("Failed to parse TOML configuration: {e}"))?;

        // Priority: ROBINHOOD_PRIVATE_KEY environment variable overrides config file
        if let Ok(env_key) = std::env::var("ROBINHOOD_PRIVATE_KEY") {
            let trimmed = env_key.trim();
            if !trimmed.is_empty() {
                config.wallet.private_key = trimmed.to_string();
            }
        }

        // Normalize empty selected_ingress_ip string to None
        if let Some(ref ip) = config.network.selected_ingress_ip {
            let trimmed = ip.trim();
            if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("none") {
                config.network.selected_ingress_ip = None;
            } else {
                config.network.selected_ingress_ip = Some(trimmed.to_string());
            }
        }

        Ok(config)
    }
}
