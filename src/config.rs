use alloy::primitives::Address;
use serde::Deserialize;
use std::fs;
use std::net::{IpAddr, SocketAddr};
use std::path::Path;

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct Config {
    pub network: NetworkConfig,
    pub wallet: WalletConfig,
    pub drop: DropConfig,
    pub timing: TimingConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct NetworkConfig {
    pub chain_id: u64,
    pub sequencer_domain: String,
    pub sequencer_feed_ws: String,
    pub read_rpc_url: String,
    pub sequencer_signer_address: Address,
    pub l1_rpc_url: Option<String>,
    pub l1_sequencer_inbox: Option<Address>,
    pub selected_ingress_ip: Option<String>,
    /// Optional second, physically distinct Envoy ingress endpoint for Dual-Fire.
    /// Must be a different IP from `selected_ingress_ip` to be useful.
    #[serde(default)]
    pub fallback_ingress_ip: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct WalletConfig {
    pub private_key: String,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct DropConfig {
    pub seadrop_address: Address,
    pub nft_contract: Address,
    pub fee_recipient: Address,
    pub quantity: u64,
}

/// Phase-lock policy for the live Sequencer Feed block clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub(crate) enum PhaseMode {
    /// Disable the tracker entirely (static `submission_offset_ms` only).
    Off,
    /// Predict and log the phase-derived fire time, but keep the static offset.
    #[default]
    Report,
    /// Use the phase-derived fire time (clamped) when confidence is high.
    Adjust,
}

impl std::fmt::Display for PhaseMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PhaseMode::Off => f.write_str("off"),
            PhaseMode::Report => f.write_str("report"),
            PhaseMode::Adjust => f.write_str("adjust"),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct TimingConfig {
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

    /// Pre-stage the final `1..=prestage_lead_ms` milliseconds of the HTTP request.
    /// 0 disables last-byte pre-staging. Only applied to the pre-encrypted TLS 1.3
    /// fast path; the fallback socket always sends the full record in one shot.
    #[serde(default)]
    pub prestage_lead_ms: u64,

    /// Live feed phase-tracker policy (`off` | `report` | `adjust`).
    #[serde(default)]
    pub phase_mode: PhaseMode,

    /// Empirical constant for `t_fire = t_obs(last_block_before_T) + delta_edge`.
    /// `None` means "not calibrated": `phase_mode = "adjust"` refuses to move
    /// the shot until this is set from `calibration.json`.
    /// Negative values fire earlier. Absorbs feed latency, upstream one-way
    /// delay, and EC2 <-> sequencer clock skew in one number.
    #[serde(default)]
    pub phase_delta_edge_ms: Option<f64>,

    /// How long before the target second the phase estimate is frozen.
    #[serde(default = "default_phase_freeze_lead_ms")]
    pub phase_freeze_lead_ms: u64,

    /// Enable `SCHED_FIFO` on the two isolated firing workers (Linux only).
    #[serde(default = "default_true")]
    pub enable_sched_fifo: bool,

    /// `SCHED_FIFO` priority for firing workers (1..=99).
    #[serde(default = "default_sched_fifo_priority")]
    pub sched_fifo_priority: i32,
}

fn default_primary_core() -> usize {
    1
}

fn default_fallback_core() -> usize {
    2
}

fn default_phase_freeze_lead_ms() -> u64 {
    300
}

fn default_sched_fifo_priority() -> i32 {
    80
}

fn default_true() -> bool {
    true
}

/// Normalizes an ingress endpoint (`1.2.3.4`, `1.2.3.4:443`, `host:port`) into a
/// canonical `ip:port` form. Empty strings and `none` become `None`.
pub(crate) fn normalize_ingress_endpoint(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("none") {
        return None;
    }
    if let Ok(addr) = trimmed.parse::<SocketAddr>() {
        return Some(addr.to_string());
    }
    if let Ok(ip) = trimmed.parse::<IpAddr>() {
        return Some(format!("{ip}:443"));
    }
    Some(trimmed.to_string())
}

impl Config {
    pub(crate) fn load<P: AsRef<Path>>(path: P) -> anyhow::Result<Self> {
        let content = fs::read_to_string(path.as_ref()).map_err(|e| {
            anyhow::anyhow!(
                "Failed to read config file {}: {e}",
                path.as_ref().display()
            )
        })?;
        let mut config: Config = toml::from_str(&content)
            .map_err(|e| anyhow::anyhow!("Failed to parse TOML configuration: {e}"))?;

        // Priority: ROBINHOOD_PRIVATE_KEY environment variable overrides config file
        if let Ok(env_key) = std::env::var("ROBINHOOD_PRIVATE_KEY") {
            let trimmed = env_key.trim();
            if !trimmed.is_empty() {
                config.wallet.private_key = trimmed.to_string();
            }
        }

        // Normalize empty/`none` ingress pins to None and canonicalize `ip` -> `ip:443`
        config.network.selected_ingress_ip = config
            .network
            .selected_ingress_ip
            .as_deref()
            .and_then(normalize_ingress_endpoint);
        config.network.fallback_ingress_ip = config
            .network
            .fallback_ingress_ip
            .as_deref()
            .and_then(normalize_ingress_endpoint);

        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_ingress_endpoints() {
        assert_eq!(
            normalize_ingress_endpoint(" 3.141.111.43 "),
            Some("3.141.111.43:443".to_string())
        );
        assert_eq!(
            normalize_ingress_endpoint("3.141.111.43:8443"),
            Some("3.141.111.43:8443".to_string())
        );
        assert_eq!(normalize_ingress_endpoint("none"), None);
        assert_eq!(normalize_ingress_endpoint(""), None);
    }

    #[test]
    fn phase_mode_defaults_to_report() {
        assert_eq!(PhaseMode::default(), PhaseMode::Report);
    }

    #[test]
    fn checked_in_config_parses_with_safe_defaults() {
        let cfg: Config =
            toml::from_str(include_str!("../config.toml")).expect("shipped config.toml must parse");
        assert_eq!(cfg.timing.phase_mode, PhaseMode::Report);
        assert_eq!(cfg.timing.prestage_lead_ms, 0);
        assert!(cfg.timing.enable_sched_fifo);
        assert_eq!(cfg.network.fallback_ingress_ip.as_deref(), Some(""));
        assert!(cfg.timing.phase_delta_edge_ms.is_none());
    }
}
