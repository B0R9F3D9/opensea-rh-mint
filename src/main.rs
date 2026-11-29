mod benchmark;
mod calibrate;
mod config;
mod contracts;
mod race;
mod recon;
mod runtime;
mod signer;
mod transport;

use alloy::primitives::Address;
use clap::{Parser, Subcommand};
use std::path::PathBuf;
use std::str::FromStr;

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

    /// Verify Sequencer signer authorization on Ethereum L1 `SequencerInbox` (Milestone 1 Anchoring)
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
        .map_err(|_| anyhow::anyhow!("failed to install the rustls ring crypto provider"))?;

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
            race::run(&config).await?;
        }
    }

    Ok(())
}
