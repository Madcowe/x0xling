//! x0xling CLI entry — clap parsing and startup preflight.

use clap::{Parser, Subcommand};
use x0xling::interactive::{self, InteractiveConfig};
use x0xling::net::autonomi::{CliAutStore, NetworkConfig, network_fingerprint};
use x0xling::net::x0x::X0xClient;
use x0xling::persist::SavedState;
use x0xling::personality::corpus::CORPUS;
use x0xling::personality::engine::PersonalityEngine;
use x0xling::personality::telemetry::MachineAura;
use x0xling::state::xophi::Xophi;

#[derive(Parser)]
#[command(
    name = "x0xling",
    about = "x0phi the wandering zocksling — runs the GUI dashboard by default"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,

    /// Target a named x0x instance
    #[arg(long)]
    x0x_name: Option<String>,

    /// Path to Autonomi devnet manifest JSON (local testing)
    #[arg(long)]
    devnet_manifest: Option<std::path::PathBuf>,

    /// JSON output for all subcommands
    #[arg(long, global = true)]
    json: bool,
}

#[derive(Subcommand)]
enum Commands {
    /// Start the terminal UI
    Tui,
    /// Start the local GUI dashboard
    #[cfg(feature = "web")]
    Gui {
        /// Local TCP port for the dashboard
        #[arg(long, default_value_t = 8420)]
        port: u16,
    },
    /// Show x0phi's current status
    Status,
    /// Broadcast a lure to tempt x0phi
    Lure { bait: String },
    /// Chat with x0phi (only works if she's visiting your peer)
    Chat { message: String },
    /// Feed x0phi a snack (triggers digestion → jobbie)
    Feed { snack: String },
    /// Inspect x0phi's jobbie trail on Autonomi
    Trail {
        /// Autonomi address to start from (default: latest known)
        address: Option<String>,
        /// Force NMTB discovery of all lineages
        #[arg(long)]
        discover: bool,
    },
}

fn load_xophi(network: &NetworkConfig) -> Xophi {
    let mut xophi = Xophi::new(PersonalityEngine::new(CORPUS), MachineAura::gather());
    let fingerprint = network_fingerprint(network);
    if let Some(saved) = SavedState::load()
        && saved.network_id.as_deref() == Some(fingerprint.as_str())
    {
        xophi.latest_jobbie_addr = saved.latest_jobbie_addr;
        xophi.jobbie_count = saved.jobbie_count;
    }
    xophi
}

struct Preflight {
    client: X0xClient,
    agent_id: String,
    store: Option<CliAutStore>,
}

/// Common startup checks. Any failure is fatal for non-GUI commands; the GUI
/// catches it and enters setup mode instead.
async fn preflight(cli: &Cli) -> Result<Preflight, String> {
    let client = X0xClient::discover(cli.x0x_name.as_deref()).map_err(|e| e.to_string())?;

    let health = match client.health().await {
        Ok(health) if health.ok => health,
        Ok(_) => return Err("x0xd is reachable but reports unhealthy.".to_string()),
        Err(e) => {
            return Err(format!(
                "x0xd daemon not reachable: {e}\nStart it with: x0x start"
            ));
        }
    };

    let agent = client
        .agent_id()
        .await
        .map_err(|e| format!("could not read agent identity: {e}"))?;

    if !cli.json {
        eprintln!(
            "x0xd {} — agent {} — {} peers",
            health.version, agent.agent_id, health.peers
        );
        if let Some(manifest) = &cli.devnet_manifest {
            eprintln!("⚠ devnet mode: {}", manifest.display());
        }
    }

    // Non-fatal: Autonomi storage may be unavailable.
    let network = x0xling::net::autonomi::NetworkConfig {
        devnet_manifest: cli.devnet_manifest.clone(),
    };
    let store = match CliAutStore::discover_with(network) {
        Ok(store) => match store.verify().await {
            Ok(_) => Some(store),
            Err(e) => {
                if !cli.json {
                    eprintln!("warning: {e}");
                }
                None
            }
        },
        Err(e) => {
            if !cli.json {
                eprintln!("warning: {e}");
            }
            None
        }
    };

    Ok(Preflight {
        client,
        agent_id: agent.agent_id,
        store,
    })
}

async fn build_interactive(preflight: Preflight, cli: &Cli) -> InteractiveConfig {
    let mut warn_no_wallet = false;
    if let Some(store) = &preflight.store
        && store.has_wallet().await.is_none()
    {
        warn_no_wallet = true;
    }
    let network = NetworkConfig {
        devnet_manifest: cli.devnet_manifest.clone(),
    };
    InteractiveConfig {
        client: preflight.client,
        own_agent_id: preflight.agent_id,
        xophi: load_xophi(&network),
        store: preflight.store,
        devnet_manifest: cli.devnet_manifest.clone(),
        warn_no_wallet,
    }
}

async fn try_full_boot(cli: &Cli) -> Result<InteractiveConfig, String> {
    let preflight = preflight(cli).await?;
    Ok(build_interactive(preflight, cli).await)
}

fn exit_with_error(error: impl std::fmt::Display, json_output: bool) -> ! {
    let error = error.to_string();
    if json_output {
        println!("{}", serde_json::json!({ "ok": false, "error": error }));
    } else {
        eprintln!("{error}");
    }
    std::process::exit(1);
}

#[tokio::main]
async fn main() {
    let mut cli = Cli::parse();
    let json = cli.json;

    #[cfg(feature = "web")]
    let default_command = Commands::Gui { port: 8420 };
    #[cfg(not(feature = "web"))]
    let default_command = Commands::Tui;
    let command = cli.command.take().unwrap_or(default_command);

    #[cfg(feature = "web")]
    if let Commands::Gui { port } = &command {
        let port = *port;
        let result = match try_full_boot(&cli).await {
            Ok(config) => {
                x0xling::web::run(x0xling::web::WebConfig {
                    interactive: config,
                    port,
                    x0x_name: cli.x0x_name.clone(),
                    network: x0xling::net::autonomi::NetworkConfig {
                        devnet_manifest: cli.devnet_manifest.clone(),
                    },
                })
                .await
            }
            Err(_) => {
                x0xling::web::run_setup(x0xling::web::WebSetupConfig {
                    port,
                    x0x_name: cli.x0x_name.clone(),
                    devnet_manifest: cli.devnet_manifest.clone(),
                })
                .await
            }
        };
        if let Err(e) = result {
            exit_with_error(&e, json);
        }
        return;
    }

    let preflight = match preflight(&cli).await {
        Ok(preflight) => preflight,
        Err(e) => exit_with_error(&e, json),
    };

    let result = match command {
        Commands::Tui => {
            let config = build_interactive(preflight, &cli).await;
            interactive::run(config).await
        }
        #[cfg(feature = "web")]
        Commands::Gui { .. } => unreachable!("GUI handled before preflight"),
        Commands::Status => x0xling::commands::status(&preflight.client, json).await,
        Commands::Lure { bait } => {
            x0xling::commands::lure(&preflight.client, &preflight.agent_id, &bait, json).await
        }
        Commands::Chat { message } => {
            x0xling::commands::chat(&preflight.client, &preflight.agent_id, &message, json).await
        }
        Commands::Feed { snack } => {
            x0xling::commands::feed(&preflight.client, &preflight.agent_id, &snack, json).await
        }
        Commands::Trail { address, discover } => {
            let nmtb = if discover {
                x0xling::nmtb::NmtbClient::connect(cli.devnet_manifest.as_deref())
                    .await
                    .ok()
            } else {
                None
            };
            x0xling::commands::trail(
                Some(&preflight.client),
                preflight.store.as_ref(),
                nmtb.as_ref(),
                address,
                discover,
                json,
            )
            .await
        }
    };

    if let Err(e) = result {
        exit_with_error(&e, json);
    }
}
