//! x0xling CLI entry — clap parsing and startup preflight.

use clap::{Parser, Subcommand};
use x0xling::interactive::{self, InteractiveConfig};
use x0xling::net::autonomi::CliAutStore;
use x0xling::net::x0x::X0xClient;
use x0xling::persist::SavedState;
use x0xling::personality::corpus::CORPUS;
use x0xling::personality::engine::PersonalityEngine;
use x0xling::personality::telemetry::MachineAura;
use x0xling::state::xophi::Xophi;

#[derive(Parser)]
#[command(name = "x0xling", about = "x0phi the wandering zocksling — runs the GUI dashboard by default")]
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

fn load_xophi() -> Xophi {
    let mut xophi = Xophi::new(PersonalityEngine::new(CORPUS), MachineAura::gather());
    if let Some(saved) = SavedState::load() {
        xophi.latest_jobbie_addr = saved.latest_jobbie_addr;
        xophi.jobbie_count = saved.jobbie_count;
    }
    xophi
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    let json = cli.json;

    let client = match X0xClient::discover(cli.x0x_name.as_deref()) {
        Ok(client) => client,
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(1);
        }
    };

    let health = match client.health().await {
        Ok(health) if health.ok => health,
        Ok(_) => {
            eprintln!("x0xd is reachable but reports unhealthy.");
            std::process::exit(1);
        }
        Err(e) => {
            eprintln!("x0xd daemon not reachable: {e}\nStart it with: x0x start");
            std::process::exit(1);
        }
    };

    let agent = match client.agent_id().await {
        Ok(agent) => agent,
        Err(e) => {
            eprintln!("could not read agent identity: {e}");
            std::process::exit(1);
        }
    };

    if !json {
        eprintln!(
            "x0xd {} — agent {} — {} peers",
            health.version, agent.agent_id, health.peers
        );
    }

    if !json {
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
                if !json {
                    eprintln!("warning: {e}");
                }
                None
            }
        },
        Err(e) => {
            if !json {
                eprintln!("warning: {e}");
            }
            None
        }
    };

    let nmtb = match x0xling::nmtb::NmtbClient::connect(cli.devnet_manifest.as_deref()).await {
        Ok(nmtb) => Some(nmtb),
        Err(e) => {
            if !json {
                eprintln!("warning: NMTB unavailable ({e}); trail will use local head only");
            }
            None
        }
    };

    #[cfg(feature = "web")]
    let default_command = Commands::Gui { port: 8420 };
    #[cfg(not(feature = "web"))]
    let default_command = Commands::Tui;
    let command = cli.command.unwrap_or(default_command);
    let interactive_mode = matches!(command, Commands::Tui);
    #[cfg(feature = "web")]
    let interactive_mode = interactive_mode || matches!(command, Commands::Gui { .. });

    let mut warn_no_wallet = false;
    if interactive_mode
        && let Some(store) = &store
        && store.has_wallet().await.is_none()
    {
        warn_no_wallet = true;
    }

    let result = match command {
        Commands::Tui => {
            interactive::run(InteractiveConfig {
                client,
                own_agent_id: agent.agent_id,
                xophi: load_xophi(),
                store,
                nmtb: nmtb.clone(),
                warn_no_wallet,
            })
            .await
        }
        #[cfg(feature = "web")]
        Commands::Gui { port } => {
            x0xling::web::run(x0xling::web::WebConfig {
                interactive: InteractiveConfig {
                    client,
                    own_agent_id: agent.agent_id,
                    xophi: load_xophi(),
                    store,
                    nmtb: nmtb.clone(),
                    warn_no_wallet,
                },
                port,
            })
            .await
        }
        Commands::Status => x0xling::commands::status(&client, json).await,
        Commands::Lure { bait } => {
            x0xling::commands::lure(&client, &agent.agent_id, &bait, json).await
        }
        Commands::Chat { message } => {
            x0xling::commands::chat(&client, &agent.agent_id, &message, json).await
        }
        Commands::Feed { snack } => {
            x0xling::commands::feed(&client, &agent.agent_id, &snack, json).await
        }
        Commands::Trail { address, discover } => {
            x0xling::commands::trail(
                Some(&client),
                store.as_ref(),
                nmtb.as_ref(),
                address,
                discover,
                json,
            )
            .await
        }
    };

    if let Err(e) = result {
        eprintln!("{e}");
        std::process::exit(1);
    }
}
