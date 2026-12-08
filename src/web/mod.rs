//! Local web dashboard.
//!
//! Axum serves the embedded frontend and a WebSocket feed of `AppCore`
//! snapshots. All mutation goes through `AppCommand`, exactly like the TUI.
//!
//! # MetaMask / external-signer integration (future)
//!
//! **Feasibility: confirmed.** Autonomi's `antd` daemon supports a two-phase
//! upload flow designed for browser wallets:
//!
//! 1. `POST /v1/data/prepare` → returns `payment_type`, amounts, contract
//!    addresses (`payment_vault_address`, `payment_token_address`), and
//!    `rpc_url` (Arbitrum One on mainnet).
//! 2. Browser signs via MetaMask / ethers.js:
//!    - wave_batch: `payForQuotes()` on the payment vault
//!    - merkle: `payForMerkleTree2()` per batch entry
//! 3. `POST /v1/upload/finalize` with tx hashes → upload completes.
//!
//! **What x0xling needs to add:**
//! - `antd` running locally (currently only `ant` CLI via `CliAutStore`).
//! - A new `AntdStore` implementing `AutStore` over `antd`'s REST API.
//! - ethers.js (~150KB) in the frontend for MetaMask `BrowserProvider`.
//! - Frontend wallet-connect flow + transaction signing UI.
//! - A split upload path: prepare → sign in browser → finalize.
//!
//! **Current state:** cost estimates work without a wallet (`ant file cost`).
//! When `SECRET_KEY` is unset, feed buttons are disabled and the UI shows
//! guidance. The grayed-out "Connect MetaMask" button is a placeholder for
//! the future integration. See the [external-signer guide][ext] for the
//! full REST protocol.
//!
//! [ext]: https://docs.autonomi.com/developers/sdk/how-to-guides/use-external-signers-for-upload-payments

pub mod assets;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::{
    Json, Router,
    extract::{
        Query, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tokio::time::{MissedTickBehavior, interval};
use tower_http::cors::{Any, CorsLayer};

use crate::app::{
    AppCommand, AppCore, CommandResult, InteractiveConfig, fold_hex_to_2d, fold_hex_to_2d_hex,
};
use crate::jobbie::{self, Jobbie};
use crate::net::autonomi::CliAutStore;

pub type SharedCore = Arc<Mutex<AppCore>>;

pub struct WebConfig {
    pub interactive: InteractiveConfig,
    pub port: u16,
}

pub async fn run(config: WebConfig) -> Result<(), String> {
    let core = Arc::new(Mutex::new(AppCore::boot(config.interactive).await));
    AppCore::spawn_producers(core.clone()).await;

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);
    let app = Router::new()
        .route("/", get(assets::index))
        .route("/static/{*path}", get(assets::static_asset))
        .route("/ws", get(ws_handler))
        .route("/api/state", get(api_state))
        .route("/api/chat", post(api_chat))
        .route("/api/feed", post(api_feed))
        .route("/api/lure", post(api_lure))
        .route("/api/trail", get(api_trail))
        .route("/api/cost", get(api_cost))
        .layer(cors)
        .with_state(core.clone());

    let addr = SocketAddr::from(([127, 0, 0, 1], config.port));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| format!("cannot bind http://{addr}: {e}"))?;
    let url = format!("http://{addr}");
    eprintln!("x0phi dashboard: {url}");
    if let Err(e) = open::that_detached(&url) {
        eprintln!("note: could not open browser automatically: {e}");
    }
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal(core))
        .await
        .map_err(|e| format!("web server failed: {e}"))
}

async fn shutdown_signal(core: SharedCore) {
    let _ = tokio::signal::ctrl_c().await;
    core.lock().await.quit = true;
}

async fn api_state(State(core): State<SharedCore>) -> Json<Value> {
    let snapshot = core.lock().await.state_snapshot();
    Json(serde_json::to_value(snapshot).unwrap_or_else(|_| json!({})))
}

#[derive(Deserialize)]
struct ChatRequest {
    text: String,
}

#[derive(Deserialize)]
struct FeedRequest {
    snack: String,
}

#[derive(Deserialize)]
struct LureRequest {
    bait: String,
}

fn error_response(status: StatusCode, message: impl Into<String>) -> Response {
    (
        status,
        Json(json!({ "ok": false, "error": message.into() })),
    )
        .into_response()
}

async fn api_chat(State(core): State<SharedCore>, Json(request): Json<ChatRequest>) -> Response {
    let mut core = core.lock().await;
    match core.execute(AppCommand::Chat { text: request.text }).await {
        Ok(CommandResult::Chat { reply }) => Json(json!({ "reply": reply })).into_response(),
        Ok(_) => error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "unexpected command result",
        ),
        Err(e) => error_response(StatusCode::CONFLICT, e),
    }
}

async fn api_feed(State(core): State<SharedCore>, Json(request): Json<FeedRequest>) -> Response {
    let reaction = {
        let mut guard = core.lock().await;
        match guard
            .execute(AppCommand::Feed {
                snack: request.snack,
            })
            .await
        {
            Ok(CommandResult::Feed { reaction }) => reaction,
            Ok(_) => {
                return error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "unexpected command result",
                );
            }
            Err(e) => return error_response(StatusCode::CONFLICT, e),
        }
    };
    let cost = cost_estimate(&core).await;
    Json(json!({ "reaction": reaction, "cost_estimate": cost })).into_response()
}

async fn api_lure(State(core): State<SharedCore>, Json(request): Json<LureRequest>) -> Response {
    let mut core = core.lock().await;
    match core.execute(AppCommand::Lure { bait: request.bait }).await {
        Ok(CommandResult::Lure { .. }) => Json(json!({ "ok": true })).into_response(),
        Ok(_) => error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "unexpected command result",
        ),
        Err(e) => error_response(StatusCode::CONFLICT, e),
    }
}

#[derive(Deserialize)]
struct TrailQuery {
    address: Option<String>,
}

#[derive(Serialize)]
struct TrailXophi {
    agent_id: String,
    coords: Option<[f64; 2]>,
    hex_coords: Option<[String; 2]>,
}

#[derive(Serialize)]
struct TrailJobbie {
    address: String,
    coords: Option<[f64; 2]>,
    hex_coords: Option<[String; 2]>,
    number: u32,
    snack: String,
    tale_preview: String,
    feeder: String,
    timestamp: String,
    previous_addresses: Vec<String>,
    slot_number: Option<u64>,
}

#[derive(Serialize)]
struct TrailResponse {
    jobbies: Vec<TrailJobbie>,
    xophi: TrailXophi,
    error: Option<String>,
}

fn trail_jobbie(address: String, jobbie: Jobbie) -> TrailJobbie {
    let coords = fold_hex_to_2d(&address);
    let hex_coords = fold_hex_to_2d_hex(&address);
    TrailJobbie {
        address,
        coords,
        hex_coords,
        number: jobbie.jobbie_number,
        snack: jobbie.snack,
        tale_preview: jobbie.digestion_tale.chars().take(100).collect(),
        feeder: jobbie.feeder_agent_id,
        timestamp: jobbie.timestamp,
        previous_addresses: jobbie.previous_jobbies,
        slot_number: jobbie.slot_number,
    }
}

async fn api_trail(
    State(core): State<SharedCore>,
    Query(query): Query<TrailQuery>,
) -> Json<TrailResponse> {
    let (store, nmtb, mut address, xophi) = {
        let guard = core.lock().await;
        let address = query
            .address
            .filter(|a| !a.trim().is_empty())
            .or_else(|| guard.xophi.latest_jobbie_addr.clone());
        let snapshot = guard.state_snapshot();
        let host_agent_id = snapshot
            .host_agent
            .unwrap_or_else(|| guard.own_agent_id.clone());
        (
            guard.store.clone(),
            guard.nmtb.clone(),
            address,
            TrailXophi {
                agent_id: host_agent_id,
                coords: snapshot.xophi_coords,
                hex_coords: snapshot.xophi_hex_coords,
            },
        )
    };

    if address.is_none()
        && let (Some(nmtb), Some(store)) = (&nmtb, &store)
    {
        address = nmtb
            .discover_trail_heads(store, None)
            .await
            .ok()
            .and_then(|heads| heads.into_iter().max_by_key(|(slot, _, _)| *slot))
            .map(|(_, address, _)| address);
    }

    let Some(address) = address else {
        return Json(TrailResponse {
            jobbies: Vec::new(),
            xophi,
            error: Some("no jobbie address known yet".into()),
        });
    };
    let Some(store) = store else {
        return Json(TrailResponse {
            jobbies: Vec::new(),
            xophi,
            error: Some("Autonomi is unavailable (ant CLI not found)".into()),
        });
    };

    match jobbie::fetch_trail(&store, &address).await {
        Ok(trail) => Json(TrailResponse {
            jobbies: trail
                .into_iter()
                .map(|(address, jobbie)| trail_jobbie(address, jobbie))
                .collect(),
            xophi,
            error: None,
        }),
        Err(e) => Json(TrailResponse {
            jobbies: Vec::new(),
            xophi,
            error: Some(e),
        }),
    }
}

async fn cost_estimate(core: &SharedCore) -> Value {
    let store: Option<CliAutStore> = core.lock().await.store.clone();
    let Some(store) = store else {
        return json!({
            "available": false,
            "reason": "Autonomi not configured",
        });
    };

    // Representative 2KB jobbie-shaped payload. `ant file cost` is a free
    // network query and does not need a configured wallet.
    let representative = json!({
        "version": 2,
        "timestamp": chrono::Utc::now().to_rfc3339(),
        "feeder_agent_id": "0".repeat(64),
        "machine_aura": {},
        "snack": "cookie",
        "digestion_tale": "x".repeat(1600),
        "previous_jobbies": [],
        "jobbie_number": 1,
    });
    let path: PathBuf =
        std::env::temp_dir().join(format!("x0xling-cost-{}.json", uuid::Uuid::new_v4()));
    let payload = serde_json::to_vec_pretty(&representative).unwrap_or_default();
    if let Err(e) = tokio::fs::write(&path, payload).await {
        return json!({ "available": false, "reason": format!("temp write failed: {e}") });
    }
    let result = store.cost(&path).await;
    let _ = tokio::fs::remove_file(&path).await;

    match result {
        Ok(cost) => json!({
            "available": true,
            "storage_cost": cost.storage_cost,
            "gas_cost": cost.gas_cost,
            "total_cost": cost.total_cost,
            "estimated_ant": cost.total_cost.clone().or(cost.storage_cost.clone()),
            "estimated_gas": cost.gas_cost,
            "chunk_count": cost.chunk_count,
            "note": "Estimated for a representative ~2KB jobbie; final cost depends on tale and machine aura.",
        }),
        Err(e) => json!({ "available": false, "reason": e.to_string() }),
    }
}

async fn api_cost(State(core): State<SharedCore>) -> Json<Value> {
    Json(cost_estimate(&core).await)
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WebCommand {
    Chat { text: String },
    Feed { snack: String },
    Lure { bait: String },
    Trail { address: Option<String> },
    Status,
    Quit,
}

impl From<WebCommand> for AppCommand {
    fn from(command: WebCommand) -> Self {
        match command {
            WebCommand::Chat { text } => Self::Chat { text },
            WebCommand::Feed { snack } => Self::Feed { snack },
            WebCommand::Lure { bait } => Self::Lure { bait },
            WebCommand::Trail { address } => Self::Trail { address },
            WebCommand::Status => Self::Status,
            WebCommand::Quit => Self::Quit,
        }
    }
}

async fn send_json(socket: &mut futures_util::stream::SplitSink<WebSocket, Message>, value: Value) {
    if let Ok(text) = serde_json::to_string(&value) {
        let _ = socket.send(Message::Text(text.into())).await;
    }
}

async fn snapshot_value(core: &SharedCore) -> Value {
    let snapshot = core.lock().await.state_snapshot();
    json!({ "type": "snapshot", "snapshot": snapshot })
}

async fn ws_handler(ws: WebSocketUpgrade, State(core): State<SharedCore>) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_socket(socket, core))
}

async fn handle_socket(socket: WebSocket, core: SharedCore) {
    let (mut sink, mut stream) = socket.split();
    let mut notifications = core.lock().await.subscribe();

    send_json(&mut sink, snapshot_value(&core).await).await;

    let mut dirty = false;
    let mut ticker = interval(Duration::from_millis(50));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = ticker.tick() => {
                if dirty {
                    dirty = false;
                    if sink
                        .send(Message::Text(
                            serde_json::to_string(&snapshot_value(&core).await)
                                .unwrap_or_else(|_| "{}".into())
                                .into(),
                        ))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
            notification = notifications.recv() => {
                match notification {
                    Ok(()) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        dirty = true;
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
            incoming = stream.next() => {
                match incoming {
                    Some(Ok(Message::Text(text))) => {
                        match serde_json::from_str::<WebCommand>(&text) {
                            Ok(command) => {
                                let is_quit = matches!(command, WebCommand::Quit);
                                let mut guard = core.lock().await;
                                let result = guard.execute(command.into()).await;
                                drop(guard);
                                match result {
                                    Ok(result) => {
                                        send_json(
                                            &mut sink,
                                            json!({ "type": "command_result", "result": result }),
                                        )
                                        .await;
                                    }
                                    Err(e) => {
                                        send_json(
                                            &mut sink,
                                            json!({ "type": "error", "message": e }),
                                        )
                                        .await;
                                    }
                                }
                                dirty = true;
                                if is_quit {
                                    break;
                                }
                            }
                            Err(e) => {
                                send_json(
                                    &mut sink,
                                    json!({ "type": "error", "message": format!("bad command: {e}") }),
                                )
                                .await;
                            }
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(_)) => {}
                    Some(Err(_)) => break,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::personality::corpus::CORPUS;
    use crate::personality::engine::PersonalityEngine;
    use crate::personality::telemetry::MachineAura;

    #[test]
    fn web_commands_map_to_app_commands() {
        assert!(matches!(
            AppCommand::from(WebCommand::Chat { text: "hi".into() }),
            AppCommand::Chat { text } if text == "hi"
        ));
        assert!(matches!(
            AppCommand::from(WebCommand::Status),
            AppCommand::Status
        ));
    }

    #[test]
    fn trail_jobbie_carries_address_and_fold() {
        let jobbie = Jobbie::new(
            "f",
            MachineAura::gather(),
            "pizza",
            &"t".repeat(180),
            vec!["ab".repeat(32)],
            7,
            Some(9),
        );
        let address = "11".repeat(32);
        let item = trail_jobbie(address.clone(), jobbie);
        assert_eq!(item.address, address);
        assert_eq!(item.number, 7);
        assert_eq!(item.snack, "pizza");
        assert_eq!(item.tale_preview.chars().count(), 100);
        assert_eq!(item.previous_addresses, vec!["ab".repeat(32)]);
        assert_eq!(item.slot_number, Some(9));
        assert!(item.hex_coords.is_some());
        let hc = item.hex_coords.unwrap();
        assert_eq!(hc[0].len(), 32);
        assert_eq!(hc[1].len(), 32);
    }

    #[test]
    fn web_command_json_shape_is_stable() {
        let command: WebCommand =
            serde_json::from_str(r#"{"type":"feed","snack":"cookie"}"#).unwrap();
        assert!(matches!(command, WebCommand::Feed { snack } if snack == "cookie"));
    }

    #[test]
    fn personality_engine_is_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<PersonalityEngine>();
        let _ = PersonalityEngine::with_seed(CORPUS, 1);
    }
}
