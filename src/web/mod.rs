//! Local web dashboard.
//!
//! Axum serves the embedded frontend and a WebSocket feed of `AppCore`
//! snapshots. All mutation goes through `AppCommand`, exactly like the TUI.
//!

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
use tokio::sync::{Mutex, broadcast};
use tokio::time::{MissedTickBehavior, interval};

use crate::app::{
    AppCommand, AppCore, CommandResult, InteractiveConfig, fold_hex_to_2d, fold_hex_to_2d_hex,
};
use crate::deps::{self, DepsStatus};
use crate::jobbie::{self, Jobbie};
use crate::net::autonomi::{CliAutStore, NetworkConfig, network_fingerprint};
use crate::net::x0x::X0xClient;
use crate::persist::SavedState;
use crate::personality::corpus::CORPUS;
use crate::personality::engine::PersonalityEngine;
use crate::personality::telemetry::MachineAura;
use crate::state::xophi::Xophi;

pub type LiveCore = Arc<Mutex<AppCore>>;
pub type SharedCore = Arc<AppState>;

/// Shared web state. `core` is `None` while the app is in setup mode.
pub struct AppState {
    pub core: Mutex<Option<LiveCore>>,
    pub deps: Mutex<DepsStatus>,
    pub x0x_name: Option<String>,
    pub network: NetworkConfig,
    pub notify: broadcast::Sender<()>,
    pub http: reqwest::Client,
    pub booting: Mutex<()>,
    pub(crate) pointer_cache: Mutex<std::collections::HashMap<String, Option<DatamapChunk>>>,
}

pub struct WebConfig {
    pub interactive: InteractiveConfig,
    pub port: u16,
    pub x0x_name: Option<String>,
    pub network: NetworkConfig,
}

pub struct WebSetupConfig {
    pub port: u16,
    pub x0x_name: Option<String>,
    pub devnet_manifest: Option<PathBuf>,
}

fn router(state: SharedCore) -> Router {
    Router::new()
        .route("/", get(assets::index))
        .route("/static/{*path}", get(assets::static_asset))
        .route("/ws", get(ws_handler))
        .route("/api/state", get(api_state))
        .route("/api/chat", post(api_chat))
        .route("/api/feed", post(api_feed))
        .route("/api/lure", post(api_lure))
        .route("/api/trail", get(api_trail))
        .route("/api/trail/datamap", get(api_trail_datamap))
        .route("/api/cost", get(api_cost))
        .route("/api/deps", get(api_deps))
        .route("/api/deps/install-x0x", post(api_install_x0x))
        .route("/api/deps/install-ant", post(api_install_ant))
        .route("/api/deps/start-x0xd", post(api_start_x0xd))
        .route("/api/deps/go-live", post(api_go_live))
        .with_state(state)
}

pub async fn run(config: WebConfig) -> Result<(), String> {
    let core = Arc::new(Mutex::new(AppCore::boot(config.interactive).await));
    AppCore::spawn_producers(core.clone()).await;
    let deps = deps::check_all(config.x0x_name.as_deref(), &config.network).await;
    let (notify, _) = broadcast::channel(64);
    let state = Arc::new(AppState {
        core: Mutex::new(Some(core)),
        deps: Mutex::new(deps),
        x0x_name: config.x0x_name,
        network: config.network,
        notify,
        http: reqwest::Client::new(),
        booting: Mutex::new(()),
        pointer_cache: Mutex::new(std::collections::HashMap::new()),
    });
    serve(state, config.port).await
}

/// Boot the web server without `AppCore`; the frontend drives setup.
pub async fn run_setup(config: WebSetupConfig) -> Result<(), String> {
    let network = NetworkConfig {
        devnet_manifest: config.devnet_manifest,
    };
    let deps = deps::check_all(config.x0x_name.as_deref(), &network).await;
    let (notify, _) = broadcast::channel(64);
    let state = Arc::new(AppState {
        core: Mutex::new(None),
        deps: Mutex::new(deps),
        x0x_name: config.x0x_name,
        network,
        notify,
        http: reqwest::Client::new(),
        booting: Mutex::new(()),
        pointer_cache: Mutex::new(std::collections::HashMap::new()),
    });
    serve(state, config.port).await
}

async fn serve(state: SharedCore, port: u16) -> Result<(), String> {
    let app = router(state.clone());
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| format!("cannot bind http://{addr}: {e}"))?;
    let url = format!("http://{addr}");
    eprintln!("x0phi dashboard: {url}");
    if let Err(e) = open::that_detached(&url) {
        eprintln!("note: could not open browser automatically: {e}");
    }
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal(state))
        .await
        .map_err(|e| format!("web server failed: {e}"))
}

async fn shutdown_signal(state: SharedCore) {
    let _ = tokio::signal::ctrl_c().await;
    if let Some(core) = state.core.lock().await.as_ref() {
        core.lock().await.quit = true;
    }
}

async fn current_core(state: &SharedCore) -> Option<LiveCore> {
    state.core.lock().await.as_ref().cloned()
}

async fn api_state(State(state): State<SharedCore>) -> Response {
    let Some(core) = current_core(&state).await else {
        return error_response(StatusCode::SERVICE_UNAVAILABLE, "Setup in progress");
    };
    let snapshot = core.lock().await.state_snapshot();
    Json(serde_json::to_value(snapshot).unwrap_or_else(|_| json!({}))).into_response()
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

async fn api_chat(State(state): State<SharedCore>, Json(request): Json<ChatRequest>) -> Response {
    let Some(core) = current_core(&state).await else {
        return error_response(StatusCode::SERVICE_UNAVAILABLE, "Setup in progress");
    };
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

async fn api_feed(State(state): State<SharedCore>, Json(request): Json<FeedRequest>) -> Response {
    let Some(core) = current_core(&state).await else {
        return error_response(StatusCode::SERVICE_UNAVAILABLE, "Setup in progress");
    };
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
    let cost = cost_estimate(&state).await;
    Json(json!({ "reaction": reaction, "cost_estimate": cost })).into_response()
}

async fn api_lure(State(state): State<SharedCore>, Json(request): Json<LureRequest>) -> Response {
    let Some(core) = current_core(&state).await else {
        return error_response(StatusCode::SERVICE_UNAVAILABLE, "Setup in progress");
    };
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

#[derive(Clone, Serialize)]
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
}

/// One constituent chunk of a jobbie's underlying data.
#[derive(Serialize, Clone)]
pub(crate) struct DatamapChunk {
    address: String,
    coords: Option<[f64; 2]>,
    hex_coords: Option<[String; 2]>,
}

#[derive(Serialize)]
struct DatamapResponse {
    /// Content chunk addresses (the actual data pieces).
    content: Vec<DatamapChunk>,
    /// Intermediate datamap chunk addresses (non-empty only for large files).
    datamap_chunks: Vec<DatamapChunk>,
    /// NMTB pointer that names this jobbie, if found in the slot index.
    pointer: Option<DatamapChunk>,
}

#[derive(Deserialize)]
struct DatamapQuery {
    address: String,
}

fn datamap_chunk(address: &xor_name::XorName) -> DatamapChunk {
    let address = format!("{address:x}");
    let coords = fold_hex_to_2d(&address);
    let hex_coords = fold_hex_to_2d_hex(&address);
    DatamapChunk {
        address,
        coords,
        hex_coords,
    }
}
fn pointer_chunk(address: [u8; 32]) -> DatamapChunk {
    let address = hex::encode(address);
    let coords = fold_hex_to_2d(&address);
    let hex_coords = fold_hex_to_2d_hex(&address);
    DatamapChunk {
        address,
        coords,
        hex_coords,
    }
}

/// Find the NMTB slot whose pointer targets `content_address`, if any.
async fn find_pointer(
    state: &AppState,
    nmtb: &crate::nmtb::NmtbClient,
    frontier: Option<u64>,
    content_address: &str,
) -> Option<DatamapChunk> {
    if let Some(cached) = state
        .pointer_cache
        .lock()
        .await
        .get(content_address)
        .cloned()
    {
        return cached;
    }
    let frontier = match frontier.filter(|frontier| *frontier > 0) {
        Some(frontier) => frontier,
        None => match nmtb.find_frontier(None).await {
            Ok(frontier) if frontier > 0 => frontier,
            _ => {
                state
                    .pointer_cache
                    .lock()
                    .await
                    .insert(content_address.to_string(), None);
                return None;
            }
        },
    };
    let mut pointer = None;
    if let Ok(slots) = nmtb.read_slots(0..frontier).await {
        if let Some((slot, _)) = slots
            .into_iter()
            .find(|(_, target)| target == content_address)
        {
            pointer = crate::nmtb::pointer_address_for_slot(slot)
                .ok()
                .map(pointer_chunk);
        }
    }
    state
        .pointer_cache
        .lock()
        .await
        .insert(content_address.to_string(), pointer.clone());
    pointer
}

async fn api_trail_datamap(
    State(state): State<SharedCore>,
    Query(query): Query<DatamapQuery>,
) -> Response {
    let Some(core) = current_core(&state).await else {
        return error_response(StatusCode::SERVICE_UNAVAILABLE, "Setup in progress");
    };
    let (nmtb, frontier) = {
        let guard = core.lock().await;
        let Some(nmtb) = guard.nmtb.get().cloned() else {
            return error_response(StatusCode::SERVICE_UNAVAILABLE, "Network not connected");
        };
        (nmtb, guard.nmtb_frontier)
    };
    let address = match ant_datamap::parse_address(&query.address) {
        Ok(address) => address,
        Err(e) => return error_response(StatusCode::BAD_REQUEST, format!("{e:#}")),
    };
    let chunk = match nmtb.client().chunk_get(&address.0).await {
        Ok(Some(chunk)) => chunk,
        Ok(None) => return error_response(StatusCode::NOT_FOUND, "Datamap chunk not found"),
        Err(e) => {
            return error_response(
                StatusCode::BAD_GATEWAY,
                format!("fetching datamap chunk failed: {e:#}"),
            );
        }
    };
    let datamap = match ant_datamap::parse_datamap(&chunk.content) {
        Ok(datamap) => datamap,
        Err(e) => {
            return error_response(StatusCode::UNPROCESSABLE_ENTITY, format!("{e:#}"));
        }
    };
    let addresses = match ant_datamap::resolve_without_network(datamap) {
        Ok(addresses) => addresses,
        Err(_) => {
            return Json(json!({
                "error": "Datamap too large to resolve offline",
                "content": [],
                "datamap_chunks": [],
                "pointer": null,
            }))
            .into_response();
        }
    };
    let pointer = find_pointer(&state, &nmtb, frontier, &query.address).await;
    Json(DatamapResponse {
        content: addresses.content.iter().map(datamap_chunk).collect(),
        datamap_chunks: addresses.datamap_chunks.iter().map(datamap_chunk).collect(),
        pointer,
    })
    .into_response()
}
#[derive(Serialize)]
struct TrailResponse {
    jobbies: Vec<TrailJobbie>,
    xophi: TrailXophi,
    error: Option<String>,
    /// True when the trail index is still connecting or being searched.
    checking: bool,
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
    }
}

async fn api_trail(State(state): State<SharedCore>, Query(query): Query<TrailQuery>) -> Response {
    let Some(core) = current_core(&state).await else {
        return error_response(StatusCode::SERVICE_UNAVAILABLE, "Setup in progress");
    };
    let (store, address, nmtb_heads, nmtb_connecting, explicit_address, xophi) = {
        let guard = core.lock().await;
        let explicit_address = query
            .address
            .as_deref()
            .is_some_and(|a| !a.trim().is_empty());
        let explicit = query.address.filter(|a| !a.trim().is_empty());
        let address = explicit
            .clone()
            .or_else(|| guard.xophi.latest_jobbie_addr.clone())
            .or_else(|| guard.nmtb_trail_head.clone());
        let snapshot = guard.state_snapshot();
        let host_agent_id = snapshot
            .host_agent
            .unwrap_or_else(|| guard.own_agent_id.clone());
        (
            guard.store.clone(),
            address,
            guard.nmtb_heads.clone(),
            guard.nmtb_connecting,
            explicit_address,
            TrailXophi {
                agent_id: host_agent_id,
                coords: snapshot.xophi_coords,
                hex_coords: snapshot.xophi_hex_coords,
            },
        )
    };

    // Only an address the user explicitly asked for should surface fetch
    // errors. Auto-resolved addresses can be stale on a fresh live run.
    let suppress_fetch_error = !explicit_address;

    let Some(store) = store else {
        return Json(TrailResponse {
            jobbies: Vec::new(),
            xophi,
            error: Some("Autonomi is unavailable (ant CLI not found)".into()),
            checking: false,
        })
        .into_response();
    };

    // With no explicit address, the cached NMTB heads are authoritative.
    // If the scan is still running, return `checking: true` immediately so
    // the UI shows "Checking…" rather than racing a single-address fetch that
    // the full multi-head result will supersede anyway.
    if !explicit_address {
        if nmtb_connecting && nmtb_heads.is_empty() {
            return Json(TrailResponse {
                jobbies: Vec::new(),
                xophi,
                error: None,
                checking: true,
            })
            .into_response();
        }
        if !nmtb_heads.is_empty() {
            return trail_response(&xophi, jobbie::build_full_trail(&store, &nmtb_heads).await);
        }
    }

    // Explicit address, or NMTB unavailable and nmtb_heads empty: single-lineage walk.
    let Some(address) = address else {
        return Json(TrailResponse {
            jobbies: Vec::new(),
            xophi,
            error: None,
            checking: false,
        })
        .into_response();
    };

    match jobbie::fetch_trail(&store, &address).await {
        Ok(trail) => trail_response(&xophi, trail),
        Err(_) if suppress_fetch_error => empty_trail_response(&xophi),
        Err(e) => Json(TrailResponse {
            jobbies: Vec::new(),
            xophi,
            error: Some(e),
            checking: false,
        })
        .into_response(),
    }
}

fn trail_response(xophi: &TrailXophi, trail: Vec<(String, Jobbie)>) -> Response {
    Json(TrailResponse {
        jobbies: trail
            .into_iter()
            .map(|(address, jobbie)| trail_jobbie(address, jobbie))
            .collect(),
        xophi: xophi.clone(),
        error: None,
        checking: false,
    })
    .into_response()
}

fn empty_trail_response(xophi: &TrailXophi) -> Response {
    Json(TrailResponse {
        // Stale/unfetchable NMTB head: nothing to show, not an error.
        jobbies: Vec::new(),
        xophi: xophi.clone(),
        error: None,
        checking: false,
    })
    .into_response()
}

async fn cost_estimate(state: &SharedCore) -> Value {
    let store: Option<CliAutStore> = match current_core(state).await {
        Some(core) => core.lock().await.store.clone(),
        None => None,
    };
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
            "storage_cost": cost.storage_cost(),
            "gas_cost": cost.gas_cost(),
            "total_cost": cost.total_cost,
            "estimated_ant": cost.total_cost.clone().or_else(|| cost.storage_cost().map(str::to_owned)),
            "estimated_gas": cost.gas_cost(),
            "chunk_count": cost.chunk_count,
            "note": "Estimated for a representative ~2KB jobbie; final cost depends on tale and machine aura.",
        }),
        Err(e) => json!({ "available": false, "reason": e.to_string() }),
    }
}

async fn api_cost(State(state): State<SharedCore>) -> Json<Value> {
    Json(cost_estimate(&state).await)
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

async fn snapshot_value(core: &LiveCore) -> Value {
    let snapshot = core.lock().await.state_snapshot();
    json!({ "type": "snapshot", "snapshot": snapshot })
}

async fn ws_handler(ws: WebSocketUpgrade, State(state): State<SharedCore>) -> impl IntoResponse {
    ws.max_message_size(64 * 1024)
        .max_frame_size(64 * 1024)
        .on_upgrade(move |socket| handle_socket(socket, state))
}

async fn handle_command_text(
    text: &str,
    core: Option<&LiveCore>,
    sink: &mut futures_util::stream::SplitSink<WebSocket, Message>,
) -> bool {
    match serde_json::from_str::<WebCommand>(text) {
        Ok(command) => {
            let is_quit = matches!(command, WebCommand::Quit);
            let result = match core {
                Some(core) => core.lock().await.execute(command.into()).await,
                None => Err("Setup in progress".to_string()),
            };
            match result {
                Ok(result) => {
                    send_json(sink, json!({ "type": "command_result", "result": result })).await;
                }
                Err(e) => {
                    send_json(sink, json!({ "type": "error", "message": e })).await;
                }
            }
            !is_quit
        }
        Err(e) => {
            send_json(
                sink,
                json!({ "type": "error", "message": format!("bad command: {e}") }),
            )
            .await;
            true
        }
    }
}

async fn handle_socket(socket: WebSocket, state: SharedCore) {
    let (mut sink, mut stream) = socket.split();
    let mut state_notify = state.notify.subscribe();
    let mut live_core = current_core(&state).await;
    let mut notifications = match &live_core {
        Some(core) => Some(core.lock().await.subscribe()),
        None => None,
    };

    match &live_core {
        Some(core) => send_json(&mut sink, snapshot_value(core).await).await,
        None => {
            send_json(&mut sink, json!({ "type": "phase", "phase": "setup" })).await;
        }
    }

    let mut dirty = false;
    let mut ticker = interval(Duration::from_millis(50));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        if let Some(core) = live_core.clone() {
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
                notification = async {
                    match notifications.as_mut() {
                        Some(receiver) => receiver.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    match notification {
                        Ok(()) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                            dirty = true;
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    }
                }
                changed = state_notify.recv() => {
                    if matches!(changed, Err(tokio::sync::broadcast::error::RecvError::Closed)) {
                        break;
                    }
                }
                incoming = stream.next() => {
                    match incoming {
                        Some(Ok(Message::Text(text))) => {
                            if !handle_command_text(&text, Some(&core), &mut sink).await {
                                break;
                            }
                            dirty = true;
                        }
                        Some(Ok(Message::Close(_))) | None => break,
                        Some(Ok(_)) => {}
                        Some(Err(_)) => break,
                    }
                }
            }
        } else {
            tokio::select! {
                changed = state_notify.recv() => {
                    match changed {
                        Ok(()) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                            if let Some(core) = current_core(&state).await {
                                notifications = Some(core.lock().await.subscribe());
                                live_core = Some(core.clone());
                                send_json(&mut sink, json!({ "type": "phase", "phase": "live" })).await;
                                send_json(&mut sink, snapshot_value(&core).await).await;
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    }
                }
                incoming = stream.next() => {
                    match incoming {
                        Some(Ok(Message::Text(text))) => {
                            if !handle_command_text(&text, None, &mut sink).await {
                                break;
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
}
async fn refresh_deps(state: &SharedCore) -> DepsStatus {
    let deps = deps::check_all(state.x0x_name.as_deref(), &state.network).await;
    *state.deps.lock().await = deps.clone();
    let _ = state.notify.send(());
    deps
}

async fn api_deps(State(state): State<SharedCore>) -> Json<Value> {
    let deps = state.deps.lock().await.clone();
    let mut value = serde_json::to_value(deps).unwrap_or_else(|_| json!({}));
    value["live"] = json!(state.core.lock().await.is_some());
    Json(value)
}

async fn api_install_x0x(State(state): State<SharedCore>) -> Json<Value> {
    match deps::install_x0x(&state.http).await {
        Ok(path) => {
            let deps = refresh_deps(&state).await;
            Json(json!({
                "ok": true,
                "path": path.display().to_string(),
                "version": deps.x0x_cli.version,
            }))
        }
        Err(e) => Json(json!({ "ok": false, "error": e })),
    }
}

async fn api_install_ant(State(state): State<SharedCore>) -> Json<Value> {
    match deps::install_ant(&state.http).await {
        Ok(path) => {
            let deps = refresh_deps(&state).await;
            Json(json!({
                "ok": true,
                "path": path.display().to_string(),
                "version": deps.ant.version,
            }))
        }
        Err(e) => Json(json!({ "ok": false, "error": e })),
    }
}

async fn api_start_x0xd(State(state): State<SharedCore>) -> Json<Value> {
    match deps::start_x0xd(state.x0x_name.as_deref()).await {
        Ok(_) => {
            let deps = refresh_deps(&state).await;
            Json(json!({ "ok": true, "version": deps.x0xd.version }))
        }
        Err(e) => Json(json!({ "ok": false, "error": e })),
    }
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

async fn boot_live(state: &SharedCore) -> Result<(), String> {
    let client = X0xClient::discover(state.x0x_name.as_deref()).map_err(|e| e.to_string())?;
    match client.health().await {
        Ok(health) if health.ok => {}
        Ok(_) => return Err("x0xd is reachable but reports unhealthy.".to_string()),
        Err(e) => {
            return Err(format!(
                "x0xd daemon not reachable: {e}\nStart it with: x0x start"
            ));
        }
    }
    let agent = client
        .agent_id()
        .await
        .map_err(|e| format!("could not read agent identity: {e}"))?;

    let store = match CliAutStore::discover_with(state.network.clone()) {
        Ok(store) => match store.verify().await {
            Ok(_) => Some(store),
            Err(_) => None,
        },
        Err(_) => None,
    };
    let warn_no_wallet = match &store {
        Some(store) => store.has_wallet().await.is_none(),
        None => false,
    };

    let core = Arc::new(Mutex::new(
        AppCore::boot(InteractiveConfig {
            client,
            own_agent_id: agent.agent_id,
            xophi: load_xophi(&state.network),
            store,
            devnet_manifest: state.network.devnet_manifest.clone(),
            warn_no_wallet,
        })
        .await,
    ));
    AppCore::spawn_producers(core.clone()).await;
    *state.core.lock().await = Some(core);
    refresh_deps(state).await;
    let _ = state.notify.send(());
    Ok(())
}

async fn api_go_live(State(state): State<SharedCore>) -> Json<Value> {
    if state.core.lock().await.is_some() {
        return Json(json!({ "ok": true }));
    }
    let _guard = state.booting.lock().await;
    if state.core.lock().await.is_some() {
        return Json(json!({ "ok": true }));
    }
    match boot_live(&state).await {
        Ok(()) => Json(json!({ "ok": true })),
        Err(e) => Json(json!({ "ok": false, "error": e })),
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
        );
        let address = "11".repeat(32);
        let item = trail_jobbie(address.clone(), jobbie);
        assert_eq!(item.address, address);
        assert_eq!(item.number, 7);
        assert_eq!(item.snack, "pizza");
        assert_eq!(item.tale_preview.chars().count(), 100);
        assert_eq!(item.previous_addresses, vec!["ab".repeat(32)]);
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
