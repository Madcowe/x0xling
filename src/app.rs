//! Shared x0phi application core.
//!
//! Both frontends (terminal and web) drive the same domain state through
//! `AppCore`. The core owns x0phi, networking, persistence, storage and the
//! activity log; frontends own only their input widgets and rendering.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use rand::SeedableRng;
use serde::Serialize;
use tokio::sync::{Mutex, OnceCell, broadcast};
use tokio::time::interval;

#[cfg(feature = "web")]
use ant_fold::{fold, fold_normalised};
#[cfg(feature = "web")]
use xor_name::XorName;

use crate::jobbie::{self, JobbieOutcome};
use crate::net::autonomi::{AutStore, CliAutStore, NetworkConfig, network_fingerprint};
use crate::net::x0x::{LOCAL_CMD_TOPIC, LOCAL_RESP_TOPIC, X0XLING_TOPIC, X0xClient};
use crate::persist::SavedState;
use crate::protocol::messages::{GossipMessage, MessageKind, MessageLog, valid_address};
use crate::protocol::singleton::{
    HatchDecision, HostTracker, heartbeat_is_stale, listen_before_hatch, now_ms,
};
use crate::state::xophi::{Xophi, XophiAction, XophiState};

pub const MAX_LOG_LINES: usize = 200;
pub const TICK_MS: u64 = 100;

pub struct InteractiveConfig {
    pub client: X0xClient,
    pub own_agent_id: String,
    pub xophi: Xophi,
    pub store: Option<CliAutStore>,
    pub devnet_manifest: Option<PathBuf>,
    pub warn_no_wallet: bool,
}

/// Domain state shared by the TUI and web frontends.
pub struct AppCore {
    pub client: X0xClient,
    pub own_agent_id: String,
    pub xophi: Xophi,
    pub store: Option<CliAutStore>,
    pub nmtb: Arc<OnceCell<crate::nmtb::NmtbClient>>,
    pub nmtb_connecting: bool,
    pub nmtb_trail_head: Option<String>,
    pub devnet_manifest: Option<PathBuf>,
    pub nmtb_frontier: Option<u64>,
    pub log: VecDeque<String>,
    pub message_log: MessageLog,
    pub tracker: HostTracker,
    pub hosting: bool,
    pub last_heartbeat_seen: Option<u64>,
    pub recovering: bool,
    pub pending_jobbies: Vec<(String, String, String)>,
    pub quit: bool,
    notify: broadcast::Sender<()>,
    wallet_available: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct LogEntry {
    pub text: String,
    pub category: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct StateSnapshot {
    pub state: String,
    pub attention_pct: u8,
    pub hosting: bool,
    pub jobbie_count: u32,
    pub latest_jobbie_addr: Option<String>,
    pub log: Vec<LogEntry>,
    pub host_agent: Option<String>,
    pub digestion_progress: Option<f32>,
    pub has_store: bool,
    pub has_wallet: bool,
    pub nmtb_ready: bool,
    pub nmtb_connecting: bool,
    pub xophi_coords: Option<[f64; 2]>,
    pub latest_jobbie_coords: Option<[f64; 2]>,
    pub xophi_hex_coords: Option<[String; 2]>,
}

#[derive(Debug, Clone)]
pub enum AppCommand {
    Chat { text: String },
    Feed { snack: String },
    Lure { bait: String },
    Trail { address: Option<String> },
    Status,
    Quit,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CommandResult {
    Chat {
        reply: String,
    },
    Feed {
        reaction: String,
    },
    Lure {
        bait: String,
    },
    Trail {
        lines: Vec<String>,
    },
    Status {
        state: String,
        attention_pct: u8,
        jobbie_count: u32,
        latest_jobbie_addr: Option<String>,
    },
    Quit,
}

/// Fold any 64-hex-char 256-bit identifier into `[0,1) x [0,1)` via Morton order.
#[cfg(feature = "web")]
pub fn fold_hex_to_2d(hex: &str) -> Option<[f64; 2]> {
    if hex.len() != 64 {
        return None;
    }
    let mut bytes = [0u8; 32];
    for (i, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(hex.get(i * 2..i * 2 + 2)?, 16).ok()?;
    }
    let coords = fold_normalised(&XorName(bytes), 2).ok()?;
    Some([*coords.first()?, *coords.get(1)?])
}

/// Fold an x0x identity. Full 256-bit ids keep their exact bits; short ids
/// are hashed into the same address space with XorName's content hash.
#[cfg(feature = "web")]
fn fold_identity_to_2d(id: &str) -> Option<[f64; 2]> {
    if let Some(coords) = fold_hex_to_2d(id) {
        return Some(coords);
    }
    let coords = fold_normalised(&XorName::from_content(id.as_bytes()), 2).ok()?;
    Some([*coords.first()?, *coords.get(1)?])
}

/// Fold any 64-hex-char identifier into two 32-char hex strings of the raw u128 coords.
#[cfg(feature = "web")]
pub fn fold_hex_to_2d_hex(hex: &str) -> Option<[String; 2]> {
    if hex.len() != 64 {
        return None;
    }
    let mut bytes = [0u8; 32];
    for (i, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(hex.get(i * 2..i * 2 + 2)?, 16).ok()?;
    }
    let coords = fold(&XorName(bytes), 2).ok()?;
    Some([
        format!("{:032x}", coords.first()?),
        format!("{:032x}", coords.get(1)?),
    ])
}

#[cfg(feature = "web")]
fn fold_identity_to_2d_hex(id: &str) -> Option<[String; 2]> {
    if let Some(coords) = fold_hex_to_2d_hex(id) {
        return Some(coords);
    }
    let coords = fold(&XorName::from_content(id.as_bytes()), 2).ok()?;
    Some([
        format!("{:032x}", coords.first()?),
        format!("{:032x}", coords.get(1)?),
    ])
}

fn categorize_log(line: &str) -> &'static str {
    if line.starts_with("x0phi:") {
        "xophi"
    } else if line.starts_with("you:") {
        "you"
    } else if line.starts_with('!') {
        "warn"
    } else if line.starts_with('~') {
        "system"
    } else {
        "info"
    }
}

pub fn short_id(id: &str) -> String {
    if id.len() <= 12 {
        id.to_string()
    } else {
        let head: String = id.chars().take(6).collect();
        let n = id.chars().count();
        let tail: String = if n >= 4 {
            id.chars().skip(n - 4).collect()
        } else {
            String::new()
        };
        format!("{head}…{tail}")
    }
}

impl AppCore {
    /// Shared listen-before-hatch boot sequence used by both frontends.
    pub async fn boot(config: InteractiveConfig) -> Self {
        let InteractiveConfig {
            client,
            own_agent_id,
            mut xophi,
            store,
            devnet_manifest,
            warn_no_wallet,
        } = config;

        let mut message_log = MessageLog::default();
        let mut tracker = HostTracker::default();
        let saved = SavedState::load();
        let current_fp = network_fingerprint(&NetworkConfig {
            devnet_manifest: devnet_manifest.clone(),
        });
        let network_match = saved
            .as_ref()
            .and_then(|s| s.network_id.as_deref())
            == Some(current_fp.as_str());
        let saved_addr = if network_match {
            saved.as_ref().and_then(|s| s.latest_jobbie_addr.clone())
        } else {
            None
        };
        let saved_frontier = if network_match {
            saved.as_ref().and_then(|s| s.nmtb_frontier)
        } else {
            None
        };
        let outcome =
            listen_before_hatch(&client, &own_agent_id, &mut message_log, &mut tracker, saved_addr)
                .await;

        let hosting = outcome.decision == HatchDecision::Host;
        let mut boot_lines = Vec::new();
        if hosting {
            let line = if outcome.recovered_jobbie_addr.is_some() {
                xophi.recover(own_agent_id.clone())
            } else {
                xophi.hatch(own_agent_id.clone())
            };
            boot_lines.push(format!("x0phi: {line}"));
        } else {
            xophi.state = XophiState::Unhatched;
            boot_lines.push(format!(
                "~ observing: x0phi is alive on {}",
                outcome.host_agent.as_deref().unwrap_or("a nearby peer")
            ));
        }
        if warn_no_wallet {
            boot_lines.push(
                "! no wallet configured — feeding will fail. Run `ant wallet address`.".into(),
            );
        }
        if store.is_none() {
            boot_lines.push("! ant CLI not found — feed and trail are disabled.".into());
        }

        let (notify, _) = broadcast::channel(64);

        let mut core = Self {
            client,
            own_agent_id,
            xophi,
            store,
            nmtb: Arc::new(OnceCell::new()),
            nmtb_connecting: true,
            nmtb_trail_head: None,
            devnet_manifest,
            nmtb_frontier: saved_frontier,
            log: VecDeque::new(),
            message_log,
            tracker,
            hosting,
            last_heartbeat_seen: Some(now_ms()),
            recovering: false,
            pending_jobbies: Vec::new(),
            quit: false,
            notify,
            wallet_available: !warn_no_wallet,
        };
        for line in boot_lines {
            core.say(line);
        }
        core
    }

    /// Start the four producers shared by TUI and web.
    pub async fn spawn_producers(app: Arc<Mutex<Self>>) {
        let (client, own_agent_id) = {
            let guard = app.lock().await;
            (guard.client.clone(), guard.own_agent_id.clone())
        };

        for topic in [X0XLING_TOPIC, LOCAL_CMD_TOPIC] {
            let app = app.clone();
            let client = client.clone();
            tokio::spawn(async move {
                loop {
                    if app.lock().await.quit {
                        break;
                    }
                    if let Ok(mut stream) = client.subscribe_sse(topic).await {
                        while let Some(event) = futures_util::StreamExt::next(&mut stream).await {
                            let Some(message) = event.gossip_message() else {
                                continue;
                            };
                            let mut guard = app.lock().await;
                            if topic == LOCAL_CMD_TOPIC {
                                guard.handle_local_command(message).await;
                            } else {
                                guard.handle_gossip(message).await;
                            }
                        }
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            });
        }

        {
            let app = app.clone();
            let own_agent_id = own_agent_id.clone();
            tokio::spawn(async move {
                let mut ticker = interval(Duration::from_secs(5));
                loop {
                    ticker.tick().await;
                    let guard = app.lock().await;
                    if guard.quit {
                        break;
                    }
                    if guard.hosting {
                        let beat = guard.xophi.heartbeat(&own_agent_id);
                        guard.publish(&beat);
                    }
                }
            });
        }

        let nmtb_app = app.clone();
        tokio::spawn(async move {
            let mut ticker = interval(Duration::from_millis(TICK_MS));
            loop {
                ticker.tick().await;
                let mut guard = app.lock().await;
                if guard.quit {
                    break;
                }
                guard.tick().await;

                let pending = std::mem::take(&mut guard.pending_jobbies);
                if !pending.is_empty() {
                    let app = app.clone();
                    let store = guard.store.clone();
                    let nmtb = guard.nmtb.get().cloned();
                    tokio::spawn(async move {
                        for (snack, feeder_agent, tale) in pending {
                            let xophi = {
                                let guard = app.lock().await;
                                guard.xophi.clone()
                            };
                            Self::create_jobbie(
                                app.clone(),
                                store.clone(),
                                nmtb.clone(),
                                xophi,
                                feeder_agent,
                                snack,
                                tale,
                            )
                            .await;
                        }
                    });
                }

                let stale = !guard.hosting
                    && !guard.recovering
                    && (guard.tracker.host_agent.is_none()
                        || heartbeat_is_stale(guard.last_heartbeat_seen, now_ms()));
                if stale {
                    guard.recovering = true;
                    let app = app.clone();
                    tokio::spawn(async move {
                        rehatch(app).await;
                    });
                }
            }
        });

        {
            let app = nmtb_app;
            tokio::spawn(async move {
                let (cell, manifest, store) = {
                    let guard = app.lock().await;
                    (
                        guard.nmtb.clone(),
                        guard.devnet_manifest.clone(),
                        guard.store.clone(),
                    )
                };
                let result = crate::nmtb::NmtbClient::connect(manifest.as_deref()).await;
                match result {
                    Ok(nmtb) => {
                        // Slow NMTB scan runs before the trail index is marked
                        // ready so the UI's "checking" state covers the wait.
                        let (head, discovered_frontier) = match &store {
                            Some(store) => {
                                match nmtb.discover_trail_heads(store, None).await.ok() {
                                    Some((frontier, heads)) => (
                                        heads.into_iter()
                                            .max_by_key(|(slot, _, _)| *slot)
                                            .map(|(_, address, _)| address),
                                        Some(frontier),
                                    ),
                                    None => (None, None),
                                }
                            }
                            None => (None, None),
                        };
                        let saved_to_check = {
                            let guard = app.lock().await;
                            guard.xophi.latest_jobbie_addr.clone()
                        };
                        let stale_saved = match (&store, saved_to_check.as_deref()) {
                            (Some(store), Some(saved)) => !store
                                .download(saved)
                                .await
                                .is_ok_and(|bytes| crate::jobbie::parse_jobbie(&bytes).is_ok()),
                            _ => false,
                        };
                        let _ = cell.set(nmtb);
                        let mut guard = app.lock().await;
                        if let Some(f) = discovered_frontier {
                            guard.nmtb_frontier = guard.nmtb_frontier.max(Some(f));
                        }
                        if stale_saved && guard.xophi.latest_jobbie_addr == saved_to_check {
                            // The saved head is unreachable on this network.
                            // Fall back to the NMTB-discovered head, if any.
                            guard.xophi.latest_jobbie_addr = head.clone();
                            guard.xophi.jobbie_count = 0;
                            guard.save_state();
                        }
                        guard.nmtb_trail_head = head;
                        guard.nmtb_connecting = false;
                        guard.say(String::from("~ trail index connected."));
                        guard.notify_change();
                    }
                    Err(e) => {
                        let mut guard = app.lock().await;
                        guard.nmtb_connecting = false;
                        guard.say(format!("! trail index unavailable: {e}"));
                        guard.notify_change();
                    }
                }
            });
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<()> {
        self.notify.subscribe()
    }

    pub fn notify_change(&self) {
        let _ = self.notify.send(());
    }

    pub fn say(&mut self, line: impl Into<String>) {
        self.log.push_back(line.into());
        while self.log.len() > MAX_LOG_LINES {
            self.log.pop_front();
        }
        self.notify_change();
    }

    pub fn publish(&self, message: &GossipMessage) {
        let client = self.client.clone();
        let Ok(bytes) = message.to_bytes() else {
            eprintln!("warning: gossip serialization failed");
            return;
        };
        tokio::spawn(async move {
            if let Err(e) = client.publish(X0XLING_TOPIC, &bytes).await {
                eprintln!("warning: gossip publish failed: {e}");
            }
        });
    }

    pub fn publish_local(&self, message: &GossipMessage) {
        let client = self.client.clone();
        let Ok(bytes) = message.to_bytes() else {
            eprintln!("warning: local response serialization failed");
            return;
        };
        tokio::spawn(async move {
            if let Err(e) = client.publish(LOCAL_RESP_TOPIC, &bytes).await {
                eprintln!("warning: local response publish failed: {e}");
            }
        });
    }

    pub fn vars(&self) -> Vec<(&'static str, String)> {
        let mut vars = self.xophi.telemetry.chat_vars();
        vars.push(("peer_name", short_id(&self.own_agent_id)));
        vars.push(("jobbie_count", self.xophi.jobbie_count.to_string()));
        vars.push(("attention_pct", self.xophi.attention_pct().to_string()));
        vars
    }

    pub fn save_state(&self) {
        let state = SavedState {
            latest_jobbie_addr: self.xophi.latest_jobbie_addr.clone(),
            jobbie_count: self.xophi.jobbie_count,
            nmtb_frontier: self.nmtb_frontier,
            network_id: Some(network_fingerprint(&self.network_config())),
        };
        if let Err(e) = state.save() {
            eprintln!("warning: could not persist trail state: {e}");
        }
    }

    fn network_config(&self) -> NetworkConfig {
        NetworkConfig {
            devnet_manifest: self.devnet_manifest.clone(),
        }
    }

    pub async fn handle_gossip(&mut self, message: GossipMessage) {
        if !self.message_log.insert(message.clone()) {
            return;
        }
        match &message.kind {
            MessageKind::Heartbeat { .. } => {
                if (self.hosting && message.from_agent != self.own_agent_id)
                    || self.tracker.host_agent.as_ref().is_some_and(|host| {
                        host != &message.from_agent && host != &self.own_agent_id
                    })
                {
                    return;
                }
                self.tracker.observe(&message);
                self.last_heartbeat_seen = Some(now_ms());
                // Catch up if we missed a JobbieBorn.
                if !self.hosting && self.tracker.jobbie_count > self.xophi.jobbie_count {
                    if let Some(addr) = self.tracker.latest_jobbie_addr.clone()
                        && valid_address(&addr)
                    {
                        self.xophi.latest_jobbie_addr = Some(addr);
                        self.xophi.jobbie_count = self.tracker.jobbie_count;
                        self.save_state();
                        self.notify_change();
                    }
                }
            }
            MessageKind::Lure { bait_text } => {
                if self.hosting {
                    let vars = self.vars();
                    let reaction = self.xophi.receive_lure(bait_text, &vars);
                    if !reaction.is_empty() {
                        self.say(format!("x0phi: {reaction}"));
                    }
                    self.say(format!(
                        "~ lure from {}: \"{}\"",
                        short_id(&message.from_agent),
                        bait_text
                    ));
                }
            }
            MessageKind::Arrival { host_agent } => {
                if self.tracker.host_agent.as_ref() != Some(&message.from_agent) {
                    return;
                }
                if host_agent == &self.own_agent_id && !self.hosting {
                    // Adopt the departing host's trail head so we continue the
                    // same chain rather than forking from our stale boot head.
                    if let Some(addr) = self.tracker.latest_jobbie_addr.clone() {
                        if self.tracker.jobbie_count >= self.xophi.jobbie_count {
                            self.xophi.latest_jobbie_addr = Some(addr);
                            self.xophi.jobbie_count = self.tracker.jobbie_count;
                        }
                    }
                    let greeting = self.xophi.hatch(self.own_agent_id.clone());
                    self.hosting = true;
                    self.tracker.host_agent = Some(self.own_agent_id.clone());
                    self.say(format!("x0phi: {greeting}"));
                    self.save_state();
                }
            }
            MessageKind::Departure {
                from_agent,
                to_agent,
                ..
            } => {
                if self.tracker.host_agent.as_ref() != Some(from_agent)
                    || from_agent != &message.from_agent
                {
                    return;
                }
                if to_agent.as_ref() != Some(&self.own_agent_id) {
                    self.tracker.clear();
                    self.last_heartbeat_seen = Some(now_ms());
                }
                if self.hosting && from_agent == &self.own_agent_id {
                    self.hosting = false;
                    self.xophi.state = XophiState::Unhatched;
                    self.say("~ x0phi has left this peer.");
                }
            }
            MessageKind::HatchClaimed { .. } => {
                if self.tracker.host_agent.as_ref() != Some(&message.from_agent) {
                    return;
                }
                if self.hosting && message.from_agent != self.own_agent_id {
                    self.hosting = false;
                    self.xophi.state = XophiState::Unhatched;
                    self.say("~ another peer claimed x0phi.");
                }
            }
            MessageKind::JobbieBorn {
                autonomi_addr,
                snack: _,
                tale_preview: _,
            } if !self.hosting
                && self.tracker.host_agent.as_ref() == Some(&message.from_agent)
                && valid_address(autonomi_addr) =>
            {
                self.xophi.latest_jobbie_addr = Some(autonomi_addr.clone());
                self.xophi.jobbie_count = self.xophi.jobbie_count.saturating_add(1);
                self.save_state();
                self.notify_change();
                self.say(format!(
                    "~ new jobbie from {}: {}",
                    short_id(&message.from_agent),
                    short_id(autonomi_addr),
                ));
            }
            MessageKind::Chat { text } => {
                if self.hosting {
                    let vars = self.vars();
                    let reply = self.xophi.receive_chat(text, &vars);
                    let response = GossipMessage::new(
                        &self.own_agent_id,
                        MessageKind::ChatReply {
                            text: reply.clone(),
                        },
                    );
                    self.publish_local(&response);
                    self.say(format!("peer: {text}"));
                    self.say(format!("x0phi: {reply}"));
                }
            }
            MessageKind::FeedOffer { snack } if self.hosting => {
                self.handle_feed(message.from_agent.clone(), snack.clone())
                    .await;
            }
            _ => {}
        }
        self.notify_change();
    }

    pub async fn handle_local_command(&mut self, message: GossipMessage) {
        if !self.message_log.insert(message.clone()) {
            return;
        }
        match &message.kind {
            MessageKind::Chat { text } => {
                if self.hosting {
                    let vars = self.vars();
                    let reply = self.xophi.receive_chat(text, &vars);
                    let response = GossipMessage::new(
                        &self.own_agent_id,
                        MessageKind::ChatReply {
                            text: reply.clone(),
                        },
                    );
                    self.publish_local(&response);
                    self.say(format!("you: {text}"));
                    self.say(format!("x0phi: {reply}"));
                } else {
                    let response = GossipMessage::new(
                        &self.own_agent_id,
                        MessageKind::ChatReply {
                            text: "*is not here right now*".into(),
                        },
                    );
                    self.publish_local(&response);
                }
            }
            MessageKind::FeedOffer { snack } => {
                if self.hosting {
                    let snack = snack.clone();
                    self.handle_feed(message.from_agent.clone(), snack).await;
                }
            }
            _ => {}
        }
        self.notify_change();
    }

    /// Start a feed if x0phi can currently eat. Returns the snack reaction.
    pub async fn handle_feed(&mut self, feeder_agent: String, snack: String) -> Option<String> {
        let vars = self.vars();
        let mut rng = rand::rngs::StdRng::from_rng(&mut rand::rng());
        let reaction =
            self.xophi
                .begin_feed(feeder_agent.clone(), snack.clone(), &vars, &mut rng)?;
        let accepted = GossipMessage::new(
            &self.own_agent_id,
            MessageKind::FeedAccepted {
                snack: snack.clone(),
                reaction: reaction.clone(),
            },
        );
        self.publish_local(&accepted);
        self.say(format!("x0phi: {reaction}"));
        self.say("~ digesting…");
        self.notify_change();
        Some(reaction)
    }

    pub async fn tick(&mut self) {
        let mut rng = rand::rngs::StdRng::from_rng(&mut rand::rng());
        let actions = self.xophi.tick(&self.own_agent_id, &mut rng);
        for action in actions {
            match action {
                XophiAction::Publish(message) => self.publish(&message),
                XophiAction::Say(text) => self.say(format!("x0phi: {text}")),
                XophiAction::SaveState => self.save_state(),
                XophiAction::Hop { reason, .. } => {
                    let discovered = self
                        .client
                        .discovered_agents()
                        .await
                        .map(|agents| agents.into_iter().map(|a| a.agent_id).collect::<Vec<_>>())
                        .unwrap_or_default();
                    let target = self.xophi.choose_hop(
                        &self.message_log,
                        &discovered,
                        &self.own_agent_id,
                        &mut rng,
                    );
                    let Some(target) = target else {
                        self.xophi.go_to_sleep();
                        self.hosting = false;
                        self.say("x0phi: *falls asleep* no peers... zzz...");
                        continue;
                    };
                    let departure =
                        self.xophi
                            .departure(&self.own_agent_id, Some(target.clone()), &reason);
                    self.publish(&departure);
                    let arrival = GossipMessage::new(
                        &self.own_agent_id,
                        MessageKind::Arrival {
                            host_agent: target.clone(),
                        },
                    );
                    self.publish(&arrival);
                    self.hosting = false;
                    self.xophi.state = XophiState::Unhatched;
                    self.tracker.host_agent = Some(target.clone());
                    self.say(format!(
                        "~ x0phi hopped toward {} ({reason})",
                        short_id(&target)
                    ));
                    self.save_state();
                }
                XophiAction::CreateJobbie {
                    snack,
                    feeder_agent,
                    digestion_tale,
                } => {
                    self.pending_jobbies
                        .push((snack, feeder_agent, digestion_tale));
                }
            }
        }
        self.notify_change();
    }

    /// Run one jobbie pipeline off the UI lock and apply its result.
    pub async fn create_jobbie(
        app: Arc<Mutex<Self>>,
        store: Option<CliAutStore>,
        nmtb: Option<crate::nmtb::NmtbClient>,
        mut xophi: Xophi,
        feeder_agent: String,
        snack: String,
        tale: String,
    ) {
        let clone_start_addr = xophi.latest_jobbie_addr.clone();
        let cost_client = store.clone();
        let outcome = jobbie::create_and_store_jobbie(
            store.as_ref().map(|s| s as &dyn AutStore),
            cost_client.as_ref(),
            nmtb.as_ref(),
            &mut xophi,
            &feeder_agent,
            &snack,
            &tale,
        )
        .await;

        let mut guard = app.lock().await;
        let new_addr = xophi.latest_jobbie_addr.clone();
        if new_addr != clone_start_addr {
            // A new jobbie was stored — apply its address and increment the LIVE count.
            guard.xophi.latest_jobbie_addr = new_addr;
            guard.xophi.jobbie_count = guard.xophi.jobbie_count.saturating_add(1);
        }
        match &outcome {
            JobbieOutcome::Stored { celebration, .. } => {
                guard.say(format!("x0phi: {celebration}"));
                if let Some(addr) = outcome.address() {
                    let count = guard.xophi.jobbie_count;
                    guard.say(format!("~ jobbie #{count} stored: {addr}"));
                }
                if let JobbieOutcome::Stored {
                    nmtb_slot: Some(slot),
                    ..
                } = &outcome
                {
                    guard.say(format!("~ nmtb slot: {slot}"));
                    guard.nmtb_frontier = Some(slot + 1);
                }
            }
            JobbieOutcome::Orphaned { warning, path, .. } => {
                guard.say(format!("! {warning}"));
                guard.say(format!("~ orphan saved locally: {path}"));
                guard.say(format!("x0phi: {}", outcome.celebration()));
            }
        }
        if let Some(announcement) = outcome.announcement() {
            let mut announcement = announcement.clone();
            announcement.from_agent = guard.own_agent_id.clone();
            guard.publish(&announcement);
            guard.publish_local(&announcement);
        }
        guard.save_state();
        guard.notify_change();
    }

    pub async fn execute(&mut self, cmd: AppCommand) -> Result<CommandResult, String> {
        match cmd {
            AppCommand::Chat { text } => {
                let text = text.trim();
                if text.is_empty() {
                    return Err("say something first.".into());
                }
                if !self.hosting {
                    return Err("x0phi isn't here right now.".into());
                }
                let vars = self.vars();
                let reply = self.xophi.receive_chat(text, &vars);
                self.say(format!("you:   {text}"));
                self.say(format!("x0phi: {reply}"));
                self.notify_change();
                Ok(CommandResult::Chat {
                    reply: reply.clone(),
                })
            }
            AppCommand::Feed { snack } => {
                let snack = snack.trim();
                if snack.is_empty() {
                    return Err("usage: /feed <snack>".into());
                }
                if self.store.is_none() {
                    return Err(
                        "the Autonomi portal is closed (ant CLI unavailable) — feed disabled."
                            .into(),
                    );
                }
                if !self.hosting {
                    return Err("x0phi isn't here right now.".into());
                }
                if !self.wallet_available {
                    return Err(
                        "no wallet configured — set SECRET_KEY or use a devnet manifest.".into(),
                    );
                }
                if self.nmtb_connecting {
                    return Err(
                        "trail index is still connecting — try again in a moment.".into(),
                    );
                }
                let feeder = self.own_agent_id.clone();
                match self.handle_feed(feeder, snack.to_string()).await {
                    Some(reaction) => Ok(CommandResult::Feed { reaction }),
                    None => Err("x0phi can't eat right now.".into()),
                }
            }
            AppCommand::Lure { bait } => {
                let bait = bait.trim();
                if bait.is_empty() {
                    return Err("usage: /lure <bait>".into());
                }
                let message = GossipMessage::new(
                    &self.own_agent_id,
                    MessageKind::Lure {
                        bait_text: bait.to_string(),
                    },
                );
                self.publish(&message);
                self.say(format!("~ lure cast: \"{bait}\""));
                self.notify_change();
                Ok(CommandResult::Lure {
                    bait: bait.to_string(),
                })
            }
            AppCommand::Trail { address } => {
                let explicit = address.filter(|a| !a.trim().is_empty());
                let auto = explicit.is_none();
                let mut address = explicit.or_else(|| self.xophi.latest_jobbie_addr.clone());
                if address.is_none()
                    && let (Some(nmtb), Some(store)) = (self.nmtb.get(), &self.store)
                {
                    if let Some((frontier, heads)) =
                        nmtb.discover_trail_heads(store, None).await.ok()
                    {
                        self.nmtb_frontier = self.nmtb_frontier.max(Some(frontier));
                        address = heads
                            .into_iter()
                            .max_by_key(|(slot, _, _)| *slot)
                            .map(|(_, address, _)| address);
                    }
                }
                let address = address.ok_or_else(|| "no jobbie address known yet.".to_string())?;
                let store = self.store.as_ref().ok_or_else(|| {
                    "the Autonomi portal is closed (ant CLI unavailable).".to_string()
                })?;
                let mut trail = match jobbie::fetch_trail(store, &address).await {
                    Ok(trail) => trail,
                    Err(e) if auto => {
                        // Stale saved address. Try the NMTB-discovered head.
                        let fallback = match self.nmtb.get() {
                            Some(nmtb) => {
                                let discovered =
                                    nmtb.discover_trail_heads(store, None).await.ok();
                                if let Some((frontier, _)) = &discovered {
                                    self.nmtb_frontier =
                                        self.nmtb_frontier.max(Some(*frontier));
                                }
                                discovered
                                    .and_then(|(_, heads)| {
                                        heads.into_iter().max_by_key(|(slot, _, _)| *slot)
                                    })
                                    .map(|(_, addr, _)| addr)
                                    .filter(|addr| addr != &address)
                            }
                            None => None,
                        };
                        match fallback {
                            Some(fallback) => jobbie::fetch_trail(store, &fallback)
                                .await
                                .map_err(|e| format!("trail error: {e}"))?,
                            None => return Err(format!("trail error: {e}")),
                        }
                    }
                    Err(e) => return Err(format!("trail error: {e}")),
                };
                trail.reverse();
                let text = jobbie::format_trail_human(&trail);
                let lines: Vec<String> = text.lines().map(str::to_string).collect();
                for line in &lines {
                    self.say(line.clone());
                }
                Ok(CommandResult::Trail { lines })
            }
            AppCommand::Status => {
                let state = self.state_name().to_string();
                let attention_pct = self.xophi.attention_pct();
                let jobbie_count = self.xophi.jobbie_count;
                let latest_jobbie_addr = self.xophi.latest_jobbie_addr.clone();
                self.say(format!(
                    "~ state={state} attention={attention_pct}% jobbies={jobbie_count} latest={}",
                    latest_jobbie_addr.as_deref().unwrap_or("(none)")
                ));
                Ok(CommandResult::Status {
                    state,
                    attention_pct,
                    jobbie_count,
                    latest_jobbie_addr,
                })
            }
            AppCommand::Quit => {
                self.quit = true;
                self.notify_change();
                Ok(CommandResult::Quit)
            }
        }
    }

    pub fn state_name(&self) -> &'static str {
        match &self.xophi.state {
            XophiState::Visiting { .. } => "visiting",
            XophiState::Digesting { .. } => "digesting",
            XophiState::Sleeping => "sleeping",
            XophiState::Hopping { .. } => "hopping",
            XophiState::Unhatched => "unhatched",
            XophiState::Hatching { .. } => "hatching",
        }
    }

    pub fn state_snapshot(&self) -> StateSnapshot {
        let log = self
            .log
            .iter()
            .map(|line| LogEntry {
                text: line.clone(),
                category: categorize_log(line).to_string(),
            })
            .collect();
        let host_agent = self
            .xophi
            .host_agent()
            .map(str::to_string)
            .or_else(|| self.tracker.host_agent.clone());
        let digestion_progress = match &self.xophi.state {
            XophiState::Digesting { progress, .. } => Some(*progress),
            _ => None,
        };
        #[cfg(feature = "web")]
        let latest_jobbie_coords = self
            .xophi
            .latest_jobbie_addr
            .as_deref()
            .and_then(fold_hex_to_2d);
        #[cfg(not(feature = "web"))]
        let latest_jobbie_coords = None;
        #[cfg(feature = "web")]
        let xophi_coords = host_agent.as_deref().and_then(fold_identity_to_2d);
        #[cfg(not(feature = "web"))]
        let xophi_coords = None;
        #[cfg(feature = "web")]
        let xophi_hex_coords = host_agent.as_deref().and_then(fold_identity_to_2d_hex);
        #[cfg(not(feature = "web"))]
        let xophi_hex_coords = None;
        StateSnapshot {
            state: self.state_name().to_string(),
            attention_pct: self.xophi.attention_pct(),
            hosting: self.hosting,
            jobbie_count: self.xophi.jobbie_count,
            latest_jobbie_addr: self.xophi.latest_jobbie_addr.clone(),
            log,
            host_agent,
            digestion_progress,
            has_store: self.store.is_some(),
            has_wallet: self.store.is_some() && self.wallet_available,
            nmtb_ready: self.nmtb.get().is_some(),
            nmtb_connecting: self.nmtb_connecting,
            xophi_coords,
            latest_jobbie_coords,
            xophi_hex_coords,
        }
    }
}

/// Re-enter the singleton protocol after the observed host went silent.
pub async fn rehatch(app: Arc<Mutex<AppCore>>) {
    let (client, own_agent_id, saved) = {
        let guard = app.lock().await;
        (
            guard.client.clone(),
            guard.own_agent_id.clone(),
            guard.xophi.latest_jobbie_addr.clone(),
        )
    };
    let mut message_log = MessageLog::default();
    let mut tracker = HostTracker::default();
    let outcome = listen_before_hatch(
        &client,
        &own_agent_id,
        &mut message_log,
        &mut tracker,
        saved,
    )
    .await;

    let mut guard = app.lock().await;
    if let Some(addr) = outcome.recovered_jobbie_addr {
        guard.xophi.latest_jobbie_addr = Some(addr);
    }
    if outcome.decision == HatchDecision::Host {
        let own_agent_id = guard.own_agent_id.clone();
        let line = guard.xophi.recover(own_agent_id);
        guard.hosting = true;
        guard.say(format!("x0phi: {line}"));
        guard.save_state();
    } else {
        guard.hosting = false;
        guard.say("~ x0phi is still out there somewhere. observing.");
    }
    guard.tracker = tracker;
    guard.last_heartbeat_seen = Some(now_ms());
    guard.recovering = false;
    guard.notify_change();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_categories_match_tui_colors() {
        assert_eq!(categorize_log("x0phi: hi"), "xophi");
        assert_eq!(categorize_log("you:   hi"), "you");
        assert_eq!(categorize_log("! problem"), "warn");
        assert_eq!(categorize_log("~ system"), "system");
        assert_eq!(categorize_log("peer: hi"), "info");
    }

    #[test]
    fn short_ids_keep_both_ends() {
        assert_eq!(short_id("abcdefghijklmno"), "abcdef…lmno");
    }

    #[cfg(feature = "web")]
    #[test]
    fn fold_is_stable_and_normalised() {
        let a = "00".repeat(32);
        let b = "ff".repeat(32);
        assert_eq!(fold_hex_to_2d(&a), Some([0.0, 0.0]));
        let coords = fold_hex_to_2d(&b).unwrap();
        assert!(coords[0] < 1.0 && coords[1] < 1.0);
        assert_eq!(fold_hex_to_2d("abcd"), None);
        assert_eq!(fold_hex_to_2d(&"zz".repeat(32)), None);
    }

    #[cfg(feature = "web")]
    #[test]
    fn short_identity_folds_deterministically() {
        let a = fold_identity_to_2d("peer-1");
        let b = fold_identity_to_2d("peer-1");
        assert_eq!(a, b);
        assert!(a.is_some());
    }
}
