//! Interactive human TUI.
//!
//! One raw-mode crossterm screen, several async producers (x0xling SSE,
//! local IPC SSE, heartbeat, 100ms tick), one render loop. Shared state is
//! guarded by a tokio mutex; every producer marks the screen dirty.

use std::collections::VecDeque;
use std::io::{self, Write};
use std::sync::Arc;
use std::time::Duration;

use crossterm::cursor::{Hide, MoveTo, Show};
use rand::SeedableRng;
use crossterm::event::{Event, EventStream, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use crossterm::style::{Color, Print, ResetColor, SetForegroundColor};
use crossterm::terminal::{
    Clear, ClearType, EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode,
    enable_raw_mode,
};
use crossterm::{execute, queue};
use futures_util::StreamExt;
use tokio::sync::Mutex;
use tokio::time::interval;

use crate::jobbie::{self, JobbieOutcome};
use crate::net::autonomi::CliAutStore;
use crate::net::x0x::{LOCAL_CMD_TOPIC, LOCAL_RESP_TOPIC, X0XLING_TOPIC, X0xClient};
use crate::persist::SavedState;
use crate::protocol::messages::{GossipMessage, MessageKind, MessageLog};
use crate::protocol::singleton::{
    HatchDecision, HostTracker, heartbeat_is_stale, listen_before_hatch,
};
use crate::state::xophi::{Xophi, XophiAction, XophiState};

const MAX_LOG_LINES: usize = 200;
const TICK_MS: u64 = 100;

pub struct InteractiveConfig {
    pub client: X0xClient,
    pub own_agent_id: String,
    pub xophi: Xophi,
    pub store: Option<CliAutStore>,
    pub warn_no_wallet: bool,
}

#[derive(Clone, Copy)]
struct CommandEntry {
    name: &'static str,
    args: &'static str,
    description: &'static str,
}

struct CommandPicker {
    selected: usize,
    filtered: Vec<CommandEntry>,
}

struct StyledLine {
    text: String,
    color: Option<Color>,
}

impl StyledLine {
    fn new(text: impl Into<String>, color: Option<Color>) -> Self {
        Self {
            text: text.into(),
            color,
        }
    }
}

const COMMANDS: &[CommandEntry] = &[
    CommandEntry { name: "/feed",   args: "<snack>", description: "Feed x0phi a snack" },
    CommandEntry { name: "/lure",   args: "<bait>",  description: "Cast a lure" },
    CommandEntry { name: "/trail",  args: "[addr]",  description: "View a jobbie trail" },
    CommandEntry { name: "/status", args: "",         description: "Show x0phi's status" },
    CommandEntry { name: "/quit",   args: "",         description: "Exit x0xling" },
];

struct App {
    client: X0xClient,
    own_agent_id: String,
    xophi: Xophi,
    store: Option<CliAutStore>,
    log: VecDeque<String>,
    message_log: MessageLog,
    tracker: HostTracker,
    input: String,
    anim_frame: u32,
    cmd_picker: Option<CommandPicker>,
    dirty: bool,
    quit: bool,
    hosting: bool,
    last_heartbeat_seen: Option<u64>,
    recovering: bool,
    pending_jobbies: Vec<(String, String, String)>,
}

impl App {
    fn open_command_picker(&mut self) {
        self.cmd_picker = Some(CommandPicker {
            selected: 0,
            filtered: COMMANDS.to_vec(),
        });
    }

    fn refilter_command_picker(&mut self) {
        if self.input.is_empty() || !self.input.starts_with('/') {
            self.cmd_picker = None;
            return;
        }
        let filtered: Vec<CommandEntry> = COMMANDS
            .iter()
            .copied()
            .filter(|entry| entry.name.starts_with(self.input.as_str()))
            .collect();
        if filtered.is_empty() {
            self.cmd_picker = None;
            return;
        }
        if let Some(picker) = &mut self.cmd_picker {
            picker.selected = picker.selected.min(filtered.len() - 1);
            picker.filtered = filtered;
        }
    }

    fn say(&mut self, line: impl Into<String>) {
        self.log.push_back(line.into());
        while self.log.len() > MAX_LOG_LINES {
            self.log.pop_front();
        }
        self.dirty = true;
    }

    fn publish(&self, message: &GossipMessage) {
        let client = self.client.clone();
        let bytes = message.to_bytes().unwrap_or_default(); // infallible: all fields are primitives/strings
        tokio::spawn(async move {
            let _ = client.publish(X0XLING_TOPIC, &bytes).await;
        });
    }

    fn publish_local(&self, message: &GossipMessage) {
        let client = self.client.clone();
        let bytes = message.to_bytes().unwrap_or_default(); // infallible: all fields are primitives/strings
        tokio::spawn(async move {
            let _ = client.publish(LOCAL_RESP_TOPIC, &bytes).await;
        });
    }

    fn vars(&self) -> Vec<(&'static str, String)> {
        let mut vars = self.xophi.telemetry.chat_vars();
        vars.push(("peer_name", short_id(&self.own_agent_id)));
        vars.push(("jobbie_count", self.xophi.jobbie_count.to_string()));
        vars.push(("attention_pct", self.xophi.attention_pct().to_string()));
        vars
    }

    fn save_state(&self) {
        let state = SavedState {
            latest_jobbie_addr: self.xophi.latest_jobbie_addr.clone(),
            jobbie_count: self.xophi.jobbie_count,
        };
        let _ = state.save();
    }

    async fn handle_gossip(&mut self, message: GossipMessage) {
        if !self.message_log.insert(message.clone()) {
            return;
        }
        match &message.kind {
            MessageKind::Heartbeat { .. } => {
                self.tracker.observe(&message);
                self.last_heartbeat_seen = Some(crate::protocol::singleton::now_ms());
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
                if host_agent == &self.own_agent_id && !self.hosting {
                    let greeting = self.xophi.hatch(self.own_agent_id.clone());
                    self.hosting = true;
                    self.say(format!("x0phi: {greeting}"));
                    self.save_state();
                }
            }
            MessageKind::Departure { .. } => {
                if self.hosting {
                    self.hosting = false;
                    self.xophi.state = XophiState::Unhatched;
                    self.say("~ x0phi has left this peer.");
                }
            }
            MessageKind::HatchClaimed { .. } => {
                if self.hosting && message.from_agent != self.own_agent_id {
                    self.hosting = false;
                    self.xophi.state = XophiState::Unhatched;
                    self.say("~ another peer claimed x0phi.");
                }
            }
            MessageKind::Chat { text } => {
                if self.hosting {
                    let vars = self.vars();
                    let reply = self.xophi.receive_chat(text, &vars);
                    let response = GossipMessage::new(
                        &self.own_agent_id,
                        MessageKind::ChatReply { text: reply.clone() },
                    );
                    self.publish_local(&response);
                    self.say(format!("peer: {text}"));
                    self.say(format!("x0phi: {reply}"));
                }
            }
            MessageKind::FeedOffer { snack } if self.hosting => {
                self.handle_feed(message.from_agent.clone(), snack.clone()).await;
            }
            _ => {}
        }
        self.dirty = true;
    }

    async fn handle_local_command(&mut self, message: GossipMessage) {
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
                        MessageKind::ChatReply { text: reply.clone() },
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
                // When not hosting, don't reply — the CLI times out and reports correctly.
            }
            _ => {}
        }
        self.dirty = true;
    }

    async fn handle_feed(&mut self, feeder_agent: String, snack: String) {
        let vars = self.vars();
        let mut rng = rand::rngs::StdRng::from_rng(&mut rand::rng());
        let Some(reaction) =
            self.xophi
                .begin_feed(feeder_agent.clone(), snack.clone(), &vars, &mut rng)
        else {
            return;
        };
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
    }

    async fn tick(&mut self) {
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
                        .map(|agents| {
                            agents.into_iter().map(|a| a.agent_id).collect::<Vec<_>>()
                        })
                        .unwrap_or_default();
                    let target =
                        self.xophi
                            .choose_hop(&self.message_log, &discovered, &self.own_agent_id, &mut rng);
                    let Some(target) = target else {
                        self.xophi.go_to_sleep();
                        self.hosting = false;
                        self.say("x0phi: *falls asleep* no peers... zzz...");
                        continue;
                    };
                    let departure = self.xophi.departure(
                        &self.own_agent_id,
                        Some(target.clone()),
                        &reason,
                    );
                    self.publish(&departure);
                    let arrival = GossipMessage::new(
                        &self.own_agent_id,
                        MessageKind::Arrival { host_agent: target.clone() },
                    );
                    self.publish(&arrival);
                    self.hosting = false;
                    self.xophi.state = XophiState::Hopping {
                        from_agent: self.own_agent_id.clone(),
                        to_agent: Some(target.clone()),
                    };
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
        self.dirty = true;
    }

    /// Run one jobbie pipeline off the UI lock and apply its result.
    ///
    /// The `ant` subprocess can take many seconds (or hang on a network
    /// connect), so it must never run while the TUI mutex is held.
    async fn create_jobbie(
        app: Arc<Mutex<App>>,
        store: Option<CliAutStore>,
        mut xophi: Xophi,
        feeder_agent: String,
        snack: String,
        tale: String,
    ) {
        let cost_client = store.clone();
        let outcome = jobbie::create_and_store_jobbie(
            store.as_ref().map(|s| s as &dyn crate::net::autonomi::AutStore),
            cost_client.as_ref(),
            &mut xophi,
            &feeder_agent,
            &snack,
            &tale,
        )
        .await;

        let mut guard = app.lock().await;
        guard.xophi.latest_jobbie_addr = xophi.latest_jobbie_addr.clone();
        guard.xophi.jobbie_count = xophi.jobbie_count;
        match &outcome {
            JobbieOutcome::Stored { celebration, .. } => {
                guard.say(format!("x0phi: {celebration}"));
                if let Some(addr) = outcome.address() {
                    let count = guard.xophi.jobbie_count;
                    guard.say(format!("~ jobbie #{count} stored: {addr}"));
                }
            }
            JobbieOutcome::Orphaned {
                warning, path, ..
            } => {
                guard.say(format!("! {warning}"));
                guard.say(format!("~ orphan saved locally: {path}"));
                guard.say(format!("x0phi: {}", outcome.celebration()));
            }
        }
        if let Some(announcement) = outcome.announcement() {
            let mut announcement = announcement.clone();
            announcement.from_agent = guard.own_agent_id.clone();
            guard.publish(&announcement);
            // Feed CLI also waits on the local response topic.
            guard.publish_local(&announcement);
        }
        guard.save_state();
        guard.dirty = true;
    }

    async fn submit_input(&mut self) {
        let input = self.input.trim().to_string();
        self.input.clear();
        if input.is_empty() {
            return;
        }
        if let Some(rest) = input.strip_prefix("/feed") {
            let snack = rest.trim();
            if snack.is_empty() {
                self.say("! usage: /feed <snack>");
                return;
            }
            if self.store.is_none() {
                self.say("! the Autonomi portal is closed (ant CLI unavailable) — feed disabled.");
                return;
            }
            if !self.hosting {
                self.say("! x0phi isn't here right now.");
                return;
            }
            let feeder = self.own_agent_id.clone();
            self.handle_feed(feeder, snack.to_string()).await;
            return;
        }
        if let Some(rest) = input.strip_prefix("/lure") {
            let bait = rest.trim();
            if bait.is_empty() {
                self.say("! usage: /lure <bait>");
                return;
            }
            let message = GossipMessage::new(
                &self.own_agent_id,
                MessageKind::Lure {
                    bait_text: bait.to_string(),
                },
            );
            self.publish(&message);
            self.say(format!("~ lure cast: \"{bait}\""));
            return;
        }
        if let Some(rest) = input.strip_prefix("/trail") {
            let address = rest.trim();
            let address = if address.is_empty() {
                self.xophi.latest_jobbie_addr.clone()
            } else {
                Some(address.to_string())
            };
            let Some(address) = address else {
                self.say("! no jobbie address known yet.");
                return;
            };
            let Some(store) = &self.store else {
                self.say("! the Autonomi portal is closed (ant CLI unavailable).");
                return;
            };
            match jobbie::fetch_trail(store, &address).await {
                Ok(trail) => {
                    for line in jobbie::format_trail_human(&trail).lines() {
                        self.say(line.to_string());
                    }
                }
                Err(e) => self.say(format!("! trail error: {e}")),
            }
            return;
        }
        if input == "/status" {
            let state = match &self.xophi.state {
                XophiState::Visiting { .. } => "visiting",
                XophiState::Digesting { .. } => "digesting",
                XophiState::Sleeping => "sleeping",
                XophiState::Hopping { .. } => "hopping",
                XophiState::Unhatched => "unhatched",
                XophiState::Hatching { .. } => "hatching",
            };
            self.say(format!(
                "~ state={state} attention={}% jobbies={} latest={}",
                self.xophi.attention_pct(),
                self.xophi.jobbie_count,
                self.xophi
                    .latest_jobbie_addr
                    .as_deref()
                    .unwrap_or("(none)")
            ));
            return;
        }
        if input == "/quit" || input == "/exit" {
            self.quit = true;
            return;
        }
        if input.starts_with('/') {
            self.say("! commands: /feed <snack>, /lure <bait>, /trail [addr], /status, /quit");
            return;
        }
        if !self.hosting {
            self.say("! x0phi isn't here right now.");
            return;
        }
        let vars = self.vars();
        let reply = self.xophi.receive_chat(&input, &vars);
        self.say(format!("you:   {input}"));
        self.say(format!("x0phi: {reply}"));
    }
}

/// Re-enter the singleton protocol after the observed host went silent.
async fn rehatch(app: Arc<Mutex<App>>) {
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
    let outcome =
        listen_before_hatch(&client, &own_agent_id, &mut message_log, &mut tracker, saved).await;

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
    guard.last_heartbeat_seen = Some(crate::protocol::singleton::now_ms());
    guard.recovering = false;
    guard.dirty = true;
}
/// Run interactive mode until `/quit` or Ctrl+C.
pub async fn run(config: InteractiveConfig) -> Result<(), String> {
    let InteractiveConfig {
        client,
        own_agent_id,
        mut xophi,
        store,
        warn_no_wallet,
    } = config;

    let mut log = MessageLog::default();
    let mut tracker = HostTracker::default();
    let saved = SavedState::load();
    let saved_addr = saved.as_ref().and_then(|s| s.latest_jobbie_addr.clone());
    let saved_count = saved.map(|s| s.jobbie_count).unwrap_or(0);

    let outcome = listen_before_hatch(&client, &own_agent_id, &mut log, &mut tracker, saved_addr)
        .await;
    if let Some(addr) = outcome.recovered_jobbie_addr.clone() {
        xophi.latest_jobbie_addr = Some(addr);
    }
    xophi.jobbie_count = xophi.jobbie_count.max(saved_count);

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
        boot_lines.push("! no wallet configured — feeding will fail. Run `ant wallet address`.".into());
    }
    if store.is_none() {
        boot_lines.push("! ant CLI not found — feed and trail are disabled.".into());
    }

    let app = Arc::new(Mutex::new(App {
        client: client.clone(),
        own_agent_id: own_agent_id.clone(),
        xophi,
        store,
        log: VecDeque::new(),
        message_log: log,
        tracker,
        input: String::new(),
        anim_frame: 0,
        cmd_picker: None,
        dirty: true,
        quit: false,
        hosting,
        last_heartbeat_seen: Some(crate::protocol::singleton::now_ms()),
        recovering: false,
        pending_jobbies: Vec::new(),
    }));
    for line in boot_lines {
        app.lock().await.say(line);
    }

    // x0xling gossip listener.
    {
        let app = app.clone();
        let client = client.clone();
        tokio::spawn(async move {
            while let Ok(mut stream) = client.subscribe_sse(X0XLING_TOPIC).await {
                while let Some(event) = stream.next().await {
                    let Some(bytes) = event.payload_bytes() else { continue };
                    let Some(message) = GossipMessage::from_bytes(&bytes) else { continue };
                    app.lock().await.handle_gossip(message).await;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }

    // Local IPC listener (CLI → interactive).
    {
        let app = app.clone();
        let client = client.clone();
        tokio::spawn(async move {
            while let Ok(mut stream) = client.subscribe_sse(LOCAL_CMD_TOPIC).await {
                while let Some(event) = stream.next().await {
                    let Some(bytes) = event.payload_bytes() else { continue };
                    let Some(message) = GossipMessage::from_bytes(&bytes) else { continue };
                    app.lock().await.handle_local_command(message).await;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }

    // Heartbeat broadcaster (every 5s while hosting).
    {
        let app = app.clone();
        let own_agent_id = own_agent_id.clone();
        tokio::spawn(async move {
            let mut ticker = interval(Duration::from_secs(5));
            loop {
                ticker.tick().await;
                let app = app.lock().await;
                if app.hosting {
                    let beat = app.xophi.heartbeat(&own_agent_id);
                    app.publish(&beat);
                }
            }
        });
    }

    // Attention/digestion tick (100ms).
    {
        let app = app.clone();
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
                    tokio::spawn(async move {
                        for (snack, feeder_agent, tale) in pending {
                            // Re-read live state each time to avoid chain forks.
                            let xophi = {
                                let guard = app.lock().await;
                                guard.xophi.clone()
                            };
                            App::create_jobbie(app.clone(), store.clone(), xophi, feeder_agent, snack, tale).await;
                        }
                    });
                }

                // Recovery: the peer we observed went silent for 30s.
                // Run hatching on its own task so the 5-8s windows never
                // freeze the TUI.
                let stale = !guard.hosting
                    && !guard.recovering
                    && guard.tracker.host_agent.is_some()
                    && heartbeat_is_stale(
                        guard.last_heartbeat_seen,
                        crate::protocol::singleton::now_ms(),
                    );
                if stale {
                    guard.recovering = true;
                    let app = app.clone();
                    tokio::spawn(async move {
                        rehatch(app).await;
                    });
                }
            }
        });
    }

    run_terminal(app).await
}

async fn run_terminal(app: Arc<Mutex<App>>) -> Result<(), String> {
    enable_raw_mode().map_err(|e| e.to_string())?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen, Hide).map_err(|e| e.to_string())?;

    let result = terminal_loop(app.clone(), &mut stdout).await;

    let mut app_guard = app.lock().await;
    app_guard.save_state();
    if app_guard.hosting {
        let vars = app_guard.vars();
        let goodbye = app_guard.xophi.personality.generate(
            "farewells",
            &vars.iter().map(|(k, v)| (*k, v.as_str())).collect(),
        );
        if !goodbye.is_empty() {
            app_guard.say(format!("x0phi: {goodbye}"));
        }
        let departure = app_guard.xophi.departure(
            &app_guard.own_agent_id,
            None,
            "host_offline",
        );
        app_guard.publish(&departure);
    }
    drop(app_guard);

    execute!(stdout, Show, LeaveAlternateScreen).map_err(|e| e.to_string())?;
    disable_raw_mode().map_err(|e| e.to_string())?;
    println!("*x0phi waves goodbye* terminal restored.");
    result
}

async fn terminal_loop(app: Arc<Mutex<App>>, stdout: &mut io::Stdout) -> Result<(), String> {
    let mut events = EventStream::new();
    let mut render_tick = interval(Duration::from_millis(50));
    loop {
        {
            let mut app = app.lock().await;
            if app.quit {
                return Ok(());
            }
            if app.dirty {
                render(&mut app, stdout).map_err(|e| e.to_string())?;
                app.dirty = false;
            }
        }
        tokio::select! {
            _ = render_tick.tick() => {
                app.lock().await.dirty = true;
            }
            maybe_event = events.next() => {
                let Some(Ok(event)) = maybe_event else { continue };
                let mut app = app.lock().await;
                match event {
                    Event::Key(KeyEvent { kind, .. }) if kind != KeyEventKind::Press => {}
                    Event::Key(KeyEvent { code: KeyCode::Char('c'), modifiers, .. })
                        if modifiers.contains(KeyModifiers::CONTROL) =>
                    {
                        app.quit = true;
                    }
                    Event::Key(KeyEvent { code: KeyCode::Up, .. })
                        if app.cmd_picker.is_some() =>
                    {
                        if let Some(picker) = &mut app.cmd_picker {
                            picker.selected = picker.selected.saturating_sub(1);
                        }
                        app.dirty = true;
                    }
                    Event::Key(KeyEvent { code: KeyCode::Down, .. })
                        if app.cmd_picker.is_some() =>
                    {
                        if let Some(picker) = &mut app.cmd_picker {
                            picker.selected =
                                (picker.selected + 1).min(picker.filtered.len().saturating_sub(1));
                        }
                        app.dirty = true;
                    }
                    Event::Key(KeyEvent { code: KeyCode::Tab, .. })
                        if app.cmd_picker.is_some() =>
                    {
                        let entry = app
                            .cmd_picker
                            .as_ref()
                            .and_then(|picker| picker.filtered.get(picker.selected))
                            .copied();
                        if let Some(entry) = entry {
                            app.input = if entry.args.is_empty() {
                                entry.name.to_string()
                            } else {
                                format!("{} ", entry.name)
                            };
                        }
                        app.cmd_picker = None;
                        app.dirty = true;
                    }
                    Event::Key(KeyEvent { code: KeyCode::Enter, .. })
                        if app.cmd_picker.is_some() =>
                    {
                        let entry = app
                            .cmd_picker
                            .as_ref()
                            .and_then(|picker| picker.filtered.get(picker.selected))
                            .copied();
                        app.cmd_picker = None;
                        if let Some(entry) = entry {
                            app.input = if entry.args.is_empty() {
                                entry.name.to_string()
                            } else {
                                format!("{} ", entry.name)
                            };
                            if entry.args.is_empty() {
                                app.submit_input().await;
                            }
                        }
                        app.dirty = true;
                    }
                    Event::Key(KeyEvent { code: KeyCode::Char(c), .. }) => {
                        let was_empty = app.input.is_empty();
                        app.input.push(c);
                        if app.cmd_picker.is_some() {
                            app.refilter_command_picker();
                        } else if c == '/' && was_empty {
                            app.open_command_picker();
                        }
                        app.dirty = true;
                    }
                    Event::Key(KeyEvent { code: KeyCode::Backspace, .. }) => {
                        app.input.pop();
                        if app.cmd_picker.is_some() {
                            app.refilter_command_picker();
                        }
                        app.dirty = true;
                    }
                    Event::Key(KeyEvent { code: KeyCode::Enter, .. }) => {
                        app.submit_input().await;
                        app.dirty = true;
                    }
                    Event::Key(KeyEvent { code: KeyCode::Esc, .. }) => {
                        app.cmd_picker = None;
                        app.input.clear();
                        app.dirty = true;
                    }
                    Event::Resize(_, _) => app.dirty = true,
                    _ => {}
                }
            }
        }
    }
}

fn render(app: &mut App, stdout: &mut io::Stdout) -> io::Result<()> {
    let (width, height) = crossterm::terminal::size().unwrap_or((80, 24));
    let width = width.max(40) as usize;
    let inner = width.saturating_sub(4);
    queue!(stdout, MoveTo(0, 0), Clear(ClearType::All))?;

    app.anim_frame = app.anim_frame.wrapping_add(1);
    let art = ascii_art(&app.xophi.state, app.xophi.attention_pct(), app.anim_frame);
    let mut lines: Vec<StyledLine> = Vec::new();
    lines.push(StyledLine::new(border_top(inner), Some(Color::DarkCyan)));
    for art_line in &art {
        lines.push(StyledLine::new(
            format!(
                "║  {:<width$}  ║",
                art_line,
                width = inner.saturating_sub(4)
            ),
            Some(Color::Magenta),
        ));
    }
    lines.push(StyledLine::new(
        format!(
            "║  {:<width$}  ║",
            "x0phi the zocksling",
            width = inner.saturating_sub(4)
        ),
        Some(Color::Cyan),
    ));
    lines.push(StyledLine::new(
        format!("╠{}╣", "═".repeat(inner)),
        Some(Color::DarkCyan),
    ));

    let status = match &app.xophi.state {
        XophiState::Visiting { .. } => "Visiting YOU!",
        XophiState::Digesting { .. } => "Digesting...",
        XophiState::Sleeping => "Asleep (no peers)",
        XophiState::Hopping { .. } => "Hopping!",
        XophiState::Unhatched => "Observing",
        XophiState::Hatching { .. } => "Hatching...",
    };
    let bar_color = match app.xophi.attention_pct() {
        0..=25 => Color::Red,
        26..=55 => Color::Yellow,
        _ => Color::Green,
    };
    lines.push(StyledLine::new(
        format!(
            "║  {:<width$}║",
            format!(
                "Attention: {}",
                attention_bar(app.xophi.attention_pct(), 20)
            ),
            width = inner.saturating_sub(2)
        ),
        Some(bar_color),
    ));
    lines.push(StyledLine::new(
        format!(
            "║  {:<width$}║",
            format!(
                "Jobbies: {:<4}│  Status: {}",
                app.xophi.jobbie_count, status
            ),
            width = inner.saturating_sub(2)
        ),
        Some(Color::DarkYellow),
    ));
    lines.push(StyledLine::new(
        format!(
            "║  {:<width$}║",
            format!(
                "Latest: {}",
                app.xophi
                    .latest_jobbie_addr
                    .as_deref()
                    .map(|a| crate::jobbie::truncate(a, 16))
                    .unwrap_or_else(|| "(none)".into())
            ),
            width = inner.saturating_sub(2)
        ),
        Some(Color::DarkYellow),
    ));
    lines.push(StyledLine::new(
        format!("╠{}╣", "═".repeat(inner)),
        Some(Color::DarkCyan),
    ));

    let picker_height = app
        .cmd_picker
        .as_ref()
        .map_or(0, |picker| picker.filtered.len().min(5) + 2);
    let picker_bottom = (height as usize).saturating_sub(3);
    let log_bottom = picker_bottom.saturating_sub(picker_height);
    let log_capacity = log_bottom.saturating_sub(lines.len());
    let mut log_lines: Vec<StyledLine> = Vec::new();
    for line in &app.log {
        let color = log_color(line);
        for wrapped in wrap(line, inner.saturating_sub(4)) {
            log_lines.push(StyledLine::new(
                format!("║  {:<width$}  ║", wrapped, width = inner.saturating_sub(4)),
                color,
            ));
        }
    }
    if log_lines.len() > log_capacity {
        log_lines.drain(..log_lines.len() - log_capacity);
    }
    lines.extend(log_lines);
    while lines.len() < log_bottom {
        lines.push(StyledLine::new(
            format!("║  {:<width$}  ║", "", width = inner.saturating_sub(4)),
            None,
        ));
    }
    if let Some(picker) = &app.cmd_picker {
        lines.extend(picker_lines(picker, inner));
    }
    lines.push(StyledLine::new(
        format!("╠{}╣", "═".repeat(inner)),
        Some(Color::DarkCyan),
    ));
    let input = if app.cmd_picker.is_some() {
        app.input.clone()
    } else {
        format!("{} (type / for commands)", app.input)
    };
    lines.push(StyledLine::new(
        format!("║  > {:<width$}║", input, width = inner.saturating_sub(4)),
        Some(Color::White),
    ));
    lines.push(StyledLine::new(
        format!("╚{}╝", "═".repeat(inner)),
        Some(Color::DarkCyan),
    ));

    for line in lines.iter().take(height as usize) {
        if let Some(color) = line.color {
            queue!(
                stdout,
                SetForegroundColor(color),
                Print(&line.text),
                ResetColor,
                Print("\r\n")
            )?;
        } else {
            queue!(stdout, Print(&line.text), Print("\r\n"))?;
        }
    }
    stdout.flush()
}

fn picker_lines(picker: &CommandPicker, inner: usize) -> Vec<StyledLine> {
    let content_width = inner.saturating_sub(8);
    let mut lines = Vec::new();
    lines.push(StyledLine::new(
        format!("║  ┌{}┐  ║", "─".repeat(content_width.saturating_add(2))),
        Some(Color::DarkGrey),
    ));
    for (idx, entry) in picker.filtered.iter().take(5).enumerate() {
        let marker = if idx == picker.selected { "▸ " } else { "  " };
        let command = if entry.args.is_empty() {
            entry.name.to_string()
        } else {
            format!("{} {}", entry.name, entry.args)
        };
        let text: String = format!("{marker}{command}  {}", entry.description)
            .chars()
            .take(content_width)
            .collect();
        let color = if idx == picker.selected {
            Color::Cyan
        } else {
            Color::DarkGrey
        };
        lines.push(StyledLine::new(
            format!("║  │ {:<width$} │  ║", text, width = content_width),
            Some(color),
        ));
    }
    lines.push(StyledLine::new(
        format!("║  └{}┘  ║", "─".repeat(content_width.saturating_add(2))),
        Some(Color::DarkGrey),
    ));
    lines
}

fn log_color(line: &str) -> Option<Color> {
    if line.starts_with("x0phi:") {
        Some(Color::Magenta)
    } else if line.starts_with("you:") {
        Some(Color::Green)
    } else if line.starts_with('~') {
        Some(Color::Cyan)
    } else if line.starts_with('!') {
        Some(Color::Red)
    } else {
        None
    }
}

fn border_top(inner: usize) -> String {
    format!("╔{}╗", "═".repeat(inner))
}

fn attention_bar(pct: u8, width: usize) -> String {
    let filled = (pct as usize * width) / 100;
    format!(
        "[{}{}] {}%",
        "█".repeat(filled),
        "░".repeat(width.saturating_sub(filled)),
        pct
    )
}

fn wrap(text: &str, width: usize) -> Vec<String> {
    if width == 0 {
        return vec![text.to_string()];
    }
    let mut out = Vec::new();
    let mut current = String::new();
    for word in text.split_whitespace() {
        if current.is_empty() {
            current.push_str(word);
        } else if current.chars().count() + 1 + word.chars().count() <= width {
            current.push(' ');
            current.push_str(word);
        } else {
            out.push(std::mem::take(&mut current));
            current.push_str(word);
        }
    }
    if !current.is_empty() {
        out.push(current);
    }
    if out.is_empty() {
        out.push(String::new());
    }
    out
}

fn ascii_art(state: &XophiState, attention_pct: u8, frame: u32) -> Vec<String> {
    let (pad, face, body) = match state {
        XophiState::Visiting { .. } if attention_pct > 50 => (0, "( x 0 x )", "/| _ _ |\\"),
        XophiState::Visiting { .. } if attention_pct > 25 => match frame / 20 % 2 {
            0 => (0, "( x 0 x )", "/| _ _ |\\"),
            _ => (0, "( x _ x )", "/| _ _ |\\"),
        },
        XophiState::Visiting { .. } => match frame / 30 % 2 {
            0 => (0, "( - _ - )", "/| _ _ |\\"),
            _ => (0, "( -   - )", "/| _ _ |\\"),
        },
        XophiState::Digesting { .. } => match frame / 6 % 4 {
            0 => (0, "( x _ x )", "/| ~~~ |\\"),
            1 => (0, "( x o x )", "/| === |\\"),
            2 => (0, "( x _ x )", "/| *** |\\"),
            _ => (0, "( x ~ x )", "/| === |\\"),
        },
        XophiState::Sleeping => match frame / 40 % 3 {
            0 => (0, "( - _ - ) z", "/| _ _ |\\"),
            1 => (0, "( - _ - ) zZ", "/| _ _ |\\"),
            _ => (0, "( - _ - ) zZz", "/| _ _ |\\"),
        },
        XophiState::Hopping { .. } => match frame / 4 % 4 {
            0 => (0, "( > 0 < )", "/| _ _ |\\"),
            1 => (2, "( > 0 < )", "/| _ _ |\\"),
            2 => (4, "( > 0 < )", "/| _ _ |\\"),
            _ => (2, "( > 0 < )", "/| _ _ |\\"),
        },
        XophiState::Unhatched | XophiState::Hatching { .. } => match frame / 20 % 2 {
            0 => (0, "( ? _ ? )", "/| _ _ |\\"),
            _ => (0, "( ? . ? )", "/| _ _ |\\"),
        },
    };
    let feet = match state {
        XophiState::Visiting { .. } if attention_pct > 50 && frame / 10 % 2 == 1 => "\\|   |/",
        _ => " |/   \\|",
    };
    let pad = " ".repeat(pad);
    vec![
        format!("{pad}{face}"),
        format!("{pad}{body}"),
        format!("{pad}{feet}"),
    ]
}

fn short_id(id: &str) -> String {
    if id.len() <= 12 {
        id.to_string()
    } else {
        let head: String = id.chars().take(6).collect();
        let tail: String = {
            let n = id.chars().count();
            if n >= 4 { id.chars().skip(n - 4).collect() } else { String::new() }
        };
        format!("{head}…{tail}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attention_bar_scales() {
        assert_eq!(attention_bar(0, 10), "[░░░░░░░░░░] 0%");
        assert_eq!(attention_bar(100, 10), "[██████████] 100%");
        assert!(attention_bar(50, 10).starts_with("[█████"));
    }

    #[test]
    fn wrap_respects_width() {
        let lines = wrap("hello world this is fine", 11);
        assert!(lines.iter().all(|l| l.chars().count() <= 11));
        assert_eq!(lines[0], "hello world");
    }

    #[test]
    fn art_changes_with_state() {
        let normal = ascii_art(
            &XophiState::Visiting {
                host_agent: "h".into(),
                attention: crate::state::attention::AttentionMeter::new(),
                arrived_at: std::time::Instant::now(),
            },
            80,
            0,
        );
        assert_eq!(normal[0], "( x 0 x )");
        let sleepy = ascii_art(&XophiState::Sleeping, 0, 0);
        assert_eq!(sleepy[0], "( - _ - ) z");
    }
}