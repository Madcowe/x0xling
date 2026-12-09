//! x0phi state machine.
//!
//! `Xophi` owns state, attention, personality, and telemetry. [`Xophi::tick`]
//! advances time and returns [`XophiAction`]s for the caller to execute —
//! publishing gossip, storing jobbies, printing to the TUI. Keeping I/O out
//! of the state machine makes every transition unit-testable.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use rand::Rng;

use crate::personality::engine::PersonalityEngine;
use crate::personality::telemetry::MachineAura;
use crate::protocol::messages::{GossipMessage, MessageKind, MessageLog};
use crate::protocol::singleton::{choose_hop_target, now_ms};
use crate::state::attention::AttentionMeter;

pub const DIGESTION_MIN_SECS: f32 = 8.0;
pub const DIGESTION_MAX_SECS: f32 = 12.0;

#[derive(Debug, Clone)]
pub enum XophiState {
    Unhatched,
    Hatching {
        deadline: Instant,
    },
    Visiting {
        host_agent: String,
        attention: AttentionMeter,
        arrived_at: Instant,
    },
    Digesting {
        host_agent: String,
        snack: String,
        feeder_agent: String,
        attention: AttentionMeter,
        progress: f32,
        started_at: Instant,
        duration: Duration,
    },
    Hopping {
        from_agent: String,
        to_agent: Option<String>,
    },
    Sleeping,
}

#[derive(Debug, Clone)]
pub enum XophiAction {
    Publish(GossipMessage),
    Say(String),
    /// Digestion finished — caller runs the jobbie storage pipeline.
    CreateJobbie {
        snack: String,
        feeder_agent: String,
        digestion_tale: String,
    },
    /// Attention hit zero; caller should move x0phi (or put her to sleep).
    Hop {
        to_agent: Option<String>,
        reason: String,
    },
    SaveState,
}

#[derive(Clone)]
pub struct Xophi {
    pub state: XophiState,
    pub latest_jobbie_addr: Option<String>,
    pub jobbie_count: u32,
    pub personality: PersonalityEngine,
    pub telemetry: MachineAura,
}

impl Xophi {
    pub fn new(personality: PersonalityEngine, telemetry: MachineAura) -> Self {
        Self {
            state: XophiState::Unhatched,
            latest_jobbie_addr: None,
            jobbie_count: 0,
            personality,
            telemetry,
        }
    }

    pub fn is_hosting(&self) -> bool {
        matches!(
            self.state,
            XophiState::Visiting { .. } | XophiState::Digesting { .. }
        )
    }

    pub fn host_agent(&self) -> Option<&str> {
        match &self.state {
            XophiState::Visiting { host_agent, .. } | XophiState::Digesting { host_agent, .. } => {
                Some(host_agent)
            }
            XophiState::Hopping { from_agent, .. } => Some(from_agent),
            _ => None,
        }
    }

    pub fn attention(&self) -> Option<&AttentionMeter> {
        match &self.state {
            XophiState::Visiting { attention, .. } | XophiState::Digesting { attention, .. } => {
                Some(attention)
            }
            _ => None,
        }
    }

    pub fn attention_pct(&self) -> u8 {
        self.attention().map(AttentionMeter::percent).unwrap_or(0)
    }

    pub fn hatch(&mut self, host_agent: String) -> String {
        let vars = self.context_vars(&host_agent);
        let greeting = self.generate("greetings", &vars);
        self.state = XophiState::Visiting {
            host_agent,
            attention: AttentionMeter::new(),
            arrived_at: Instant::now(),
        };
        greeting
    }

    /// Fresh boot after the previous host disappeared.
    pub fn recover(&mut self, host_agent: String) -> String {
        let mut vars = self.context_vars(&host_agent);
        vars.push((
            "address",
            self.latest_jobbie_addr
                .clone()
                .unwrap_or_else(|| "nowhere".into()),
        ));
        let recovery = self.generate("recovery", &vars);
        self.state = XophiState::Visiting {
            host_agent,
            attention: AttentionMeter::with_value(60.0),
            arrived_at: Instant::now(),
        };
        recovery
    }

    /// Variables available to every template: telemetry + peer identity.
    fn context_vars(&self, peer: &str) -> Vec<(&'static str, String)> {
        let mut vars = self.telemetry.chat_vars();
        vars.push(("peer_name", short_peer(peer)));
        vars.push(("jobbie_count", self.jobbie_count.to_string()));
        vars.push(("attention_pct", self.attention_pct().to_string()));
        vars
    }

    pub fn go_to_sleep(&mut self) {
        self.state = XophiState::Sleeping;
    }

    pub fn wake_on(&mut self, host_agent: String) -> String {
        self.hatch(host_agent)
    }

    /// Handle a chat message; returns x0phi's reply.
    pub fn receive_chat(&mut self, text: &str, vars: &[(&str, String)]) -> String {
        if let XophiState::Visiting { attention, .. } = &mut self.state {
            attention.chat_boost();
        }
        let mut vars = vars.to_vec();
        vars.push(("msg", text.to_string()));
        let reply = self.generate("chat_replies", &vars);
        if reply.is_empty() {
            "*blinks* ...hi!!".to_string()
        } else {
            reply
        }
    }

    /// React to a lure. Returns the reaction line.
    pub fn receive_lure(&mut self, bait: &str, vars: &[(&str, String)]) -> String {
        if let XophiState::Visiting { attention, .. } = &mut self.state {
            attention.lure_drain();
        }
        let mut vars = vars.to_vec();
        vars.push(("bait", bait.to_string()));
        self.generate("lure_reactions", &vars)
    }

    /// Start digesting a snack. Returns the snack reaction, if she can eat.
    pub fn begin_feed(
        &mut self,
        feeder_agent: String,
        snack: String,
        vars: &[(&str, String)],
        rng: &mut impl Rng,
    ) -> Option<String> {
        let host_agent = match &self.state {
            XophiState::Visiting { host_agent, .. } => host_agent.clone(),
            _ => return None,
        };
        let mut attention = AttentionMeter::new();
        attention.feed_boost();
        let mut vars = vars.to_vec();
        vars.push(("snack", snack.clone()));
        let reaction = self.generate("snack_reactions", &vars);
        let fallback = format!("*nom* {snack}!!");
        let duration_secs = rng.random_range(DIGESTION_MIN_SECS..=DIGESTION_MAX_SECS);
        self.state = XophiState::Digesting {
            host_agent,
            snack,
            feeder_agent,
            attention,
            progress: 0.0,
            started_at: Instant::now(),
            duration: Duration::from_secs_f32(duration_secs),
        };
        Some(if reaction.is_empty() {
            fallback
        } else {
            reaction
        })
    }

    /// Advance time by one tick (called every ~100ms).
    pub fn tick(&mut self, own_agent_id: &str, rng: &mut impl Rng) -> Vec<XophiAction> {
        let mut actions = Vec::new();
        match &mut self.state {
            XophiState::Unhatched | XophiState::Hatching { .. } | XophiState::Sleeping => {}
            XophiState::Visiting {
                host_agent,
                attention,
                ..
            } => {
                attention.tick();
                if attention.is_bored() {
                    let from = host_agent.clone();
                    self.state = XophiState::Hopping {
                        from_agent: from,
                        to_agent: None,
                    };
                    actions.push(XophiAction::Hop {
                        to_agent: None,
                        reason: "bored".into(),
                    });
                    actions.push(XophiAction::SaveState);
                }
            }
            XophiState::Digesting {
                host_agent,
                snack,
                feeder_agent,
                attention,
                progress,
                started_at,
                duration,
            } => {
                attention.tick();
                let elapsed = started_at.elapsed().as_secs_f32();
                *progress = (elapsed / duration.as_secs_f32()).clamp(0.0, 1.0);
                if *progress >= 1.0 {
                    let snack = snack.clone();
                    let feeder = feeder_agent.clone();
                    let host = host_agent.clone();
                    let tale = self.digestion_tale(&snack);
                    self.state = XophiState::Visiting {
                        host_agent: host,
                        attention: AttentionMeter::with_value(55.0),
                        arrived_at: Instant::now(),
                    };
                    actions.push(XophiAction::CreateJobbie {
                        snack,
                        feeder_agent: feeder,
                        digestion_tale: tale,
                    });
                    actions.push(XophiAction::SaveState);
                }
            }
            XophiState::Hopping { .. } => {}
        }
        let _ = (own_agent_id, rng);
        actions
    }

    /// Resolve a hop: choose a target from lures/discovered agents.
    pub fn choose_hop(
        &mut self,
        log: &MessageLog,
        discovered_agents: &[String],
        own_agent_id: &str,
        rng: &mut impl Rng,
    ) -> Option<String> {
        let target = choose_hop_target(log, discovered_agents, own_agent_id, now_ms(), rng);
        if let XophiState::Hopping { to_agent, .. } = &mut self.state {
            *to_agent = target.clone();
        }
        target
    }

    /// Build the departure message after a hop target is chosen.
    pub fn departure(
        &self,
        from_agent: &str,
        to_agent: Option<String>,
        reason: &str,
    ) -> GossipMessage {
        GossipMessage::new(
            from_agent,
            MessageKind::Departure {
                from_agent: from_agent.to_string(),
                to_agent,
                reason: reason.to_string(),
            },
        )
    }

    /// Build the heartbeat for the current state.
    pub fn heartbeat(&self, own_agent_id: &str) -> GossipMessage {
        crate::protocol::singleton::heartbeat(
            own_agent_id,
            self.attention_pct(),
            self.host_agent().map(str::to_string),
            self.latest_jobbie_addr.clone(),
            self.jobbie_count,
        )
    }

    /// Record a freshly born jobbie and build its gossip announcement.
    pub fn record_jobbie(
        &mut self,
        autonomi_addr: String,
        snack: &str,
        tale: &str,
        vars: &[(&str, String)],
    ) -> (GossipMessage, String) {
        self.latest_jobbie_addr = Some(autonomi_addr.clone());
        self.jobbie_count = self.jobbie_count.saturating_add(1);
        let preview: String = tale.chars().take(100).collect();
        let announcement = GossipMessage::new(
            "",
            MessageKind::JobbieBorn {
                autonomi_addr,
                snack: snack.to_string(),
                tale_preview: preview,
            },
        );
        let mut vars = vars.to_vec();
        vars.push(("jobbie_count", self.jobbie_count.to_string()));
        vars.push((
            "address",
            self.latest_jobbie_addr.clone().unwrap_or_default(),
        ));
        vars.push(("snack", snack.to_string()));
        let celebration = self.generate("jobbie_celebrations", &vars);
        (announcement, celebration)
    }

    /// Build a low-attention musing, if one hasn't been said recently.
    pub fn bored_musing(&mut self, vars: &[(&str, String)]) -> String {
        self.generate("bored_musings", vars)
    }

    pub fn attention_warning(&mut self, vars: &[(&str, String)]) -> String {
        let mut vars = vars.to_vec();
        vars.push(("attention_pct", self.attention_pct().to_string()));
        self.generate("attention_warnings", &vars)
    }

    fn digestion_tale(&mut self, snack: &str) -> String {
        let mut vars: Vec<(&str, String)> = self.telemetry.jobbie_vars();
        vars.push(("snack", snack.to_string()));
        vars.push(("jobbie_count", (self.jobbie_count + 1).to_string()));
        self.generate("digestion_tales", &vars)
    }

    fn generate(&mut self, category: &str, vars: &[(&str, String)]) -> String {
        let owned: HashMap<&str, &str> = vars.iter().map(|(k, v)| (*k, v.as_str())).collect();
        self.personality.generate(category, &owned)
    }
}
fn short_peer(id: &str) -> String {
    if id.len() <= 12 {
        id.to_string()
    } else {
        let head: String = id.chars().take(6).collect();
        let tail: String = {
            let n = id.chars().count();
            if n >= 4 {
                id.chars().skip(n - 4).collect()
            } else {
                String::new()
            }
        };
        format!("{head}…{tail}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::personality::corpus::CORPUS;
    use crate::protocol::messages::MessageKind;
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    fn xophi() -> Xophi {
        let personality = PersonalityEngine::with_seed(CORPUS, 9);
        Xophi::new(personality, MachineAura::gather())
    }

    fn vars() -> Vec<(&'static str, String)> {
        vec![("os", "linux".into()), ("peer_name", "sam".into())]
    }

    #[test]
    fn hatch_transitions_to_visiting() {
        let mut x = xophi();
        assert!(!x.is_hosting());
        let greeting = x.hatch("host-a".into());
        assert!(!greeting.is_empty());
        assert!(x.is_hosting());
        assert_eq!(x.host_agent(), Some("host-a"));
        assert_eq!(x.attention_pct(), 100);
    }

    #[test]
    fn chat_boosts_and_replies() {
        let mut x = xophi();
        x.hatch("host".into());
        let reply = x.receive_chat("hello little one", &vars());
        assert!(!reply.is_empty());
        assert_eq!(x.attention_pct(), 100);
    }

    #[test]
    fn lure_drains_attention() {
        let mut x = xophi();
        x.hatch("host".into());
        assert_eq!(x.attention_pct(), 100);
        x.receive_lure("shiny electrons", &vars());
        assert_eq!(x.attention_pct(), 85);
    }

    #[test]
    fn feed_runs_digestion_to_completion() {
        let mut x = xophi();
        x.hatch("host".into());
        let mut rng = StdRng::seed_from_u64(2);
        let reaction = x.begin_feed(
            "feeder".into(),
            "quantum spaghetti".into(),
            &vars(),
            &mut rng,
        );
        assert!(reaction.is_some());
        assert!(matches!(x.state, XophiState::Digesting { .. }));

        let mut create = None;
        for _ in 0..200 {
            for action in x.tick("host", &mut rng) {
                if let XophiAction::CreateJobbie { snack, .. } = action {
                    create = Some(snack);
                }
            }
            if create.is_some() {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        assert_eq!(create.as_deref(), Some("quantum spaghetti"));
        assert!(matches!(x.state, XophiState::Visiting { .. }));
    }

    #[test]
    fn boredom_triggers_hop() {
        let mut x = xophi();
        x.hatch("host".into());
        if let XophiState::Visiting { attention, .. } = &mut x.state {
            attention.value = 0.0;
        }
        let mut rng = StdRng::seed_from_u64(4);
        let actions = x.tick("host", &mut rng);
        assert!(actions.iter().any(|a| matches!(a, XophiAction::Hop { .. })));
        assert!(matches!(x.state, XophiState::Hopping { .. }));
    }

    #[test]
    fn record_jobbie_increments_chain() {
        let mut x = xophi();
        let (announcement, celebration) =
            x.record_jobbie("ab12".into(), "spaghetti", "a tale", &vars());
        assert_eq!(x.jobbie_count, 1);
        assert_eq!(x.latest_jobbie_addr.as_deref(), Some("ab12"));
        assert!(!celebration.is_empty());
        match announcement.kind {
            MessageKind::JobbieBorn { autonomi_addr, .. } => {
                assert_eq!(autonomi_addr, "ab12")
            }
            other => panic!("wrong kind: {other:?}"),
        }
    }
    #[test]
    fn hatch_and_recover_substitute_placeholders() {
        for seed in 0..50u64 {
            let personality = PersonalityEngine::with_seed(CORPUS, seed);
            let mut x = Xophi::new(personality, MachineAura::gather());
            let greeting = x.hatch("abcdef0123456789".into());
            assert!(
                !greeting.contains("{peer_name}"),
                "seed {seed} leaked placeholder: {greeting}"
            );
            assert!(
                !greeting.contains("{os}") && !greeting.contains("{ram_gb}"),
                "seed {seed} leaked telemetry placeholder: {greeting}"
            );
            let recovery = x.recover("abcdef0123456789".into());
            assert!(
                !recovery.contains("{address}"),
                "seed {seed} leaked placeholder: {recovery}"
            );
        }
    }
}
