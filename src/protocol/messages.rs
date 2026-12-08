//! Gossip wire protocol for the shared `x0xling` topic.
//!
//! Every message shares one envelope with a UUID for dedup and a
//! `from_agent` stamp. The inner [`MessageKind`] is tagged in snake_case
//! so payload dumps stay readable on a public topic.

use std::collections::{HashMap, VecDeque};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::protocol::singleton::now_ms;

pub const MESSAGE_LOG_CAPACITY: usize = 500;
const MAX_GOSSIP_BYTES: usize = 65_536;
const MAX_GOSSIP_STRING_BYTES: usize = 4_096;
const MAX_GOSSIP_FUTURE_SKEW_MS: u64 = 60_000;

pub fn valid_agent_id(id: &str) -> bool {
    id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit())
}

pub fn valid_address(address: &str) -> bool {
    valid_agent_id(address)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GossipMessage {
    pub id: String,
    pub kind: MessageKind,
    pub from_agent: String,
    pub timestamp_ms: u64,
}

impl GossipMessage {
    pub fn new(from_agent: impl Into<String>, kind: MessageKind) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            kind,
            from_agent: from_agent.into(),
            timestamp_ms: now_ms(),
        }
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, String> {
        serde_json::to_vec(self).map_err(|e| format!("gossip serialize failed: {e}"))
    }

    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        if bytes.len() > MAX_GOSSIP_BYTES {
            return None;
        }
        let msg: GossipMessage = serde_json::from_slice(bytes).ok()?;
        (strings_within_limit(&msg)
            && Uuid::parse_str(&msg.id).is_ok()
            && valid_agent_id(&msg.from_agent)
            && msg.timestamp_ms <= now_ms().saturating_add(MAX_GOSSIP_FUTURE_SKEW_MS)
            && now_ms().saturating_sub(msg.timestamp_ms) <= 24 * 60 * 60 * 1000)
            .then_some(msg)
    }

    pub fn kind_name(&self) -> &'static str {
        match &self.kind {
            MessageKind::Heartbeat { .. } => "heartbeat",
            MessageKind::Arrival { .. } => "arrival",
            MessageKind::Departure { .. } => "departure",
            MessageKind::Lure { .. } => "lure",
            MessageKind::Chat { .. } => "chat",
            MessageKind::ChatReply { .. } => "chat_reply",
            MessageKind::FeedOffer { .. } => "feed_offer",
            MessageKind::FeedAccepted { .. } => "feed_accepted",
            MessageKind::JobbieBorn { .. } => "jobbie_born",
            MessageKind::HatchAttempt { .. } => "hatch_attempt",
            MessageKind::HatchClaimed { .. } => "hatch_claimed",
        }
    }
}

fn strings_within_limit(msg: &GossipMessage) -> bool {
    let max = MAX_GOSSIP_STRING_BYTES;
    let kind_ok = match &msg.kind {
        MessageKind::Heartbeat {
            latest_jobbie_addr,
            visiting_agent,
            ..
        } => {
            latest_jobbie_addr.as_ref().is_none_or(|s| valid_address(s))
                && visiting_agent.as_ref().is_none_or(|s| valid_agent_id(s))
        }
        MessageKind::Arrival { host_agent } => valid_agent_id(host_agent),
        MessageKind::Departure {
            from_agent,
            to_agent,
            reason,
        } => {
            valid_agent_id(from_agent)
                && to_agent.as_ref().is_none_or(|s| valid_agent_id(s))
                && reason.len() <= max
        }
        MessageKind::Lure { bait_text } => bait_text.len() <= max,
        MessageKind::Chat { text } | MessageKind::ChatReply { text } => text.len() <= max,
        MessageKind::FeedOffer { snack } => snack.len() <= max,
        MessageKind::FeedAccepted { snack, reaction } => {
            snack.len() <= max && reaction.len() <= max
        }
        MessageKind::JobbieBorn {
            autonomi_addr,
            snack,
            tale_preview,
        } => valid_address(autonomi_addr) && snack.len() <= max && tale_preview.len() <= max,
        MessageKind::HatchAttempt {} | MessageKind::HatchClaimed {} => true,
    };
    kind_ok
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MessageKind {
    Heartbeat {
        attention_pct: u8,
        visiting_agent: Option<String>,
        latest_jobbie_addr: Option<String>,
        jobbie_count: u32,
    },
    Arrival {
        host_agent: String,
    },
    Departure {
        from_agent: String,
        to_agent: Option<String>,
        reason: String,
    },
    Lure {
        bait_text: String,
    },
    Chat {
        text: String,
    },
    ChatReply {
        text: String,
    },
    FeedOffer {
        snack: String,
    },
    FeedAccepted {
        snack: String,
        reaction: String,
    },
    JobbieBorn {
        autonomi_addr: String,
        snack: String,
        tale_preview: String,
    },
    HatchAttempt {},
    HatchClaimed {},
}

/// Bounded, deduplicating message history.
pub struct MessageLog {
    messages: VecDeque<GossipMessage>,
    seen: HashMap<String, usize>,
    next_sequence: usize,
    capacity: usize,
}

impl Default for MessageLog {
    fn default() -> Self {
        Self::new(MESSAGE_LOG_CAPACITY)
    }
}

impl MessageLog {
    pub fn new(capacity: usize) -> Self {
        Self {
            messages: VecDeque::with_capacity(capacity.min(1024)),
            seen: HashMap::with_capacity(capacity.min(1024)),
            next_sequence: 0,
            capacity,
        }
    }

    /// Insert if unseen. Returns `true` when the message was new.
    pub fn insert(&mut self, message: GossipMessage) -> bool {
        if self.seen.contains_key(&message.id) {
            return false;
        }
        if self.messages.len() >= self.capacity
            && let Some(oldest) = self.messages.pop_front()
        {
            self.seen.remove(&oldest.id);
        }
        self.seen.insert(message.id.clone(), self.next_sequence);
        self.next_sequence = self.next_sequence.wrapping_add(1);
        self.messages.push_back(message);
        true
    }

    pub fn latest_of_kind(&self, name: &str) -> Option<&GossipMessage> {
        self.messages.iter().rev().find(|m| m.kind_name() == name)
    }

    pub fn latest_heartbeat(&self) -> Option<&GossipMessage> {
        self.latest_of_kind("heartbeat")
    }

    pub fn latest_hatch_attempt(&self) -> Option<&GossipMessage> {
        self.latest_of_kind("hatch_attempt")
    }

    pub fn len(&self) -> usize {
        self.messages.len()
    }

    pub fn is_empty(&self) -> bool {
        self.messages.is_empty()
    }

    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &GossipMessage> {
        self.messages.iter()
    }

    pub fn since(&self, timestamp_ms: u64) -> impl Iterator<Item = &GossipMessage> {
        self.messages
            .iter()
            .filter(move |m| m.timestamp_ms >= timestamp_ms)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_serialization() {
        let msg = GossipMessage::new(
            "a".repeat(64),
            MessageKind::Heartbeat {
                attention_pct: 42,
                visiting_agent: Some("a".repeat(64)),
                latest_jobbie_addr: None,
                jobbie_count: 3,
            },
        );
        let parsed = GossipMessage::from_bytes(&msg.to_bytes().unwrap()).unwrap();
        assert_eq!(parsed.id, msg.id);
        assert!(matches!(
            parsed.kind,
            MessageKind::Heartbeat {
                attention_pct: 42,
                jobbie_count: 3,
                ..
            }
        ));
    }

    #[test]
    fn dedup_and_capacity() {
        let mut log = MessageLog::new(2);
        let first = GossipMessage::new("a".repeat(64), MessageKind::HatchAttempt {});
        assert!(log.insert(first.clone()));
        assert!(!log.insert(first));
        assert_eq!(log.len(), 1);
        log.insert(GossipMessage::new(
            "b".repeat(64),
            MessageKind::Lure {
                bait_text: "x".into(),
            },
        ));
        log.insert(GossipMessage::new(
            "c".repeat(64),
            MessageKind::Lure {
                bait_text: "y".into(),
            },
        ));
        assert_eq!(log.len(), 2);
        assert!(log.latest_of_kind("hatch_attempt").is_none());
        assert!(log.latest_of_kind("lure").is_some());
    }

    #[test]
    fn rejects_invalid_identity_address_and_old_message() {
        let valid = GossipMessage::new("a".repeat(64), MessageKind::HatchAttempt {});
        let mut malformed = valid.clone();
        malformed.from_agent = "forged".into();
        assert!(GossipMessage::from_bytes(&malformed.to_bytes().unwrap()).is_none());

        let mut malformed = valid.clone();
        malformed.kind = MessageKind::JobbieBorn {
            autonomi_addr: "not-an-address".into(),
            snack: "snack".into(),
            tale_preview: "tale".into(),
        };
        assert!(GossipMessage::from_bytes(&malformed.to_bytes().unwrap()).is_none());

        let mut malformed = valid;
        malformed.timestamp_ms = 1;
        assert!(GossipMessage::from_bytes(&malformed.to_bytes().unwrap()).is_none());
    }
}
