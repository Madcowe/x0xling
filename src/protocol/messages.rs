//! Gossip wire protocol for the shared `x0xling` topic.
//!
//! Every message shares one envelope with a UUID for dedup and a
//! `from_agent` stamp. The inner [`MessageKind`] is tagged in snake_case
//! so payload dumps stay readable on a public topic.

use std::collections::VecDeque;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::protocol::singleton::now_ms;

pub const MESSAGE_LOG_CAPACITY: usize = 500;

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

    pub fn to_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(self).unwrap_or_default()
    }

    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        serde_json::from_slice(bytes).ok()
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
            capacity,
        }
    }

    /// Insert if unseen. Returns `true` when the message was new.
    pub fn insert(&mut self, message: GossipMessage) -> bool {
        if self.messages.iter().any(|m| m.id == message.id) {
            return false;
        }
        if self.messages.len() >= self.capacity {
            self.messages.pop_front();
        }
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
            "abc",
            MessageKind::Heartbeat {
                attention_pct: 42,
                visiting_agent: Some("abc".into()),
                latest_jobbie_addr: None,
                jobbie_count: 3,
            },
        );
        let parsed = GossipMessage::from_bytes(&msg.to_bytes()).unwrap();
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
        let first = GossipMessage::new("a", MessageKind::HatchAttempt {});
        assert!(log.insert(first.clone()));
        assert!(!log.insert(first));
        assert_eq!(log.len(), 1);
        log.insert(GossipMessage::new("b", MessageKind::Lure { bait_text: "x".into() }));
        log.insert(GossipMessage::new("c", MessageKind::Lure { bait_text: "y".into() }));
        assert_eq!(log.len(), 2);
        assert!(log.latest_of_kind("hatch_attempt").is_none());
        assert!(log.latest_of_kind("lure").is_some());
    }
}