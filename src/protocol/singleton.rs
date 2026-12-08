//! Singleton lifecycle: listen-before-hatch, heartbeat, recovery, hopping.
//!
//! Exactly one peer hosts x0phi at a time. A 5s listen window avoids
//! duplicate hatches; a 3s tiebreak window resolves simultaneous attempts
//! by lexicographically smallest agent id. Heartbeats every 5s prove
//! liveness; 30s of silence lets anyone re-hatch.

use std::collections::HashSet;
use std::time::Duration;

use futures_util::Stream;
use rand::Rng;
use rand::seq::IndexedRandom;

use crate::net::x0x::{SseEvent, X0XLING_TOPIC, X0xClient};
use crate::protocol::messages::{GossipMessage, MessageKind, MessageLog};

pub const LISTEN_WINDOW: Duration = Duration::from_secs(5);
pub const TIEBREAK_WINDOW: Duration = Duration::from_secs(3);
pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
pub const HOST_TIMEOUT: Duration = Duration::from_secs(30);
pub const LURE_MEMORY: Duration = Duration::from_secs(60);

pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        // A pre-epoch clock has no usable network time.
        .unwrap_or(0)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HatchDecision {
    /// We won (or nobody challenged us) — host x0phi.
    Host,
    /// Somebody else is hosting — observe.
    Observe,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SingletonRole {
    Hosting,
    Observing,
    Sleeping,
}

/// The lexicographically lowest agent id wins a hatch tiebreak.
pub fn hatch_winner(own_agent_id: &str, attempts: &HashSet<String>) -> String {
    attempts
        .iter()
        .chain(std::iter::once(&own_agent_id.to_string()))
        .min()
        .cloned()
        .unwrap_or_else(|| own_agent_id.to_string())
}

/// A lure collected while x0phi was visiting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LureRecord {
    pub from_agent: String,
    pub bait_text: String,
    pub timestamp_ms: u64,
}

pub fn recent_lures(log: &MessageLog, now_ms: u64) -> Vec<LureRecord> {
    let cutoff = now_ms.saturating_sub(LURE_MEMORY.as_millis() as u64);
    let mut seen = HashSet::new();
    let mut lures = Vec::new();
    for msg in log.since(cutoff) {
        if let MessageKind::Lure { bait_text } = &msg.kind
            && seen.insert(msg.from_agent.clone())
        {
            lures.push(LureRecord {
                from_agent: msg.from_agent.clone(),
                bait_text: bait_text.clone(),
                timestamp_ms: msg.timestamp_ms,
            });
        }
    }
    lures
}

/// score = word_count * 2 + rand(0..20) + recency bonus.
pub fn score_lure(lure: &LureRecord, now_ms: u64, random_roll: u32) -> u32 {
    let word_count = lure.bait_text.split_whitespace().count() as u32;
    let age_ms = now_ms.saturating_sub(lure.timestamp_ms);
    let recency = if age_ms < 10_000 {
        10
    } else if age_ms < 30_000 {
        5
    } else {
        0
    };
    word_count * 2 + random_roll.min(19) + recency
}

pub fn pick_best_lure(lures: &[LureRecord], now_ms: u64, rng: &mut impl Rng) -> Option<String> {
    lures
        .iter()
        .map(|lure| (score_lure(lure, now_ms, rng.random_range(0..20)), lure))
        .max_by_key(|(score, _)| *score)
        .map(|(_, lure)| lure.from_agent.clone())
}

/// Pick a random discovered agent (excluding self), if any.
pub fn pick_random_agent(
    discovered: &[String],
    own_agent_id: &str,
    rng: &mut impl Rng,
) -> Option<String> {
    let candidates: Vec<&String> = discovered
        .iter()
        .filter(|id| id.as_str() != own_agent_id)
        .collect();
    candidates.choose(rng).map(|id| (*id).clone())
}

/// `true` when a heartbeat is older than the 30s host timeout.
pub fn heartbeat_is_stale(last_heartbeat_ms: Option<u64>, now_ms: u64) -> bool {
    match last_heartbeat_ms {
        None => true,
        Some(ts) => ts > now_ms || now_ms - ts > HOST_TIMEOUT.as_millis() as u64,
    }
}

/// Tracks the hosting peer's liveness from observed heartbeats.
#[derive(Debug, Clone, Default)]
pub struct HostTracker {
    pub host_agent: Option<String>,
    pub last_heartbeat_ms: Option<u64>,
    pub latest_jobbie_addr: Option<String>,
    pub jobbie_count: u32,
    pub attention_pct: u8,
}

impl HostTracker {
    pub fn observe(&mut self, msg: &GossipMessage) {
        if let MessageKind::Heartbeat {
            attention_pct,
            visiting_agent: _,
            latest_jobbie_addr,
            jobbie_count,
        } = &msg.kind
        {
            self.host_agent = Some(msg.from_agent.clone());
            self.last_heartbeat_ms = Some(msg.timestamp_ms);
            self.attention_pct = *attention_pct;
            self.jobbie_count = *jobbie_count;
            self.latest_jobbie_addr = latest_jobbie_addr.clone();
        }
    }

    pub fn is_stale(&self, now_ms: u64) -> bool {
        heartbeat_is_stale(self.last_heartbeat_ms, now_ms)
    }

    pub fn clear(&mut self) {
        self.host_agent = None;
        self.last_heartbeat_ms = None;
    }
}

/// Outcome of the full listen-before-hatch sequence.
#[derive(Debug, Clone)]
pub struct HatchOutcome {
    pub decision: HatchDecision,
    pub host_agent: Option<String>,
    pub recovered_jobbie_addr: Option<String>,
}

/// Step 1–2: listen 5s for an existing x0phi on the shared SSE stream.
///
/// Returns `Some(host)` when a heartbeat/hatch claim was heard.
pub async fn listen_for_life(
    stream: &mut (impl Stream<Item = SseEvent> + Unpin),
    log: &mut MessageLog,
    tracker: &mut HostTracker,
) -> Option<String> {
    let deadline = tokio::time::sleep(LISTEN_WINDOW);
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            _ = &mut deadline => return None,
            event = futures_util::StreamExt::next(stream) => {
                let event = event?;
                let Some(msg) = event.gossip_message() else { continue };
                match &msg.kind {
                    MessageKind::Heartbeat { .. } => {
                        tracker.observe(&msg);
                        let host = msg.from_agent.clone();
                        log.insert(msg);
                        return Some(host);
                    }
                    MessageKind::HatchClaimed { .. } => {
                        let host = msg.from_agent.clone();
                        tracker.host_agent = Some(host.clone());
                        tracker.last_heartbeat_ms = Some(msg.timestamp_ms);
                        log.insert(msg);
                        return Some(host);
                    }
                    _ => { log.insert(msg); }
                }
            }
        }
    }
}

/// Steps 4–6: announce intent, collect 3s of competing attempts, decide.
pub async fn run_hatch_tiebreak(
    client: &X0xClient,
    own_agent_id: &str,
    log: &mut MessageLog,
    tracker: &mut HostTracker,
    stream: &mut (impl Stream<Item = SseEvent> + Unpin),
) -> HatchDecision {
    let attempt = GossipMessage::new(own_agent_id, MessageKind::HatchAttempt {});
    let Ok(attempt_bytes) = attempt.to_bytes() else {
        return HatchDecision::Observe;
    };
    if client.publish(X0XLING_TOPIC, &attempt_bytes).await.is_err() {
        return HatchDecision::Observe;
    }
    log.insert(attempt);

    let mut attempts: HashSet<String> = HashSet::new();
    attempts.insert(own_agent_id.to_string());

    let deadline = tokio::time::sleep(TIEBREAK_WINDOW);
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            _ = &mut deadline => break,
            event = futures_util::StreamExt::next(stream) => {
                // Without a stream we cannot see competing attempts; never self-elect.
                let Some(event) = event else { return HatchDecision::Observe };
                let Some(msg) = event.gossip_message() else { continue };
                match &msg.kind {
                    MessageKind::HatchAttempt { .. } => {
                        attempts.insert(msg.from_agent.clone());
                        log.insert(msg);
                    }
                    MessageKind::HatchClaimed { .. } => {
                        let host = msg.from_agent.clone();
                        tracker.host_agent = Some(host);
                        tracker.last_heartbeat_ms = Some(msg.timestamp_ms);
                        log.insert(msg);
                        return HatchDecision::Observe;
                    }
                    MessageKind::Heartbeat { .. } => {
                        tracker.observe(&msg);
                        log.insert(msg);
                        return HatchDecision::Observe;
                    }
                    _ => { log.insert(msg); }
                }
            }
        }
    }

    if hatch_winner(own_agent_id, &attempts) == own_agent_id {
        HatchDecision::Host
    } else {
        HatchDecision::Observe
    }
}

/// Full startup sequence. On winning, publishes `HatchClaimed` and returns
/// the recovered jobbie address (if any) for trail continuity.
pub async fn listen_before_hatch(
    client: &X0xClient,
    own_agent_id: &str,
    log: &mut MessageLog,
    tracker: &mut HostTracker,
    saved_jobbie_addr: Option<String>,
) -> HatchOutcome {
    let mut stream = match client.subscribe_sse(X0XLING_TOPIC).await {
        Ok(stream) => stream,
        Err(_) => {
            // An SSE outage hides existing hosts and competitors, so self-electing
            // could create multiple singleton hosts. Observe until a later retry.
            return HatchOutcome {
                decision: HatchDecision::Observe,
                host_agent: tracker.host_agent.clone(),
                recovered_jobbie_addr: tracker.latest_jobbie_addr.clone(),
            };
        }
    };

    if let Some(host) = listen_for_life(&mut stream, log, tracker).await {
        return HatchOutcome {
            decision: HatchDecision::Observe,
            host_agent: Some(host),
            recovered_jobbie_addr: tracker.latest_jobbie_addr.clone(),
        };
    }

    match run_hatch_tiebreak(client, own_agent_id, log, tracker, &mut stream).await {
        HatchDecision::Observe => HatchOutcome {
            decision: HatchDecision::Observe,
            host_agent: tracker.host_agent.clone(),
            recovered_jobbie_addr: tracker.latest_jobbie_addr.clone(),
        },
        HatchDecision::Host => {
            let claimed = GossipMessage::new(own_agent_id, MessageKind::HatchClaimed {});
            let Ok(claimed_bytes) = claimed.to_bytes() else {
                return HatchOutcome {
                    decision: HatchDecision::Observe,
                    host_agent: tracker.host_agent.clone(),
                    recovered_jobbie_addr: tracker.latest_jobbie_addr.clone(),
                };
            };
            if let Err(e) = client.publish(X0XLING_TOPIC, &claimed_bytes).await {
                eprintln!("warning: failed to announce hatch claim: {e}");
                return HatchOutcome {
                    decision: HatchDecision::Observe,
                    host_agent: tracker.host_agent.clone(),
                    recovered_jobbie_addr: tracker.latest_jobbie_addr.clone(),
                };
            }
            log.insert(claimed);
            tracker.host_agent = Some(own_agent_id.to_string());
            tracker.last_heartbeat_ms = Some(now_ms());
            if tracker.latest_jobbie_addr.is_none() {
                tracker.latest_jobbie_addr = saved_jobbie_addr;
            }
            HatchOutcome {
                decision: HatchDecision::Host,
                host_agent: Some(own_agent_id.to_string()),
                recovered_jobbie_addr: tracker.latest_jobbie_addr.clone(),
            }
        }
    }
}

/// Build a heartbeat for the current x0phi state.
pub fn heartbeat(
    own_agent_id: &str,
    attention_pct: u8,
    visiting_agent: Option<String>,
    latest_jobbie_addr: Option<String>,
    jobbie_count: u32,
) -> GossipMessage {
    GossipMessage::new(
        own_agent_id,
        MessageKind::Heartbeat {
            attention_pct,
            visiting_agent,
            latest_jobbie_addr,
            jobbie_count,
        },
    )
}

/// Decide where x0phi goes when attention hits zero.
pub fn choose_hop_target(
    log: &MessageLog,
    discovered_agents: &[String],
    own_agent_id: &str,
    now_ms: u64,
    rng: &mut impl Rng,
) -> Option<String> {
    let lures = recent_lures(log, now_ms);
    if !lures.is_empty() {
        return pick_best_lure(&lures, now_ms, rng);
    }
    pick_random_agent(discovered_agents, own_agent_id, rng)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    #[test]
    fn lex_lowest_wins() {
        let mut attempts = HashSet::new();
        attempts.insert("ffff".to_string());
        attempts.insert("0001".to_string());
        attempts.insert("abcd".to_string());
        assert_eq!(hatch_winner("abcd", &attempts), "0001");
        assert_eq!(hatch_winner("zzzz", &HashSet::new()), "zzzz");
    }

    #[test]
    fn lure_scoring_formula() {
        let now = 100_000;
        let lure = LureRecord {
            from_agent: "peer".into(),
            bait_text: "shiny electrons please".into(),
            timestamp_ms: now - 5_000,
        };
        // 3 words * 2 + roll 7 + 10 recency
        assert_eq!(score_lure(&lure, now, 7), 6 + 7 + 10);
        let older = LureRecord {
            timestamp_ms: now - 20_000,
            ..lure.clone()
        };
        assert_eq!(score_lure(&older, now, 7), 6 + 7 + 5);
        let stale = LureRecord {
            timestamp_ms: now - 45_000,
            ..lure
        };
        assert_eq!(score_lure(&stale, now, 7), 6 + 7);
    }

    #[test]
    fn best_lure_prefers_words_and_recency() {
        let now = 200_000;
        let old_wordy = LureRecord {
            from_agent: "old-and-wordy".into(),
            bait_text: "one two three four five six".into(),
            timestamp_ms: now - 50_000,
        };
        let fresh = LureRecord {
            from_agent: "fresh".into(),
            bait_text: "two words".into(),
            timestamp_ms: now - 1_000,
        };
        // Same random roll: fresh wins on recency; two extra words overcome it.
        assert!(score_lure(&fresh, now, 5) > score_lure(&old_wordy, now, 5));
        let mut wordier = old_wordy.clone();
        wordier.bait_text = "one two three four five six seven eight nine ten".into();
        assert!(score_lure(&wordier, now, 5) > score_lure(&fresh, now, 5));
        let mut rng = StdRng::seed_from_u64(7);
        let winner = pick_best_lure(&[old_wordy, fresh], now, &mut rng).unwrap();
        assert!(!winner.is_empty());
    }

    #[test]
    fn host_timeout_logic() {
        assert!(heartbeat_is_stale(None, 100_000));
        assert!(!heartbeat_is_stale(Some(90_000), 100_000));
        assert!(heartbeat_is_stale(Some(60_000), 100_000));
        assert!(heartbeat_is_stale(Some(100_001), 100_000));
    }

    #[test]
    fn recent_lures_dedupes_and_expires() {
        let mut log = MessageLog::new(10);
        let now = 200_000;
        let mk = |ts, from: &str, text: &str| GossipMessage {
            id: uuid::Uuid::new_v4().to_string(),
            kind: MessageKind::Lure {
                bait_text: text.into(),
            },
            from_agent: from.into(),
            timestamp_ms: ts,
        };
        log.insert(mk(now - 70_000, "expired", "old"));
        log.insert(mk(now - 5_000, "peer", "first"));
        log.insert(mk(now - 4_000, "peer", "second"));
        let lures = recent_lures(&log, now);
        assert_eq!(lures.len(), 1);
        assert_eq!(lures[0].bait_text, "first");
    }

    #[test]
    fn hop_prefers_lure_then_random_agent() {
        let mut log = MessageLog::new(10);
        let now = 500_000;
        log.insert(GossipMessage {
            id: "l1".into(),
            kind: MessageKind::Lure {
                bait_text: "come here".into(),
            },
            from_agent: "lurer".into(),
            timestamp_ms: now - 1_000,
        });
        let mut rng = StdRng::seed_from_u64(1);
        assert_eq!(
            choose_hop_target(&log, &["a".into(), "b".into()], "me", now, &mut rng),
            Some("lurer".into())
        );
        let mut rng = StdRng::seed_from_u64(1);
        let empty = MessageLog::new(10);
        let target = choose_hop_target(&empty, &["a".into(), "b".into()], "me", now, &mut rng);
        assert!(target == Some("a".into()) || target == Some("b".into()));
        let mut rng = StdRng::seed_from_u64(1);
        assert_eq!(choose_hop_target(&empty, &[], "me", now, &mut rng), None);
    }
}
