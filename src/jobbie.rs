//! Jobbie schema, creation pipeline, and trail retrieval.
//!
//! A jobbie is an immutable, publicly readable memory pellet: pretty JSON
//! stored on Autonomi with `previous_jobbies` links forming a DAG trail.

use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer, Serialize};

use crate::net::autonomi::{AutStore, CliAutStore};
use crate::nmtb::NmtbClient;
use crate::personality::telemetry::MachineAura;
use crate::protocol::messages::GossipMessage;
use crate::state::xophi::Xophi;
use std::fmt;

pub const JOBBIE_VERSION: u8 = 2;
const MAX_TRAIL_DEPTH: usize = 1000;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Jobbie {
    pub version: u8,
    pub timestamp: String,
    pub feeder_agent_id: String,
    pub machine_aura: MachineAura,
    pub snack: String,
    pub digestion_tale: String,
    #[serde(
        default,
        alias = "previous_jobbie",
        deserialize_with = "deserialize_previous_jobbies"
    )]
    pub previous_jobbies: Vec<String>,
    pub jobbie_number: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot_number: Option<u64>,
}

/// Accept v1 (`"previous_jobbie": "addr"` / `null`) and v2
/// (`"previous_jobbies": ["addr", ...]`) encodings.
fn deserialize_previous_jobbies<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<String>, D::Error> {
    struct PreviousVisitor;

    impl<'de> Visitor<'de> for PreviousVisitor {
        type Value = Vec<String>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a string, an array of strings, or null")
        }

        fn visit_str<E: de::Error>(self, value: &str) -> Result<Vec<String>, E> {
            Ok(vec![value.to_string()])
        }

        fn visit_none<E: de::Error>(self) -> Result<Vec<String>, E> {
            Ok(Vec::new())
        }

        fn visit_unit<E: de::Error>(self) -> Result<Vec<String>, E> {
            Ok(Vec::new())
        }

        fn visit_some<D: Deserializer<'de>>(self, d: D) -> Result<Vec<String>, D::Error> {
            Deserialize::deserialize(d)
        }

        fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Vec<String>, A::Error> {
            let mut out = Vec::new();
            while let Some(value) = seq.next_element()? {
                out.push(value);
            }
            Ok(out)
        }
    }

    d.deserialize_any(PreviousVisitor)
}

impl Jobbie {
    pub fn new(
        feeder_agent_id: impl Into<String>,
        machine_aura: MachineAura,
        snack: impl Into<String>,
        digestion_tale: impl Into<String>,
        previous_jobbies: Vec<String>,
        jobbie_number: u32,
        slot_number: Option<u64>,
    ) -> Self {
        Self {
            version: JOBBIE_VERSION,
            timestamp: chrono::Utc::now().to_rfc3339(),
            feeder_agent_id: feeder_agent_id.into(),
            machine_aura,
            snack: snack.into(),
            digestion_tale: digestion_tale.into(),
            previous_jobbies,
            jobbie_number,
            slot_number,
        }
    }

    pub fn to_pretty_json(&self) -> String {
        serde_json::to_string_pretty(self).unwrap_or_default()
    }
}

#[derive(Debug, Clone)]
pub enum JobbieOutcome {
    Stored {
        jobbie: Jobbie,
        address: String,
        cost: Option<String>,
        celebration: String,
        announcement: GossipMessage,
    },
    Orphaned {
        jobbie: Jobbie,
        path: String,
        warning: String,
        celebration: String,
    },
}

impl JobbieOutcome {
    pub fn address(&self) -> Option<&str> {
        match self {
            JobbieOutcome::Stored { address, .. } => Some(address),
            JobbieOutcome::Orphaned { .. } => None,
        }
    }

    pub fn celebration(&self) -> &str {
        match self {
            JobbieOutcome::Stored { celebration, .. }
            | JobbieOutcome::Orphaned { celebration, .. } => celebration,
        }
    }

    pub fn announcement(&self) -> Option<&GossipMessage> {
        match self {
            JobbieOutcome::Stored { announcement, .. } => Some(announcement),
            JobbieOutcome::Orphaned { .. } => None,
        }
    }
}

/// Run the full creation pipeline: build JSON, quote, upload, chain, announce.
///
/// `store` is the Autonomi backend (`None` when `ant` is unavailable).
/// `cost_client` is the CLI backend when cost quoting is available.
/// `nmtb` claims a global slot for the jobbie when available.
pub async fn create_and_store_jobbie(
    store: Option<&dyn AutStore>,
    cost_client: Option<&CliAutStore>,
    nmtb: Option<&NmtbClient>,
    xophi: &mut Xophi,
    feeder_agent_id: &str,
    snack: &str,
    digestion_tale: &str,
) -> JobbieOutcome {
    let telemetry = MachineAura::gather();
    xophi.telemetry = telemetry.clone();
    let previous_jobbies = xophi.latest_jobbie_addr.clone().into_iter().collect();
    let jobbie_number = xophi.jobbie_count.saturating_add(1);

    let Some(store) = store else {
        let jobbie = Jobbie::new(
            feeder_agent_id,
            telemetry,
            snack,
            digestion_tale,
            previous_jobbies,
            jobbie_number,
            None,
        );
        return orphan_jobbie(
            xophi,
            jobbie,
            "Autonomi portal is closed (ant CLI unavailable)",
        );
    };

    // The slot must be known before upload: it is embedded in the immutable
    // jobbie and the slot pointer is immutable once written.
    let mut slot_number = match nmtb {
        Some(nmtb) => match nmtb.find_frontier(None).await {
            Ok(frontier) => Some(frontier),
            Err(_) => None,
        },
        None => None,
    };

    let mut attempts = 0;
    loop {
        let jobbie = Jobbie::new(
            feeder_agent_id,
            telemetry.clone(),
            snack,
            digestion_tale,
            previous_jobbies.clone(),
            jobbie_number,
            slot_number,
        );
        let json = jobbie.to_pretty_json();
        let temp_path =
            std::env::temp_dir().join(format!("x0xling-jobbie-{}.json", uuid::Uuid::new_v4()));
        if let Err(e) = tokio::fs::write(&temp_path, &json).await {
            return orphan_jobbie(xophi, jobbie, &format!("temp write failed: {e}"));
        }
        let cost = match cost_client {
            Some(cli) => cli.cost(&temp_path).await.ok().map(|c| c.to_string()),
            None => None,
        };
        let uploaded = store.upload_public(json.as_bytes()).await;
        let _ = tokio::fs::remove_file(&temp_path).await;

        let address = match uploaded {
            Ok(address) => address,
            Err(e) => {
                return orphan_jobbie(xophi, jobbie, &format!("Autonomi upload failed: {e}"));
            }
        };

        if let (Some(nmtb), Some(slot)) = (nmtb, slot_number) {
            match nmtb
                .register_slot(&crate::nmtb::slot_name(slot), &address)
                .await
            {
                Ok(()) => {}
                Err(e) if e.starts_with("slot already taken") && attempts < 5 => {
                    attempts += 1;
                    slot_number = Some(slot + 1);
                    continue;
                }
                Err(_) => {
                    // NMTB write failed for a non-contention reason. Keep the
                    // local trail valid by storing a slot-less copy.
                    slot_number = None;
                    continue;
                }
            }
        }

        let (mut announcement, celebration) = xophi.record_jobbie(
            address.clone(),
            snack,
            digestion_tale,
            &xophi.telemetry.jobbie_vars(),
        );
        // The announcement's from_agent is filled by the caller, which
        // owns the local agent identity.
        announcement.from_agent = String::new();
        return JobbieOutcome::Stored {
            jobbie,
            address,
            cost,
            celebration,
            announcement,
        };
    }
}

fn orphan_jobbie(xophi: &mut Xophi, jobbie: Jobbie, reason: &str) -> JobbieOutcome {
    let warning =
        format!("x0phi tried to leave a jobbie but the Autonomi portal was closed! ({reason})");
    let path = crate::persist::save_orphan(&jobbie)
        .map(|p| p.display().to_string())
        .unwrap_or_else(|_| "<unwritable>".into());
    let mut vars: Vec<(&str, String)> = xophi.telemetry.jobbie_vars();
    vars.push(("snack", jobbie.snack.clone()));
    vars.push(("jobbie_count", (xophi.jobbie_count + 1).to_string()));
    let celebration = xophi.personality.generate(
        "jobbie_celebrations",
        &vars.iter().map(|(k, v)| (*k, v.as_str())).collect(),
    );
    JobbieOutcome::Orphaned {
        jobbie,
        path,
        warning,
        celebration,
    }
}

/// Walk `previous_jobbies` links from `address`, newest/BFS-first.
///
/// Each entry pairs the jobbie with the storage address it was fetched from;
/// that address is the key for any follow-up reads (and for map coordinates).
pub async fn fetch_trail(
    store: &dyn AutStore,
    address: &str,
) -> Result<Vec<(String, Jobbie)>, String> {
    let mut trail = Vec::new();
    let mut queue = std::collections::VecDeque::from([address.to_string()]);
    let mut visited = std::collections::HashSet::new();

    while let Some(addr) = queue.pop_front() {
        if trail.len() >= MAX_TRAIL_DEPTH {
            return Err(format!(
                "trail exceeds maximum depth ({MAX_TRAIL_DEPTH}); possible adversarial chain"
            ));
        }
        if !visited.insert(addr.clone()) {
            continue; // cycle guard
        }
        let bytes = store
            .download(&addr)
            .await
            .map_err(|e| format!("failed to fetch {addr}: {e}"))?;
        let jobbie: Jobbie = serde_json::from_slice(&bytes)
            .map_err(|e| format!("jobbie at {addr} is not valid JSON: {e}"))?;
        queue.extend(jobbie.previous_jobbies.iter().cloned());
        trail.push((addr, jobbie));
    }
    Ok(trail)
}

/// Format a trail for human display (one block per jobbie).
pub fn format_trail_human(trail: &[(String, Jobbie)]) -> String {
    if trail.is_empty() {
        return "No jobbies found. The trail is cold.".to_string();
    }
    let mut out = String::new();
    for (i, (_, jobbie)) in trail.iter().enumerate() {
        out.push_str(&format!(
            "{}. jobbie #{} — {}\n   snack: {}\n   tale:  {}\n   feeder: {}\n",
            i + 1,
            jobbie.jobbie_number,
            jobbie.timestamp,
            jobbie.snack,
            truncate(&jobbie.digestion_tale, 100),
            jobbie.feeder_agent_id,
        ));
        if let Some(slot) = jobbie.slot_number {
            out.push_str(&format!("   nmtb slot: {slot}\n"));
        }
        if !jobbie.previous_jobbies.is_empty() {
            out.push_str(&format!(
                "   previous: {}\n",
                jobbie.previous_jobbies.join(", ")
            ));
        }
    }
    out
}

pub fn truncate(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    let mut out: String = text.chars().take(max_chars).collect();
    out.push('…');
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::personality::corpus::CORPUS;
    use crate::personality::engine::PersonalityEngine;

    fn test_xophi() -> Xophi {
        Xophi::new(
            PersonalityEngine::with_seed(CORPUS, 5),
            MachineAura::gather(),
        )
    }

    #[test]
    fn jobbie_roundtrips_json() {
        let jobbie = Jobbie::new(
            "feeder",
            MachineAura::gather(),
            "quantum spaghetti",
            "the tale",
            Vec::new(),
            1,
            Some(42),
        );
        let raw = jobbie.to_pretty_json();
        let parsed: Jobbie = serde_json::from_str(&raw).unwrap();
        assert_eq!(parsed, jobbie);
        assert_eq!(parsed.version, 2);
        assert!(parsed.previous_jobbies.is_empty());
        assert_eq!(parsed.slot_number, Some(42));
    }

    #[test]
    fn v1_json_deserializes_into_v2() {
        let aura = serde_json::to_string(&MachineAura::gather()).unwrap();
        let raw = format!(
            r#"{{
                "version": 1,
                "timestamp": "2026-01-01T00:00:00Z",
                "feeder_agent_id": "feeder",
                "machine_aura": {aura},
                "snack": "old snack",
                "digestion_tale": "old tale",
                "previous_jobbie": "abc123",
                "jobbie_number": 7
            }}"#
        );
        let parsed: Jobbie = serde_json::from_str(&raw).unwrap();
        assert_eq!(parsed.previous_jobbies, vec!["abc123".to_string()]);
        assert_eq!(parsed.slot_number, None);

        let raw_null = raw.replace("\"abc123\"", "null");
        let parsed_null: Jobbie = serde_json::from_str(&raw_null).unwrap();
        assert!(parsed_null.previous_jobbies.is_empty());
    }

    #[test]
    fn orphan_path_when_no_store() {
        let mut xophi = test_xophi();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let outcome = runtime.block_on(create_and_store_jobbie(
            None, None, None, &mut xophi, "feeder", "snack", "tale",
        ));
        assert!(matches!(outcome, JobbieOutcome::Orphaned { .. }));
        assert!(!outcome.celebration().is_empty());
    }

    #[test]
    fn trail_walk_is_bfs_over_all_parents() {
        struct FakeStore;
        #[async_trait::async_trait]
        impl AutStore for FakeStore {
            async fn upload_public(
                &self,
                _data: &[u8],
            ) -> Result<String, crate::net::autonomi::AutError> {
                unreachable!()
            }
            async fn download(
                &self,
                address: &str,
            ) -> Result<Vec<u8>, crate::net::autonomi::AutError> {
                let (snack, prev): (&str, Vec<&str>) = match address {
                    "merge" => ("merge snack", vec!["left", "right"]),
                    "left" => ("left snack", vec!["root"]),
                    "right" => ("right snack", vec!["root"]),
                    "root" => ("root snack", vec![]),
                    _ => return Err(crate::net::autonomi::AutError("missing".into())),
                };
                let jobbie = Jobbie::new(
                    "f",
                    MachineAura::gather(),
                    snack,
                    "t",
                    prev.into_iter().map(String::from).collect(),
                    1,
                    None,
                );
                Ok(jobbie.to_pretty_json().into_bytes())
            }
        }
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let trail = runtime.block_on(fetch_trail(&FakeStore, "merge")).unwrap();
        let order: Vec<&str> = trail.iter().map(|(addr, _)| addr.as_str()).collect();
        assert_eq!(order, vec!["merge", "left", "right", "root"]);
    }

    #[test]
    fn human_format_is_nonempty() {
        let jobbie = Jobbie::new(
            "f",
            MachineAura::gather(),
            "snack",
            "tale",
            Vec::new(),
            1,
            Some(3),
        );
        let text = format_trail_human(&[("addr".into(), jobbie)]);
        assert!(text.contains("jobbie #1"));
        assert!(text.contains("snack"));
        assert!(text.contains("nmtb slot: 3"));
        assert_eq!(
            format_trail_human(&[]),
            "No jobbies found. The trail is cold."
        );
    }
}
