//! Jobbie schema, creation pipeline, and trail retrieval.
//!
//! A jobbie is an immutable, publicly readable memory pellet: pretty JSON
//! stored on Autonomi with a `previous_jobbie` link forming a trail.

use serde::{Deserialize, Serialize};

use crate::net::autonomi::{AutStore, CliAutStore};
use crate::personality::telemetry::MachineAura;
use crate::protocol::messages::GossipMessage;
use crate::state::xophi::Xophi;

pub const JOBBIE_VERSION: u8 = 1;
const MAX_TRAIL_DEPTH: usize = 1000;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Jobbie {
    pub version: u8,
    pub timestamp: String,
    pub feeder_agent_id: String,
    pub machine_aura: MachineAura,
    pub snack: String,
    pub digestion_tale: String,
    pub previous_jobbie: Option<String>,
    pub jobbie_number: u32,
}

impl Jobbie {
    pub fn new(
        feeder_agent_id: impl Into<String>,
        machine_aura: MachineAura,
        snack: impl Into<String>,
        digestion_tale: impl Into<String>,
        previous_jobbie: Option<String>,
        jobbie_number: u32,
    ) -> Self {
        Self {
            version: JOBBIE_VERSION,
            timestamp: chrono::Utc::now().to_rfc3339(),
            feeder_agent_id: feeder_agent_id.into(),
            machine_aura,
            snack: snack.into(),
            digestion_tale: digestion_tale.into(),
            previous_jobbie,
            jobbie_number,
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
pub async fn create_and_store_jobbie(
    store: Option<&dyn AutStore>,
    cost_client: Option<&CliAutStore>,
    xophi: &mut Xophi,
    feeder_agent_id: &str,
    snack: &str,
    digestion_tale: &str,
) -> JobbieOutcome {
    let telemetry = MachineAura::gather();
    xophi.telemetry = telemetry.clone();

    let jobbie = Jobbie::new(
        feeder_agent_id,
        telemetry,
        snack,
        digestion_tale,
        xophi.latest_jobbie_addr.clone(),
        xophi.jobbie_count.saturating_add(1),
    );

    let Some(store) = store else {
        return orphan_jobbie(xophi, jobbie, "Autonomi portal is closed (ant CLI unavailable)");
    };

    let json = jobbie.to_pretty_json();
    let temp_path = std::env::temp_dir().join(format!(
        "x0xling-jobbie-{}.json",
        uuid::Uuid::new_v4()
    ));
    if let Err(e) = tokio::fs::write(&temp_path, &json).await {
        return orphan_jobbie(xophi, jobbie, &format!("temp write failed: {e}"));
    }

    let cost = match cost_client {
        Some(cli) => cli.cost(&temp_path).await.ok().map(|c| c.to_string()),
        None => None,
    };

    let uploaded = store.upload_public(json.as_bytes()).await;
    let _ = tokio::fs::remove_file(&temp_path).await;

    match uploaded {
        Ok(address) => {
            let (mut announcement, celebration) = xophi.record_jobbie(
                address.clone(),
                snack,
                digestion_tale,
                &xophi.telemetry.jobbie_vars(),
            );
            // The announcement's from_agent is filled by the caller, which
            // owns the local agent identity.
            announcement.from_agent = String::new();
            JobbieOutcome::Stored {
                jobbie,
                address,
                cost,
                celebration,
                announcement,
            }
        }
        Err(e) => orphan_jobbie(xophi, jobbie, &format!("Autonomi upload failed: {e}")),
    }
}

fn orphan_jobbie(xophi: &mut Xophi, jobbie: Jobbie, reason: &str) -> JobbieOutcome {
    let warning = format!("x0phi tried to leave a jobbie but the Autonomi portal was closed! ({reason})");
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

/// Walk `previous_jobbie` links from `address`, newest first.
///
/// Each entry pairs the jobbie with the storage address it was fetched from;
/// that address is the key for any follow-up reads (and for map coordinates).
pub async fn fetch_trail(
    store: &dyn AutStore,
    address: &str,
) -> Result<Vec<(String, Jobbie)>, String> {
    let mut trail = Vec::new();
    let mut current = Some(address.to_string());
    let mut visited = std::collections::HashSet::new();

    while let Some(addr) = current {
        if trail.len() >= MAX_TRAIL_DEPTH {
            return Err(format!("trail exceeds maximum depth ({MAX_TRAIL_DEPTH}); possible adversarial chain"));
        }
        if !visited.insert(addr.clone()) {
            break; // cycle guard
        }
        let bytes = store
            .download(&addr)
            .await
            .map_err(|e| format!("failed to fetch {addr}: {e}"))?;
        let jobbie: Jobbie = serde_json::from_slice(&bytes)
            .map_err(|e| format!("jobbie at {addr} is not valid JSON: {e}"))?;
        current = jobbie.previous_jobbie.clone();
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
        if let Some(prev) = &jobbie.previous_jobbie {
            out.push_str(&format!("   previous: {prev}\n"));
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
    use crate::personality::engine::PersonalityEngine;
    use crate::personality::corpus::CORPUS;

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
            None,
            1,
        );
        let raw = jobbie.to_pretty_json();
        let parsed: Jobbie = serde_json::from_str(&raw).unwrap();
        assert_eq!(parsed, jobbie);
        assert_eq!(parsed.version, 1);
        assert_eq!(parsed.previous_jobbie, None);
    }

    #[test]
    fn orphan_path_when_no_store() {
        let mut xophi = test_xophi();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let outcome = runtime.block_on(create_and_store_jobbie(
            None,
            None,
            &mut xophi,
            "feeder",
            "snack",
            "tale",
        ));
        assert!(matches!(outcome, JobbieOutcome::Orphaned { .. }));
        assert!(!outcome.celebration().is_empty());
    }

    #[test]
    fn trail_walk_order_and_cycle_guard() {
        struct FakeStore;
        #[async_trait::async_trait]
        impl AutStore for FakeStore {
            async fn upload_public(&self, _data: &[u8]) -> Result<String, crate::net::autonomi::AutError> {
                unreachable!()
            }
            async fn download(&self, address: &str) -> Result<Vec<u8>, crate::net::autonomi::AutError> {
                let (snack, prev) = match address {
                    "new" => ("new snack", Some("old")),
                    "old" => ("old snack", Some("loop")),
                    "loop" => ("loop snack", Some("new")),
                    _ => return Err(crate::net::autonomi::AutError("missing".into())),
                };
                let jobbie = Jobbie::new("f", MachineAura::gather(), snack, "t", prev.map(String::from), 1);
                Ok(jobbie.to_pretty_json().into_bytes())
            }
        }
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let trail = runtime.block_on(fetch_trail(&FakeStore, "new")).unwrap();
        assert_eq!(trail.len(), 3);
        assert_eq!(trail[0].0, "new");
        assert_eq!(trail[0].1.snack, "new snack");
        assert_eq!(trail[1].0, "old");
        assert_eq!(trail[1].1.snack, "old snack");
        assert_eq!(trail[2].0, "loop");
        assert_eq!(trail[2].1.snack, "loop snack");
    }

    #[test]
    fn human_format_is_nonempty() {
        let jobbie = Jobbie::new("f", MachineAura::gather(), "snack", "tale", None, 1);
        let text = format_trail_human(&[("addr".into(), jobbie)]);
        assert!(text.contains("jobbie #1"));
        assert!(text.contains("snack"));
        assert_eq!(format_trail_human(&[]), "No jobbies found. The trail is cold.");
    }
}