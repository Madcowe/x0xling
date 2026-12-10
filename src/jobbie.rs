//! Jobbie schema, creation pipeline, and trail retrieval.
//!
//! A jobbie is an immutable, publicly readable memory pellet: pretty JSON
//! stored on Autonomi with `previous_jobbies` links forming a DAG trail.

use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer, Serialize};

use crate::net::autonomi::{AutStore, CliAutStore};
use crate::nmtb::NmtbClient;
use crate::personality::telemetry::MachineAura;
use crate::protocol::messages::{GossipMessage, valid_address};
use crate::state::xophi::Xophi;
use std::fmt;

pub const JOBBIE_VERSION: u8 = 3;
const MAX_TRAIL_DEPTH: usize = 1000;
const MAX_JOBBIE_BYTES: usize = 1_048_576;
const MAX_JOBBIE_LINKS: usize = 64;
const MAX_JOBBIE_STRING_BYTES: usize = 65_536;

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
}

fn validate_jobbie(jobbie: &Jobbie) -> Result<(), String> {
    if jobbie.version == 0 || jobbie.version > JOBBIE_VERSION {
        return Err(format!("unsupported jobbie version {}", jobbie.version));
    }
    if jobbie.previous_jobbies.len() > MAX_JOBBIE_LINKS {
        return Err(format!(
            "too many parent links (maximum {MAX_JOBBIE_LINKS})"
        ));
    }
    if jobbie
        .previous_jobbies
        .iter()
        .any(|addr| !valid_address(addr))
    {
        return Err("invalid parent Autonomi address".into());
    }
    if [
        &jobbie.feeder_agent_id,
        &jobbie.snack,
        &jobbie.digestion_tale,
    ]
    .iter()
    .any(|s| s.len() > MAX_JOBBIE_STRING_BYTES)
    {
        return Err("jobbie string exceeds size limit".into());
    }
    chrono::DateTime::parse_from_rfc3339(&jobbie.timestamp)
        .map_err(|_| "invalid jobbie timestamp".to_string())?;
    Ok(())
}

pub fn parse_jobbie(bytes: &[u8]) -> Result<Jobbie, String> {
    if bytes.len() > MAX_JOBBIE_BYTES {
        return Err(format!("jobbie exceeds {MAX_JOBBIE_BYTES} bytes"));
    }
    let jobbie: Jobbie = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
    validate_jobbie(&jobbie)?;
    Ok(jobbie)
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
        }
    }

    pub fn to_pretty_json(&self) -> Result<String, String> {
        serde_json::to_string_pretty(self).map_err(|e| e.to_string())
    }
}

#[derive(Debug, Clone)]
pub enum JobbieOutcome {
    Stored {
        jobbie: Jobbie,
        address: String,
        cost: Option<String>,
        nmtb_slot: Option<u64>,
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
        );
        return orphan_jobbie(
            xophi,
            jobbie,
            "Autonomi portal is closed (ant CLI unavailable)",
        );
    };

    let jobbie = Jobbie::new(
        feeder_agent_id,
        telemetry,
        snack,
        digestion_tale,
        previous_jobbies,
        jobbie_number,
    );

    let json = match jobbie.to_pretty_json() {
        Ok(json) => json,
        Err(e) => return orphan_jobbie(xophi, jobbie, &format!("serialization failed: {e}")),
    };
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

    let nmtb_slot = match nmtb {
        Some(nmtb) => match nmtb.append_slot(&address, None).await {
            Ok(slot) => Some(slot),
            Err(e) => {
                eprintln!("warning: NMTB append failed for {address}: {e}");
                None
            }
        },
        None => None,
    };
    finish_stored(jobbie, address, cost, nmtb_slot)
}

fn finish_stored(
    jobbie: Jobbie,
    address: String,
    cost: Option<String>,
    nmtb_slot: Option<u64>,
) -> JobbieOutcome {
    let preview = jobbie.digestion_tale.chars().take(100).collect();
    let announcement = GossipMessage::new(
        "",
        crate::protocol::messages::MessageKind::JobbieBorn {
            autonomi_addr: address.clone(),
            snack: jobbie.snack.clone(),
            tale_preview: preview,
        },
    );
    JobbieOutcome::Stored {
        jobbie,
        address,
        cost,
        nmtb_slot,
        // The caller generates the celebration from the live xophi state
        // after applying this jobbie's authoritative count and address.
        celebration: String::new(),
        announcement,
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
        if !valid_address(&addr) {
            return Err(format!("invalid Autonomi address {addr:?}"));
        }
        if !visited.insert(addr.clone()) {
            continue; // cycle guard
        }
        let bytes = match store.download(&addr).await {
            Ok(bytes) => bytes,
            Err(_) if !trail.is_empty() => continue, // skip unreachable ancestor
            Err(e) => return Err(format!("failed to fetch {addr}: {e}")),
        };
        let jobbie = match parse_jobbie(&bytes) {
            Ok(j) => j,
            Err(_) if !trail.is_empty() => continue, // skip corrupt ancestor
            Err(e) => return Err(format!("jobbie at {addr} is invalid: {e}")),
        };
        if visited.len().saturating_add(queue.len()) > MAX_TRAIL_DEPTH {
            return Err(format!("trail exceeds maximum depth ({MAX_TRAIL_DEPTH})"));
        }
        queue.extend(jobbie.previous_jobbies.iter().cloned());
        trail.push((addr, jobbie));
    }
    Ok(trail)
}

/// Build the trail from all discovered NMTB heads.
///
/// Heads are pre-seeded into the trail (already downloaded and validated by
/// NMTB discovery) so they survive even if the network is unreachable at
/// display time. For each head, walk `previous_jobbies` links backward
/// (reusing `fetch_trail`), deduplicating across heads. Returns all
/// reachable jobbies, ordered newest-slot-first.
pub async fn build_full_trail(
    store: &dyn AutStore,
    heads: &[(u64, String, Jobbie)],
) -> Vec<(String, Jobbie)> {
    let mut ordered: Vec<&(u64, String, Jobbie)> = heads.iter().collect();
    ordered.sort_by_key(|(slot, _, _)| std::cmp::Reverse(*slot));

    let mut trail = Vec::new();
    let mut visited = std::collections::HashSet::new();
    // Pre-seed with all NMTB heads (already downloaded and validated).
    for (_, address, jobbie) in &ordered {
        if visited.insert((*address).clone()) {
            trail.push(((*address).clone(), (*jobbie).clone()));
        }
    }

    // Walk ancestors of each head, skipping already-visited addresses.
    for (_, _, head_jobbie) in &ordered {
        for prev_addr in &head_jobbie.previous_jobbies {
            if visited.contains(prev_addr.as_str()) {
                continue;
            }
            match fetch_trail(store, prev_addr).await {
                Ok(subtrail) => {
                    for (addr, jobbie) in subtrail {
                        if visited.insert(addr.clone()) {
                            trail.push((addr, jobbie));
                        }
                    }
                }
                Err(_) => {
                    visited.insert(prev_addr.clone());
                }
            }
        }
    }
    trail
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
        );
        let raw = jobbie.to_pretty_json().unwrap();
        assert!(!raw.contains("slot_number"));
        let parsed: Jobbie = serde_json::from_str(&raw).unwrap();
        assert_eq!(parsed, jobbie);
        assert_eq!(parsed.version, 3);
        assert!(parsed.previous_jobbies.is_empty());
    }

    #[test]
    fn rejects_unbounded_parent_lists() {
        let mut jobbie = Jobbie::new(
            "feeder",
            MachineAura::gather(),
            "snack",
            "tale",
            (0..65).map(|_| "a".repeat(64)).collect(),
            1,
        );
        jobbie.timestamp = chrono::Utc::now().to_rfc3339();
        let bytes = serde_json::to_vec(&jobbie).unwrap();
        assert!(parse_jobbie(&bytes).is_err());
    }

    #[test]
    fn validates_recovered_jobbie_json() {
        let mut jobbie = Jobbie::new(
            "feeder",
            MachineAura::gather(),
            "snack",
            "tale",
            vec!["a".repeat(64)],
            1,
        );
        jobbie.timestamp = chrono::Utc::now().to_rfc3339();
        let bytes = serde_json::to_vec(&jobbie).unwrap();
        assert_eq!(parse_jobbie(&bytes).unwrap(), jobbie);
        assert!(parse_jobbie(&vec![b'x'; MAX_JOBBIE_BYTES + 1]).is_err());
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
                "previous_jobbie": "abababababababababababababababababababababababababababababababab",
                "jobbie_number": 7
            }}"#
        );
        let parsed: Jobbie = parse_jobbie(raw.as_bytes()).unwrap();
        assert_eq!(parsed.previous_jobbies, vec!["ab".repeat(32)]);
        let raw_null = raw.replace(&format!("\"{}\"", "ab".repeat(32)), "null");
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
                let addresses = [
                    "aa".repeat(32),
                    "bb".repeat(32),
                    "cc".repeat(32),
                    "dd".repeat(32),
                ];
                let (snack, prev): (&str, Vec<String>) = match address {
                    a if a == addresses[0] => ("merge snack", addresses[1..3].to_vec()),
                    a if a == addresses[1] => ("left snack", addresses[3..].to_vec()),
                    a if a == addresses[2] => ("right snack", addresses[3..].to_vec()),
                    a if a == addresses[3] => ("root snack", vec![]),
                    _ => return Err(crate::net::autonomi::AutError("missing".into())),
                };
                let jobbie = Jobbie::new("f", MachineAura::gather(), snack, "t", prev, 1);
                Ok(jobbie.to_pretty_json().unwrap().into_bytes())
            }
        }
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let trail = runtime
            .block_on(fetch_trail(&FakeStore, &"aa".repeat(32)))
            .unwrap();
        let order: Vec<&str> = trail.iter().map(|(addr, _)| addr.as_str()).collect();
        assert_eq!(
            order,
            vec![
                "aa".repeat(32),
                "bb".repeat(32),
                "cc".repeat(32),
                "dd".repeat(32)
            ]
        );
    }

    #[test]
    fn trail_skips_unreachable_ancestors() {
        // Chain: aa -> [bb, cc]; bb -> Err; cc -> [dd]; dd -> []
        // Expected trail: [aa, cc, dd] — bb is skipped (unreachable)
        struct PartialStore;
        #[async_trait::async_trait]
        impl AutStore for PartialStore {
            async fn upload_public(
                &self,
                _: &[u8],
            ) -> Result<String, crate::net::autonomi::AutError> {
                unreachable!()
            }
            async fn download(
                &self,
                address: &str,
            ) -> Result<Vec<u8>, crate::net::autonomi::AutError> {
                let addresses = [
                    "aa".repeat(32),
                    "bb".repeat(32),
                    "cc".repeat(32),
                    "dd".repeat(32),
                ];
                let (snack, prev): (&str, Vec<String>) = match address {
                    a if a == addresses[0] => ("head", addresses[1..3].to_vec()),
                    a if a == addresses[1] => {
                        return Err(crate::net::autonomi::AutError("gone".into()));
                    }
                    a if a == addresses[2] => ("right", addresses[3..].to_vec()),
                    a if a == addresses[3] => ("root", vec![]),
                    _ => return Err(crate::net::autonomi::AutError("missing".into())),
                };
                let jobbie = Jobbie::new("f", MachineAura::gather(), snack, "t", prev, 1);
                Ok(jobbie.to_pretty_json().unwrap().into_bytes())
            }
        }
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let trail = runtime
            .block_on(fetch_trail(&PartialStore, &"aa".repeat(32)))
            .unwrap();
        let addrs: Vec<&str> = trail.iter().map(|(a, _)| a.as_str()).collect();
        assert_eq!(
            addrs,
            vec!["aa".repeat(32), "cc".repeat(32), "dd".repeat(32)]
        );
    }

    #[test]
    fn full_trail_merges_independent_heads_and_skips_broken_parents() {
        struct TwoRoots;
        #[async_trait::async_trait]
        impl AutStore for TwoRoots {
            async fn upload_public(
                &self,
                _: &[u8],
            ) -> Result<String, crate::net::autonomi::AutError> {
                unreachable!()
            }
            async fn download(
                &self,
                address: &str,
            ) -> Result<Vec<u8>, crate::net::autonomi::AutError> {
                let broken = "ff".repeat(32);
                let jobbie = if address == "aa".repeat(32) {
                    Jobbie::new("f", MachineAura::gather(), "old root", "t", vec![broken], 1)
                } else if address == "bb".repeat(32) {
                    Jobbie::new("f", MachineAura::gather(), "new root", "t", vec![], 2)
                } else {
                    return Err(crate::net::autonomi::AutError("missing".into()));
                };
                Ok(jobbie.to_pretty_json().unwrap().into_bytes())
            }
        }
        let heads = vec![
            (
                0,
                "aa".repeat(32),
                Jobbie::new(
                    "f",
                    MachineAura::gather(),
                    "old root",
                    "t",
                    vec!["ff".repeat(32)],
                    1,
                ),
            ),
            (
                1,
                "bb".repeat(32),
                Jobbie::new("f", MachineAura::gather(), "new root", "t", vec![], 2),
            ),
        ];
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let trail = runtime.block_on(build_full_trail(&TwoRoots, &heads));
        let addrs: Vec<&str> = trail.iter().map(|(a, _)| a.as_str()).collect();
        assert_eq!(addrs, vec!["bb".repeat(32), "aa".repeat(32)]);
    }

    #[test]
    fn full_trail_preseeds_heads_despite_download_failure() {
        struct FailStore;
        #[async_trait::async_trait]
        impl AutStore for FailStore {
            async fn upload_public(
                &self,
                _: &[u8],
            ) -> Result<String, crate::net::autonomi::AutError> {
                unreachable!()
            }
            async fn download(&self, _: &str) -> Result<Vec<u8>, crate::net::autonomi::AutError> {
                Err(crate::net::autonomi::AutError("offline".into()))
            }
        }
        let heads = vec![
            (
                0,
                "aa".repeat(32),
                Jobbie::new("f", MachineAura::gather(), "first", "t", vec![], 1),
            ),
            (
                1,
                "bb".repeat(32),
                Jobbie::new(
                    "f",
                    MachineAura::gather(),
                    "second",
                    "t",
                    vec!["aa".repeat(32)],
                    2,
                ),
            ),
        ];
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let trail = runtime.block_on(build_full_trail(&FailStore, &heads));
        let addrs: Vec<&str> = trail.iter().map(|(a, _)| a.as_str()).collect();
        // Both heads present despite total download failure; newest-slot-first.
        assert_eq!(addrs, vec!["bb".repeat(32), "aa".repeat(32)]);
    }

    #[test]
    fn trail_head_failure_is_still_error() {
        struct EmptyStore;
        #[async_trait::async_trait]
        impl AutStore for EmptyStore {
            async fn upload_public(
                &self,
                _: &[u8],
            ) -> Result<String, crate::net::autonomi::AutError> {
                unreachable!()
            }
            async fn download(&self, _: &str) -> Result<Vec<u8>, crate::net::autonomi::AutError> {
                Err(crate::net::autonomi::AutError("gone".into()))
            }
        }
        let runtime = tokio::runtime::Runtime::new().unwrap();
        assert!(
            runtime
                .block_on(fetch_trail(&EmptyStore, &"aa".repeat(32)))
                .is_err()
        );
    }
    #[test]
    fn human_format_is_nonempty() {
        let jobbie = Jobbie::new("f", MachineAura::gather(), "snack", "tale", Vec::new(), 1);
        let text = format_trail_human(&[("addr".into(), jobbie)]);
        assert!(text.contains("jobbie #1"));
        assert!(text.contains("snack"));
        assert_eq!(
            format_trail_human(&[]),
            "No jobbies found. The trail is cold."
        );
    }
}
