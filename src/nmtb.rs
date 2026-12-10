//! NMTB (Named Monotonic Tolerant Buffer) — a global, append-only slot
//! index for the jobbie trail.
//!
//! Each slot is an ant-name final pointer whose address is derived from
//! `x0phi.trail.<index>`. Any peer can discover trail heads from the base
//! name alone. Writers claim the next empty slot; readers validate each
//! slot's contents and skip invalid entries.
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use ant_core::data::Client;
use ant_name::canonical::canonicalize;
use ant_name::derive::{derive_identity, final_pointer};
use ant_name::model::parse_target_address;
use ant_name::network::{connect, plan_live, plan_local};
use ant_name::resolve::{Classification, ExpectedState, classify, resolve_target};
use ant_protocol::evm::ProofOfPayment;
use ant_protocol::payment::{PaymentProof, serialize_single_node_proof};
use zeroize::Zeroizing;

use crate::jobbie::{Jobbie, parse_jobbie};
use crate::net::autonomi::AutStore;
use crate::protocol::messages::valid_address;

pub const NMTB_BASE_NAME: &str = "x0phi.trail";
const FINALITY_POLLS: usize = 10;
const APPEND_RETRIES: usize = 5;

/// Error prefix used to identify slot-taken failures for retry logic.
const SLOT_TAKEN: &str = "slot already taken";
const DOWNLOAD_RETRIES: usize = 3;
const DOWNLOAD_RETRY_DELAY: std::time::Duration = std::time::Duration::from_secs(1);

async fn download_jobbie_retry(store: &dyn AutStore, target: &str) -> Option<Jobbie> {
    for attempt in 0..DOWNLOAD_RETRIES {
        match store.download(target).await {
            Ok(bytes) => match parse_jobbie(&bytes) {
                Ok(jobbie) => return Some(jobbie),
                Err(_) => return None, // parse failure is permanent
            },
            Err(_) if attempt + 1 < DOWNLOAD_RETRIES => {
                tokio::time::sleep(DOWNLOAD_RETRY_DELAY).await;
            }
            Err(_) => return None,
        }
    }
    None
}

#[derive(Clone)]
pub struct NmtbClient {
    client: Arc<Client>,
}

impl NmtbClient {
    /// Build from an already-connected client.
    pub fn from_client(client: Arc<Client>) -> Self {
        Self { client }
    }
    /// Borrow the underlying Autonomi client for direct chunk operations.
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// Connect to Autonomi. With `devnet_manifest`, target the local devnet;
    /// otherwise the live network, using `SECRET_KEY` for paid writes.
    pub async fn connect(devnet_manifest: Option<&Path>) -> Result<Self, String> {
        let wallet_key = std::env::var("SECRET_KEY").ok().and_then(|key| {
            let key = Zeroizing::new(key);
            let trimmed = key.trim().to_string();
            (!trimmed.is_empty()).then_some(trimmed)
        });

        let mut plan = match devnet_manifest {
            Some(path) => plan_local(Some(path)),
            None => plan_live(wallet_key.as_deref()),
        }
        .map_err(|e| e.to_string())?;
        // `plan_local` extracts the devnet manifest wallet; `plan_live`
        // carries the env key. Reads stay free when no wallet exists.
        let need_wallet = devnet_manifest.is_some() || plan.wallet_key.is_some();
        let client = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            connect(&mut plan, need_wallet),
        )
        .await
        .map_err(|_| "NMTB connect timed out".to_string())?
        .map_err(|e| e.to_string())?;
        Ok(Self {
            client: Arc::new(client),
        })
    }

    /// Resolve a name to its final-pointer target, if registered.
    pub async fn resolve_slot(&self, name: &str) -> Result<Option<String>, String> {
        let canonical = canonicalize(name).map_err(|e| e.to_string())?;
        let identity = derive_identity(&canonical).map_err(|e| e.to_string())?;
        let finality = self
            .client
            .pointer_finality(&identity.address)
            .await
            .map_err(|e| e.to_string())?;
        match classify(&finality, None) {
            Classification::NotSubmitted => Ok(None),
            Classification::Registered => {
                let target = resolve_target(&finality).map_err(|e| e.to_string())?;
                Ok(Some(hex::encode(target)))
            }
            Classification::Pending => Err("slot finality still pending".to_string()),
            Classification::Contested => Err("slot is contested".to_string()),
            Classification::FrontRun => Err("slot was front-run".to_string()),
        }
    }

    /// Claim `name` by registering a final pointer to `target_hex`.
    pub async fn register_slot(&self, name: &str, target_hex: &str) -> Result<(), String> {
        let canonical = canonicalize(name).map_err(|e| e.to_string())?;
        let identity = derive_identity(&canonical).map_err(|e| e.to_string())?;
        let target = parse_target_address(target_hex).map_err(|e| e.to_string())?;
        let pointer = final_pointer(&identity, target).map_err(|e| e.to_string())?;
        let expected = ExpectedState {
            state_id: pointer.state_id(),
            kind_tag: pointer.target().kind_tag(),
            target: pointer.target().address,
        };

        let preflight = self
            .client
            .pointer_finality(&identity.address)
            .await
            .map_err(|e| e.to_string())?;
        match classify(&preflight, Some(&expected)) {
            Classification::NotSubmitted => {}
            Classification::Registered => {
                return Err(format!("{SLOT_TAKEN}: already registered"));
            }
            Classification::Pending => {
                return Err(format!("{SLOT_TAKEN}: registration pending"));
            }
            Classification::FrontRun => {
                return Err(format!("{SLOT_TAKEN}: front-run by another writer"));
            }
            Classification::Contested => {
                return Err(format!("{SLOT_TAKEN}: contested"));
            }
        }

        let plan = self
            .client
            .prepare_pointer_payment(&pointer)
            .await
            .map_err(|e| e.to_string())?;
        let wallet = self
            .client
            .wallet()
            .ok_or_else(|| "no payment wallet configured".to_string())?;
        let tx_hashes = plan
            .payment
            .pay(wallet)
            .await
            .map_err(|e| format!("payment failed: {e}"))?;
        let proof = PaymentProof {
            proof_of_payment: ProofOfPayment {
                peer_quotes: plan.peer_quotes,
            },
            tx_hashes,
            commitment_sidecars: plan.commitment_sidecars,
        };
        let proof = serialize_single_node_proof(&proof)
            .map_err(|e| format!("cannot serialize payment proof: {e}"))?;
        self.client
            .pointer_put_paid(&pointer, proof)
            .await
            .map_err(|e| e.to_string())?;

        for _ in 0..FINALITY_POLLS {
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            let finality = self
                .client
                .pointer_finality(&identity.address)
                .await
                .map_err(|e| e.to_string())?;
            match classify(&finality, Some(&expected)) {
                Classification::Registered => return Ok(()),
                Classification::Contested | Classification::FrontRun => {
                    return Err(format!("{SLOT_TAKEN}: registration was contested"));
                }
                Classification::Pending | Classification::NotSubmitted => {}
            }
        }
        Err("finality timeout".to_string())
    }

    /// Find the first empty slot index (the frontier).
    pub async fn find_frontier(&self, hint: Option<u64>) -> Result<u64, String> {
        let start = hint.unwrap_or(0);
        let mut last_occupied: Option<u64> = None;
        let mut offset = 0u64;

        let empty = loop {
            let probe = start.saturating_add(offset);
            if self.resolve_slot(&slot_name(probe)).await?.is_some() {
                last_occupied = Some(probe);
                offset = if offset == 0 {
                    1
                } else {
                    offset.saturating_mul(2)
                };
            } else {
                break probe;
            }
        };

        let mut lo = last_occupied.map(|i| i + 1).unwrap_or(start);
        let mut hi = empty;

        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.resolve_slot(&slot_name(mid)).await?.is_some() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok(lo)
    }

    /// Append a target at the next free slot, retrying past contention.
    pub async fn append_slot(&self, target_hex: &str, hint: Option<u64>) -> Result<u64, String> {
        let mut index = self.find_frontier(hint).await?;
        for attempt in 0..APPEND_RETRIES {
            match self.register_slot(&slot_name(index), target_hex).await {
                Ok(()) => return Ok(index),
                Err(e) if e.starts_with(SLOT_TAKEN) && attempt + 1 < APPEND_RETRIES => {
                    index += 1;
                }
                Err(e) if e.starts_with(SLOT_TAKEN) => break,
                Err(e) => return Err(e),
            }
        }
        Err("slot append exhausted retries".to_string())
    }

    /// Read the target at a single slot.
    pub async fn read_slot(&self, index: u64) -> Result<Option<String>, String> {
        self.resolve_slot(&slot_name(index)).await
    }

    /// Read occupied slots in `range` as `(index, target_hex)` pairs.
    pub async fn read_slots(&self, range: Range<u64>) -> Result<Vec<(u64, String)>, String> {
        let mut out = Vec::new();
        for index in range {
            if let Some(target) = self.read_slot(index).await? {
                out.push((index, target));
            }
        }
        Ok(out)
    }

    /// Discover recent trail heads from the NMTB.
    ///
    /// Reads the last 20 slots below the frontier, downloads each referenced
    /// jobbie, and drops entries that do not parse as jobbies.
    pub async fn discover_trail_heads(
        &self,
        store: &dyn AutStore,
        frontier_hint: Option<u64>,
    ) -> Result<(u64, Vec<(u64, String, Jobbie)>), String> {
        let frontier = self.find_frontier(frontier_hint).await?;
        let start = frontier.saturating_sub(20);
        let mut heads = Vec::new();
        for (index, target) in self.read_slots(start..frontier).await? {
            let Some(jobbie) = download_jobbie_retry(store, &target).await else {
                continue;
            };
            heads.push((index, target, jobbie));
        }
        Ok((frontier, heads))
    }

    /// Discover all trail heads from slot 0 to the frontier.
    ///
    /// Unlike `discover_trail_heads`, which reads only the last 20 slots,
    /// this scans from the beginning. Intended for startup caching.
    pub async fn discover_all_heads(
        &self,
        store: &dyn AutStore,
    ) -> Result<(u64, Vec<(u64, String, Jobbie)>), String> {
        let frontier = self.find_frontier(None).await?;
        let mut heads = Vec::new();
        for (index, target) in self.read_slots(0..frontier).await? {
            let Some(jobbie) = download_jobbie_retry(store, &target).await else {
                continue;
            };
            heads.push((index, target, jobbie));
        }
        Ok((frontier, heads))
    }
}

/// Recover a validated head for startup. Invalid or unreachable pointers
/// never override a good saved link; a cold start can recover from NMTB.
pub async fn recover_jobbie_head(
    store: Option<&dyn AutStore>,
    nmtb: Option<&NmtbClient>,
    frontier_hint: Option<u64>,
    saved_addr: Option<String>,
) -> Option<String> {
    if let Some(address) = saved_addr.filter(|addr| valid_address(addr))
        && let Some(store) = store
        && store
            .download(&address)
            .await
            .is_ok_and(|bytes| parse_jobbie(&bytes).is_ok())
    {
        return Some(address);
    }
    let (store, nmtb) = (store?, nmtb?);
    let (_frontier, heads) = nmtb.discover_trail_heads(store, frontier_hint).await.ok()?;
    heads
        .into_iter()
        .max_by_key(|(slot, _, _)| *slot)
        .map(|(_, address, _)| address)
}

pub fn slot_name(index: u64) -> String {
    format!("{NMTB_BASE_NAME}.{index}")
}

/// Derive the on-network pointer address for an NMTB slot, purely locally.
///
/// This is the XorName at which the final pointer for `x0phi.trail.<index>`
/// lives. No network access needed — it is deterministic from the slot name.
pub fn pointer_address_for_slot(index: u64) -> Result<[u8; 32], String> {
    let name = slot_name(index);
    let canonical = canonicalize(&name).map_err(|e| e.to_string())?;
    let identity = derive_identity(&canonical).map_err(|e| e.to_string())?;
    Ok(identity.address)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slot_names_are_indexed_under_the_base_name() {
        assert_eq!(slot_name(0), "x0phi.trail.0");
        assert_eq!(slot_name(999), "x0phi.trail.999");
    }
}
