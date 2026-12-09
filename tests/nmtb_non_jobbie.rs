//! NMTB tolerance of non-jobbie data on a local Autonomi devnet + Anvil chain.
//!
//! Run with: cargo test --test nmtb_non_jobbie -- --nocapture
//! Requires `anvil` on PATH (installed at ~/.local/bin/anvil).

use std::sync::Arc;

use ant_name::canonical::canonicalize;
use ant_name::derive::derive_identity;
use ant_name::model::parse_target_address;
use ant_protocol::pointer::{Pointer, PointerTarget, PointerTargetKind};
use async_trait::async_trait;
use bytes::Bytes;
use x0xling::jobbie::Jobbie;
use x0xling::net::autonomi::{AutError, AutStore};
use x0xling::nmtb::{NmtbClient, slot_name};
use x0xling::personality::telemetry::MachineAura;

struct DevnetAutStore {
    client: Arc<ant_core::data::Client>,
}

impl DevnetAutStore {
    fn from_client(client: Arc<ant_core::data::Client>) -> Self {
        Self { client }
    }
}

#[async_trait]
impl AutStore for DevnetAutStore {
    async fn upload_public(&self, data: &[u8]) -> Result<String, AutError> {
        let result = self
            .client
            .data_upload(Bytes::copy_from_slice(data))
            .await
            .map_err(|e| AutError(format!("data_upload: {e}")))?;
        let address = self
            .client
            .data_map_store(&result.data_map)
            .await
            .map_err(|e| AutError(format!("data_map_store: {e}")))?;
        Ok(hex_encode(&address))
    }

    async fn download(&self, address: &str) -> Result<Vec<u8>, AutError> {
        let address = parse_address(address)?;
        let data_map = self
            .client
            .data_map_fetch(&address)
            .await
            .map_err(|e| AutError(format!("data_map_fetch: {e}")))?;
        let bytes = self
            .client
            .data_download(&data_map)
            .await
            .map_err(|e| AutError(format!("data_download: {e}")))?;
        Ok(bytes.to_vec())
    }
}

fn hex_encode(bytes: &[u8; 32]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn parse_address(address: &str) -> Result<[u8; 32], AutError> {
    if address.len() != 64 {
        return Err(AutError(format!("bad address length: {}", address.len())));
    }
    let mut out = [0u8; 32];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&address[i * 2..i * 2 + 2], 16)
            .map_err(|e| AutError(format!("bad hex address: {e}")))?;
    }
    Ok(out)
}

fn jobbie(number: u64, snack: &str) -> Jobbie {
    Jobbie::new(
        "nmtb-test-feeder",
        MachineAura::gather(),
        snack,
        "nmtb tolerance test",
        Vec::new(),
        number as u32,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nmtb_tolerates_non_jobbies() {
    let mut devnet = ant_core::data::LocalDevnet::start_small()
        .await
        .expect("start local devnet");
    let client = Arc::new(
        devnet
            .create_funded_client()
            .await
            .expect("funded devnet client"),
    );
    let store = DevnetAutStore::from_client(Arc::clone(&client));
    let nmtb = NmtbClient::from_client(Arc::clone(&client));

    // Slot 0 — valid jobbie (control).
    let zero = jobbie(0, "slot zero ok");
    let zero_addr = store
        .upload_public(zero.to_pretty_json().expect("serialize").as_bytes())
        .await
        .expect("upload slot 0 jobbie");
    nmtb.register_slot(&slot_name(0), &zero_addr)
        .await
        .expect("register slot 0");

    // Slot 1 — garbage bytes, not JSON.
    let garbage_addr = store
        .upload_public(b"this is not json at all")
        .await
        .expect("upload garbage");
    nmtb.register_slot(&slot_name(1), &garbage_addr)
        .await
        .expect("register slot 1");

    // Slot 2 — valid JSON, but not a Jobbie.
    let json_addr = store
        .upload_public(b"{\"greeting\": \"hello\"}")
        .await
        .expect("upload non-jobbie json");
    nmtb.register_slot(&slot_name(2), &json_addr)
        .await
        .expect("register slot 2");

    // Slot 3 — valid Jobbie placed by a third party (accepted without slot match).
    let wrong = jobbie(999, "wrong slot number");
    let wrong_addr = store
        .upload_public(wrong.to_pretty_json().expect("serialize").as_bytes())
        .await
        .expect("upload wrong-slot jobbie");
    nmtb.register_slot(&slot_name(3), &wrong_addr)
        .await
        .expect("register slot 3");

    // Slot 4 — fabricated address with no data behind it.
    let missing_addr = "00".repeat(32);
    nmtb.register_slot(&slot_name(4), &missing_addr)
        .await
        .expect("register slot 4");

    // Slot 5 — slot 0's pointer address: real data, but not a data map.
    let canonical = canonicalize(&slot_name(0)).expect("canonicalize slot 0 name");
    let identity = derive_identity(&canonical).expect("derive slot 0 identity");
    let pointer_addr = hex::encode(identity.address);
    nmtb.register_slot(&slot_name(5), &pointer_addr)
        .await
        .expect("register slot 5");

    // Slot 6 — valid jobbie (control).
    let six = jobbie(6, "slot six ok");
    let six_addr = store
        .upload_public(six.to_pretty_json().expect("serialize").as_bytes())
        .await
        .expect("upload slot 6 jobbie");
    nmtb.register_slot(&slot_name(6), &six_addr)
        .await
        .expect("register slot 6");
    // Slot 7 — non-final pointer (counter=0, mutable). An attacker could
    // register one to squat a slot with a pointer they can later redirect.
    // The NMTB must treat this as empty: resolve_slot sees Open (no final
    // state) and returns None.
    let nonfinal_target = "ff".repeat(32);
    let nonfinal_target_xor = parse_target_address(&nonfinal_target).expect("parse target");
    let canonical = canonicalize(&slot_name(7)).expect("canonicalize slot 7");
    let identity = derive_identity(&canonical).expect("derive slot 7 identity");
    let nonfinal_ptr = Pointer::create(
        &identity.secret_key,
        &identity.public_key,
        PointerTarget::new(PointerTargetKind::Chunk, nonfinal_target_xor),
    )
    .expect("sign non-final pointer");
    client
        .pointer_put(&nonfinal_ptr)
        .await
        .expect("put non-final pointer at slot 7");

    let (frontier, heads) = nmtb
        .discover_trail_heads(&store, None)
        .await
        .expect("discover trail heads");
    assert_eq!(frontier, 7, "frontier reflects the last occupied slot + 1");
    assert_eq!(heads.len(), 3);
    assert_eq!(heads[0].0, 0);
    assert_eq!(heads[0].1, zero_addr);
    assert_eq!(heads[0].2.snack, "slot zero ok");
    assert_eq!(heads[1].0, 3);
    assert_eq!(heads[1].1, wrong_addr);
    assert_eq!(heads[1].2.snack, "wrong slot number");
    assert_eq!(heads[2].0, 6);
    assert_eq!(heads[2].1, six_addr);
    assert_eq!(heads[2].2.snack, "slot six ok");

    // The non-final pointer at slot 7 is invisible: resolve_slot sees
    // Open (no final state) → None, so find_frontier returns 7.
    let frontier = nmtb.find_frontier(None).await.expect("find frontier");
    assert_eq!(frontier, 7, "non-final pointer does not occupy the slot");

    // A final pointer can still claim the same slot.
    let reclaim = jobbie(7, "reclaimed over non-final");
    let reclaim_addr = store
        .upload_public(reclaim.to_pretty_json().expect("serialize").as_bytes())
        .await
        .expect("upload reclaim jobbie");
    nmtb.register_slot(&slot_name(7), &reclaim_addr)
        .await
        .expect("final pointer overwrites non-final at slot 7");

    // The raw NMTB keeps every slot; filtering lives in discover_trail_heads.
    let slots = nmtb.read_slots(0..8).await.expect("read slots 0..8");
    assert_eq!(slots.len(), 8);
    assert_eq!(slots[7], (7, reclaim_addr));
    assert_eq!(slots[0], (0, zero_addr));
    assert_eq!(slots[1], (1, garbage_addr));
    assert_eq!(slots[2], (2, json_addr));
    assert_eq!(slots[3], (3, wrong_addr));
    assert_eq!(slots[4], (4, missing_addr));
    assert_eq!(slots[5], (5, pointer_addr));
    assert_eq!(slots[6], (6, six_addr));

    devnet.shutdown().await.expect("shutdown devnet");
    println!("discovered heads: {heads:?}");
}
