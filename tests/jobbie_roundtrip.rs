//! Jobbie round-trip on a local Autonomi devnet + Anvil chain.
//!
//! Run with: cargo test --test jobbie_roundtrip -- --nocapture
//! Requires `anvil` on PATH (installed at ~/.local/bin/anvil).

use async_trait::async_trait;
use bytes::Bytes;
use x0xling::jobbie::{Jobbie, fetch_trail};
use x0xling::net::autonomi::{AutError, AutStore};
use x0xling::personality::telemetry::MachineAura;

struct DevnetAutStore {
    client: ant_core::data::Client,
}

impl DevnetAutStore {
    fn from_client(client: ant_core::data::Client) -> Self {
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn jobbie_roundtrip_and_trail() {
    let mut devnet = ant_core::data::LocalDevnet::start_small()
        .await
        .expect("start local devnet");
    let client = devnet
        .create_funded_client()
        .await
        .expect("funded devnet client");
    let store = DevnetAutStore::from_client(client);

    let first = Jobbie::new(
        "test-feeder",
        MachineAura::gather(),
        "quantum spaghetti",
        "the first tale",
        Vec::new(),
        1,
    );
    let first_json = first.to_pretty_json().expect("serialize first");
    let first_addr = store
        .upload_public(first_json.as_bytes())
        .await
        .expect("upload first jobbie");
    assert_eq!(first_addr.len(), 64);

    let downloaded = store.download(&first_addr).await.expect("download first");
    let parsed: Jobbie = serde_json::from_slice(&downloaded).expect("parse first");
    assert_eq!(parsed.snack, "quantum spaghetti");
    assert!(parsed.previous_jobbies.is_empty());
    assert_eq!(parsed.version, 3);
    assert!(
        !String::from_utf8(downloaded)
            .unwrap()
            .contains("slot_number")
    );
    let second = Jobbie::new(
        "test-feeder",
        MachineAura::gather(),
        "cosmic custard",
        "the second tale",
        vec![first_addr.clone()],
        2,
    );
    let second_addr = store
        .upload_public(
            second
                .to_pretty_json()
                .expect("serialize second")
                .as_bytes(),
        )
        .await
        .expect("upload second jobbie");

    let trail = fetch_trail(&store, &second_addr).await.expect("walk trail");
    assert_eq!(trail.len(), 2);
    assert_eq!(trail[0].0, second_addr);
    assert_eq!(trail[0].1.snack, "cosmic custard");
    assert_eq!(trail[1].0, first_addr);
    assert_eq!(trail[1].1.snack, "quantum spaghetti");
    assert_eq!(trail[0].1.previous_jobbies, vec![first_addr.clone()]);
    assert!(trail[1].1.previous_jobbies.is_empty());

    devnet.shutdown().await.expect("shutdown devnet");
    println!("trail verified: {second_addr} -> {first_addr}");
}
