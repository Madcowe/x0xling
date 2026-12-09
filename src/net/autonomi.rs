//! Autonomi storage.
//!
//! Production uses the `ant` CLI as a subprocess (handles wallet/payment and
//! never exposes the user's key to this process). Tests can implement the
//! same [`AutStore`] trait over `ant-core`'s local devnet.

use std::path::{Path, PathBuf};
use uuid::Uuid;

use async_trait::async_trait;
use serde::Deserialize;
use tokio::process::Command;

#[derive(Debug, Clone)]
pub struct AutError(pub String);

impl std::fmt::Display for AutError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for AutError {}

type Result<T, E = AutError> = std::result::Result<T, E>;

fn aut_err(msg: impl Into<String>) -> AutError {
    AutError(msg.into())
}

#[derive(Debug, Clone, Deserialize)]
pub struct CostEstimate {
    /// Raw attoANT storage cost (field name from `ant file cost --json`).
    #[serde(default, alias = "storage_cost")]
    pub storage_cost_atto: Option<String>,
    /// Raw wei gas cost (field name from `ant file cost --json`).
    #[serde(default, alias = "gas_cost")]
    pub estimated_gas_cost_wei: Option<String>,
    /// Pre-formatted total if the CLI provides one.
    #[serde(default)]
    pub total_cost: Option<String>,
    #[serde(default)]
    pub chunk_count: Option<u64>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

impl CostEstimate {
    pub fn storage_cost(&self) -> Option<&str> {
        self.storage_cost_atto.as_deref()
    }
    pub fn gas_cost(&self) -> Option<&str> {
        self.estimated_gas_cost_wei.as_deref()
    }
}

impl std::fmt::Display for CostEstimate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(total) = &self.total_cost {
            write!(f, "{total}")
        } else {
            write!(
                f,
                "storage {} + gas {}",
                self.storage_cost().unwrap_or("?"),
                self.gas_cost().unwrap_or("?")
            )
        }
    }
}

/// Storage backend for public jobbie uploads and downloads.
#[async_trait]
pub trait AutStore: Send + Sync {
    /// Upload public data; returns the 64-char hex address.
    async fn upload_public(&self, data: &[u8]) -> Result<String>;
    /// Download public data by hex address.
    async fn download(&self, address: &str) -> Result<Vec<u8>>;
}

/// Extra CLI flags that target a specific network (devnet, testnet).
#[derive(Debug, Clone, Default)]
pub struct NetworkConfig {
    /// Path to the devnet manifest JSON (passed as `--devnet-manifest`).
    pub devnet_manifest: Option<PathBuf>,
}

impl NetworkConfig {
    /// Read the local test wallet from the devnet manifest, when present.
    fn devnet_secret_key(&self) -> Option<String> {
        let path = self.devnet_manifest.as_ref()?;
        let raw = std::fs::read_to_string(path).ok()?;
        let manifest: serde_json::Value = serde_json::from_str(&raw).ok()?;
        manifest
            .pointer("/evm/wallet_private_key")
            .and_then(|key| key.as_str())
            .filter(|key| !key.is_empty())
            .map(str::to_owned)
    }
}

/// Stable identity for the network whose state is being persisted.
pub fn network_fingerprint(config: &NetworkConfig) -> String {
    let Some(path) = config.devnet_manifest.as_ref() else {
        return "live".to_string();
    };
    let Ok(content) = std::fs::read(path) else {
        return format!("devnet:{}", path.display());
    };
    let hash = blake3::hash(&content);
    format!("devnet:{}", hash.to_hex())
}

#[derive(Clone)]
pub struct CliAutStore {
    binary: PathBuf,
    network: NetworkConfig,
    secret_key: Option<String>,
}

impl CliAutStore {
    /// Discover `ant` on PATH and verify it is the Autonomi client.
    pub fn discover() -> Result<Self> {
        Self::discover_with(NetworkConfig::default())
    }

    /// Discover `ant` on PATH, targeting the network described by `network`.
    pub fn discover_with(network: NetworkConfig) -> Result<Self> {
        let binary = which_ant().ok_or_else(|| {
            aut_err("`ant` CLI not found on PATH — feeding and trail are unavailable")
        })?;
        let secret_key = secret_key_for_devnet(&network, std::env::var_os("SECRET_KEY").is_some());
        Ok(Self {
            binary,
            network,
            secret_key,
        })
    }

    /// Build a command with global network flags applied before subcommand args.
    fn base_cmd(&self) -> Command {
        let mut cmd = Command::new(&self.binary);
        if let Some(manifest) = &self.network.devnet_manifest {
            cmd.arg("--devnet-manifest").arg(manifest);
            cmd.arg("--allow-loopback");
            cmd.arg("--evm-network").arg("local");
        }
        if let Some(secret_key) = &self.secret_key {
            cmd.env("SECRET_KEY", secret_key);
        }
        cmd.kill_on_drop(true);
        cmd
    }

    /// Verify the binary answers as the Autonomi network client.
    pub async fn verify(&self) -> Result<String> {
        let child = self.base_cmd().arg("--version").output();
        let output = tokio::time::timeout(std::time::Duration::from_secs(10), child)
            .await
            .map_err(|_| aut_err("ant --version timed out"))?
            .map_err(|e| aut_err(format!("failed to run {}: {e}", self.binary.display())))?;
        let version = String::from_utf8_lossy(&output.stdout).trim().to_string();
        if !output.status.success() || !version.starts_with("ant ") {
            return Err(aut_err(format!(
                "{} is not the Autonomi client (version: {version:?})",
                self.binary.display()
            )));
        }
        Ok(version)
    }

    pub fn binary_path(&self) -> &Path {
        &self.binary
    }

    /// Wallet address if one is configured (public info only).
    pub async fn has_wallet(&self) -> Option<String> {
        let child = self.base_cmd().args(["wallet", "address"]).output();
        let output = tokio::time::timeout(std::time::Duration::from_secs(10), child)
            .await
            .ok()?
            .ok()?;
        if !output.status.success() {
            return None;
        }
        let address = String::from_utf8_lossy(&output.stdout).trim().to_string();
        (!address.is_empty()).then_some(address)
    }

    /// Quote the cost of uploading `path` (free, no wallet needed).
    pub async fn cost(&self, path: &Path) -> Result<CostEstimate> {
        let child = self
            .base_cmd()
            .args(["file", "cost"])
            .arg(path)
            .arg("--json")
            .output();
        let output = tokio::time::timeout(std::time::Duration::from_secs(60), child)
            .await
            .map_err(|_| aut_err("ant file cost timed out"))?
            .map_err(|e| aut_err(format!("failed to run ant file cost: {e}")))?;
        let stdout = String::from_utf8_lossy(&output.stdout);
        if !output.status.success() {
            return Err(aut_err(format!(
                "ant file cost failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            )));
        }
        // `ant file cost --json` is a flat object on ant 0.5.0.
        serde_json::from_str(stdout.trim()).map_err(|e| {
            aut_err(format!(
                "could not parse ant cost output: {e} (raw: {stdout})"
            ))
        })
    }

    /// Upload a file publicly and return its hex address.
    pub async fn upload_file_public(&self, path: &Path) -> Result<String> {
        // A user-provided SECRET_KEY is inherited untouched. In devnet mode
        // only, a missing key is filled from the manifest's local test wallet
        // on the child command; it is never read back or logged here.
        let child = self
            .base_cmd()
            .args(["file", "upload"])
            .arg(path)
            .args(["--public", "--json"])
            .output();
        let output = tokio::time::timeout(std::time::Duration::from_secs(300), child)
            .await
            .map_err(|_| aut_err("ant file upload timed out"))?
            .map_err(|e| aut_err(format!("failed to run ant file upload: {e}")))?;
        let stdout = String::from_utf8_lossy(&output.stdout);
        if !output.status.success() {
            return Err(aut_err(format!(
                "ant file upload failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            )));
        }
        parse_upload_address(&stdout)
    }
}

#[async_trait]
impl AutStore for CliAutStore {
    async fn upload_public(&self, data: &[u8]) -> Result<String> {
        let path = temp_path("x0xling-upload", "bin");
        let result = async {
            tokio::fs::write(&path, data)
                .await
                .map_err(|e| aut_err(format!("temp write failed: {e}")))?;
            self.upload_file_public(&path).await
        }
        .await;
        let _ = tokio::fs::remove_file(&path).await;
        result
    }

    async fn download(&self, address: &str) -> Result<Vec<u8>> {
        let path = temp_path("x0xling-download", "bin");
        let result = async {
            let child = self
                .base_cmd()
                .args(["file", "download", address, "-o"])
                .arg(&path)
                .output();
            let output = tokio::time::timeout(std::time::Duration::from_secs(60), child)
                .await
                .map_err(|_| aut_err("ant file download timed out"))?
                .map_err(|e| aut_err(format!("failed to run ant file download: {e}")))?;
            if !output.status.success() {
                return Err(aut_err(format!(
                    "ant file download failed: {}",
                    String::from_utf8_lossy(&output.stderr).trim()
                )));
            }
            tokio::fs::read(&path)
                .await
                .map_err(|e| aut_err(format!("reading downloaded file failed: {e}")))
        }
        .await;
        let _ = tokio::fs::remove_file(&path).await;
        result
    }
}

/// Extract the public address from `ant file upload --json` output.
///
/// Tries JSON shapes first; falls back to the last 64-char hex run in stdout.
pub fn parse_upload_address(stdout: &str) -> Result<String> {
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(stdout.trim()) {
        for key in [
            "address",
            "addr",
            "public_address",
            "data_address",
            "xor_address",
        ] {
            if let Some(addr) = value.get(key).and_then(|v| v.as_str())
                && is_hex_address(addr)
            {
                return Ok(addr.to_ascii_lowercase());
            }
        }
        if let Some(nested) = value.get("data").and_then(|v| v.as_object()) {
            for key in ["address", "addr", "public_address"] {
                if let Some(addr) = nested.get(key).and_then(|v| v.as_str())
                    && is_hex_address(addr)
                {
                    return Ok(addr.to_ascii_lowercase());
                }
            }
        }
    }
    stdout
        .split(|c: char| !c.is_ascii_hexdigit())
        .rev()
        .find(|chunk| chunk.len() == 64)
        .map(|s| s.to_ascii_lowercase())
        .ok_or_else(|| {
            aut_err(format!(
                "no Autonomi address found in upload output: {stdout}"
            ))
        })
}

fn is_hex_address(s: &str) -> bool {
    s.len() == 64 && s.chars().all(|c| c.is_ascii_hexdigit())
}

fn which_ant() -> Option<PathBuf> {
    crate::deps::which_binary("ant")
}

/// Use the manifest's local test wallet only when the user supplied no key.
fn secret_key_for_devnet(network: &NetworkConfig, user_key_present: bool) -> Option<String> {
    if user_key_present {
        return None;
    }
    network.devnet_secret_key()
}

fn temp_path(prefix: &str, ext: &str) -> PathBuf {
    let id = Uuid::new_v4();
    std::env::temp_dir().join(format!("{prefix}-{}-{id}.{ext}", std::process::id()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_json_address_shapes() {
        let raw = r#"{"ok":true,"address":"A3F2a3f2a3f2a3f2a3f2a3f2a3f2a3f2a3f2a3f2a3f2a3f2a3f2a3f2a3f2a3f2"}"#;
        assert_eq!(
            parse_upload_address(raw).unwrap(),
            "a3f2a3f2a3f2a3f2a3f2a3f2a3f2a3f2a3f2a3f2a3f2a3f2a3f2a3f2a3f2a3f2"
        );
        let raw = r#"{"data":{"public_address":"b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1"}}"#;
        assert!(parse_upload_address(raw).is_ok());
    }

    #[test]
    fn parses_ant_050_cost_schema() {
        let cost: CostEstimate = serde_json::from_str(
            r#"{"file_size":26,"chunk_count":3,"storage_cost_atto":"333067535156250000","estimated_gas_cost_wei":"150000000000000","payment_mode":"single","confidence":"priced_sample"}"#,
        )
        .unwrap();
        assert_eq!(cost.chunk_count, Some(3));
        assert_eq!(cost.storage_cost(), Some("333067535156250000"));
        assert_eq!(cost.gas_cost(), Some("150000000000000"));
    }

    #[test]
    fn falls_back_to_last_hex_run() {
        let raw = "paid 0x1234\nstored at c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9 done";
        assert_eq!(
            parse_upload_address(raw).unwrap(),
            "c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9"
        );
        assert!(parse_upload_address("no address here").is_err());
    }

    #[test]
    fn devnet_supplies_local_test_wallet_only_without_user_key() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = dir.path().join("manifest.json");
        std::fs::write(
            &manifest,
            r#"{"evm":{"wallet_private_key":"local-test-key"}}"#,
        )
        .unwrap();
        let network = NetworkConfig {
            devnet_manifest: Some(manifest),
        };

        assert_eq!(
            secret_key_for_devnet(&network, false).as_deref(),
            Some("local-test-key")
        );
        assert!(secret_key_for_devnet(&network, true).is_none());
    }

    #[test]
    fn no_wallet_fallback_outside_devnet_or_with_empty_key() {
        let default_network = NetworkConfig::default();
        assert!(secret_key_for_devnet(&default_network, false).is_none());

        let dir = tempfile::tempdir().unwrap();
        let manifest = dir.path().join("manifest.json");
        std::fs::write(&manifest, r#"{"evm":{"wallet_private_key":""}}"#).unwrap();
        let network = NetworkConfig {
            devnet_manifest: Some(manifest),
        };
        assert!(secret_key_for_devnet(&network, false).is_none());
    }

    #[test]
    fn fingerprint_live_vs_devnet() {
        let live = NetworkConfig {
            devnet_manifest: None,
        };
        assert_eq!(network_fingerprint(&live), "live");

        let dir = tempfile::tempdir().unwrap();
        let manifest = dir.path().join("manifest.json");
        std::fs::write(
            &manifest,
            r#"{"data_dir":"/tmp/test","created_at":"2026-01-01T00:00:00Z"}"#,
        )
        .unwrap();
        let content = std::fs::read(&manifest).unwrap();
        let expected = format!("devnet:{}", blake3::hash(&content).to_hex());
        let devnet = NetworkConfig {
            devnet_manifest: Some(manifest),
        };
        assert_eq!(network_fingerprint(&devnet), expected);
    }

    #[test]
    fn fingerprint_falls_back_to_manifest_path() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.json");
        let network = NetworkConfig {
            devnet_manifest: Some(missing.clone()),
        };
        assert_eq!(
            network_fingerprint(&network),
            format!("devnet:{}", missing.display())
        );

        let invalid = dir.path().join("invalid.json");
        std::fs::write(&invalid, "not json").unwrap();
        let expected = format!(
            "devnet:{}",
            blake3::hash(&std::fs::read(&invalid).unwrap()).to_hex()
        );
        let network = NetworkConfig {
            devnet_manifest: Some(invalid),
        };
        assert_eq!(network_fingerprint(&network), expected);

        // A path that cannot be read falls back to the manifest path.
        let unreadable = dir.path().to_path_buf();
        let network = NetworkConfig {
            devnet_manifest: Some(unreadable.clone()),
        };
        assert_eq!(
            network_fingerprint(&network),
            format!("devnet:{}", unreadable.display())
        );
    }
}
