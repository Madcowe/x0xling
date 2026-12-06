//! Autonomi storage.
//!
//! Production uses the `ant` CLI as a subprocess (handles wallet/payment and
//! never exposes the user's key to this process). Tests can implement the
//! same [`AutStore`] trait over `ant-core`'s local devnet.

use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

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
    #[serde(default)]
    pub storage_cost: Option<String>,
    #[serde(default)]
    pub gas_cost: Option<String>,
    #[serde(default)]
    pub total_cost: Option<String>,
    #[serde(default)]
    pub chunk_count: Option<u64>,
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

impl std::fmt::Display for CostEstimate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(total) = &self.total_cost {
            write!(f, "{total}")
        } else {
            write!(
                f,
                "storage {} + gas {}",
                self.storage_cost.as_deref().unwrap_or("?"),
                self.gas_cost.as_deref().unwrap_or("?")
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

#[derive(Clone)]
pub struct CliAutStore {
    binary: PathBuf,
}

impl CliAutStore {
    /// Discover `ant` on PATH and verify it is the Autonomi client.
    pub fn discover() -> Result<Self> {
        let binary = which_ant().ok_or_else(|| {
            aut_err("`ant` CLI not found on PATH — feeding and trail are unavailable")
        })?;
        Ok(Self { binary })
    }

    /// Verify the binary answers as the Autonomi network client.
    pub async fn verify(&self) -> Result<String> {
        let child = Command::new(&self.binary).arg("--version").output();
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
        let child = Command::new(&self.binary)
            .args(["wallet", "address"])
            .output();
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
        let child = Command::new(&self.binary)
            .args(["file", "cost"])
            .arg(path)
            .arg("--json")
            .output();
        let output = tokio::time::timeout(std::time::Duration::from_secs(20), child)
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
        serde_json::from_str(stdout.trim())
            .map_err(|e| aut_err(format!("could not parse ant cost output: {e} (raw: {stdout})")))
    }

    /// Upload a file publicly and return its hex address.
    pub async fn upload_file_public(&self, path: &Path) -> Result<String> {
        // `SECRET_KEY` is inherited from the environment untouched; it is
        // never read, copied, or logged by this process.
        let child = Command::new(&self.binary)
            .args(["file", "upload"])
            .arg(path)
            .args(["--public", "--json"])
            .output();
        let output = tokio::time::timeout(std::time::Duration::from_secs(60), child)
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
        tokio::fs::write(&path, data)
            .await
            .map_err(|e| aut_err(format!("temp write failed: {e}")))?;
        let result = self.upload_file_public(&path).await;
        let _ = tokio::fs::remove_file(&path).await;
        result
    }

    async fn download(&self, address: &str) -> Result<Vec<u8>> {
        let path = temp_path("x0xling-download", "bin");
        let child = Command::new(&self.binary)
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
        let data = tokio::fs::read(&path)
            .await
            .map_err(|e| aut_err(format!("reading downloaded file failed: {e}")))?;
        let _ = tokio::fs::remove_file(&path).await;
        Ok(data)
    }
}

/// Extract the public address from `ant file upload --json` output.
///
/// Tries JSON shapes first; falls back to the last 64-char hex run in stdout.
pub fn parse_upload_address(stdout: &str) -> Result<String> {
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(stdout.trim()) {
        for key in ["address", "addr", "public_address", "data_address", "xor_address"] {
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
        .ok_or_else(|| aut_err(format!("no Autonomi address found in upload output: {stdout}")))
}

fn is_hex_address(s: &str) -> bool {
    s.len() == 64 && s.chars().all(|c| c.is_ascii_hexdigit())
}

fn which_ant() -> Option<PathBuf> {
    let path = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path) {
        let candidate = dir.join("ant");
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

fn temp_path(prefix: &str, ext: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    std::env::temp_dir().join(format!("{prefix}-{}-{nanos}.{ext}", std::process::id()))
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
    fn falls_back_to_last_hex_run() {
        let raw = "paid 0x1234\nstored at c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9 done";
        assert_eq!(
            parse_upload_address(raw).unwrap(),
            "c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9c9"
        );
        assert!(parse_upload_address("no address here").is_err());
    }
}