//! Runtime dependency detection, installation, and daemon lifecycle.
//!
//! The GUI uses this module to offer an inline setup flow. The TUI and CLI
//! keep their fail-fast behaviour and do not call into the install helpers.
//!
//! NMTB is compiled into the binary; its reachability is a runtime concern and
//! is deliberately not part of setup detection.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Serialize;
use tokio::process::Command;

use crate::net::autonomi::{CliAutStore, NetworkConfig};
use crate::net::x0x::X0xClient;

/// Status of one dependency.
#[derive(Debug, Clone, Serialize)]
pub struct DepCheck {
    pub ok: bool,
    pub installed: bool,
    pub path: Option<String>,
    pub version: Option<String>,
    pub error: Option<String>,
}

impl DepCheck {
    fn missing(error: impl Into<String>) -> Self {
        Self {
            ok: false,
            installed: false,
            path: None,
            version: None,
            error: Some(error.into()),
        }
    }
}

/// All dependency statuses.
#[derive(Debug, Clone, Serialize)]
pub struct DepsStatus {
    pub x0x_cli: DepCheck,
    pub x0xd: DepCheck,
    pub ant: DepCheck,
    pub wallet: DepCheck,
    pub platform: String,
    pub can_install: bool,
}

/// Map the current platform to the x0x release archive slug.
pub fn platform_slug() -> Option<&'static str> {
    match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64") => Some("linux-x64-gnu"),
        ("linux", "aarch64") => Some("linux-arm64-gnu"),
        ("macos", "aarch64") => Some("macos-arm64"),
        ("macos", "x86_64") => Some("macos-x64"),
        ("windows", "x86_64") => Some("windows-x64"),
        _ => None,
    }
}

/// Map the current platform to the Autonomi CLI release target triple.
fn ant_target() -> Option<&'static str> {
    match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64") => Some("x86_64-unknown-linux-musl"),
        ("linux", "aarch64") => Some("aarch64-unknown-linux-musl"),
        ("macos", "aarch64") => Some("aarch64-apple-darwin"),
        ("macos", "x86_64") => Some("x86_64-apple-darwin"),
        ("windows", "x86_64") => Some("x86_64-pc-windows-msvc"),
        _ => None,
    }
}

/// User-local binary directory used by the x0x and ant installers.
pub fn install_dir() -> PathBuf {
    let dir = dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".local")
        .join("bin");
    let _ = std::fs::create_dir_all(&dir);
    dir
}

fn exe_name(name: &str) -> String {
    format!("{name}{}", std::env::consts::EXE_SUFFIX)
}

/// Find a binary on PATH, then in [`install_dir`].
pub fn which_binary(name: &str) -> Option<PathBuf> {
    let exe = exe_name(name);
    if let Some(path) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path) {
            let candidate = dir.join(&exe);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    let fallback = install_dir().join(exe);
    fallback.is_file().then_some(fallback)
}

async fn check_x0x_cli() -> DepCheck {
    let Some(path) = which_binary("x0x") else {
        return DepCheck::missing("x0x CLI not found");
    };
    let version = run_version(&path).await;
    match version {
        Ok(version) => DepCheck {
            ok: true,
            installed: true,
            path: Some(path.display().to_string()),
            version: Some(version),
            error: None,
        },
        Err(e) => DepCheck {
            ok: false,
            installed: true,
            path: Some(path.display().to_string()),
            version: None,
            error: Some(e),
        },
    }
}

async fn check_x0xd(name: Option<&str>) -> DepCheck {
    let client = match X0xClient::discover(name) {
        Ok(client) => client,
        Err(e) => return DepCheck::missing(e.to_string()),
    };
    match client.health().await {
        Ok(health) if health.ok => DepCheck {
            ok: true,
            installed: true,
            path: None,
            version: Some(health.version.clone()),
            error: None,
        },
        Ok(_) => DepCheck {
            ok: false,
            installed: true,
            path: None,
            version: None,
            error: Some("x0xd is reachable but reports unhealthy".into()),
        },
        Err(e) => DepCheck {
            ok: false,
            installed: true,
            path: None,
            version: None,
            error: Some(format!("x0xd daemon not reachable: {e}")),
        },
    }
}

async fn check_ant(network: &NetworkConfig) -> DepCheck {
    let Some(path) = which_binary("ant") else {
        return DepCheck::missing("ant CLI not found");
    };
    match verify_ant(&path, network).await {
        Ok(version) => DepCheck {
            ok: true,
            installed: true,
            path: Some(path.display().to_string()),
            version: Some(version),
            error: None,
        },
        Err(e) => DepCheck {
            ok: false,
            installed: true,
            path: Some(path.display().to_string()),
            version: None,
            error: Some(e),
        },
    }
}

async fn check_wallet(network: &NetworkConfig) -> DepCheck {
    let store = match CliAutStore::discover_with(network.clone()) {
        Ok(store) => store,
        Err(e) => {
            return DepCheck {
                ok: false,
                installed: false,
                path: None,
                version: None,
                error: Some(e.to_string()),
            };
        }
    };
    match store.has_wallet().await {
        Some(address) => DepCheck {
            ok: true,
            installed: true,
            path: Some(store.binary_path().display().to_string()),
            version: Some(address),
            error: None,
        },
        None => DepCheck {
            ok: false,
            installed: true,
            path: Some(store.binary_path().display().to_string()),
            version: None,
            error: Some("no wallet configured (set SECRET_KEY)".into()),
        },
    }
}

/// Run all dependency checks concurrently. Each check is non-fatal.
pub async fn check_all(x0x_name: Option<&str>, network: &NetworkConfig) -> DepsStatus {
    let (x0x_cli, x0xd, ant, wallet) = tokio::join!(
        check_x0x_cli(),
        check_x0xd(x0x_name),
        check_ant(network),
        check_wallet(network),
    );
    let slug = platform_slug();
    DepsStatus {
        x0x_cli,
        x0xd,
        ant,
        wallet,
        platform: slug
            .map(str::to_owned)
            .unwrap_or_else(|| format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH)),
        can_install: slug.is_some(),
    }
}

async fn run_version(binary: &Path) -> Result<String, String> {
    let child = Command::new(binary).arg("--version").output();
    let output = tokio::time::timeout(Duration::from_secs(10), child)
        .await
        .map_err(|_| format!("{} --version timed out", binary.display()))?
        .map_err(|e| format!("failed to run {}: {e}", binary.display()))?;
    let version = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        return Err(if stderr.is_empty() {
            format!("{} --version failed", binary.display())
        } else {
            stderr
        });
    }
    Ok(version)
}

/// Verify that `binary` is the Autonomi client.
pub async fn verify_ant(binary: &Path, _network: &NetworkConfig) -> Result<String, String> {
    let version = run_version(binary).await?;
    if !version.starts_with("ant ") {
        return Err(format!(
            "{} is not the Autonomi client (version: {version:?})",
            binary.display()
        ));
    }
    Ok(version)
}

fn archive_extension() -> &'static str {
    if cfg!(windows) { "zip" } else { "tar.gz" }
}

fn temp_archive(prefix: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "{prefix}-{}-{}.{}",
        std::process::id(),
        uuid::Uuid::new_v4(),
        archive_extension()
    ))
}

const MAX_ARCHIVE_BYTES: u64 = 256 * 1024 * 1024;

async fn download_to(http: &reqwest::Client, url: &str, path: &Path) -> Result<(), String> {
    use futures_util::StreamExt;
    use tokio::io::AsyncWriteExt;

    let response = http
        .get(url)
        .send()
        .await
        .map_err(|e| format!("download failed: {e}"))?
        .error_for_status()
        .map_err(|e| format!("download failed: {e}"))?;
    if response
        .content_length()
        .is_some_and(|length| length > MAX_ARCHIVE_BYTES)
    {
        return Err("download exceeds the 256 MiB archive limit".to_string());
    }

    let mut file = tokio::fs::File::create(path)
        .await
        .map_err(|e| format!("cannot create {}: {e}", path.display()))?;
    let mut stream = response.bytes_stream();
    let mut downloaded = 0_u64;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| format!("download interrupted: {e}"))?;
        downloaded += chunk.len() as u64;
        if downloaded > MAX_ARCHIVE_BYTES {
            return Err("download exceeds the 256 MiB archive limit".to_string());
        }
        file.write_all(&chunk)
            .await
            .map_err(|e| format!("cannot write {}: {e}", path.display()))?;
    }
    file.flush()
        .await
        .map_err(|e| format!("cannot flush {}: {e}", path.display()))?;
    Ok(())
}

#[cfg(unix)]
fn make_executable(path: &Path) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    let mut perms = std::fs::metadata(path)
        .map_err(|e| format!("cannot stat {}: {e}", path.display()))?
        .permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(path, perms)
        .map_err(|e| format!("cannot chmod {}: {e}", path.display()))
}

#[cfg(not(unix))]
fn make_executable(_path: &Path) -> Result<(), String> {
    Ok(())
}

fn extract_tar(archive: &Path, wanted: &[String]) -> Result<Vec<PathBuf>, String> {
    let file = std::fs::File::open(archive)
        .map_err(|e| format!("cannot open {}: {e}", archive.display()))?;
    let decoder = flate2::read::GzDecoder::new(file);
    let mut tar = tar::Archive::new(decoder);
    let dir = install_dir();
    let mut installed = Vec::new();

    for entry in tar
        .entries()
        .map_err(|e| format!("cannot read archive: {e}"))?
    {
        let mut entry = entry.map_err(|e| format!("bad archive entry: {e}"))?;
        let path = entry
            .path()
            .map_err(|e| format!("bad archive path: {e}"))?
            .into_owned();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if !wanted.iter().any(|wanted| wanted == name) {
            continue;
        }
        let dest = dir.join(name);
        entry
            .unpack(&dest)
            .map_err(|e| format!("cannot extract {name}: {e}"))?;
        make_executable(&dest)?;
        installed.push(dest);
    }
    Ok(installed)
}

fn extract_zip(archive: &Path, wanted: &[String]) -> Result<Vec<PathBuf>, String> {
    let file = std::fs::File::open(archive)
        .map_err(|e| format!("cannot open {}: {e}", archive.display()))?;
    let mut zip = zip::ZipArchive::new(file).map_err(|e| format!("cannot read zip: {e}"))?;
    let dir = install_dir();
    let mut installed = Vec::new();

    for index in 0..zip.len() {
        let mut entry = zip
            .by_index(index)
            .map_err(|e| format!("bad zip entry: {e}"))?;
        if !entry.is_file() {
            continue;
        }
        let Some(name) = Path::new(entry.name())
            .file_name()
            .and_then(|n| n.to_str())
            .map(str::to_owned)
        else {
            continue;
        };
        if !wanted.iter().any(|wanted| wanted == &name) {
            continue;
        }
        let dest = dir.join(&name);
        let mut out = std::fs::File::create(&dest)
            .map_err(|e| format!("cannot create {}: {e}", dest.display()))?;
        std::io::copy(&mut entry, &mut out).map_err(|e| format!("cannot extract {name}: {e}"))?;
        make_executable(&dest)?;
        installed.push(dest);
    }
    Ok(installed)
}

async fn extract_archive(archive: PathBuf, wanted: Vec<String>) -> Result<Vec<PathBuf>, String> {
    tokio::task::spawn_blocking(move || {
        if cfg!(windows) {
            extract_zip(&archive, &wanted)
        } else {
            extract_tar(&archive, &wanted)
        }
    })
    .await
    .map_err(|e| format!("extraction task failed: {e}"))?
}

/// Download and install the x0x CLI and daemon.
pub async fn install_x0x(http: &reqwest::Client) -> Result<PathBuf, String> {
    let slug = platform_slug().ok_or_else(|| "unsupported platform".to_string())?;
    let url = format!(
        "https://github.com/saorsa-labs/x0x/releases/latest/download/x0x-{slug}.{}",
        archive_extension()
    );
    let archive = temp_archive("x0xling-x0x");
    let result = async {
        download_to(http, &url, &archive).await?;
        let wanted = vec![exe_name("x0x"), exe_name("x0xd")];
        let installed = extract_archive(archive.clone(), wanted).await?;
        let x0x_name = exe_name("x0x");
        installed
            .into_iter()
            .find(|path| path.file_name().and_then(|n| n.to_str()) == Some(x0x_name.as_str()))
            .or_else(|| which_binary("x0x"))
            .ok_or_else(|| "x0x archive did not contain the x0x binary".to_string())
    }
    .await;
    let _ = tokio::fs::remove_file(&archive).await;
    result
}

/// Download and install the Autonomi CLI.
pub async fn install_ant(http: &reqwest::Client) -> Result<PathBuf, String> {
    let target = ant_target().ok_or_else(|| "unsupported platform".to_string())?;
    let latest_url = "https://downloads.autonomi.com/ant-cli/latest.json";
    let latest: serde_json::Value = http
        .get(latest_url)
        .send()
        .await
        .map_err(|e| format!("cannot fetch ant version: {e}"))?
        .error_for_status()
        .map_err(|e| format!("cannot fetch ant version: {e}"))?
        .json()
        .await
        .map_err(|e| format!("cannot parse ant version: {e}"))?;
    let version = latest
        .get("version")
        .and_then(|v| v.as_str())
        .ok_or_else(|| "ant latest.json has no version".to_string())?;

    let url = format!(
        "https://downloads.autonomi.com/ant-cli/{version}/ant-{version}-{target}.{}",
        archive_extension()
    );
    let archive = temp_archive("x0xling-ant");
    let result = async {
        download_to(http, &url, &archive).await?;
        let ant_name = exe_name("ant");
        let installed = extract_archive(archive.clone(), vec![ant_name.clone()]).await?;
        installed
            .into_iter()
            .find(|path| path.file_name().and_then(|n| n.to_str()) == Some(ant_name.as_str()))
            .or_else(|| which_binary("ant"))
            .ok_or_else(|| "ant archive did not contain the ant binary".to_string())
    }
    .await;
    let _ = tokio::fs::remove_file(&archive).await;
    result
}

/// Start x0xd and wait until its REST API reports healthy.
pub async fn start_x0xd(name: Option<&str>) -> Result<X0xClient, String> {
    let x0x = which_binary("x0x").ok_or_else(|| "x0x CLI not found".to_string())?;
    let mut command = Command::new(x0x);
    command.arg("start");
    if let Some(name) = name {
        command.arg("--name").arg(name);
    }
    command
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let output = tokio::time::timeout(Duration::from_secs(15), command.output())
        .await
        .map_err(|_| "x0x start timed out".to_string())?
        .map_err(|e| format!("failed to run x0x start: {e}"))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        return Err(if stderr.is_empty() {
            "x0x start failed".to_string()
        } else {
            format!("x0x start failed: {stderr}")
        });
    }

    poll_x0xd_health(name, 30, 500).await
}

async fn poll_x0xd_health(
    name: Option<&str>,
    max_attempts: u32,
    interval_ms: u64,
) -> Result<X0xClient, String> {
    let mut last_error = "x0xd has not started yet".to_string();
    for attempt in 0..max_attempts {
        if attempt > 0 {
            tokio::time::sleep(Duration::from_millis(interval_ms)).await;
        }
        match X0xClient::discover(name) {
            Ok(client) => match client.health().await {
                Ok(health) if health.ok => return Ok(client),
                Ok(_) => last_error = "x0xd is reachable but reports unhealthy".into(),
                Err(e) => last_error = e.to_string(),
            },
            Err(e) => last_error = e.to_string(),
        }
    }
    Err(format!(
        "x0xd did not become healthy within {} seconds: {last_error}",
        max_attempts as u64 * interval_ms / 1000
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn platform_slug_matches_supported_targets() {
        let slug = platform_slug();
        if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
            assert_eq!(slug, Some("linux-x64-gnu"));
        } else if slug.is_some() {
            assert!(!slug.unwrap().is_empty());
        }
    }

    #[test]
    fn which_binary_finds_path_entries() {
        // `sh` exists on every unix test host; don't assert on Windows.
        if cfg!(unix) {
            assert!(which_binary("sh").is_some());
        }
    }

    #[test]
    fn install_dir_is_under_home() {
        let dir = install_dir();
        assert!(dir.ends_with(".local/bin"), "unexpected: {}", dir.display());
    }

    #[tokio::test]
    async fn download_rejects_oversize_content_length_before_creating_file() {
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local HTTP server");
        let address = listener.local_addr().expect("local server address");
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept download");
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                MAX_ARCHIVE_BYTES + 1
            );
            socket
                .write_all(headers.as_bytes())
                .await
                .expect("write oversized response headers");
        });

        let path = temp_archive("x0xling-download-limit-test");
        let error = download_to(
            &reqwest::Client::new(),
            &format!("http://{address}/archive"),
            &path,
        )
        .await
        .expect_err("oversized Content-Length must be rejected");
        server.await.expect("local HTTP server task");

        assert!(error.contains("256 MiB"), "unexpected error: {error}");
        assert!(!path.exists(), "destination was created before rejection");
    }
}
