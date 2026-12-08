//! Local persistence: platform data directory / `x0xling/`.
//!
//! Holds the last known x0phi state for recovery after a restart, plus
//! orphaned jobbies that could not reach Autonomi.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::jobbie::Jobbie;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SavedState {
    pub latest_jobbie_addr: Option<String>,
    pub jobbie_count: u32,
    #[serde(default)]
    pub nmtb_frontier: Option<u64>,
}

pub fn data_dir() -> PathBuf {
    dirs::data_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join("x0xling")
}

pub fn state_path() -> PathBuf {
    data_dir().join("state.json")
}

pub fn orphan_dir() -> PathBuf {
    data_dir().join("orphan-jobbies")
}

impl SavedState {
    pub fn load() -> Option<Self> {
        let raw = std::fs::read_to_string(state_path()).ok()?;
        serde_json::from_str(&raw).ok()
    }

    pub fn save(&self) -> std::io::Result<()> {
        let dir = data_dir();
        std::fs::create_dir_all(&dir)?;
        let path = state_path();
        let lock_path = dir.join(".state.lock");
        let lock = std::fs::File::create(lock_path)?;
        fs2::FileExt::lock_exclusive(&lock)?;
        let result = (|| {
            let mut merged = self.clone();
            if let Some(existing) = Self::load()
                && existing.jobbie_count > merged.jobbie_count
            {
                merged.latest_jobbie_addr = existing.latest_jobbie_addr;
                merged.jobbie_count = existing.jobbie_count;
            }
            let json = serde_json::to_string_pretty(&merged)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
            let tmp = dir.join(format!(".state-{}.json.tmp", uuid::Uuid::new_v4()));
            std::fs::write(&tmp, &json)?;
            std::fs::rename(&tmp, &path)
        })();
        let _ = fs2::FileExt::unlock(&lock);
        result
    }
}

/// Write a jobbie that Autonomi could not accept; returns its path.
pub fn save_orphan(jobbie: &Jobbie) -> std::io::Result<PathBuf> {
    let dir = orphan_dir();
    std::fs::create_dir_all(&dir)?;
    let path = dir.join(format!(
        "jobbie-{}-{}.json",
        jobbie.jobbie_number,
        uuid::Uuid::new_v4()
    ));
    let json = serde_json::to_string_pretty(jobbie)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    std::fs::write(&path, &json)?;
    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saved_state_roundtrips() {
        let state = SavedState {
            latest_jobbie_addr: Some("ab12".into()),
            jobbie_count: 4,
            nmtb_frontier: Some(12),
        };
        let json = serde_json::to_string(&state).unwrap();
        let parsed: SavedState = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.latest_jobbie_addr.as_deref(), Some("ab12"));
        assert_eq!(parsed.jobbie_count, 4);
    }
    #[test]
    fn data_dir_ends_with_x0xling() {
        let dir = data_dir();
        assert!(
            dir.ends_with("x0xling"),
            "unexpected data dir: {}",
            dir.display()
        );
    }
}
