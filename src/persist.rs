//! Local persistence: `~/.local/share/x0xling/`.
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
}

pub fn data_dir() -> PathBuf {
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    home.join(".local/share/x0xling")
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
        let json = serde_json::to_string_pretty(self)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        let path = state_path();
        let tmp = dir.join(format!(".state-{}.json.tmp", uuid::Uuid::new_v4()));
        std::fs::write(&tmp, &json)?;
        std::fs::rename(&tmp, &path)?;
        Ok(())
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
        };
        let json = serde_json::to_string(&state).unwrap();
        let parsed: SavedState = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.latest_jobbie_addr.as_deref(), Some("ab12"));
        assert_eq!(parsed.jobbie_count, 4);
    }
}