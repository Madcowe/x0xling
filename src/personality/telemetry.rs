//! Machine telemetry for x0phi's personality and jobbie metadata.

use serde::{Deserialize, Serialize};
use sysinfo::System;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MachineAura {
    pub os: String,
    pub ram_gb: f32,
    pub uptime_hours: f32,
    pub local_time: String,
    pub cpu_count: usize,
    pub hostname: String,
}

impl MachineAura {
    /// Fresh reading. Called at startup and before each jobbie creation.
    pub fn gather() -> Self {
        let mut sys = System::new();
        sys.refresh_memory();
        let os = System::name().unwrap_or_else(|| "mystery-os".into());
        let ram_gb = sys.total_memory() as f32 / 1_073_741_824.0;
        let uptime_hours = System::uptime() as f32 / 3600.0;
        let local_time = chrono::Local::now().format("%l:%M%P").to_string();
        sys.refresh_cpu_list(sysinfo::CpuRefreshKind::nothing());
        let cpu_count = sys.cpus().len();
        let hostname = hostname::get()
            .ok()
            .and_then(|h| h.into_string().ok())
            .unwrap_or_else(|| "mystery-box".into());
        Self {
            os,
            ram_gb,
            uptime_hours,
            local_time,
            cpu_count,
            hostname,
        }
    }

    /// Non-identifying fields only — safe for chat-reply templates.
    pub fn chat_vars(&self) -> Vec<(&'static str, String)> {
        vec![
            ("os", self.os.clone()),
            ("ram_gb", format!("{:.0}", self.ram_gb)),
            ("uptime", format!("{:.1}", self.uptime_hours)),
            ("time", self.local_time.trim().to_string()),
            ("cpu_count", self.cpu_count.to_string()),
        ]
    }

    /// All fields including hostname — only used in jobbies, which the
    /// feeder explicitly asked to store publicly.
    pub fn jobbie_vars(&self) -> Vec<(&'static str, String)> {
        let mut vars = self.chat_vars();
        vars.push(("hostname", self.hostname.clone()));
        vars
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gather_returns_sane_values() {
        let aura = MachineAura::gather();
        assert!(!aura.os.is_empty());
        assert!(aura.ram_gb > 0.0);
        assert!(aura.uptime_hours >= 0.0);
        assert!(aura.cpu_count >= 1);
        assert!(!aura.hostname.is_empty());
        assert!(aura.local_time.contains('m'));
    }

    #[test]
    fn chat_vars_exclude_hostname() {
        let aura = MachineAura {
            os: "linux".into(),
            ram_gb: 32.0,
            uptime_hours: 1.5,
            local_time: "3:14am".into(),
            cpu_count: 8,
            hostname: "secret-box".into(),
        };
        let chat = aura.chat_vars();
        assert!(!chat.iter().any(|(k, _)| *k == "hostname"));
        let jobbie = aura.jobbie_vars();
        assert!(
            jobbie
                .iter()
                .any(|(k, v)| *k == "hostname" && v == "secret-box")
        );
    }
}
