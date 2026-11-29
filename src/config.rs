//! Connection profiles, stored as TOML in the platform config directory.

use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct Profile {
    pub name: String,
    pub host: String,
    pub port: u16,
    pub tls: bool,
    pub username: String,
    pub password: String,
    /// Empty means a random id is generated per connection.
    pub client_id: String,
    /// Subscription filters, separated by commas or whitespace.
    pub topics: String,
}

impl Default for Profile {
    fn default() -> Self {
        Self {
            name: "Lokal".into(),
            host: "localhost".into(),
            port: 1883,
            tls: false,
            username: String::new(),
            password: String::new(),
            client_id: String::new(),
            topics: "#".into(),
        }
    }
}

impl Profile {
    pub fn mock() -> Self {
        Self { name: "Demo (Mock)".into(), host: "mock".into(), ..Self::default() }
    }

    /// Host "mock" runs the built-in fake broker instead of a network connection.
    pub fn is_mock(&self) -> bool {
        self.host.trim().eq_ignore_ascii_case("mock")
    }

    pub fn filters(&self) -> Vec<String> {
        let filters: Vec<String> = self
            .topics
            .split(|c: char| c == ',' || c.is_whitespace())
            .filter(|s| !s.is_empty())
            .map(String::from)
            .collect();
        if filters.is_empty() {
            vec!["#".into()]
        } else {
            filters
        }
    }

    pub fn effective_client_id(&self) -> String {
        let id = self.client_id.trim();
        if !id.is_empty() {
            return id.to_owned();
        }
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.subsec_nanos()).unwrap_or(0);
        format!("mqtt-manager-{:08x}", nanos ^ std::process::id())
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    pub selected: usize,
    /// Messages kept per topic.
    pub history_limit: usize,
    pub profiles: Vec<Profile>,
}

impl Default for Config {
    fn default() -> Self {
        Self { selected: 0, history_limit: 1000, profiles: vec![Profile::mock(), Profile::default()] }
    }
}

fn path() -> Option<PathBuf> {
    directories::ProjectDirs::from("", "", "mqtt-manager").map(|d| d.config_dir().join("config.toml"))
}

impl Config {
    pub fn load() -> Self {
        let mut config: Config = path()
            .and_then(|p| std::fs::read_to_string(p).ok())
            .and_then(|s| toml::from_str(&s).ok())
            .unwrap_or_default();
        config.sanitize();
        config
    }

    pub fn sanitize(&mut self) {
        if self.profiles.is_empty() {
            self.profiles = Config::default().profiles;
        }
        self.selected = self.selected.min(self.profiles.len() - 1);
        self.history_limit = self.history_limit.clamp(10, 100_000);
    }

    pub fn save(&self) -> Result<(), String> {
        let path = path().ok_or("kein Konfigurationsverzeichnis gefunden")?;
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
        }
        let text = toml::to_string_pretty(self).map_err(|e| e.to_string())?;
        std::fs::write(&path, text).map_err(|e| e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_split_and_default() {
        let mut p = Profile::default();
        p.topics = "home/#, zigbee2mqtt/+/state  tele/#".into();
        assert_eq!(p.filters(), ["home/#", "zigbee2mqtt/+/state", "tele/#"]);
        p.topics = "  ".into();
        assert_eq!(p.filters(), ["#"]);
    }

    #[test]
    fn toml_roundtrip() {
        let c = Config::default();
        let text = toml::to_string_pretty(&c).unwrap();
        let back: Config = toml::from_str(&text).unwrap();
        assert_eq!(back.profiles, c.profiles);
    }
}
