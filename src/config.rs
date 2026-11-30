//! Connection profiles, stored as TOML in the platform config directory.

use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub enum Protocol {
    #[default]
    #[serde(rename = "3.1.1")]
    V311,
    #[serde(rename = "5")]
    V5,
}

impl Protocol {
    pub fn label(self) -> &'static str {
        match self {
            Protocol::V311 => "MQTT 3.1.1",
            Protocol::V5 => "MQTT 5",
        }
    }
}

/// Font family for the GUI text.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum UiFont {
    #[default]
    Sans,
    Mono,
}

/// GUI colour theme.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Theme {
    #[default]
    System,
    Light,
    Dark,
}

/// A saved message for the publish form.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct Template {
    pub name: String,
    pub topic: String,
    pub payload: String,
    pub qos: u8,
    pub retain: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct Profile {
    pub name: String,
    pub host: String,
    pub port: u16,
    pub protocol: Protocol,
    pub tls: bool,
    pub username: String,
    pub password: String,
    /// Empty means a random id is generated per connection.
    pub client_id: String,
    /// Subscription filters, separated by commas or whitespace.
    pub topics: String,
    /// Subscription QoS (0 is the cheapest for watching).
    pub qos: u8,
    /// Extra CA certificate (PEM), trusted in addition to the system store.
    pub ca_file: String,
    /// Client certificate chain and key (PEM) for mutual TLS.
    pub cert_file: String,
    pub key_file: String,
    /// Accept any server certificate (self-signed brokers). Insecure.
    pub tls_insecure: bool,
    /// MQTT over WebSocket (`ws://`, or `wss://` with TLS).
    pub websocket: bool,
    pub ws_path: String,
    pub keep_alive: u16,
    /// Clean session (3.1.1) / clean start (5). Off keeps the broker session.
    pub clean_session: bool,
    /// MQTT 5 session expiry in seconds (0 = ends with the connection).
    pub session_expiry: u32,
    /// Last will, sent by the broker when the connection drops. Empty topic = none.
    pub will_topic: String,
    pub will_payload: String,
    pub will_qos: u8,
    pub will_retain: bool,
    /// Pinned topics, shown on top.
    pub pinned: Vec<String>,
}

impl Default for Profile {
    fn default() -> Self {
        Self {
            name: "Local".into(),
            host: "localhost".into(),
            port: 1883,
            protocol: Protocol::V311,
            tls: false,
            username: String::new(),
            password: String::new(),
            client_id: String::new(),
            topics: "#".into(),
            qos: 0,
            ca_file: String::new(),
            cert_file: String::new(),
            key_file: String::new(),
            tls_insecure: false,
            websocket: false,
            ws_path: "/mqtt".into(),
            keep_alive: 30,
            clean_session: true,
            session_expiry: 0,
            will_topic: String::new(),
            will_payload: String::new(),
            will_qos: 0,
            will_retain: false,
            pinned: Vec::new(),
        }
    }
}

impl Profile {
    pub fn mock() -> Self {
        Self { name: "Demo (mock)".into(), host: "mock".into(), ..Self::default() }
    }

    pub fn stress() -> Self {
        Self { name: "Stress test (mock)".into(), host: "mock-stress".into(), ..Self::default() }
    }

    /// Public test brokers, usable without an account. Anyone can publish
    /// there, so the presets subscribe to narrow filters instead of `#`.
    pub fn public_presets() -> Vec<Profile> {
        vec![
            Profile {
                name: "Eclipse Mosquitto (test)".into(),
                host: "test.mosquitto.org".into(),
                port: 8886,
                tls: true,
                protocol: Protocol::V5,
                topics: "$SYS/#".into(),
                ..Self::default()
            },
            Profile {
                name: "HiveMQ (public)".into(),
                host: "broker.hivemq.com".into(),
                port: 8883,
                tls: true,
                protocol: Protocol::V5,
                topics: "test/#".into(),
                ..Self::default()
            },
            Profile {
                name: "EMQX (public)".into(),
                host: "broker.emqx.io".into(),
                port: 1883,
                protocol: Protocol::V311,
                topics: "test/#".into(),
                ..Self::default()
            },
        ]
    }

    /// Host "mock" or "mock-stress" runs the built-in fake broker instead of a network connection.
    pub fn is_mock(&self) -> bool {
        let h = self.host.trim();
        h.eq_ignore_ascii_case("mock") || h.eq_ignore_ascii_case("mock-stress")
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
        if !self.clean_session {
            // A persistent session needs the same id on every connect.
            let mut h: u64 = 0xcbf2_9ce4_8422_2325;
            for b in self.name.bytes().chain(self.host.bytes()) {
                h = (h ^ b as u64).wrapping_mul(0x0100_0000_01b3);
            }
            return format!("mqtt-manager-{:08x}", h as u32);
        }
        format!("mqtt-manager-{:016x}", random_id())
    }
}

/// Unique per call: a per-process random seed (std's hasher keys), the time
/// and a counter. Time alone collides: Windows clocks tick in 100 ns steps, and
/// two tabs connecting at once would kick each other off the broker.
fn random_id() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    static SEED: std::sync::OnceLock<std::collections::hash_map::RandomState> = std::sync::OnceLock::new();
    let mut h = SEED.get_or_init(Default::default).build_hasher();
    h.write_u64(COUNTER.fetch_add(1, Ordering::Relaxed));
    h.write_u128(SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0));
    h.write_u32(std::process::id());
    h.finish()
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    pub selected: usize,
    /// Messages kept per topic.
    pub history_limit: usize,
    /// Memory for all stored messages, in MiB.
    pub memory_mb: usize,
    /// UI language code from locales/, or "auto" for the system language.
    pub language: String,
    /// GUI font family.
    pub font: UiFont,
    pub theme: Theme,
    /// Profile names of the open tabs, restored on start.
    pub tabs: Vec<String>,
    pub active_tab: usize,
    /// Saved messages for the publish form, shared by all profiles.
    pub templates: Vec<Template>,
    pub profiles: Vec<Profile>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            selected: 0,
            history_limit: 1000,
            memory_mb: 512,
            language: "auto".into(),
            font: UiFont::Sans,
            theme: Theme::System,
            tabs: Vec::new(),
            active_tab: 0,
            templates: Vec::new(),
            profiles: [vec![Profile::mock(), Profile::stress(), Profile::default()], Profile::public_presets()]
                .concat(),
        }
    }
}

fn path() -> Option<PathBuf> {
    directories::ProjectDirs::from("", "", "mqtt-manager").map(|d| d.config_dir().join("config.toml"))
}

impl Config {
    /// Profile index for a name, if it exists.
    pub fn profile_index(&self, name: &str) -> Option<usize> {
        self.profiles.iter().position(|p| p.name == name)
    }

    /// Adds the public test broker presets that are not there yet (by host).
    /// Returns how many were added.
    pub fn add_public_presets(&mut self) -> usize {
        let missing: Vec<Profile> =
            Profile::public_presets().into_iter().filter(|p| !self.profiles.iter().any(|q| q.host == p.host)).collect();
        let n = missing.len();
        self.profiles.extend(missing);
        n
    }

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
        self.history_limit = self.history_limit.clamp(1, 100_000);
        self.memory_mb = self.memory_mb.clamp(16, 64 * 1024);
        for p in &mut self.profiles {
            p.qos = p.qos.min(2);
            p.will_qos = p.will_qos.min(2);
            p.keep_alive = p.keep_alive.clamp(5, 3600);
        }
    }

    pub fn save(&self) -> Result<(), String> {
        let path = path().ok_or(crate::t!("config.no_dir"))?;
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
        }
        let text = toml::to_string_pretty(self).map_err(|e| e.to_string())?;
        std::fs::write(&path, text).map_err(|e| e.to_string())?;
        // Passwords live in this file: readable by the user only.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).map_err(|e| e.to_string())?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_split_and_default() {
        let mut p = Profile { topics: "home/#, zigbee2mqtt/+/state  tele/#".into(), ..Profile::default() };
        assert_eq!(p.filters(), ["home/#", "zigbee2mqtt/+/state", "tele/#"]);
        p.topics = "  ".into();
        assert_eq!(p.filters(), ["#"]);
    }

    #[test]
    fn random_client_ids_do_not_collide() {
        let p = Profile::default();
        let ids: std::collections::HashSet<String> = (0..10_000).map(|_| p.effective_client_id()).collect();
        assert_eq!(ids.len(), 10_000);
        let fixed = Profile { clean_session: false, ..Profile::default() };
        assert_eq!(fixed.effective_client_id(), fixed.effective_client_id(), "persistent sessions need a stable id");
    }

    #[test]
    fn presets_are_added_once() {
        let mut c = Config { profiles: vec![Profile::mock()], ..Config::default() };
        assert_eq!(c.add_public_presets(), 3);
        assert_eq!(c.add_public_presets(), 0);
        assert_eq!(c.profile_index("HiveMQ (public)"), Some(2));
    }

    #[test]
    fn toml_roundtrip() {
        let c = Config::default();
        let text = toml::to_string_pretty(&c).unwrap();
        let back: Config = toml::from_str(&text).unwrap();
        assert_eq!(back.profiles, c.profiles);
    }
}
