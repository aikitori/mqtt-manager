//! Update check against the latest GitHub release. One small HTTPS request in
//! a background thread; the result only drives a hint with a link to the
//! release page, nothing is downloaded or installed.

use std::sync::{Arc, Mutex};
use std::time::Duration;

const LATEST: &str = "https://api.github.com/repos/aikitori/mqtt-manager/releases/latest";
pub const RELEASES_PAGE: &str = "https://github.com/aikitori/mqtt-manager/releases/latest";

#[derive(Clone, Debug, PartialEq)]
pub struct Release {
    /// Without the leading `v`, e.g. `0.3.2`.
    pub version: String,
    pub url: String,
}

/// State of the check, shared between the background thread and the UI.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum UpdateState {
    #[default]
    Idle,
    Checking,
    UpToDate,
    Available(Release),
    Failed(String),
}

pub type SharedUpdate = Arc<Mutex<UpdateState>>;

/// `v1.2.3`, `1.2.3` or `1.2.3-beta` → (1, 2, 3); pre-release suffixes are ignored.
pub fn parse_version(s: &str) -> Option<(u64, u64, u64)> {
    let core = s.trim().trim_start_matches('v').split(['-', '+']).next()?;
    let mut parts = core.split('.').map(|p| p.parse::<u64>().ok());
    Some((parts.next()??, parts.next().unwrap_or(Some(0))?, parts.next().unwrap_or(Some(0))?))
}

/// True if `latest` is a higher version than `current`.
pub fn is_newer(latest: &str, current: &str) -> bool {
    matches!((parse_version(latest), parse_version(current)), (Some(l), Some(c)) if l > c)
}

/// Reads `tag_name` and `html_url` from the GitHub API response.
pub fn parse_release(json: &str) -> Result<Release, String> {
    let v: serde_json::Value = serde_json::from_str(json).map_err(|e| e.to_string())?;
    let tag = v["tag_name"].as_str().ok_or("no tag_name in response")?;
    let url = v["html_url"].as_str().unwrap_or(RELEASES_PAGE);
    // Only link to GitHub, whatever the response says.
    let url = if url.starts_with("https://github.com/") { url } else { RELEASES_PAGE };
    Ok(Release { version: tag.trim_start_matches('v').to_owned(), url: url.to_owned() })
}

/// Blocking request for the latest release (10 s timeout).
pub fn fetch_latest() -> Result<Release, String> {
    let agent = ureq::AgentBuilder::new().timeout(Duration::from_secs(10)).build();
    let body = agent
        .get(LATEST)
        .set("User-Agent", concat!("mqtt-manager/", env!("CARGO_PKG_VERSION")))
        .set("Accept", "application/vnd.github+json")
        .call()
        .map_err(|e| e.to_string())?
        .into_string()
        .map_err(|e| e.to_string())?;
    parse_release(&body)
}

/// Starts the check in a background thread; `notify` runs when it is done
/// (e.g. to wake the UI).
pub fn check_in_background(state: SharedUpdate, notify: impl FnOnce() + Send + 'static) {
    *state.lock().expect("update state") = UpdateState::Checking;
    std::thread::Builder::new()
        .name("update-check".into())
        .spawn(move || {
            let result = match fetch_latest() {
                Ok(r) if is_newer(&r.version, env!("CARGO_PKG_VERSION")) => UpdateState::Available(r),
                Ok(_) => UpdateState::UpToDate,
                Err(e) => UpdateState::Failed(e),
            };
            *state.lock().expect("update state") = result;
            notify();
        })
        .expect("spawning the update check");
}

/// Off in screenshot mode, in tests and with MQTT_MANAGER_NO_UPDATE_CHECK set.
pub fn allowed_by_env() -> bool {
    std::env::var_os("MQTT_MANAGER_NO_UPDATE_CHECK").is_none() && std::env::var_os("MQTT_MANAGER_SCREENSHOT").is_none()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions() {
        assert_eq!(parse_version("v0.3.1"), Some((0, 3, 1)));
        assert_eq!(parse_version("1.2"), Some((1, 2, 0)));
        assert_eq!(parse_version("2.0.0-beta.1"), Some((2, 0, 0)));
        assert_eq!(parse_version("x"), None);
        assert!(is_newer("v0.3.2", "0.3.1"));
        assert!(is_newer("0.10.0", "0.9.9"), "numeric, not lexical");
        assert!(!is_newer("v0.3.1", "0.3.1"));
        assert!(!is_newer("0.3.0", "0.3.1"));
        assert!(!is_newer("garbage", "0.3.1"));
    }

    #[test]
    fn release_json() {
        let r = parse_release(r#"{"tag_name":"v0.4.0","html_url":"https://github.com/aikitori/mqtt-manager/releases/tag/v0.4.0","name":"x"}"#)
            .unwrap();
        assert_eq!(r.version, "0.4.0");
        assert!(r.url.ends_with("/tag/v0.4.0"));
        let foreign = parse_release(r#"{"tag_name":"v9.9.9","html_url":"https://evil.example/x"}"#).unwrap();
        assert_eq!(foreign.url, RELEASES_PAGE);
        assert!(parse_release(r#"{"message":"rate limited"}"#).is_err());
    }

    /// Real request: cargo test -- --ignored update_check_online
    #[test]
    #[ignore]
    fn update_check_online() {
        let r = fetch_latest().expect("GitHub reachable");
        assert!(parse_version(&r.version).is_some(), "{r:?}");
        println!("latest release: {} at {}", r.version, r.url);
    }
}
