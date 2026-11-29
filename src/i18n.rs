//! Minimal translation layer.
//!
//! Texts live in `locales/<code>.toml` (nested tables become dotted keys) and
//! are embedded at build time. `en` is the reference and the fallback; a key
//! missing everywhere renders as the key itself. Use the `t!` macro:
//!
//! ```ignore
//! t!("action.connect");
//! t!("bar.topics", n = 42);
//! ```

use std::collections::HashMap;
use std::fmt::Display;
use std::sync::OnceLock;

include!(concat!(env!("OUT_DIR"), "/locales.rs"));

pub const FALLBACK: &str = "en";

struct Catalog {
    code: &'static str,
    texts: HashMap<String, String>,
    fallback: HashMap<String, String>,
}

static CATALOG: OnceLock<Catalog> = OnceLock::new();

fn flatten(prefix: &str, value: &toml::Value, out: &mut HashMap<String, String>) {
    match value {
        toml::Value::Table(t) => {
            for (k, v) in t {
                let key = if prefix.is_empty() { k.clone() } else { format!("{prefix}.{k}") };
                flatten(&key, v, out);
            }
        }
        toml::Value::String(s) => {
            out.insert(prefix.to_owned(), s.trim_start_matches('\n').to_owned());
        }
        other => {
            out.insert(prefix.to_owned(), other.to_string());
        }
    }
}

/// Parses one embedded locale into flat keys.
pub fn parse(source: &str) -> Result<HashMap<String, String>, toml::de::Error> {
    let value: toml::Value = toml::from_str(source)?;
    let mut out = HashMap::new();
    flatten("", &value, &mut out);
    Ok(out)
}

fn load(code: &str) -> Option<(&'static str, HashMap<String, String>)> {
    LOCALES.iter().find(|(c, _)| *c == code).and_then(|(c, src)| parse(src).ok().map(|m| (*c, m)))
}

/// Language codes with a locale file, e.g. `["en"]`.
pub fn available() -> impl Iterator<Item = &'static str> {
    LOCALES.iter().map(|(c, _)| *c)
}

/// Resolves "auto" (or an unknown code) to an available language:
/// MQTT_MANAGER_LANG, then the system locale, then English.
pub fn resolve(preference: &str) -> &'static str {
    let wanted = [
        Some(preference.to_owned()).filter(|p| !p.is_empty() && p != "auto"),
        std::env::var("MQTT_MANAGER_LANG").ok(),
        sys_locale::get_locale(),
    ];
    for w in wanted.into_iter().flatten() {
        let w = w.to_ascii_lowercase().replace('_', "-");
        // "de-DE" matches "de-de" first, then "de".
        for candidate in [w.as_str(), w.split(['-', '.']).next().unwrap_or("")] {
            if let Some(code) = available().find(|c| c.eq_ignore_ascii_case(candidate)) {
                return code;
            }
        }
    }
    FALLBACK
}

/// Selects the UI language. Call once at startup; later calls are ignored.
pub fn init(preference: &str) {
    CATALOG.get_or_init(|| build(resolve(preference)));
}

fn build(code: &str) -> Catalog {
    let fallback = load(FALLBACK).map(|(_, m)| m).unwrap_or_default();
    match load(code) {
        Some((code, texts)) => Catalog { code, texts, fallback },
        None => Catalog { code: FALLBACK, texts: HashMap::new(), fallback },
    }
}

fn catalog() -> &'static Catalog {
    CATALOG.get_or_init(|| build(resolve("auto")))
}

/// The active language code.
pub fn current() -> &'static str {
    catalog().code
}

pub fn get(key: &'static str) -> &'static str {
    let c = catalog();
    c.texts.get(key).or_else(|| c.fallback.get(key)).map(String::as_str).unwrap_or(key)
}

pub fn format(key: &'static str, args: &[(&str, &dyn Display)]) -> String {
    let mut out = get(key).to_owned();
    for (name, value) in args {
        out = out.replace(&format!("{{{name}}}"), &value.to_string());
    }
    out
}

/// `t!("key")` returns `&'static str`; `t!("key", name = value, …)` returns a `String`.
#[macro_export]
macro_rules! t {
    ($key:literal) => {
        $crate::i18n::get($key)
    };
    ($key:literal, $($name:ident = $value:expr),+ $(,)?) => {
        $crate::i18n::format($key, &[$((stringify!($name), &$value as &dyn ::std::fmt::Display)),+])
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    fn placeholders(s: &str) -> Vec<&str> {
        let mut v: Vec<&str> = s.split('{').skip(1).filter_map(|p| p.split('}').next()).collect();
        v.sort_unstable();
        v
    }

    #[test]
    fn all_locales_parse_and_match_english() {
        let en = parse(LOCALES.iter().find(|(c, _)| *c == FALLBACK).expect("en.toml").1).unwrap();
        for (code, src) in LOCALES {
            let map = parse(src).unwrap_or_else(|e| panic!("{code}.toml: {e}"));
            for (k, v) in &map {
                let base = en.get(k).unwrap_or_else(|| panic!("{code}.toml: unknown key {k}"));
                assert_eq!(placeholders(v), placeholders(base), "{code}.toml: placeholders of {k}");
            }
        }
    }

    /// Every `t!("…")` key used in the sources must exist in en.toml.
    #[test]
    fn used_keys_exist() {
        let en = parse(LOCALES.iter().find(|(c, _)| *c == FALLBACK).unwrap().1).unwrap();
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut stack = vec![root];
        let mut checked = 0;
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(dir).unwrap().flatten() {
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path);
                    continue;
                }
                let text = std::fs::read_to_string(&path).unwrap();
                for (pos, _) in text.match_indices("t!(\"") {
                    // Skip format!(" and friends: the macro name must start here.
                    if text[..pos].chars().next_back().is_some_and(|c| c.is_alphanumeric() || c == '_') {
                        continue;
                    }
                    let key = text[pos + 4..].split('"').next().unwrap();
                    if key == "key" || key == "…" {
                        continue; // examples in docs
                    }
                    assert!(en.contains_key(key), "{}: missing key {key}", path.display());
                    checked += 1;
                }
            }
        }
        assert!(checked > 50, "only {checked} keys found");
    }

    #[test]
    fn format_and_fallback() {
        assert_eq!(format("bar.topics", &[("n", &3)]), "3 topics");
        assert_eq!(get("no.such.key"), "no.such.key");
        assert_eq!(resolve("xx"), resolve("auto"));
    }
}
