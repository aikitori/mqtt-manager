//! Message analysis for the details view: what changed since the previous
//! message, and numeric values over time. Runs only for the selected topic.

use serde_json::Value;

/// Upper bounds so a huge JSON document cannot stall a frame.
const MAX_JSON: usize = 256 * 1024;
const MAX_FIELDS: usize = 64;
const MAX_DIFF_LINES: usize = 24;

fn json(payload: &[u8]) -> Option<Value> {
    if payload.len() > MAX_JSON {
        return None;
    }
    let s = std::str::from_utf8(payload).ok()?.trim_start();
    if !(s.starts_with('{') || s.starts_with('[')) {
        return None;
    }
    serde_json::from_str(s).ok()
}

/// Flattens JSON to (path, leaf) pairs, e.g. `ENERGY.Power`, `list[2]`.
fn flatten<'a>(prefix: &str, v: &'a Value, out: &mut Vec<(String, &'a Value)>) {
    if out.len() >= 4 * MAX_FIELDS {
        return;
    }
    match v {
        Value::Object(map) => {
            for (k, child) in map {
                let path = if prefix.is_empty() { k.clone() } else { format!("{prefix}.{k}") };
                flatten(&path, child, out);
            }
        }
        Value::Array(items) => {
            for (i, child) in items.iter().enumerate() {
                flatten(&format!("{prefix}[{i}]"), child, out);
            }
        }
        leaf => out.push((prefix.to_owned(), leaf)),
    }
}

fn number(text: &str) -> Option<f64> {
    text.trim().parse::<f64>().ok().filter(|x| x.is_finite())
}

/// Human-readable changes from `prev` to `cur`; empty if identical.
pub fn diff(prev: &[u8], cur: &[u8]) -> Vec<String> {
    if prev == cur {
        return Vec::new();
    }
    if let (Some(a), Some(b)) = (json(prev), json(cur)) {
        let (mut fa, mut fb) = (Vec::new(), Vec::new());
        flatten("", &a, &mut fa);
        flatten("", &b, &mut fb);
        let mut out = Vec::new();
        for (path, new) in &fb {
            match fa.iter().find(|(p, _)| p == path) {
                Some((_, old)) if old != new => {
                    let delta = match (old.as_f64(), new.as_f64()) {
                        (Some(x), Some(y)) => format!(" ({:+})", round(y - x)),
                        _ => String::new(),
                    };
                    out.push(format!("{path}: {old} -> {new}{delta}"));
                }
                Some(_) => {}
                None => out.push(format!("+ {path}: {new}")),
            }
        }
        for (path, old) in &fa {
            if !fb.iter().any(|(p, _)| p == path) {
                out.push(format!("- {path}: {old}"));
            }
        }
        if out.len() > MAX_DIFF_LINES {
            let more = out.len() - MAX_DIFF_LINES;
            out.truncate(MAX_DIFF_LINES);
            out.push(format!("… {more} more"));
        }
        return out;
    }
    let (a, b) = (String::from_utf8_lossy(prev), String::from_utf8_lossy(cur));
    match (number(&a), number(&b)) {
        (Some(x), Some(y)) => vec![format!("{} -> {} ({:+})", a.trim(), b.trim(), round(y - x))],
        _ => vec![format!("{} -> {} bytes", prev.len(), cur.len())],
    }
}

fn round(x: f64) -> f64 {
    (x * 1e6).round() / 1e6
}

/// Numeric fields a chart can show: `""` for a plain number payload,
/// otherwise JSON paths with numeric (or boolean) values.
pub fn numeric_fields(payload: &[u8]) -> Vec<String> {
    if let Some(v) = json(payload) {
        let mut flat = Vec::new();
        flatten("", &v, &mut flat);
        return flat
            .into_iter()
            .filter(|(_, v)| v.is_number() || v.is_boolean())
            .map(|(p, _)| p)
            .take(MAX_FIELDS)
            .collect();
    }
    match std::str::from_utf8(payload).ok().and_then(number) {
        Some(_) => vec![String::new()],
        None => Vec::new(),
    }
}

/// The value at `path` (see `numeric_fields`); booleans count as 0/1.
pub fn extract(payload: &[u8], path: &str) -> Option<f64> {
    if path.is_empty() {
        return std::str::from_utf8(payload).ok().and_then(number);
    }
    let v = json(payload)?;
    let mut cur = &v;
    for part in path.split('.') {
        let (key, indices) = match part.find('[') {
            Some(i) => (&part[..i], &part[i..]),
            None => (part, ""),
        };
        if !key.is_empty() {
            cur = cur.get(key)?;
        }
        for idx in indices.split('[').skip(1) {
            cur = cur.get(idx.trim_end_matches(']').parse::<usize>().ok()?)?;
        }
    }
    match cur {
        Value::Bool(b) => Some(*b as u8 as f64),
        other => other.as_f64(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_diff() {
        let a = br#"{"t":21.4,"h":50,"mode":"auto","gone":1}"#;
        let b = br#"{"t":21.5,"h":50,"mode":"eco","new":true}"#;
        let d = diff(a, b);
        assert!(d.contains(&"t: 21.4 -> 21.5 (+0.1)".to_string()), "{d:?}");
        assert!(d.contains(&"mode: \"auto\" -> \"eco\"".to_string()), "{d:?}");
        assert!(d.contains(&"+ new: true".to_string()), "{d:?}");
        assert!(d.contains(&"- gone: 1".to_string()), "{d:?}");
        assert!(!d.iter().any(|l| l.starts_with("h:")));
        assert!(diff(a, a).is_empty());
        assert_eq!(diff(b"20", b"21.5"), ["20 -> 21.5 (+1.5)"]);
        assert_eq!(diff(b"ON", b"OFF"), ["2 -> 3 bytes"]);
    }

    #[test]
    fn numbers() {
        let p = br#"{"ENERGY":{"Power":54,"Total":1.5},"on":true,"name":"x","list":[1,2]}"#;
        let fields = numeric_fields(p);
        assert_eq!(fields, ["ENERGY.Power", "ENERGY.Total", "on", "list[0]", "list[1]"]);
        assert_eq!(extract(p, "ENERGY.Power"), Some(54.0));
        assert_eq!(extract(p, "on"), Some(1.0));
        assert_eq!(extract(p, "list[1]"), Some(2.0));
        assert_eq!(extract(p, "name"), None);
        assert_eq!(numeric_fields(b"21.5"), [""]);
        assert_eq!(extract(b" 21.5 ", ""), Some(21.5));
        assert!(numeric_fields(b"ON").is_empty());
    }
}
