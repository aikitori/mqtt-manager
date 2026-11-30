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

/// Path prefix for values inside a top-level JSON array, e.g. `[*].value`.
pub const ROWS: &str = "[*]";

/// The series of one message whose payload is a top-level JSON array:
/// `[{"time": "…", "value": 1}, …]`, `[[1700000000, {"value": 0.0}], …]` or `[1, 2, 3]`.
pub struct Rows {
    /// x values are Unix seconds (else array indices or plain numbers).
    pub time: bool,
    /// (path, points) per numeric key, in order of first appearance.
    pub series: Vec<(String, Vec<[f64; 2]>)>,
}

/// An x value: RFC 3339 strings and numbers from 2001 on are times (ms above 1e11).
fn x_value(v: &Value) -> Option<(f64, bool)> {
    if let Some(s) = v.as_str() {
        let t = chrono::DateTime::parse_from_rfc3339(s).ok()?;
        return Some((t.timestamp_millis() as f64 / 1000.0, true));
    }
    let x = v.as_f64()?;
    Some(match x {
        x if x >= 1e11 => (x / 1000.0, true),
        x if x >= 1e9 => (x, true),
        x => (x, false),
    })
}

pub fn rows(payload: &[u8]) -> Option<Rows> {
    let Value::Array(items) = json(payload)? else { return None };
    if items.len() < 2 {
        return None;
    }
    let mut out = Rows { time: true, series: Vec::new() };
    for (i, item) in items.iter().enumerate() {
        let mut x = None;
        let mut ys: Vec<(String, &Value)> = Vec::new();
        match item {
            Value::Object(map) => {
                for (k, v) in map {
                    if x.is_none() && v.is_string() {
                        if let Some(t) = x_value(v) {
                            x = Some(t);
                            continue;
                        }
                    }
                    ys.push((format!("{ROWS}.{k}"), v));
                }
            }
            Value::Array(cells) => {
                x = cells.first().and_then(x_value);
                let skip = x.is_some() as usize;
                for (j, cell) in cells.iter().enumerate().skip(skip) {
                    match cell {
                        Value::Object(map) => ys.extend(map.iter().map(|(k, v)| (format!("{ROWS}[{j}].{k}"), v))),
                        v => ys.push((format!("{ROWS}[{j}]"), v)),
                    }
                }
            }
            v => ys.push((ROWS.to_owned(), v)),
        }
        let (x, time) = x.unwrap_or((i as f64, false));
        out.time &= time;
        for (path, v) in ys {
            // null and text leave a gap; booleans count as 0/1 like elsewhere.
            let y = match v {
                Value::Bool(b) => *b as u8 as f64,
                v => match v.as_f64() {
                    Some(y) => y,
                    None => continue,
                },
            };
            match out.series.iter().position(|(p, _)| *p == path) {
                Some(k) => out.series[k].1.push([x, y]),
                None if out.series.len() < MAX_FIELDS => out.series.push((path, vec![[x, y]])),
                None => {}
            }
        }
    }
    (!out.series.is_empty()).then_some(out)
}

/// The JSON key around char `at` in rendered text (`"name": …`), for click-to-chart.
pub fn key_at(text: &str, at: usize) -> Option<String> {
    let chars: Vec<char> = text.chars().collect();
    let start = chars[..at.min(chars.len())].iter().rposition(|&c| c == '"' || c == '\n')?;
    let len = chars[start + 1..].iter().position(|&c| c == '"' || c == '\n')?;
    let end = start + 1 + len;
    if chars[start] != '"' || chars[end] != '"' || at > end + 1 {
        return None;
    }
    chars[end + 1..].iter().find(|c| !c.is_whitespace()).filter(|&&c| c == ':')?;
    Some(chars[start + 1..end].iter().collect())
}

/// The chart field for a clicked key: its own path or the last segment of one.
pub fn field_for_key<'a>(fields: impl IntoIterator<Item = &'a String>, key: &str) -> Option<&'a String> {
    fields.into_iter().find(|f| *f == key || f.ends_with(&format!(".{key}")))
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

    #[test]
    fn array_rows() {
        let objects = br#"[{"time":"2024-01-01T00:00:00Z","value":1},
                           {"time":"2024-01-01T00:15:00Z","value":null},
                           {"time":"2024-01-01T00:30:00Z","value":3}]"#;
        let r = rows(objects).unwrap();
        assert!(r.time);
        assert_eq!(r.series.len(), 1, "timestamp key is x, not a series");
        assert_eq!(r.series[0].0, "[*].value");
        assert_eq!(r.series[0].1, [[1704067200.0, 1.0], [1704069000.0, 3.0]], "null is skipped");

        let pairs = br#"[[1700000000,{"a":0.0,"b":null}],
                         [1700000900,{"a":2.5,"b":4.0}]]"#;
        let r = rows(pairs).unwrap();
        assert!(r.time);
        let names: Vec<_> = r.series.iter().map(|s| s.0.as_str()).collect();
        assert_eq!(names, ["[*][1].a", "[*][1].b"], "keys from all rows");
        assert_eq!(r.series[1].1, [[1700000900.0, 4.0]]);

        let plain = rows(b"[1, 2.5, 4]").unwrap();
        assert!(!plain.time);
        assert_eq!(plain.series[0].1, [[0.0, 1.0], [1.0, 2.5], [2.0, 4.0]]);
        assert!(rows(b"[1]").is_none());
        assert!(rows(br#"["a","b"]"#).is_none());
        assert!(rows(br#"{"a":[1,2]}"#).is_none(), "only top-level arrays");
    }

    #[test]
    fn click_key() {
        let text = "{\n  \"ä\": 1,\n  \"s\": \"x: y\"\n}";
        let at = text.chars().position(|c| c == 'ä').unwrap();
        assert_eq!(key_at(text, at).as_deref(), Some("ä"));
        let value = text.chars().position(|c| c == 'y').unwrap();
        assert_eq!(key_at(text, value), None, "string values are not keys");
        assert_eq!(key_at(text, 0), None);
        let fields = vec!["[*][1].a".to_string(), "[*].ä".to_string()];
        assert_eq!(field_for_key(&fields, "ä").map(String::as_str), Some("[*].ä"));
        assert_eq!(field_for_key(&fields, "set"), None);
    }
}
