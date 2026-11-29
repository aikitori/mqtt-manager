//! Payload formatting: pretty JSON, text, hex dump, one-line previews.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum View {
    Auto,
    Text,
    Json,
    Hex,
}

pub fn render(payload: &[u8], view: View) -> String {
    match view {
        View::Hex => hex_dump(payload),
        View::Text => String::from_utf8_lossy(payload).into_owned(),
        View::Json => pretty_json(payload)
            .unwrap_or_else(|| format!("(kein gültiges JSON)\n\n{}", String::from_utf8_lossy(payload))),
        View::Auto => match std::str::from_utf8(payload) {
            Ok(s) => pretty_json(payload).unwrap_or_else(|| s.to_owned()),
            Err(_) => hex_dump(payload),
        },
    }
}

fn pretty_json(payload: &[u8]) -> Option<String> {
    let s = std::str::from_utf8(payload).ok()?.trim_start();
    if !(s.starts_with('{') || s.starts_with('[')) {
        return None;
    }
    let value: serde_json::Value = serde_json::from_str(s).ok()?;
    serde_json::to_string_pretty(&value).ok()
}

/// Warning for payloads that look like JSON but do not parse.
pub fn json_warning(text: &str) -> Option<&'static str> {
    let t = text.trim_start();
    if (t.starts_with('{') || t.starts_with('[')) && serde_json::from_str::<serde_json::Value>(t).is_err() {
        Some("JSON ungültig")
    } else {
        None
    }
}

pub fn hex_dump(bytes: &[u8]) -> String {
    let mut out = String::new();
    for (i, chunk) in bytes.chunks(16).enumerate() {
        out.push_str(&format!("{:08x}  ", i * 16));
        for j in 0..16 {
            match chunk.get(j) {
                Some(b) => out.push_str(&format!("{b:02x} ")),
                None => out.push_str("   "),
            }
            if j == 7 {
                out.push(' ');
            }
        }
        out.push(' ');
        for &c in chunk {
            out.push(if c.is_ascii_graphic() || c == b' ' { c as char } else { '.' });
        }
        out.push('\n');
    }
    out
}

pub fn preview(bytes: &[u8], max: usize) -> String {
    if bytes.is_empty() {
        return "(leer)".into();
    }
    match std::str::from_utf8(bytes) {
        Ok(s) => {
            let line = s.split_whitespace().collect::<Vec<_>>().join(" ");
            if line.chars().count() <= max {
                line
            } else {
                let mut t: String = line.chars().take(max).collect();
                t.push('…');
                t
            }
        }
        Err(_) => format!("<{} Bytes binär>", bytes.len()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_view() {
        assert_eq!(render(br#"{"a":1}"#, View::Auto), "{\n  \"a\": 1\n}");
        assert_eq!(render(b"21.5", View::Auto), "21.5");
        assert!(render(&[0xff, 0x00], View::Auto).starts_with("00000000  ff 00"));
    }

    #[test]
    fn json_keeps_key_order() {
        assert_eq!(render(br#"{"z":1,"a":2}"#, View::Json), "{\n  \"z\": 1,\n  \"a\": 2\n}");
    }

    #[test]
    fn previews() {
        assert_eq!(preview(b"", 10), "(leer)");
        assert_eq!(preview(b"a\n  b", 10), "a b");
        assert_eq!(preview(b"abcdefghijkl", 5), "abcde…");
        assert_eq!(preview(&[0xff, 0xfe], 5), "<2 Bytes binär>");
    }

    #[test]
    fn warnings() {
        assert_eq!(json_warning("{\"a\":"), Some("JSON ungültig"));
        assert_eq!(json_warning("{\"a\":1}"), None);
        assert_eq!(json_warning("ON"), None);
    }
}
