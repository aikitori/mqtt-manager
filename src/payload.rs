//! Payload formatting: pretty JSON, text, hex dump, one-line previews.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum View {
    Auto,
    Text,
    Json,
    Hex,
    Base64,
    MsgPack,
    Cbor,
    Protobuf,
    Sparkplug,
}

impl View {
    pub const ALL: [View; 9] = [
        View::Auto,
        View::Text,
        View::Json,
        View::Hex,
        View::Base64,
        View::MsgPack,
        View::Cbor,
        View::Protobuf,
        View::Sparkplug,
    ];

    pub fn label(self) -> &'static str {
        match self {
            View::Auto => crate::t!("view.auto"),
            View::Text => crate::t!("view.text"),
            View::Json => crate::t!("view.json"),
            View::Hex => crate::t!("view.hex"),
            View::Base64 => "Base64",
            View::MsgPack => "MessagePack",
            View::Cbor => "CBOR",
            View::Protobuf => "Protobuf",
            View::Sparkplug => "Sparkplug B",
        }
    }

    pub fn next(self) -> View {
        let i = View::ALL.iter().position(|v| *v == self).unwrap_or(0);
        View::ALL[(i + 1) % View::ALL.len()]
    }
}

/// Sparkplug B topics start with this namespace.
pub fn is_sparkplug_topic(topic: &str) -> bool {
    topic.starts_with("spBv1.0/")
}

/// Renders a payload for display; `topic` lets Auto pick Sparkplug B.
pub fn render_for(payload: &[u8], view: View, topic: &str) -> String {
    let decoded = |r: Result<String, String>| match r {
        Ok(text) => text,
        Err(e) => format!("({e})\n\n{}", hex_dump(&payload[..payload.len().min(MAX_HEX)])),
    };
    match view {
        View::Auto if is_sparkplug_topic(topic) => match crate::decode::sparkplug(payload) {
            Ok(text) => text,
            Err(_) => render(payload, View::Auto),
        },
        View::Base64 => match crate::decode::base64_decode(payload) {
            Some(bytes) => {
                format!("{}\n\n{}", crate::t!("payload.decoded", n = bytes.len()), render(&bytes, View::Auto))
            }
            None => decoded(Err(crate::t!("payload.not_base64").to_owned())),
        },
        View::MsgPack => decoded(crate::decode::msgpack(payload)),
        View::Cbor => decoded(crate::decode::cbor(payload)),
        View::Protobuf => decoded(crate::decode::protobuf(payload)),
        View::Sparkplug => decoded(crate::decode::sparkplug(payload)),
        _ => render(payload, view),
    }
}

/// Display limits: laying out megabytes of text every frame would stall the UI.
const MAX_TEXT: usize = 256 * 1024;
const MAX_HEX: usize = 16 * 1024;
const MAX_JSON: usize = 4 * 1024 * 1024;

pub fn render(payload: &[u8], view: View) -> String {
    let hex = match view {
        View::Hex => true,
        View::Auto => std::str::from_utf8(payload).is_err(),
        View::Text | View::Json => false,
        _ => return render_for(payload, view, ""),
    };
    let mut out = if hex {
        hex_dump(&payload[..payload.len().min(MAX_HEX)])
    } else if matches!(view, View::Text) {
        text(payload)
    } else {
        match pretty_json(payload) {
            Some(json) => json,
            None if view == View::Json => format!("{}\n\n{}", crate::t!("payload.not_json"), text(payload)),
            None => text(payload),
        }
    };
    let cut = if hex {
        payload.len() > MAX_HEX
    } else if out.len() > MAX_TEXT {
        let mut end = MAX_TEXT;
        while !out.is_char_boundary(end) {
            end -= 1;
        }
        out.truncate(end);
        out.push('\n');
        true
    } else {
        false
    };
    if cut {
        out.push_str(&crate::t!("payload.truncated", n = payload.len()));
    }
    out
}

fn text(payload: &[u8]) -> String {
    String::from_utf8_lossy(&payload[..payload.len().min(MAX_TEXT + 4)]).into_owned()
}

fn pretty_json(payload: &[u8]) -> Option<String> {
    if payload.len() > MAX_JSON {
        return None;
    }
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
        Some(crate::t!("payload.invalid_json"))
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
        return crate::t!("payload.empty").into();
    }
    // Only look at the start: previews are built for every visible row.
    let head = &bytes[..bytes.len().min(max * 4 + 64)];
    let s = match std::str::from_utf8(head) {
        Ok(s) => s,
        Err(e) if head.len() < bytes.len() && e.error_len().is_none() => {
            std::str::from_utf8(&head[..e.valid_up_to()]).unwrap_or_default()
        }
        Err(_) => return crate::t!("payload.binary", n = bytes.len()),
    };
    let mut out = String::with_capacity(max + 4);
    let mut chars = 0;
    for word in s.split_whitespace() {
        if chars > 0 {
            out.push(' ');
            chars += 1;
        }
        for c in word.chars() {
            if chars >= max {
                out.push('…');
                return out;
            }
            out.push(c);
            chars += 1;
        }
    }
    if head.len() < bytes.len() {
        out.push('…');
    }
    out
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
        assert_eq!(preview(b"", 10), "(empty)");
        assert_eq!(preview(b"a\n  b", 10), "a b");
        assert_eq!(preview(b"abcdefghijkl", 5), "abcde…");
        assert_eq!(preview(&[0xff, 0xfe], 5), "<2 bytes binary>");
    }

    #[test]
    fn large_payloads_are_cut() {
        let big = vec![b'a'; 1 << 20];
        let out = render(&big, View::Text);
        assert!(out.len() < 300 * 1024 && out.ends_with("1048576 bytes"));
        let out = render(&vec![0xffu8; 1 << 20], View::Auto);
        assert!(out.len() < 100 * 1024 && out.ends_with("1048576 bytes"));
    }

    #[test]
    fn warnings() {
        assert_eq!(json_warning("{\"a\":"), Some("invalid JSON"));
        assert_eq!(json_warning("{\"a\":1}"), None);
        assert_eq!(json_warning("ON"), None);
    }
}
