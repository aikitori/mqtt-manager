//! Binary payload decoders: Base64, MessagePack, CBOR, raw Protobuf and
//! Sparkplug B. They render to readable text and only run for the message on
//! screen (the frontends cache the result), so they favour clarity over speed.

use std::fmt::Write;

// ---- Base64 ------------------------------------------------------------------

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

pub fn base64_encode(data: &[u8]) -> String {
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
        let n = (b[0] as u32) << 16 | (b[1] as u32) << 8 | b[2] as u32;
        for i in 0..4 {
            out.push(if i <= chunk.len() { B64[(n >> (18 - 6 * i) & 63) as usize] as char } else { '=' });
        }
    }
    out
}

/// Decodes standard or URL-safe Base64, ignoring whitespace and padding.
pub fn base64_decode(text: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(text.len() * 3 / 4);
    let (mut acc, mut bits) = (0u32, 0u32);
    for &c in text {
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            b'=' | b' ' | b'\n' | b'\r' | b'\t' => continue,
            _ => return None,
        };
        acc = acc << 6 | v as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
    }
    Some(out)
}

// ---- MessagePack / CBOR --------------------------------------------------------

pub fn msgpack(data: &[u8]) -> Result<String, String> {
    let mut cursor = data;
    let value = rmpv::decode::read_value(&mut cursor).map_err(|e| e.to_string())?;
    let mut out = String::new();
    write_msgpack(&mut out, &value, 0);
    if !cursor.is_empty() {
        let _ = write!(out, "\n… {} trailing bytes", cursor.len());
    }
    Ok(out)
}

fn write_msgpack(out: &mut String, v: &rmpv::Value, indent: usize) {
    use rmpv::Value as V;
    let pad = "  ".repeat(indent + 1);
    match v {
        V::Array(items) if !items.is_empty() => {
            out.push_str("[\n");
            for (i, item) in items.iter().enumerate() {
                out.push_str(&pad);
                write_msgpack(out, item, indent + 1);
                out.push_str(if i + 1 < items.len() { ",\n" } else { "\n" });
            }
            let _ = write!(out, "{}]", "  ".repeat(indent));
        }
        V::Map(entries) if !entries.is_empty() => {
            out.push_str("{\n");
            for (i, (k, val)) in entries.iter().enumerate() {
                out.push_str(&pad);
                write_msgpack(out, k, indent + 1);
                out.push_str(": ");
                write_msgpack(out, val, indent + 1);
                out.push_str(if i + 1 < entries.len() { ",\n" } else { "\n" });
            }
            let _ = write!(out, "{}}}", "  ".repeat(indent));
        }
        V::Binary(b) => {
            let _ = write!(out, "<{} bytes: {}>", b.len(), hex(&b[..b.len().min(32)]));
        }
        other => {
            let _ = write!(out, "{other}");
        }
    }
}

pub fn cbor(data: &[u8]) -> Result<String, String> {
    let value: ciborium::Value = ciborium::from_reader(data).map_err(|e| e.to_string())?;
    let mut out = String::new();
    write_cbor(&mut out, &value, 0);
    Ok(out)
}

fn write_cbor(out: &mut String, v: &ciborium::Value, indent: usize) {
    use ciborium::Value as V;
    let pad = "  ".repeat(indent + 1);
    match v {
        V::Array(items) if !items.is_empty() => {
            out.push_str("[\n");
            for (i, item) in items.iter().enumerate() {
                out.push_str(&pad);
                write_cbor(out, item, indent + 1);
                out.push_str(if i + 1 < items.len() { ",\n" } else { "\n" });
            }
            let _ = write!(out, "{}]", "  ".repeat(indent));
        }
        V::Map(entries) if !entries.is_empty() => {
            out.push_str("{\n");
            for (i, (k, val)) in entries.iter().enumerate() {
                out.push_str(&pad);
                write_cbor(out, k, indent + 1);
                out.push_str(": ");
                write_cbor(out, val, indent + 1);
                out.push_str(if i + 1 < entries.len() { ",\n" } else { "\n" });
            }
            let _ = write!(out, "{}}}", "  ".repeat(indent));
        }
        V::Array(_) => out.push_str("[]"),
        V::Map(_) => out.push_str("{}"),
        V::Integer(i) => {
            let _ = write!(out, "{}", i128::from(*i));
        }
        V::Float(f) => {
            let _ = write!(out, "{f}");
        }
        V::Text(t) => {
            let _ = write!(out, "{t:?}");
        }
        V::Bytes(b) => {
            let _ = write!(out, "<{} bytes: {}>", b.len(), hex(&b[..b.len().min(32)]));
        }
        V::Bool(b) => {
            let _ = write!(out, "{b}");
        }
        V::Null => out.push_str("null"),
        V::Tag(tag, inner) => {
            let _ = write!(out, "tag({tag}) ");
            write_cbor(out, inner, indent);
        }
        _ => out.push_str("<unknown>"),
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

// ---- Protobuf wire format --------------------------------------------------------

/// One field of a protobuf message, as found on the wire.
#[derive(Debug, Clone, PartialEq)]
pub enum Wire<'a> {
    Varint(u64),
    Fixed64(u64),
    Bytes(&'a [u8]),
    Fixed32(u32),
}

fn varint(data: &[u8], pos: &mut usize) -> Option<u64> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let b = *data.get(*pos)?;
        *pos += 1;
        value |= ((b & 0x7f) as u64) << shift;
        if b & 0x80 == 0 {
            return Some(value);
        }
    }
    None
}

/// Splits a message into (field number, value); None if it is not valid wire format.
pub fn fields(data: &[u8]) -> Option<Vec<(u32, Wire<'_>)>> {
    let mut out = Vec::new();
    let mut pos = 0;
    while pos < data.len() {
        let key = varint(data, &mut pos)?;
        let (field, kind) = ((key >> 3) as u32, key & 7);
        if field == 0 {
            return None;
        }
        let value = match kind {
            0 => Wire::Varint(varint(data, &mut pos)?),
            1 => {
                let b = data.get(pos..pos + 8)?;
                pos += 8;
                Wire::Fixed64(u64::from_le_bytes(b.try_into().ok()?))
            }
            2 => {
                let len = varint(data, &mut pos)? as usize;
                let b = data.get(pos..pos.checked_add(len)?)?;
                pos += len;
                Wire::Bytes(b)
            }
            5 => {
                let b = data.get(pos..pos + 4)?;
                pos += 4;
                Wire::Fixed32(u32::from_le_bytes(b.try_into().ok()?))
            }
            _ => return None,
        };
        out.push((field, value));
    }
    Some(out)
}

/// Schema-less dump: nested messages are guessed, strings shown as text.
pub fn protobuf(data: &[u8]) -> Result<String, String> {
    let fields = fields(data).ok_or("not valid protobuf wire format")?;
    let mut out = String::new();
    write_fields(&mut out, &fields, 0);
    Ok(out)
}

fn write_fields(out: &mut String, fields: &[(u32, Wire<'_>)], indent: usize) {
    let pad = "  ".repeat(indent);
    for (n, v) in fields {
        match v {
            Wire::Varint(x) => {
                let _ = writeln!(out, "{pad}{n}: {x}");
            }
            Wire::Fixed64(x) => {
                let _ = writeln!(out, "{pad}{n}: {x} (fixed64, as double {})", f64::from_bits(*x));
            }
            Wire::Fixed32(x) => {
                let _ = writeln!(out, "{pad}{n}: {x} (fixed32, as float {})", f32::from_bits(*x));
            }
            Wire::Bytes(b) => match (std::str::from_utf8(b), fields_nested(b)) {
                (Ok(s), _) if !s.is_empty() && s.chars().all(|c| !c.is_control() || c == '\n') => {
                    let _ = writeln!(out, "{pad}{n}: {s:?}");
                }
                (_, Some(inner)) => {
                    let _ = writeln!(out, "{pad}{n} {{");
                    write_fields(out, &inner, indent + 1);
                    let _ = writeln!(out, "{pad}}}");
                }
                _ => {
                    let _ = writeln!(out, "{pad}{n}: <{} bytes: {}>", b.len(), hex(&b[..b.len().min(32)]));
                }
            },
        }
    }
}

fn fields_nested(b: &[u8]) -> Option<Vec<(u32, Wire<'_>)>> {
    fields(b).filter(|f| !f.is_empty())
}

// ---- Sparkplug B ------------------------------------------------------------------

const SPARKPLUG_TYPES: [&str; 20] = [
    "Unknown", "Int8", "Int16", "Int32", "Int64", "UInt8", "UInt16", "UInt32", "UInt64", "Float", "Double", "Boolean",
    "String", "DateTime", "Text", "UUID", "DataSet", "Bytes", "File", "Template",
];

/// Decodes a Sparkplug B payload (spBv1.0 topics) into JSON-like text.
pub fn sparkplug(data: &[u8]) -> Result<String, String> {
    let fields = fields(data).ok_or("not a Sparkplug B payload")?;
    let mut out = String::from("{\n");
    let mut metrics = Vec::new();
    for (n, v) in &fields {
        match (n, v) {
            (1, Wire::Varint(ts)) => {
                let _ = writeln!(
                    out,
                    "  \"timestamp\": {ts},  // {}",
                    crate::monitor::fmt::time(*ts as i64, "%Y-%m-%d %H:%M:%S%.3f")
                );
            }
            (3, Wire::Varint(seq)) => {
                let _ = writeln!(out, "  \"seq\": {seq},");
            }
            (4, Wire::Bytes(uuid)) => {
                let _ = writeln!(out, "  \"uuid\": {:?},", String::from_utf8_lossy(uuid));
            }
            (2, Wire::Bytes(m)) => metrics.push(metric(m)?),
            _ => {}
        }
    }
    let _ = writeln!(out, "  \"metrics\": [");
    for (i, m) in metrics.iter().enumerate() {
        let _ = writeln!(out, "    {m}{}", if i + 1 < metrics.len() { "," } else { "" });
    }
    out.push_str("  ]\n}");
    Ok(out)
}

fn metric(data: &[u8]) -> Result<String, String> {
    let fields = fields(data).ok_or("invalid Sparkplug metric")?;
    let (mut name, mut alias, mut datatype, mut value, mut ts) = (None, None, 0u64, String::from("null"), None);
    for (n, v) in &fields {
        match (n, v) {
            (1, Wire::Bytes(b)) => name = Some(String::from_utf8_lossy(b).into_owned()),
            (2, Wire::Varint(a)) => alias = Some(*a),
            (3, Wire::Varint(t)) => ts = Some(*t),
            (4, Wire::Varint(d)) => datatype = *d,
            (7, Wire::Varint(1)) => value = "null".into(),
            (10, Wire::Varint(x)) => {
                // int_value carries Int8..Int32 as two's complement.
                value = if (1..=3).contains(&datatype) { (*x as u32 as i32).to_string() } else { x.to_string() }
            }
            (11, Wire::Varint(x)) => value = if datatype == 4 { (*x as i64).to_string() } else { x.to_string() },
            (12, Wire::Fixed32(x)) => value = f32::from_bits(*x).to_string(),
            (13, Wire::Fixed64(x)) => value = f64::from_bits(*x).to_string(),
            (14, Wire::Varint(x)) => value = (*x != 0).to_string(),
            (15, Wire::Bytes(b)) => value = format!("{:?}", String::from_utf8_lossy(b)),
            (16, Wire::Bytes(b)) => value = format!("\"<{} bytes>\"", b.len()),
            _ => {}
        }
    }
    let mut parts = Vec::new();
    if let Some(n) = name {
        parts.push(format!("\"name\": {n:?}"));
    }
    if let Some(a) = alias {
        parts.push(format!("\"alias\": {a}"));
    }
    let type_name = SPARKPLUG_TYPES.get(datatype as usize).copied().unwrap_or("Unknown");
    parts.push(format!("\"type\": \"{type_name}\""));
    parts.push(format!("\"value\": {value}"));
    if let Some(t) = ts {
        parts.push(format!("\"timestamp\": {t}"));
    }
    Ok(format!("{{ {} }}", parts.join(", ")))
}

/// Minimal protobuf encoder, used by the mock broker and the tests.
pub mod encode {
    pub fn varint(out: &mut Vec<u8>, mut v: u64) {
        while v >= 0x80 {
            out.push((v as u8) | 0x80);
            v >>= 7;
        }
        out.push(v as u8);
    }

    pub fn field_varint(out: &mut Vec<u8>, field: u32, v: u64) {
        varint(out, (field as u64) << 3);
        varint(out, v);
    }

    pub fn field_bytes(out: &mut Vec<u8>, field: u32, b: &[u8]) {
        varint(out, (field as u64) << 3 | 2);
        varint(out, b.len() as u64);
        out.extend_from_slice(b);
    }

    pub fn field_double(out: &mut Vec<u8>, field: u32, v: f64) {
        varint(out, (field as u64) << 3 | 1);
        out.extend_from_slice(&v.to_bits().to_le_bytes());
    }

    /// A Sparkplug B payload with (name, datatype, value) metrics.
    pub fn sparkplug(ts: u64, seq: u64, metrics: &[(&str, u64, f64)]) -> Vec<u8> {
        let mut out = Vec::new();
        field_varint(&mut out, 1, ts);
        for (name, datatype, value) in metrics {
            let mut m = Vec::new();
            field_bytes(&mut m, 1, name.as_bytes());
            field_varint(&mut m, 4, *datatype);
            match datatype {
                10 => field_double(&mut m, 13, *value),
                11 => field_varint(&mut m, 14, (*value != 0.0) as u64),
                _ => field_varint(&mut m, 10, *value as i64 as u64),
            }
            field_bytes(&mut out, 2, &m);
        }
        field_varint(&mut out, 3, seq);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_roundtrip() {
        for data in [&b""[..], b"f", b"fo", b"foo", b"foobar", &[0, 255, 128, 7]] {
            assert_eq!(base64_decode(base64_encode(data).as_bytes()).unwrap(), data);
        }
        assert_eq!(base64_encode(b"foobar"), "Zm9vYmFy");
        assert_eq!(base64_decode(b"Zm9v\nYmFy").unwrap(), b"foobar");
        assert!(base64_decode(b"not base64!").is_none());
    }

    #[test]
    fn msgpack_and_cbor() {
        // {"a": 1, "b": [true, "x"]}
        let mp = [0x82, 0xa1, b'a', 0x01, 0xa1, b'b', 0x92, 0xc3, 0xa1, b'x'];
        let text = msgpack(&mp).unwrap();
        assert!(text.contains("\"a\": 1") && text.contains("true"), "{text}");
        // {"t": 21.5}
        let cb = [0xa1, 0x61, b't', 0xf9, 0x4d, 0x60];
        let text = cbor(&cb).unwrap();
        assert!(text.contains("\"t\": 21.5"), "{text}");
        assert!(cbor(&[0xff, 0xff]).is_err());
    }

    #[test]
    fn protobuf_dump() {
        let mut inner = Vec::new();
        encode::field_varint(&mut inner, 1, 150);
        let mut msg = Vec::new();
        encode::field_bytes(&mut msg, 1, b"hello");
        encode::field_bytes(&mut msg, 2, &inner);
        let text = protobuf(&msg).unwrap();
        assert!(text.contains("1: \"hello\""), "{text}");
        assert!(text.contains("2 {\n  1: 150"), "{text}");
        assert!(protobuf(&[0x08]).is_err());
    }

    #[test]
    fn sparkplug_metrics() {
        let p =
            encode::sparkplug(1_700_000_000_000, 4, &[("Pressure", 10, 2.5), ("Running", 11, 1.0), ("Count", 3, -3.0)]);
        let text = sparkplug(&p).unwrap();
        assert!(text.contains("\"seq\": 4"), "{text}");
        assert!(text.contains("\"name\": \"Pressure\", \"type\": \"Double\", \"value\": 2.5"), "{text}");
        assert!(text.contains("\"type\": \"Boolean\", \"value\": true"), "{text}");
        assert!(text.contains("\"type\": \"Int32\", \"value\": -3"), "{text}");
    }
}
