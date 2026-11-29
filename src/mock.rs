//! Built-in fake broker (profile host "mock"): emits example traffic and echoes
//! published messages back when they match a subscription. Lets the UI be tried
//! without any broker.

use std::time::Duration;

use chrono::Local;
use serde_json::json;
use tokio::sync::mpsc::UnboundedReceiver;

use crate::config::Profile;
use crate::mqtt::{topic_matches, Command, Sink, Status};

const RETAINED: &[(&str, &str)] = &[
    ("homeassistant/status", "online"),
    ("devices/esp-dht/availability", "online"),
    ("devices/esp-dht/config", r#"{"name":"DHT Wohnzimmer","model":"ESP32","sw":"2024.10.1"}"#),
    ("zigbee2mqtt/bridge/state", r#"{"state":"online"}"#),
    ("deep/a/b/c/d/e/f", "tief verschachtelt"),
    ("$SYS/broker/version", "mock 1.0"),
];

pub async fn run(profile: Profile, mut commands: UnboundedReceiver<Command>, sink: Sink) {
    let filters = profile.filters();
    let deliver = |topic: String, payload: Vec<u8>, qos: u8, retain: bool| {
        if filters.iter().any(|f| topic_matches(f, &topic)) {
            sink.message(topic, payload, qos, retain);
        }
    };

    sink.status(Status::Connecting);
    tokio::time::sleep(Duration::from_millis(400)).await;
    sink.status(Status::Connected);
    for (topic, payload) in RETAINED {
        deliver(topic.to_string(), payload.as_bytes().to_vec(), 1, true);
    }

    let mut tick = tokio::time::interval(Duration::from_millis(500));
    let mut n: u64 = 0;
    loop {
        tokio::select! {
            _ = tick.tick() => {
                for (topic, payload, qos) in traffic(n) {
                    deliver(topic, payload, qos, false);
                }
                n += 1;
            }
            cmd = commands.recv() => match cmd {
                Some(Command::Publish { topic, payload, qos, retain }) => deliver(topic, payload, qos, retain),
                None => break,
            },
        }
    }
    sink.status(Status::Disconnected);
}

/// Deterministic pseudo-random value in [0, 1).
fn noise(n: u64, salt: &str) -> f64 {
    let mut h = n.wrapping_add(1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    for b in salt.bytes() {
        h = (h ^ b as u64).wrapping_mul(0x0100_0000_01B3);
    }
    h ^= h >> 29;
    (h >> 11) as f64 / (1u64 << 53) as f64
}

fn round1(x: f64) -> f64 {
    (x * 10.0).round() / 10.0
}

fn traffic(n: u64) -> Vec<(String, Vec<u8>, u8)> {
    let t = n as f64;
    let json = |v: serde_json::Value| v.to_string().into_bytes();
    let mut out = vec![(
        "home/livingroom/climate".to_string(),
        json(json!({
            "temperature": round1(21.0 + (t / 20.0).sin() * 1.5),
            "humidity": round1(48.0 + (t / 33.0).cos() * 4.0),
        })),
        0,
    )];
    if n % 3 == 0 {
        for room in ["kitchen", "bedroom", "bath", "office"] {
            let v = 19.0 + noise(n, room) * 3.0;
            out.push((format!("home/{room}/temperature"), format!("{v:.1}").into_bytes(), 0));
        }
    }
    if n % 8 == 0 {
        let state = if (n / 8) % 2 == 0 { "ON" } else { "OFF" };
        out.push(("home/kitchen/light/state".into(), state.into(), 1));
    }
    if n % 5 == 0 {
        out.push((
            "zigbee2mqtt/motion_hall".into(),
            json(json!({
                "occupancy": noise(n, "occ") > 0.6,
                "battery": 87,
                "linkquality": 100 + (noise(n, "lq") * 80.0) as u32,
            })),
            0,
        ));
    }
    if n % 10 == 0 {
        out.push((
            "tasmota/plug1/tele/SENSOR".into(),
            json(json!({
                "Time": Local::now().format("%Y-%m-%dT%H:%M:%S").to_string(),
                "ENERGY": {
                    "Power": (40.0 + noise(n, "p") * 30.0).round(),
                    "Voltage": 231,
                    "Total": round1(123.4 + t / 1000.0),
                },
            })),
            0,
        ));
    }
    if n % 7 == 0 {
        out.push(("garage/door/raw".into(), vec![0x02, (n & 0xff) as u8, 0xff, 0x00, 0x10, 0x7f, 0x80, 0x03], 0));
    }
    if n % 40 == 0 {
        out.push(("logs/server".into(), format!("Zeile {n}\nnoch eine Zeile\n  eingerückt").into_bytes(), 0));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn traffic_is_valid() {
        for n in 0..50 {
            for (topic, _, qos) in traffic(n) {
                assert!(!topic.is_empty());
                assert!(qos <= 2);
            }
        }
        let x = noise(3, "a");
        assert!((0.0..1.0).contains(&x));
    }
}
