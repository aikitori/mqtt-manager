//! Built-in fake broker (profile host "mock"): emits example traffic and echoes
//! published messages back when they match a subscription. Lets the UI be tried
//! without any broker.

use std::time::Duration;

use chrono::Local;
use serde_json::json;
use tokio::sync::mpsc::UnboundedReceiver;

use crate::config::{Profile, Protocol};
use std::collections::HashMap;

use crate::mqtt::{expand, topic_matches, Command, Props, RepeatSpec, RepeatStatus, Sink, Status};

const RETAINED: &[(&str, &str)] = &[
    ("homeassistant/status", "online"),
    ("devices/esp-dht/availability", "online"),
    ("devices/esp-dht/config", r#"{"name":"DHT living room","model":"ESP32","sw":"2024.10.1"}"#),
    ("zigbee2mqtt/bridge/state", r#"{"state":"online"}"#),
    ("deep/a/b/c/d/e/f", "deeply nested"),
    ("$SYS/broker/version", "mock 1.0"),
    // A series inside one payload: [Unix seconds, values] rows, charted from the array.
    (
        "demo/series",
        r#"[[1700000000,{"value":1}],[1700000900,{"value":3}],[1700001800,{"value":2}],[1700002700,{"value":5}]]"#,
    ),
];

/// What the mock delivers: subscription state and the retained store, like a broker.
struct Broker<'a> {
    sink: &'a Sink,
    filters: Vec<String>,
    sub_qos: u8,
    v5: bool,
    retained: HashMap<String, (Vec<u8>, u8, Option<Props>)>,
}

impl Broker<'_> {
    fn deliver(&self, topic: &str, payload: &[u8], qos: u8, retain: bool, props: Option<&Props>) {
        if self.filters.iter().any(|f| topic_matches(f, topic)) {
            // Delivered QoS is min(published, subscribed); 3.1.1 has no properties.
            let props = props.filter(|p| self.v5 && !p.is_empty()).map(|p| Box::new(p.clone()));
            self.sink.message(topic.to_owned(), payload.into(), qos.min(self.sub_qos), retain, props);
        }
    }

    fn publish(&mut self, topic: String, payload: Vec<u8>, qos: u8, retain: bool, props: Option<Props>) {
        if retain {
            if payload.is_empty() {
                self.retained.remove(&topic);
            } else {
                self.retained.insert(topic.clone(), (payload.clone(), qos, props.clone()));
            }
        }
        // Live delivery has the retain flag cleared, as brokers do.
        self.deliver(&topic, &payload, qos, false, props.as_ref());
    }

    fn set_filters(&mut self, new: Vec<String>) {
        let added: Vec<String> = new.iter().filter(|f| !self.filters.contains(f)).cloned().collect();
        self.filters = new;
        for (topic, (payload, qos, props)) in &self.retained {
            if added.iter().any(|f| topic_matches(f, topic)) {
                let props = props.as_ref().filter(|p| self.v5 && !p.is_empty()).map(|p| Box::new(p.clone()));
                self.sink.message(topic.clone(), payload.as_slice().into(), (*qos).min(self.sub_qos), true, props);
            }
        }
    }
}

pub async fn run(profile: Profile, mut commands: UnboundedReceiver<Command>, sink: Sink) {
    let stress = profile.host.trim().eq_ignore_ascii_case("mock-stress");
    let mut broker = Broker {
        sink: &sink,
        filters: Vec::new(),
        sub_qos: profile.qos,
        v5: profile.protocol == Protocol::V5,
        retained: RETAINED.iter().map(|(t, p)| (t.to_string(), (p.as_bytes().to_vec(), 1, None))).collect(),
    };

    sink.status(Status::Connecting);
    tokio::time::sleep(Duration::from_millis(400)).await;
    sink.status(Status::Connected);
    broker.set_filters(profile.filters());

    let period = if stress { Duration::from_millis(10) } else { Duration::from_millis(500) };
    let mut tick = tokio::time::interval(period);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut n: u64 = 0;
    // Repeated publishing: spec, timer, messages sent.
    let mut repeat: Option<(RepeatSpec, tokio::time::Interval, u64)> = None;
    loop {
        tokio::select! {
            _ = tick.tick() => {
                let batch = if stress { stress_traffic(n) } else { traffic(n) };
                for (topic, payload, qos) in batch {
                    let props = sample_props(&topic, n);
                    broker.deliver(&topic, &payload, qos, false, props.as_ref());
                }
                n += 1;
            }
            _ = async { repeat.as_mut().expect("guarded").1.tick().await }, if repeat.is_some() => {
                let (spec, _, sent) = repeat.as_mut().expect("guarded");
                *sent += 1;
                let (topic, payload) = (expand(&spec.topic, *sent), expand(&spec.payload, *sent));
                let (qos, retain, props, total, done) = (spec.qos, spec.retain, spec.props.clone(), spec.count, *sent);
                let slow = spec.interval_ms >= 100;
                broker.publish(topic, payload.into_bytes(), qos, retain, props);
                let finished = total > 0 && done >= total;
                // Report every message when slow, every tenth when fast.
                if finished || slow || done % 10 == 0 {
                    sink.repeat(RepeatStatus { sent: done, total, running: !finished });
                }
                if finished {
                    repeat = None;
                }
            }
            cmd = commands.recv() => match cmd {
                Some(Command::Publish { topic, payload, qos, retain, props }) => broker.publish(topic, payload, qos, retain, props),
                Some(Command::SetFilters(f)) => broker.set_filters(f),
                Some(Command::Repeat(spec)) => {
                    let mut timer = tokio::time::interval(Duration::from_millis(spec.interval_ms.max(1)));
                    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    repeat = Some((spec, timer, 0));
                }
                Some(Command::StopRepeat) => {
                    if let Some((spec, _, sent)) = repeat.take() {
                        sink.repeat(RepeatStatus { sent, total: spec.count, running: false });
                    }
                }
                None => break,
            },
        }
    }
    sink.status(Status::Disconnected);
}

/// MQTT 5 properties for some sample topics (dropped for 3.1.1 profiles).
fn sample_props(topic: &str, n: u64) -> Option<Props> {
    if topic.starts_with("zigbee2mqtt/") || topic.starts_with("tasmota/") {
        Some(Props {
            content_type: Some("application/json".into()),
            message_expiry: Some(300),
            user: vec![("source".into(), "mock".into()), ("tick".into(), n.to_string())],
            ..Props::default()
        })
    } else if topic == "home/kitchen/light/state" {
        Some(Props {
            response_topic: Some("home/kitchen/light/set".into()),
            correlation_data: Some(n.to_be_bytes().to_vec()),
            payload_format_utf8: Some(true),
            ..Props::default()
        })
    } else {
        None
    }
}

/// Deterministic pseudo-random value in [0, 1).
fn noise(n: u64, salt: &str) -> f64 {
    let mut h = n.wrapping_add(1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    for b in salt.bytes() {
        h = (h ^ b as u64).wrapping_mul(0x0100_0000_01B3);
    }
    // splitmix64 finalizer, so neighbouring salts give unrelated values
    h ^= h >> 30;
    h = h.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94D0_49BB_1331_11EB);
    h ^= h >> 31;
    (h >> 11) as f64 / (1u64 << 53) as f64
}

fn now_ms_u64() -> u64 {
    crate::mqtt::now_ms() as u64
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
    if n.is_multiple_of(3) {
        for room in ["kitchen", "bedroom", "bath", "office"] {
            let v = 19.0 + noise(n, room) * 3.0;
            out.push((format!("home/{room}/temperature"), format!("{v:.1}").into_bytes(), 0));
        }
    }
    if n.is_multiple_of(8) {
        let state = if (n / 8).is_multiple_of(2) { "ON" } else { "OFF" };
        out.push(("home/kitchen/light/state".into(), state.into(), 1));
    }
    if n.is_multiple_of(5) {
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
    if n.is_multiple_of(10) {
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
    if n.is_multiple_of(7) {
        out.push(("garage/door/raw".into(), vec![0x02, (n & 0xff) as u8, 0xff, 0x00, 0x10, 0x7f, 0x80, 0x03], 0));
    }
    if n.is_multiple_of(4) {
        // Sparkplug B, as an industrial edge node would publish it.
        let payload = crate::decode::encode::sparkplug(
            now_ms_u64(),
            n / 4 % 256,
            &[("Pressure", 10, round1(2.0 + noise(n, "bar"))), ("Running", 11, 1.0), ("Starts", 3, (n / 40) as f64)],
        );
        out.push(("spBv1.0/plant1/DDATA/edge1/pump".into(), payload, 0));
    }
    if n.is_multiple_of(40) {
        out.push(("logs/server".into(), format!("line {n}\nanother line\n  indented").into_bytes(), 0));
    }
    out
}

/// About 20,000 messages per second over 5,000 topics.
const STRESS_PER_TICK: u64 = 200;

fn stress_traffic(n: u64) -> Vec<(String, Vec<u8>, u8)> {
    (0..STRESS_PER_TICK)
        .map(|i| {
            let k = (n * STRESS_PER_TICK + i) % 5000;
            let topic = format!("stress/site{}/dev{}/sensor{}", k / 1000, (k / 10) % 100, k % 10);
            let payload = format!("{{\"v\":{:.3},\"n\":{n}}}", noise(n, &topic) * 100.0);
            (topic, payload.into_bytes(), 0)
        })
        .collect()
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
