//! End-to-end tests against a real broker (rumqttd, in-process) for MQTT 3.1.1
//! and MQTT 5: connect, subscribe filters, QoS, retain, v5 properties, auth
//! failures, bursts and disconnect. They drive the same `Monitor` the GUI and
//! TUI use, so everything below the UI is covered.

use std::net::TcpListener;
use std::sync::{Arc, Once};
use std::time::{Duration, Instant};

use mqtt_manager::config::{Profile, Protocol};
use mqtt_manager::monitor::Monitor;
use mqtt_manager::mqtt::{Props, Status};

struct Ports {
    v4: u16,
    v5: u16,
    v4_auth: u16,
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

/// One broker per test binary, with a plain v4 and v5 listener and a v4
/// listener that requires a password.
fn broker() -> &'static Ports {
    static PORTS: std::sync::OnceLock<Ports> = std::sync::OnceLock::new();
    static START: Once = Once::new();
    let ports = PORTS.get_or_init(|| Ports { v4: free_port(), v5: free_port(), v4_auth: free_port() });
    START.call_once(|| {
        let listener = |name: &str, port: u16, auth: &str| {
            format!(
                r#"
                [{name}]
                name = "{name}"
                listen = "127.0.0.1:{port}"
                next_connection_delay_ms = 1
                    [{name}.connections]
                    connection_timeout_ms = 60000
                    max_payload_size = 1048576
                    max_inflight_count = 500
                    dynamic_filters = true
                    {auth}
                "#
            )
        };
        let config = format!(
            r#"
            id = 0
            [router]
            id = 0
            max_connections = 100
            max_outgoing_packet_count = 1000
            max_segment_size = 104857600
            max_segment_count = 10
            {}
            {}
            {}
            "#,
            listener("v4.plain", ports.v4, ""),
            listener("v4.auth", ports.v4_auth, r#"auth = { tester = "secret" }"#),
            listener("v5.plain", ports.v5, ""),
        );
        let config: rumqttd::Config = toml::from_str(&config).expect("broker config");
        std::thread::spawn(move || {
            let mut broker = rumqttd::Broker::new(config);
            broker.start().expect("broker");
        });
        // Wait until the listeners accept connections.
        let deadline = Instant::now() + Duration::from_secs(10);
        for port in [ports.v4, ports.v5, ports.v4_auth] {
            while std::net::TcpStream::connect(("127.0.0.1", port)).is_err() {
                assert!(Instant::now() < deadline, "broker did not start");
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    });
    ports
}

fn profile(protocol: Protocol, topics: &str) -> Profile {
    let ports = broker();
    Profile {
        name: "e2e".into(),
        host: "127.0.0.1".into(),
        port: if protocol == Protocol::V5 { ports.v5 } else { ports.v4 },
        protocol,
        topics: topics.into(),
        qos: 1,
        ..Profile::default()
    }
}

fn monitor() -> Monitor {
    Monitor::new(Arc::new(|_| {}), 64 << 20, 1000)
}

/// Ingests until `done` holds or the timeout passes.
fn wait(mon: &mut Monitor, what: &str, mut done: impl FnMut(&Monitor) -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        mon.ingest();
        if done(mon) {
            return;
        }
        assert!(Instant::now() < deadline, "timeout waiting for {what}, status {:?}", mon.status);
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn connected(mon: &mut Monitor, p: &Profile) {
    mon.connect(p);
    wait(mon, "connect", |m| m.status == Status::Connected);
    // Subscriptions are sent after CONNACK; give the broker a moment to apply them.
    std::thread::sleep(Duration::from_millis(200));
}

fn last_payload(mon: &Monitor, topic: &str) -> Option<Vec<u8>> {
    let id = mon.tree.get(topic)?;
    mon.tree.node(id).last().map(|e| e.payload.to_vec())
}

fn roundtrip(protocol: Protocol) {
    let root = format!("e2e/{}/roundtrip", protocol.label().replace(' ', ""));
    let mut mon = monitor();
    connected(&mut mon, &profile(protocol, &format!("{root}/#")));
    assert!(mon.publish(format!("{root}/a"), b"hello".to_vec(), 1, false, None));
    assert!(mon.publish(format!("{root}/b/c"), vec![0, 159, 146, 150], 0, false, None));
    wait(&mut mon, "two messages", |m| m.tree.topics == 2);
    assert_eq!(last_payload(&mon, &format!("{root}/a")).unwrap(), b"hello");
    assert_eq!(last_payload(&mon, &format!("{root}/b/c")).unwrap(), [0, 159, 146, 150]);
    let a = mon.tree.node(mon.tree.get(&format!("{root}/a")).unwrap()).last().unwrap();
    assert_eq!(a.qos, 1, "published and subscribed with QoS 1");
    assert!(!a.retain);
    mon.disconnect();
}

#[test]
fn roundtrip_v311() {
    roundtrip(Protocol::V311);
}

#[test]
fn roundtrip_v5() {
    roundtrip(Protocol::V5);
}

#[test]
fn filters_are_respected() {
    let mut mon = monitor();
    connected(&mut mon, &profile(Protocol::V311, "e2e/filter/+/state"));
    for topic in ["e2e/filter/a/state", "e2e/filter/a/other", "e2e/filter/b/c/state", "e2e/elsewhere"] {
        mon.publish(topic.into(), b"x".to_vec(), 1, false, None);
    }
    mon.publish("e2e/filter/z/state".into(), b"last".to_vec(), 1, false, None);
    wait(&mut mon, "matching messages", |m| m.tree.get("e2e/filter/z/state").is_some());
    let mut topics: Vec<String> =
        mon.tree.topics_with_messages().into_iter().map(|id| mon.tree.node(id).path.to_string()).collect();
    topics.sort();
    assert_eq!(topics, ["e2e/filter/a/state", "e2e/filter/z/state"]);
}

#[test]
fn retained_messages_arrive_on_connect() {
    let mut publisher = monitor();
    connected(&mut publisher, &profile(Protocol::V311, "e2e/retain-ack"));
    publisher.publish("e2e/retained/value".into(), b"42".to_vec(), 1, true, None);
    publisher.publish("e2e/retain-ack".into(), b"done".to_vec(), 1, false, None);
    wait(&mut publisher, "publish ack", |m| m.tree.get("e2e/retain-ack").is_some());

    let mut viewer = monitor();
    connected(&mut viewer, &profile(Protocol::V5, "e2e/retained/#"));
    wait(&mut viewer, "retained message", |m| m.tree.get("e2e/retained/value").is_some());
    let e = viewer.tree.node(viewer.tree.get("e2e/retained/value").unwrap()).last().unwrap();
    assert_eq!(&*e.payload, b"42");
    assert!(e.retain, "retained flag on delivery to a new subscriber");
}

#[test]
fn v5_properties_roundtrip() {
    let mut mon = monitor();
    connected(&mut mon, &profile(Protocol::V5, "e2e/props/#"));
    let props = Props {
        content_type: Some("application/json".into()),
        response_topic: Some("e2e/props/reply".into()),
        correlation_data: Some(vec![1, 2, 3, 4]),
        message_expiry: Some(120),
        payload_format_utf8: Some(true),
        user: vec![("a".into(), "1".into()), ("a".into(), "2".into()), ("trace".into(), "xyz".into())],
        subscription_ids: Vec::new(),
    };
    mon.publish("e2e/props/msg".into(), br#"{"x":1}"#.to_vec(), 1, false, Some(props.clone()));
    wait(&mut mon, "message with properties", |m| m.tree.get("e2e/props/msg").is_some());
    let e = mon.tree.node(mon.tree.get("e2e/props/msg").unwrap()).last().unwrap();
    let got = e.props.as_deref().expect("properties");
    assert_eq!(got.content_type, props.content_type);
    assert_eq!(got.response_topic, props.response_topic);
    assert_eq!(got.correlation_data, props.correlation_data);
    assert_eq!(got.payload_format_utf8, props.payload_format_utf8);
    assert_eq!(got.user, props.user, "user properties keep order and duplicates");
    // The broker may count the expiry down, but never up.
    assert!(got.message_expiry.is_some_and(|s| s <= 120));
}

#[test]
fn v311_ignores_properties() {
    let mut mon = monitor();
    connected(&mut mon, &profile(Protocol::V311, "e2e/v3props/#"));
    let props = Props { content_type: Some("text/plain".into()), ..Props::default() };
    mon.publish("e2e/v3props/msg".into(), b"x".to_vec(), 1, false, Some(props));
    wait(&mut mon, "message", |m| m.tree.get("e2e/v3props/msg").is_some());
    let e = mon.tree.node(mon.tree.get("e2e/v3props/msg").unwrap()).last().unwrap();
    assert!(e.props.is_none());
}

#[test]
fn burst_is_complete_and_ordered() {
    let mut mon = monitor();
    connected(&mut mon, &profile(Protocol::V311, "e2e/burst/#"));
    let n = 5000;
    for i in 0..n {
        mon.publish(format!("e2e/burst/t{}", i % 50), i.to_string().into_bytes(), 1, false, None);
    }
    wait(&mut mon, "all burst messages", |m| m.tree.messages >= n);
    assert_eq!(mon.tree.messages, n);
    assert_eq!(mon.dropped, 0);
    // Per topic, history arrives in publish order.
    let node = mon.tree.node(mon.tree.get("e2e/burst/t7").unwrap());
    let values: Vec<u64> =
        node.history.iter().map(|e| std::str::from_utf8(&e.payload).unwrap().parse().unwrap()).collect();
    assert!(values.windows(2).all(|w| w[0] < w[1]), "out of order: {values:?}");
    assert_eq!(values.len(), (n / 50) as usize);
}

#[test]
fn wrong_password_is_reported() {
    let ports = broker();
    let mut p = profile(Protocol::V311, "#");
    p.port = ports.v4_auth;
    p.username = "tester".into();
    p.password = "wrong".into();
    let mut mon = monitor();
    mon.connect(&p);
    wait(&mut mon, "auth error", |m| matches!(m.status, Status::Error(_)));
    // Refused connections are not retried: the error stays.
    std::thread::sleep(Duration::from_millis(3500));
    mon.ingest();
    assert!(matches!(mon.status, Status::Error(_)), "{:?}", mon.status);
    mon.disconnect();

    p.password = "secret".into();
    connected(&mut mon, &p);
}

#[test]
fn unreachable_broker_is_reported() {
    let mut p = profile(Protocol::V5, "#");
    p.port = free_port();
    let mut mon = monitor();
    mon.connect(&p);
    wait(&mut mon, "connection error", |m| matches!(m.status, Status::Error(_)));
}

#[test]
fn disconnect_stops_the_stream() {
    let mut mon = monitor();
    connected(&mut mon, &profile(Protocol::V5, "e2e/stop/#"));
    mon.publish("e2e/stop/a".into(), b"1".to_vec(), 1, false, None);
    wait(&mut mon, "first message", |m| m.tree.messages == 1);
    mon.disconnect();
    assert_eq!(mon.status, Status::Disconnected);

    let mut other = monitor();
    connected(&mut other, &profile(Protocol::V5, "e2e/stop-ack"));
    other.publish("e2e/stop/a".into(), b"2".to_vec(), 1, false, None);
    std::thread::sleep(Duration::from_millis(300));
    mon.ingest();
    assert_eq!(mon.tree.messages, 1, "no messages after disconnect");
    assert_eq!(mon.status, Status::Disconnected, "late status events are ignored");
}
