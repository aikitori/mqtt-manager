//! End-to-end tests against a real broker (rumqttd, in-process) for MQTT 3.1.1
//! and MQTT 5: connect, subscribe filters, QoS, retain, v5 properties, auth
//! failures, bursts and disconnect. They drive the same `Monitor` the GUI and
//! TUI use, so everything below the UI is covered.

use std::net::TcpListener;
use std::sync::Arc;
use std::time::{Duration, Instant};

use mqtt_manager::config::{Profile, Protocol};
use mqtt_manager::monitor::Monitor;
use mqtt_manager::mqtt::{Props, RepeatSpec, Status};

struct Ports {
    v4: u16,
    v5: u16,
    v4_auth: u16,
    ws: u16,
    tls: u16,
    /// PEM of the test CA that signed the TLS listener's certificate.
    ca_file: std::path::PathBuf,
}

/// A throwaway CA and a server certificate for 127.0.0.1/localhost.
fn test_certs(dir: &std::path::Path) -> (std::path::PathBuf, std::path::PathBuf, std::path::PathBuf) {
    use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
    let ca_key = KeyPair::generate().unwrap();
    let mut ca = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca_cert = ca.self_signed(&ca_key).unwrap();
    let key = KeyPair::generate().unwrap();
    let server = CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()]).unwrap();
    let cert = server.signed_by(&key, &ca_cert, &ca_key).unwrap();
    std::fs::create_dir_all(dir).unwrap();
    let paths = (dir.join("ca.pem"), dir.join("server.pem"), dir.join("server.key"));
    std::fs::write(&paths.0, ca_cert.pem()).unwrap();
    std::fs::write(&paths.1, cert.pem()).unwrap();
    std::fs::write(&paths.2, key.serialize_pem()).unwrap();
    paths
}

/// A port no other broker of this run gets. Not bind(0): with a broker per test, two listeners
/// could be handed the same just released port and a client then reached the wrong broker.
/// Ports come from below the ephemeral ranges (Linux 32768+, Windows and macOS 49152+), counted
/// up from a block per process, and are checked once by binding.
fn free_port() -> u16 {
    use std::sync::atomic::{AtomicU16, Ordering};
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let base = 20_000 + (std::process::id() % 40) as u16 * 300;
    loop {
        let port = base + NEXT.fetch_add(1, Ordering::Relaxed) % 300;
        if TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
}

/// One broker per test (each test runs on its own thread), with plain v4, v5,
/// WebSocket and TLS listeners and a v4 listener that requires a password.
///
/// Not one shared broker: rumqttd 0.19/0.20 can drop a new connection that
/// reuses a just freed connection id, leaves a stale will handler behind and
/// panics when the client reconnects with the same id. The poisoned lock then
/// breaks every listener, so one hiccup failed random other tests.
fn broker() -> &'static Ports {
    thread_local!(static PORTS: &'static Ports = start_broker());
    PORTS.with(|p| *p)
}

fn start_broker() -> &'static Ports {
    let v4 = free_port();
    let ports: &'static Ports = Box::leak(Box::new(Ports {
        v4,
        v5: free_port(),
        v4_auth: free_port(),
        ws: free_port(),
        tls: free_port(),
        ca_file: std::env::temp_dir().join(format!("mqtt-manager-e2e-{}-{v4}", std::process::id())).join("ca.pem"),
    }));
    {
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
        let config = format!("{config}\n{}", listener("ws.plain", ports.ws, ""));
        let (_, cert, key) = test_certs(ports.ca_file.parent().unwrap());
        let tls = listener("v4.tls", ports.tls, "").replace(
            "next_connection_delay_ms = 1",
            &format!(
                // Literal TOML strings: Windows paths contain backslashes.
                "next_connection_delay_ms = 1\n[v4.tls.tls]\ncertpath = '{}'\nkeypath = '{}'",
                cert.display(),
                key.display()
            ),
        );
        let config = format!("{config}\n{tls}");
        let config: rumqttd::Config = toml::from_str(&config).expect("broker config");
        std::thread::spawn(move || {
            let mut broker = rumqttd::Broker::new(config);
            broker.start().expect("broker");
        });
        // Wait until the listeners accept connections.
        let deadline = Instant::now() + Duration::from_secs(10);
        for port in [ports.v4, ports.v5, ports.v4_auth, ports.ws, ports.tls] {
            while std::net::TcpStream::connect(("127.0.0.1", port)).is_err() {
                assert!(Instant::now() < deadline, "broker did not start");
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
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
    let before = mon.subacks;
    mon.connect(p);
    wait(mon, "connect", |m| m.status == Status::Connected);
    // Subscriptions are sent after CONNACK: wait for the broker's SUBACK, not a fixed time.
    wait(mon, "subscription", |m| m.subacks > before);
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

#[test]
fn filters_change_without_reconnect() {
    let mut mon = monitor();
    connected(&mut mon, &profile(Protocol::V5, "e2e/live/a/#"));
    let before = mon.tree.messages;
    assert!(mon.set_filters("e2e/live/a/#/x").is_err(), "invalid filter is rejected");
    assert!(mon.set_filters("e2e/live/b/#").is_ok());
    assert!(mon.connection.ends_with("filter e2e/live/b/#"), "{}", mon.connection);
    std::thread::sleep(Duration::from_millis(300));
    mon.publish("e2e/live/a/x".into(), b"old".to_vec(), 1, false, None);
    mon.publish("e2e/live/b/x".into(), b"new".to_vec(), 1, false, None);
    wait(&mut mon, "message on the new filter", |m| m.tree.get("e2e/live/b/x").is_some());
    std::thread::sleep(Duration::from_millis(200));
    mon.ingest();
    assert!(mon.tree.get("e2e/live/a/x").is_none(), "old filter was unsubscribed");
    assert_eq!(mon.status, Status::Connected);
    assert_eq!(mon.tree.messages, before + 1);
}

#[test]
fn repeat_publishes_with_placeholders() {
    let mut mon = monitor();
    connected(&mut mon, &profile(Protocol::V311, "e2e/repeat/#"));
    let spec = RepeatSpec {
        topic: "e2e/repeat/{n}".into(),
        payload: "msg {n}".into(),
        qos: 1,
        interval_ms: 1,
        count: 50,
        ..RepeatSpec::default()
    };
    assert!(mon.start_repeat(spec));
    wait(&mut mon, "50 repeated messages", |m| m.tree.messages >= 50);
    wait(&mut mon, "repeat finished", |m| m.repeat.is_some_and(|r| !r.running && r.sent == 50));
    assert_eq!(last_payload(&mon, "e2e/repeat/50").unwrap(), b"msg 50");
    assert_eq!(mon.tree.topics, 50);
}

#[test]
fn repeat_can_be_stopped() {
    let mut mon = monitor();
    connected(&mut mon, &profile(Protocol::V5, "e2e/stoprepeat/#"));
    mon.start_repeat(RepeatSpec { topic: "e2e/stoprepeat/x".into(), interval_ms: 20, ..RepeatSpec::default() });
    wait(&mut mon, "some repeated messages", |m| m.tree.messages >= 3);
    mon.stop_repeat();
    wait(&mut mon, "repeat stopped", |m| m.repeat.is_some_and(|r| !r.running));
    let count = mon.tree.messages;
    std::thread::sleep(Duration::from_millis(300));
    mon.ingest();
    assert!(mon.tree.messages <= count + 1, "no more messages after stop");
}

#[test]
fn retained_messages_can_be_deleted() {
    let mut publisher = monitor();
    connected(&mut publisher, &profile(Protocol::V311, "e2e/del-ack"));
    for t in ["e2e/del/a", "e2e/del/b/c"] {
        publisher.publish(t.into(), b"keep".to_vec(), 1, true, None);
    }
    publisher.publish("e2e/del-ack".into(), b"x".to_vec(), 1, false, None);
    wait(&mut publisher, "ack", |m| m.tree.get("e2e/del-ack").is_some());

    let mut viewer = monitor();
    connected(&mut viewer, &profile(Protocol::V311, "e2e/del/#"));
    wait(&mut viewer, "retained", |m| m.tree.topics == 2);
    let root = viewer.tree.get("e2e/del").unwrap();
    let topics = viewer.retained_topics(root, true);
    assert_eq!(topics.len(), 2, "{topics:?}");
    assert_eq!(viewer.delete_retained(&topics), 2);
    wait(&mut viewer, "empty retained echoes", |m| last_payload(m, "e2e/del/a").is_some_and(|p| p.is_empty()));

    let mut fresh = monitor();
    connected(&mut fresh, &profile(Protocol::V311, "e2e/del/#"));
    std::thread::sleep(Duration::from_millis(400));
    fresh.ingest();
    assert_eq!(fresh.tree.topics, 0, "retained messages are gone");
}

#[test]
fn websocket_transport() {
    let mut p = profile(Protocol::V311, "e2e/ws/#");
    p.port = broker().ws;
    p.websocket = true;
    p.ws_path = "/mqtt".into();
    let mut mon = monitor();
    connected(&mut mon, &p);
    mon.publish("e2e/ws/x".into(), b"over websocket".to_vec(), 1, false, None);
    wait(&mut mon, "message over websocket", |m| m.tree.get("e2e/ws/x").is_some());
    assert!(mon.connection.starts_with("ws://"), "{}", mon.connection);
}

#[test]
fn export_writes_json_lines() {
    let mut mon = monitor();
    connected(&mut mon, &profile(Protocol::V5, "e2e/export/#"));
    mon.publish("e2e/export/a".into(), br#"{"v":1}"#.to_vec(), 1, false, None);
    mon.publish(
        "e2e/export/b".into(),
        vec![0, 255],
        1,
        false,
        Some(Props { content_type: Some("x/y".into()), ..Props::default() }),
    );
    wait(&mut mon, "two messages", |m| m.tree.topics == 2);
    let dir = std::env::temp_dir().join(format!("mqtt-export-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("out.jsonl");
    let n = mon.export(mon.tree.get("e2e/export").unwrap(), true, &file).unwrap();
    assert_eq!(n, 2);
    let lines: Vec<serde_json::Value> =
        std::fs::read_to_string(&file).unwrap().lines().map(|l| serde_json::from_str(l).unwrap()).collect();
    assert_eq!(lines[0]["topic"], "e2e/export/a");
    assert_eq!(lines[0]["payload"], r#"{"v":1}"#);
    assert_eq!(lines[1]["payload_base64"], "AP8=");
    assert_eq!(lines[1]["properties"]["Content type"], "x/y");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn persistent_session_keeps_queued_messages() {
    let mut p = profile(Protocol::V311, "e2e/persist/#");
    p.client_id = format!("e2e-persist-{}", std::process::id());
    p.clean_session = false;
    let mut mon = monitor();
    connected(&mut mon, &p);
    mon.disconnect();
    std::thread::sleep(Duration::from_millis(300));

    let mut other = monitor();
    connected(&mut other, &profile(Protocol::V311, "e2e/persist-ack"));
    other.publish("e2e/persist/while-away".into(), b"queued".to_vec(), 1, false, None);
    other.publish("e2e/persist-ack".into(), b"x".to_vec(), 1, false, None);
    wait(&mut other, "ack", |m| m.tree.get("e2e/persist-ack").is_some());

    let mut back = monitor();
    connected(&mut back, &p);
    wait(&mut back, "message queued while away", |m| m.tree.get("e2e/persist/while-away").is_some());
}

fn tls_profile() -> Profile {
    let mut p = profile(Protocol::V311, "e2e/tls/#");
    p.host = "localhost".into();
    p.port = broker().tls;
    p.tls = true;
    p
}

#[test]
fn tls_with_own_ca() {
    let mut p = tls_profile();
    p.ca_file = broker().ca_file.display().to_string();
    let mut mon = monitor();
    connected(&mut mon, &p);
    mon.publish("e2e/tls/x".into(), b"encrypted".to_vec(), 1, false, None);
    wait(&mut mon, "message over TLS", |m| m.tree.get("e2e/tls/x").is_some());
}

#[test]
fn tls_rejects_unknown_ca() {
    let mut mon = monitor();
    mon.connect(&tls_profile());
    wait(
        &mut mon,
        "certificate error",
        |m| matches!(&m.status, Status::Error(e) if e.contains("certificate") || e.contains("Certificate") || e.contains("issuer")),
    );
}

#[test]
fn tls_insecure_accepts_self_signed() {
    let mut p = tls_profile();
    p.tls_insecure = true;
    let mut mon = monitor();
    connected(&mut mon, &p);
}

#[test]
fn tls_missing_ca_file_is_reported() {
    let mut p = tls_profile();
    p.ca_file = "/nonexistent/ca.pem".into();
    let mut mon = monitor();
    mon.connect(&p);
    wait(&mut mon, "file error", |m| matches!(&m.status, Status::Error(e) if e.contains("CA file")));
}

#[test]
fn invalid_profile_filter_is_reported_without_connecting() {
    let mut mon = monitor();
    mon.connect(&profile(Protocol::V311, "ok/#, bad+/x"));
    assert!(matches!(&mon.status, Status::Error(e) if e.contains("bad+")), "{:?}", mon.status);
}
