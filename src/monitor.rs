//! Frontend-independent session state: connection, ingest into the topic
//! tree, rates and timings. GUI and TUI each own one `Monitor`.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use crate::config::{Profile, Protocol};
use crate::mqtt::{now_ms, Backend, Incoming, Props, SharedInbox, Status, Waker};
use crate::tree::{NodeId, TopicTree};

/// Window for the per-topic rate.
pub const TOPIC_RATE_WINDOW_MS: i64 = 10_000;

/// Messages per second over the last ~2 s.
#[derive(Default)]
struct Rate {
    samples: VecDeque<(Instant, u64)>,
}

impl Rate {
    fn push(&mut self, now: Instant, total: u64) {
        self.samples.push_back((now, total));
        while self.samples.len() > 2 && now.duration_since(self.samples[0].0) > Duration::from_secs(2) {
            self.samples.pop_front();
        }
    }

    fn per_second(&self) -> f64 {
        match (self.samples.front(), self.samples.back()) {
            (Some(a), Some(b)) if b.0 > a.0 => (b.1 - a.1) as f64 / b.0.duration_since(a.0).as_secs_f64(),
            _ => 0.0,
        }
    }
}

pub struct TopicStats {
    pub payload_bytes: usize,
    pub rate: f64,
    pub oldest_ms: Option<i64>,
}

pub struct Monitor {
    backend: Backend,
    inbox: SharedInbox,
    spare: Vec<Incoming>,
    rate: Rate,
    pub status: Status,
    pub tree: TopicTree,
    /// Messages the inbox dropped because the frontend fell behind.
    pub dropped: u64,
    pub history_limit: usize,
    /// Duration and size of the last non-empty ingest.
    pub ingest_time: Duration,
    pub ingest_batch: usize,
    /// Human-readable description of the current connection.
    pub connection: String,
    /// Latest non-fatal problem reported by the connection (cleared on connect).
    pub notice: Option<String>,
    /// Protocol of the current or last connection.
    pub protocol: Protocol,
}

impl Monitor {
    pub fn new(waker: Waker, budget: usize, history_limit: usize) -> Self {
        let (backend, inbox) = Backend::new(waker);
        Self {
            backend,
            inbox,
            spare: Vec::new(),
            rate: Rate::default(),
            status: Status::Disconnected,
            tree: TopicTree::new(budget),
            dropped: 0,
            history_limit,
            ingest_time: Duration::ZERO,
            ingest_batch: 0,
            connection: String::new(),
            notice: None,
            protocol: Protocol::V311,
        }
    }

    pub fn active(&self) -> bool {
        self.status != Status::Disconnected
    }

    pub fn clear(&mut self) {
        self.tree.clear();
        self.rate = Rate::default();
    }

    pub fn connect(&mut self, profile: &Profile) {
        self.clear();
        self.dropped = 0;
        self.notice = None;
        self.protocol = profile.protocol;
        let filters = profile.filters().join(" ");
        self.connection = if profile.is_mock() {
            format!("{} · {} · filter {filters}", profile.host.trim(), profile.protocol.label())
        } else {
            format!(
                "{}{}:{} · {} · sub QoS {} · filter {filters}",
                if profile.tls { "mqtts://" } else { "mqtt://" },
                profile.host.trim(),
                profile.port,
                profile.protocol.label(),
                profile.qos,
            )
        };
        self.backend.connect(profile);
        self.status = Status::Connecting;
    }

    pub fn disconnect(&mut self) {
        self.backend.disconnect();
        self.status = Status::Disconnected;
    }

    pub fn publish(&self, topic: String, payload: Vec<u8>, qos: u8, retain: bool, props: Option<Props>) -> bool {
        self.backend.publish(topic, payload, qos, retain, props)
    }

    /// Moves everything the network side collected into the tree.
    /// Returns the number of messages taken.
    pub fn ingest(&mut self) -> usize {
        let start = Instant::now();
        let mut batch = std::mem::take(&mut self.spare);
        let status = {
            let mut inbox = self.inbox.lock().expect("inbox");
            std::mem::swap(&mut inbox.messages, &mut batch);
            self.dropped = inbox.dropped;
            if let Some(n) = inbox.notice.take() {
                self.notice = Some(n);
            }
            inbox.status.take()
        };
        if let Some(s) = status {
            self.status = s;
        }
        let n = batch.len();
        for m in batch.drain(..) {
            self.tree.insert(&m.topic, m.payload, m.qos, m.retain, m.props, m.time_ms, start, self.history_limit);
        }
        // Give memory back after a burst instead of keeping the peak forever.
        if batch.capacity() > 65_536 && batch.capacity() > 4 * n {
            batch.shrink_to(2 * n);
        }
        self.spare = batch;
        if n > 0 {
            self.ingest_time = start.elapsed();
            self.ingest_batch = n;
        }
        self.rate.push(start, self.tree.messages);
        n
    }

    pub fn rate(&self) -> f64 {
        self.rate.per_second()
    }

    pub fn topic_stats(&self, id: NodeId) -> TopicStats {
        let node = self.tree.node(id);
        let since = now_ms() - TOPIC_RATE_WINDOW_MS;
        let recent = node.history.len() - node.history.partition_point(|e| e.time_ms < since);
        TopicStats {
            payload_bytes: node.history.iter().map(|e| e.payload.len()).sum(),
            rate: recent as f64 * 1000.0 / TOPIC_RATE_WINDOW_MS as f64,
            oldest_ms: node.history.front().map(|e| e.time_ms),
        }
    }
}

/// Formatting helpers shared by the frontends.
pub mod fmt {
    use chrono::{DateTime, Local};

    pub fn time(ms: i64, fmt: &str) -> String {
        DateTime::from_timestamp_millis(ms).map(|t| t.with_timezone(&Local).format(fmt).to_string()).unwrap_or_default()
    }

    pub fn bytes(b: usize) -> String {
        match b {
            b if b < 1024 => format!("{b} B"),
            b if b < 1024 * 1024 => format!("{:.1} KiB", b as f64 / 1024.0),
            b => format!("{:.1} MiB", b as f64 / (1024.0 * 1024.0)),
        }
    }

    pub fn delta(ms: i64) -> String {
        match ms {
            m if m < 1000 => format!("+{m} ms"),
            m if m < 60_000 => format!("+{:.1} s", m as f64 / 1000.0),
            m => format!("+{:.0} min", m as f64 / 60_000.0),
        }
    }

    /// MQTT 5 properties as (label, value) rows for display.
    pub fn props(p: &crate::mqtt::Props) -> Vec<(&'static str, String)> {
        let mut rows = Vec::new();
        if let Some(v) = &p.content_type {
            rows.push((crate::t!("props.content_type"), v.clone()));
        }
        if let Some(v) = &p.response_topic {
            rows.push((crate::t!("props.response_topic"), v.clone()));
        }
        if let Some(v) = &p.correlation_data {
            let text = match std::str::from_utf8(v) {
                Ok(s) if s.chars().all(|c| !c.is_control()) => s.to_owned(),
                _ => v.iter().map(|b| format!("{b:02x}")).collect(),
            };
            rows.push((crate::t!("props.correlation"), text));
        }
        if let Some(v) = p.message_expiry {
            rows.push((crate::t!("props.expiry"), format!("{v} s")));
        }
        if let Some(utf8) = p.payload_format_utf8 {
            let v = if utf8 { crate::t!("props.format_utf8") } else { crate::t!("props.format_bytes") };
            rows.push((crate::t!("props.format"), v.to_owned()));
        }
        if !p.subscription_ids.is_empty() {
            let ids: Vec<String> = p.subscription_ids.iter().map(usize::to_string).collect();
            rows.push((crate::t!("props.subscription_ids"), ids.join(", ")));
        }
        for (k, v) in &p.user {
            rows.push((crate::t!("props.user"), format!("{k} = {v}")));
        }
        rows
    }

    /// "JSON", "UTF-8" or "binary".
    pub fn kind(payload: &[u8]) -> &'static str {
        match std::str::from_utf8(payload) {
            Ok(s) if !s.trim().is_empty() && serde_json::from_str::<serde::de::IgnoredAny>(s).is_ok() => "JSON",
            Ok(_) => "UTF-8",
            Err(_) => crate::t!("kind.binary"),
        }
    }

    #[cfg(test)]
    mod tests {
        #[test]
        fn formats() {
            assert_eq!(super::bytes(512), "512 B");
            assert_eq!(super::bytes(2048), "2.0 KiB");
            assert_eq!(super::delta(250), "+250 ms");
            assert_eq!(super::delta(2500), "+2.5 s");
            assert_eq!(super::kind(b"{\"a\":1}"), "JSON");
            assert_eq!(super::kind(b"21.5"), "JSON");
            assert_eq!(super::kind(b"ON"), "UTF-8");
            assert_eq!(super::kind(&[0xff]), "binary");
        }
    }
}
