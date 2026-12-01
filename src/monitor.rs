//! Frontend-independent session state: connection, ingest into the topic
//! tree, rates and timings. GUI and TUI each own one `Monitor`.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use crate::config::{Profile, Protocol};
use crate::mqtt::{now_ms, Backend, Command, Incoming, Props, RepeatSpec, RepeatStatus, SharedInbox, Status, Waker};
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
    /// Subscription acknowledgements from the broker (see `Inbox::subacks`).
    pub subacks: u64,
    pub dropped: u64,
    pub history_limit: usize,
    /// Duration and size of the last non-empty ingest.
    pub ingest_time: Duration,
    pub ingest_batch: usize,
    /// Human-readable description of the current connection.
    pub connection: String,
    /// `connection` without the filter part, so live filter changes can update it.
    connection_base: String,
    /// Latest non-fatal problem reported by the connection (cleared on connect).
    pub notice: Option<String>,
    /// Protocol of the current or last connection.
    pub protocol: Protocol,
    /// While paused, messages wait in the inbox (bounded) and the view stays still.
    pub paused: bool,
    /// Current subscription filters, as entered.
    pub filters: String,
    pub repeat: Option<RepeatStatus>,
    /// Received messages per minute, averaged over 1, 5 and 15 minutes (Mosquitto's load).
    pub last_minutes: [f64; 3],
    /// Set when the connection fell back to the previous filters; the frontend
    /// updates its field and clears the flag.
    pub filters_reverted: bool,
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
            subacks: 0,
            history_limit,
            ingest_time: Duration::ZERO,
            ingest_batch: 0,
            connection: String::new(),
            connection_base: String::new(),
            notice: None,
            protocol: Protocol::V311,
            paused: false,
            filters: String::new(),
            repeat: None,
            last_minutes: [0.0; 3],
            filters_reverted: false,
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
        // A profile with an invalid filter would be rejected on every reconnect.
        if let Some(err) = profile.filters().iter().find_map(|f| crate::mqtt::validate_filter(f).err()) {
            self.status = Status::Error(err);
            return;
        }
        self.dropped = 0;
        self.notice = None;
        self.protocol = profile.protocol;
        self.filters = profile.filters().join(" ");
        self.repeat = None;
        self.paused = false;
        let filters = profile.filters().join(" ");
        self.connection_base = if profile.is_mock() {
            format!("{} · {}", profile.host.trim(), profile.protocol.label())
        } else {
            let scheme = match (profile.websocket, profile.tls) {
                (true, true) => "wss://",
                (true, false) => "ws://",
                (false, true) => "mqtts://",
                (false, false) => "mqtt://",
            };
            format!(
                "{scheme}{}:{} · {} · sub QoS {}",
                profile.host.trim(),
                profile.port,
                profile.protocol.label(),
                profile.qos,
            )
        };
        self.connection = format!("{} · filter {filters}", self.connection_base);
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
            if !self.paused {
                std::mem::swap(&mut inbox.messages, &mut batch);
            }
            if let Some(r) = inbox.repeat.take() {
                self.repeat = Some(r);
            }
            if let Some(f) = inbox.reverted.take() {
                self.filters = f.join(" ");
                self.connection = format!("{} · filter {}", self.connection_base, self.filters);
                self.filters_reverted = true;
            }
            inbox.load.update(now_ms());
            self.last_minutes = inbox.load.per_minute;
            self.dropped = inbox.dropped;
            self.subacks = inbox.subacks;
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

    /// Messages waiting in the inbox (while paused, or between frames).
    pub fn pending(&self) -> usize {
        self.inbox.lock().expect("inbox").messages.len()
    }

    /// Changes the subscription filters of the running connection. Invalid
    /// filters are rejected with a message and the current ones stay active.
    pub fn set_filters(&mut self, text: &str) -> Result<(), String> {
        let filters: Vec<String> =
            text.split([',', ' ', '\t', '\n']).filter(|f| !f.is_empty()).map(String::from).collect();
        let filters = if filters.is_empty() { vec!["#".to_owned()] } else { filters };
        for f in &filters {
            crate::mqtt::validate_filter(f)?;
        }
        if !self.backend.send(Command::SetFilters(filters.clone())) {
            return Err(crate::t!("publish.not_connected").to_owned());
        }
        self.filters = filters.join(" ");
        self.connection = format!("{} · filter {}", self.connection_base, self.filters);
        Ok(())
    }

    pub fn start_repeat(&mut self, spec: RepeatSpec) -> bool {
        self.repeat = Some(RepeatStatus { sent: 0, total: spec.count, running: true });
        self.backend.send(Command::Repeat(spec))
    }

    pub fn stop_repeat(&self) {
        self.backend.send(Command::StopRepeat);
    }

    /// Topics under `id` that are known to hold a retained message (a retained
    /// copy was received), so deleting does not hit plain live topics.
    pub fn retained_topics(&self, id: NodeId, subtree: bool) -> Vec<String> {
        self.tree
            .topics_under(id, subtree)
            .into_iter()
            .filter(|&t| {
                let n = self.tree.node(t);
                n.history.iter().any(|e| e.retain) && n.last().is_some_and(|e| !e.payload.is_empty())
            })
            .map(|t| self.tree.node(t).path.to_string())
            .collect()
    }

    /// Clears retained messages by publishing empty retained payloads.
    pub fn delete_retained(&self, topics: &[String]) -> usize {
        topics.iter().filter(|t| self.publish((*t).clone(), Vec::new(), 1, true, None)).count()
    }

    /// Values of a numeric field over the stored history as (seconds, value).
    pub fn series(&self, id: NodeId, path: &str) -> Vec<[f64; 2]> {
        self.tree
            .node(id)
            .history
            .iter()
            .filter_map(|e| crate::analysis::extract(&e.payload, path).map(|v| [e.time_ms as f64 / 1000.0, v]))
            .collect()
    }

    /// Writes the history of `id` (and its subtree) as JSON Lines, oldest first.
    pub fn export(&self, id: NodeId, subtree: bool, path: &std::path::Path) -> std::io::Result<usize> {
        use std::io::Write;
        let mut entries: Vec<(&str, &crate::tree::Entry)> = Vec::new();
        for t in self.tree.topics_under(id, subtree) {
            let node = self.tree.node(t);
            entries.extend(node.history.iter().map(|e| (&*node.path, e)));
        }
        entries.sort_unstable_by_key(|(_, e)| e.seq);
        let mut out = std::io::BufWriter::new(std::fs::File::create(path)?);
        for (topic, e) in &entries {
            let mut obj = serde_json::Map::new();
            obj.insert("topic".into(), (*topic).into());
            obj.insert("time".into(), fmt::time(e.time_ms, "%Y-%m-%dT%H:%M:%S%.3f%:z").into());
            obj.insert("qos".into(), e.qos.into());
            obj.insert("retain".into(), e.retain.into());
            match std::str::from_utf8(&e.payload) {
                Ok(s) => obj.insert("payload".into(), s.into()),
                Err(_) => obj.insert("payload_base64".into(), crate::decode::base64_encode(&e.payload).into()),
            };
            if let Some(p) = &e.props {
                let rows: serde_json::Map<String, serde_json::Value> =
                    fmt::props(p).into_iter().map(|(k, v)| (k.to_owned(), v.into())).collect();
                obj.insert("properties".into(), rows.into());
            }
            serde_json::to_writer(&mut out, &obj)?;
            out.write_all(b"\n")?;
        }
        out.flush()?;
        Ok(entries.len())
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
/// Where exports go: the user's download folder, else the home folder.
pub fn export_path(profile: &str, topic: &str) -> std::path::PathBuf {
    let dirs = directories::UserDirs::new();
    let dir = dirs
        .as_ref()
        .and_then(|d| d.download_dir().map(|p| p.to_path_buf()))
        .or_else(|| dirs.as_ref().map(|d| d.home_dir().to_path_buf()))
        .unwrap_or_else(|| std::path::PathBuf::from("."));
    let clean = |s: &str| -> String {
        let c: String = s.chars().map(|c| if c.is_ascii_alphanumeric() || c == '-' { c } else { '_' }).collect();
        c.trim_matches('_').chars().take(60).collect()
    };
    let stamp = chrono::Local::now().format("%Y%m%d-%H%M%S");
    dir.join(format!("mqtt-{}-{}-{stamp}.jsonl", clean(profile), clean(topic)))
}

pub mod fmt {
    /// Compact count: 950, 12.3k, 4.5M.
    /// A rate such as messages per minute: one decimal below 10, else like [`count`].
    pub fn rate(r: f64) -> String {
        if r < 10.0 {
            format!("{r:.1}")
        } else {
            count(r.round() as u64)
        }
    }

    pub fn count(n: u64) -> String {
        match n {
            n if n < 1000 => n.to_string(),
            n if n < 1_000_000 => format!("{:.1}k", n as f64 / 1000.0),
            n => format!("{:.1}M", n as f64 / 1_000_000.0),
        }
    }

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
