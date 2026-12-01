//! Network side: one tokio task per connection, talking to the UI through channels.

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use std::sync::atomic::{AtomicU64, Ordering};

use rumqttc::{AsyncClient, MqttOptions, Outgoing, Packet, QoS, TlsConfiguration, Transport};
use tokio::sync::mpsc as tmpsc;

use crate::config::{Profile, Protocol};

/// Received messages per minute as moving averages over 1, 5 and 15 minutes,
/// computed like Mosquitto's `$SYS/broker/load/messages/+/{1,5,15}min`: on each
/// update the rate since the last one decays into the average with
/// `exp(-elapsed / span)`.
#[derive(Default)]
pub struct Load {
    count: u64,
    /// Time of the last update in ms, 0 before the first.
    last: i64,
    pub per_minute: [f64; 3],
}

impl Load {
    pub fn add(&mut self) {
        self.count += 1;
    }

    /// Folds the messages since the last update into the averages, at most once a second.
    pub fn update(&mut self, now_ms: i64) {
        if self.last == 0 {
            self.last = now_ms;
            return;
        }
        let elapsed = (now_ms - self.last) as f64 / 1000.0;
        if elapsed < 1.0 {
            return;
        }
        let rate = self.count as f64 * 60.0 / elapsed;
        for (avg, span) in self.per_minute.iter_mut().zip([60.0, 300.0, 900.0]) {
            *avg = rate + (-elapsed / span).exp() * (*avg - rate);
        }
        self.count = 0;
        self.last = now_ms;
    }
}

/// Messages waiting for the UI. Beyond this the inbox drops and counts.
const MAX_PENDING: usize = 500_000;

pub struct Incoming {
    pub topic: String,
    pub payload: Box<[u8]>,
    pub qos: u8,
    pub retain: bool,
    /// Unix time in milliseconds.
    pub time_ms: i64,
    /// MQTT 5 publish properties, if any were sent.
    pub props: Option<Box<Props>>,
}

/// MQTT 5 publish properties, independent of the client library.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Props {
    pub content_type: Option<String>,
    pub response_topic: Option<String>,
    pub correlation_data: Option<Vec<u8>>,
    pub message_expiry: Option<u32>,
    pub payload_format_utf8: Option<bool>,
    pub user: Vec<(String, String)>,
    pub subscription_ids: Vec<usize>,
}

impl Props {
    pub fn is_empty(&self) -> bool {
        *self == Props::default()
    }

    /// Approximate heap size, counted against the memory budget.
    pub fn cost(&self) -> usize {
        std::mem::size_of::<Props>()
            + self.content_type.as_ref().map_or(0, String::len)
            + self.response_topic.as_ref().map_or(0, String::len)
            + self.correlation_data.as_ref().map_or(0, Vec::len)
            + self.user.iter().map(|(k, v)| k.len() + v.len() + 48).sum::<usize>()
            + self.subscription_ids.len() * 8
    }

    fn from_v5(p: rumqttc::v5::mqttbytes::v5::PublishProperties) -> Option<Box<Props>> {
        let props = Props {
            content_type: p.content_type,
            response_topic: p.response_topic,
            correlation_data: p.correlation_data.map(|b| b.to_vec()),
            message_expiry: p.message_expiry_interval,
            payload_format_utf8: p.payload_format_indicator.map(|v| v == 1),
            user: p.user_properties,
            subscription_ids: p.subscription_identifiers,
        };
        (!props.is_empty()).then(|| Box::new(props))
    }

    fn to_v5(&self) -> rumqttc::v5::mqttbytes::v5::PublishProperties {
        rumqttc::v5::mqttbytes::v5::PublishProperties {
            content_type: self.content_type.clone(),
            response_topic: self.response_topic.clone(),
            correlation_data: self.correlation_data.clone().map(Into::into),
            message_expiry_interval: self.message_expiry,
            payload_format_indicator: self.payload_format_utf8.map(u8::from),
            user_properties: self.user.clone(),
            ..Default::default()
        }
    }
}

pub fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

#[derive(Clone, Debug, PartialEq)]
pub enum Status {
    Disconnected,
    Connecting,
    Connected,
    Error(String),
}

pub enum Command {
    /// `props` are sent with MQTT 5 and ignored with 3.1.1.
    Publish {
        topic: String,
        payload: Vec<u8>,
        qos: u8,
        retain: bool,
        props: Option<Props>,
    },
    /// Replaces the subscription filters without reconnecting.
    SetFilters(Vec<String>),
    /// Publishes repeatedly from the network task (replaces a running repeat).
    Repeat(RepeatSpec),
    StopRepeat,
}

/// Repeated publishing. `{n}` (1-based counter), `{ts}` (Unix ms), `{iso}`
/// (local time) and `{rand}` are replaced in topic and payload.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RepeatSpec {
    pub topic: String,
    pub payload: String,
    pub qos: u8,
    pub retain: bool,
    pub props: Option<Props>,
    pub interval_ms: u64,
    /// 0 repeats until stopped.
    pub count: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct RepeatStatus {
    pub sent: u64,
    pub total: u64,
    pub running: bool,
}

/// Fills the repeat placeholders. Templates without `{` are returned as is.
pub fn expand(template: &str, n: u64) -> String {
    if !template.contains('{') {
        return template.to_owned();
    }
    let mut out = template.replace("{n}", &n.to_string());
    if out.contains("{ts}") {
        out = out.replace("{ts}", &now_ms().to_string());
    }
    if out.contains("{iso}") {
        out = out.replace("{iso}", &chrono::Local::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, false));
    }
    while out.contains("{rand}") {
        // splitmix64 over time and counter: different per placeholder, no extra crate.
        let mut x = (now_ms() as u64) ^ n.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ out.len() as u64;
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        out = out.replacen("{rand}", &((x ^ (x >> 31)) % 1_000_000).to_string(), 1);
    }
    out
}

/// Shared between the network task and the UI. The network side appends,
/// the UI swaps the whole batch out once per frame.
#[derive(Default)]
pub struct Inbox {
    generation: u64,
    pub messages: Vec<Incoming>,
    pub status: Option<Status>,
    pub dropped: u64,
    /// Non-fatal problem to show, e.g. a rejected subscription.
    pub notice: Option<String>,
    pub repeat: Option<RepeatStatus>,
    /// Filters the connection fell back to after a rejected change.
    pub reverted: Option<Vec<String>>,
    /// Subscription acknowledgements received so far (never reset).
    pub subacks: u64,
    /// Every received message, also while paused or dropped.
    pub load: Load,
}

pub type SharedInbox = Arc<Mutex<Inbox>>;

/// How urgently the frontend should look at the inbox.
pub enum Wake {
    /// Status changed: redraw now.
    Now,
    /// First message of a new batch: redraw soon, more may follow.
    Soon,
}

/// Frontend callback, e.g. an egui repaint request. Must be cheap.
pub type Waker = Arc<dyn Fn(Wake) + Send + Sync>;

/// Handle of one connection task. Writes are ignored once the UI has moved on
/// to a newer connection (generation mismatch).
#[derive(Clone)]
pub struct Sink {
    generation: u64,
    inbox: SharedInbox,
    waker: Waker,
}

impl Sink {
    pub fn status(&self, status: Status) {
        {
            let mut inbox = self.inbox.lock().expect("inbox");
            if inbox.generation != self.generation {
                return;
            }
            inbox.status = Some(status);
        }
        (self.waker)(Wake::Now);
    }

    pub fn notice(&self, text: String) {
        {
            let mut inbox = self.inbox.lock().expect("inbox");
            if inbox.generation != self.generation {
                return;
            }
            inbox.notice = Some(text);
        }
        (self.waker)(Wake::Now);
    }

    /// The broker acknowledged a subscription.
    pub fn subscribed(&self) {
        let mut inbox = self.inbox.lock().expect("inbox");
        if inbox.generation == self.generation {
            inbox.subacks += 1;
        }
    }

    pub fn filters_reverted(&self, filters: Vec<String>) {
        {
            let mut inbox = self.inbox.lock().expect("inbox");
            if inbox.generation != self.generation {
                return;
            }
            inbox.reverted = Some(filters);
        }
        (self.waker)(Wake::Now);
    }

    pub fn repeat(&self, status: RepeatStatus) {
        {
            let mut inbox = self.inbox.lock().expect("inbox");
            if inbox.generation != self.generation {
                return;
            }
            inbox.repeat = Some(status);
        }
        (self.waker)(Wake::Soon);
    }

    pub fn message(&self, topic: String, payload: Box<[u8]>, qos: u8, retain: bool, props: Option<Box<Props>>) {
        let wake = {
            let mut inbox = self.inbox.lock().expect("inbox");
            if inbox.generation != self.generation {
                return;
            }
            let now = now_ms();
            inbox.load.add();
            if inbox.messages.len() >= MAX_PENDING {
                inbox.dropped += 1;
                return;
            }
            inbox.messages.push(Incoming { topic, payload, qos, retain, time_ms: now, props });
            inbox.messages.len() == 1
        };
        if wake {
            (self.waker)(Wake::Soon);
        }
    }
}

struct Session {
    commands: tmpsc::UnboundedSender<Command>,
    task: tokio::task::JoinHandle<()>,
}

/// One runtime for all connections (tabs); started on first use.
fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("mqtt")
            .enable_all()
            .build()
            .expect("tokio runtime")
    })
}

pub struct Backend {
    inbox: SharedInbox,
    waker: Waker,
    session: Option<Session>,
}

impl Backend {
    /// Cheap: no threads or connections are created until `connect`.
    pub fn new(waker: Waker) -> (Self, SharedInbox) {
        let inbox = SharedInbox::default();
        (Self { inbox: inbox.clone(), waker, session: None }, inbox)
    }

    /// Starts a new generation: pending data of older connections is discarded.
    fn next_generation(&self) -> u64 {
        let mut inbox = self.inbox.lock().expect("inbox");
        inbox.generation += 1;
        inbox.messages = Vec::new();
        inbox.status = None;
        inbox.dropped = 0;
        inbox.notice = None;
        inbox.repeat = None;
        inbox.load = Load::default();
        inbox.reverted = None;
        inbox.generation
    }

    pub fn connect(&mut self, profile: &Profile) {
        self.disconnect();
        let sink = Sink { generation: self.next_generation(), inbox: self.inbox.clone(), waker: self.waker.clone() };
        let (commands, rx) = tmpsc::unbounded_channel();
        let profile = profile.clone();
        let task = if profile.is_mock() {
            runtime().spawn(crate::mock::run(profile, rx, sink))
        } else if profile.protocol == Protocol::V5 {
            runtime().spawn(run_v5(profile, rx, sink))
        } else {
            runtime().spawn(run_v3(profile, rx, sink))
        };
        self.session = Some(Session { commands, task });
    }

    pub fn disconnect(&mut self) {
        if let Some(session) = self.session.take() {
            // Closing the command channel makes the task disconnect cleanly;
            // abort as a fallback when it hangs in a reconnect.
            drop(session.commands);
            let task = session.task;
            runtime().spawn(async move {
                tokio::time::sleep(Duration::from_secs(2)).await;
                task.abort();
            });
        }
        self.next_generation();
    }

    pub fn publish(&self, topic: String, payload: Vec<u8>, qos: u8, retain: bool, props: Option<Props>) -> bool {
        self.send(Command::Publish { topic, payload, qos, retain, props })
    }

    /// Sends a command to the running connection; false when not connected.
    pub fn send(&self, cmd: Command) -> bool {
        match &self.session {
            Some(s) => s.commands.send(cmd).is_ok(),
            None => false,
        }
    }
}

fn to_qos(q: u8) -> QoS {
    match q {
        0 => QoS::AtMostOnce,
        1 => QoS::AtLeastOnce,
        _ => QoS::ExactlyOnce,
    }
}

/// Subscription filters shared by the command task and the event loop.
/// `previous` holds the last confirmed filters while a change is unconfirmed:
/// if the broker drops the connection before acknowledging, they come back.
#[derive(Default)]
struct Subs {
    current: Vec<String>,
    previous: Option<Vec<String>>,
}

type SharedSubs = Arc<Mutex<Subs>>;

/// Called on a connection error: undoes an unconfirmed filter change, so the
/// reconnect does not run into the same rejection again.
fn revert_unconfirmed(subs: &SharedSubs, sink: &Sink) {
    let mut s = subs.lock().expect("subs");
    if let Some(prev) = s.previous.take() {
        s.current = prev.clone();
        sink.notice(crate::t!("filters.reverted", filters = prev.join(" ")));
        sink.filters_reverted(prev);
    }
}

/// Short, readable text for common connection errors; others stay as they are.
pub fn describe_error(raw: &str) -> String {
    let lower = raw.to_ascii_lowercase();
    if lower.contains("closed by peer") || lower.contains("connectionaborted") || lower.contains("connectionreset") {
        crate::t!("mqtt.err_closed").to_owned()
    } else if lower.contains("connection refused") || lower.contains("os error 111") || lower.contains("os error 10061")
    {
        crate::t!("mqtt.err_refused").to_owned()
    } else if lower.contains("timed out") || lower.contains("timeout") {
        crate::t!("mqtt.err_timeout").to_owned()
    } else if lower.contains("lookup") || lower.contains("no such host") || lower.contains("name or service") {
        crate::t!("mqtt.err_dns").to_owned()
    } else if lower.contains("certificate") || lower.contains("issuer") {
        crate::t!("mqtt.err_cert", detail = raw)
    } else {
        raw.to_owned()
    }
}

/// Retry delay after a connection error.
const RECONNECT_DELAY: Duration = Duration::from_secs(3);
const MAX_PACKET: usize = 16 * 1024 * 1024;

/// Broker address and transport for a profile. For WebSocket the address is
/// the full URL, as rumqttc expects.
fn endpoint(p: &Profile) -> Result<(String, Transport), String> {
    let host = p.host.trim().to_owned();
    let tls = if p.tls { Some(TlsConfiguration::Rustls(crate::tls::client_config(p)?)) } else { None };
    Ok(if p.websocket {
        let path = p.ws_path.trim();
        let path = if path.starts_with('/') { path.to_owned() } else { format!("/{path}") };
        let url = format!("{}://{host}:{}{path}", if p.tls { "wss" } else { "ws" }, p.port);
        (url, tls.map_or(Transport::Ws, Transport::Wss))
    } else {
        (host, tls.map_or(Transport::Tcp, Transport::Tls))
    })
}

/// The two rumqttc clients behind one interface, so command handling and
/// repeated publishing exist once.
#[derive(Clone)]
enum Client {
    V3(AsyncClient),
    V5(rumqttc::v5::AsyncClient),
}

impl Client {
    async fn publish(&self, topic: String, payload: Vec<u8>, qos: u8, retain: bool, props: Option<&Props>) -> bool {
        match self {
            Client::V3(c) => c.publish(topic, to_qos(qos), retain, payload).await.is_ok(),
            Client::V5(c) => match props {
                Some(p) => c.publish_with_properties(topic, to_qos5(qos), retain, payload, p.to_v5()).await.is_ok(),
                None => c.publish(topic, to_qos5(qos), retain, payload).await.is_ok(),
            },
        }
    }

    async fn subscribe(&self, filters: &[String], qos: u8) {
        if filters.is_empty() {
            return;
        }
        let _ = match self {
            Client::V3(c) => c
                .subscribe_many(filters.iter().map(|f| rumqttc::SubscribeFilter::new(f.clone(), to_qos(qos))))
                .await
                .is_ok(),
            Client::V5(c) => {
                use rumqttc::v5::mqttbytes::v5::Filter;
                c.subscribe_many(filters.iter().map(|f| Filter::new(f.clone(), to_qos5(qos)))).await.is_ok()
            }
        };
    }

    async fn unsubscribe(&self, filter: String) {
        let _ = match self {
            Client::V3(c) => c.unsubscribe(filter).await.is_ok(),
            Client::V5(c) => c.unsubscribe(filter).await.is_ok(),
        };
    }

    async fn disconnect(&self) {
        let _ = match self {
            Client::V3(c) => c.disconnect().await.is_ok(),
            Client::V5(c) => c.disconnect().await.is_ok(),
        };
    }
}

/// Handles UI commands for one connection; ends (and disconnects) when the
/// UI drops its sender.
async fn command_loop(
    client: Client,
    mut commands: tmpsc::UnboundedReceiver<Command>,
    subs: SharedSubs,
    sub_qos: u8,
    sink: Sink,
) {
    let mut repeat: Option<(tokio::task::JoinHandle<()>, Arc<AtomicU64>, u64)> = None;
    let stop = |repeat: &mut Option<(tokio::task::JoinHandle<()>, Arc<AtomicU64>, u64)>, sink: &Sink| {
        if let Some((task, sent, total)) = repeat.take() {
            if !task.is_finished() {
                task.abort();
                sink.repeat(RepeatStatus { sent: sent.load(Ordering::Relaxed), total, running: false });
            }
        }
    };
    while let Some(cmd) = commands.recv().await {
        match cmd {
            Command::Publish { topic, payload, qos, retain, props } => {
                client.publish(topic, payload, qos, retain, props.as_ref()).await;
            }
            Command::SetFilters(new) => {
                let old = {
                    let mut s = subs.lock().expect("subs");
                    let old = std::mem::replace(&mut s.current, new.clone());
                    if s.previous.is_none() {
                        s.previous = Some(old.clone());
                    }
                    old
                };
                for f in old.iter().filter(|f| !new.contains(f)) {
                    client.unsubscribe(f.clone()).await;
                }
                let added: Vec<String> = new.into_iter().filter(|f| !old.contains(f)).collect();
                client.subscribe(&added, sub_qos).await;
            }
            Command::Repeat(spec) => {
                stop(&mut repeat, &sink);
                let sent = Arc::new(AtomicU64::new(0));
                let total = spec.count;
                let task = tokio::spawn(run_repeat(client.clone(), spec, sent.clone(), sink.clone()));
                repeat = Some((task, sent, total));
            }
            Command::StopRepeat => stop(&mut repeat, &sink),
        }
    }
    stop(&mut repeat, &sink);
    client.disconnect().await;
}

async fn run_repeat(client: Client, spec: RepeatSpec, sent: Arc<AtomicU64>, sink: Sink) {
    let mut tick = tokio::time::interval(Duration::from_millis(spec.interval_ms.max(1)));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut reported = std::time::Instant::now();
    let mut n = 0;
    while spec.count == 0 || n < spec.count {
        tick.tick().await;
        n += 1;
        let (topic, payload) = (expand(&spec.topic, n), expand(&spec.payload, n));
        if !client.publish(topic, payload.into_bytes(), spec.qos, spec.retain, spec.props.as_ref()).await {
            break;
        }
        sent.store(n, Ordering::Relaxed);
        if reported.elapsed() >= Duration::from_millis(100) {
            sink.repeat(RepeatStatus { sent: n, total: spec.count, running: true });
            reported = std::time::Instant::now();
        }
    }
    sink.repeat(RepeatStatus { sent: n, total: spec.count, running: false });
}

fn options_v3(p: &Profile) -> Result<MqttOptions, String> {
    let (addr, transport) = endpoint(p)?;
    let mut o = MqttOptions::new(p.effective_client_id(), addr, p.port);
    o.set_keep_alive(Duration::from_secs(p.keep_alive.max(5).into()));
    o.set_max_packet_size(MAX_PACKET, MAX_PACKET);
    o.set_clean_session(p.clean_session);
    if !p.username.is_empty() {
        o.set_credentials(p.username.clone(), p.password.clone());
    }
    if !p.will_topic.trim().is_empty() {
        let will =
            rumqttc::LastWill::new(p.will_topic.trim(), p.will_payload.as_bytes(), to_qos(p.will_qos), p.will_retain);
        o.set_last_will(will);
    }
    o.set_transport(transport);
    Ok(o)
}

fn options_v5(p: &Profile) -> Result<rumqttc::v5::MqttOptions, String> {
    use rumqttc::v5::mqttbytes::v5::{ConnectProperties, LastWill};
    let (addr, transport) = endpoint(p)?;
    let mut o = rumqttc::v5::MqttOptions::new(p.effective_client_id(), addr, p.port);
    if p.session_expiry > 0 {
        let mut props = ConnectProperties::new();
        props.session_expiry_interval = Some(p.session_expiry);
        o.set_connect_properties(props);
    }
    o.set_keep_alive(Duration::from_secs(p.keep_alive.max(5).into()));
    o.set_max_packet_size(Some(MAX_PACKET as u32));
    o.set_clean_start(p.clean_session);
    // Topic aliases stay off (topic_alias_max unset): with them enabled, the
    // e2e test against rumqttd lost every message after the first one.
    if !p.username.is_empty() {
        o.set_credentials(p.username.clone(), p.password.clone());
    }
    if !p.will_topic.trim().is_empty() {
        let will =
            LastWill::new(p.will_topic.trim(), p.will_payload.as_bytes(), to_qos5(p.will_qos), p.will_retain, None);
        o.set_last_will(will);
    }
    o.set_transport(transport);
    Ok(o)
}

async fn run_v3(profile: Profile, commands: tmpsc::UnboundedReceiver<Command>, sink: Sink) {
    use rumqttc::SubscribeReasonCode;

    let opts = match options_v3(&profile) {
        Ok(o) => o,
        Err(e) => return sink.status(Status::Error(e)),
    };
    let (client, mut eventloop) = AsyncClient::new(opts, 256);
    let client = Client::V3(client);
    let subs: SharedSubs = Arc::new(Mutex::new(Subs { current: profile.filters(), previous: None }));
    tokio::spawn(command_loop(client.clone(), commands, subs.clone(), profile.qos, sink.clone()));

    sink.status(Status::Connecting);
    loop {
        match eventloop.poll().await {
            Ok(rumqttc::Event::Incoming(Packet::ConnAck(_))) => {
                sink.status(Status::Connected);
                // Renew subscriptions after every (re)connect. Sent from a task so
                // a full request queue cannot block the event loop or drop them.
                let (client, filters, qos) = (client.clone(), subs.lock().expect("subs").current.clone(), profile.qos);
                tokio::spawn(async move { client.subscribe(&filters, qos).await });
            }
            Ok(rumqttc::Event::Incoming(Packet::SubAck(ack))) => {
                subs.lock().expect("subs").previous = None;
                sink.subscribed();
                let failed = ack.return_codes.iter().filter(|c| **c == SubscribeReasonCode::Failure).count();
                if failed > 0 {
                    sink.notice(crate::t!("mqtt.sub_rejected", n = failed));
                }
            }
            Ok(rumqttc::Event::Incoming(Packet::Publish(p))) => {
                // Copy the payload: a `Bytes` slice would keep the whole network
                // read buffer alive for as long as the message sits in history.
                let payload: Box<[u8]> = p.payload[..].into();
                sink.message(p.topic, payload, p.qos as u8, p.retain, None);
            }
            Ok(rumqttc::Event::Outgoing(Outgoing::Disconnect)) => break,
            Ok(_) => {}
            Err(rumqttc::ConnectionError::ConnectionRefused(code)) => {
                // Refused (bad credentials, banned client id, …): retrying would
                // only hammer the broker. Stay in the error state until the user acts.
                sink.status(Status::Error(crate::t!("mqtt.refused", reason = format!("{code:?}"))));
                return;
            }
            Err(e) => {
                revert_unconfirmed(&subs, &sink);
                sink.status(Status::Error(describe_error(&e.to_string())));
                tokio::time::sleep(RECONNECT_DELAY).await;
                // Fresh options mean a fresh random client id for clean sessions (fixed and
                // persistent ids stay): a broker that kept a stale entry for the old id cannot trip
                // over it (rumqttd panics there and then drops every new connection).
                if let Ok(o) = options_v3(&profile) {
                    eventloop.mqtt_options = o;
                }
                sink.status(Status::Connecting);
            }
        }
    }
    sink.status(Status::Disconnected);
}

async fn run_v5(profile: Profile, commands: tmpsc::UnboundedReceiver<Command>, sink: Sink) {
    use rumqttc::v5::mqttbytes::v5::{Packet as P5, SubscribeReasonCode};
    use rumqttc::v5::{AsyncClient as Client5, Event as E5};

    let opts = match options_v5(&profile) {
        Ok(o) => o,
        Err(e) => return sink.status(Status::Error(e)),
    };
    let (client, mut eventloop) = Client5::new(opts, 256);
    let client = Client::V5(client);
    let subs: SharedSubs = Arc::new(Mutex::new(Subs { current: profile.filters(), previous: None }));
    tokio::spawn(command_loop(client.clone(), commands, subs.clone(), profile.qos, sink.clone()));

    sink.status(Status::Connecting);
    loop {
        match eventloop.poll().await {
            Ok(E5::Incoming(P5::ConnAck(_))) => {
                sink.status(Status::Connected);
                let (client, filters, qos) = (client.clone(), subs.lock().expect("subs").current.clone(), profile.qos);
                tokio::spawn(async move { client.subscribe(&filters, qos).await });
            }
            Ok(E5::Incoming(P5::SubAck(ack))) => {
                subs.lock().expect("subs").previous = None;
                sink.subscribed();
                let failed: Vec<String> = ack
                    .return_codes
                    .iter()
                    .filter(|c| !matches!(c, SubscribeReasonCode::Success(_)))
                    .map(|c| format!("{c:?}"))
                    .collect();
                if !failed.is_empty() {
                    sink.notice(format!(
                        "{} ({})",
                        crate::t!("mqtt.sub_rejected", n = failed.len()),
                        failed.join(", ")
                    ));
                }
            }
            Ok(E5::Incoming(P5::Publish(p))) => {
                let topic = String::from_utf8_lossy(&p.topic).into_owned();
                let payload: Box<[u8]> = p.payload[..].into();
                let props = p.properties.and_then(Props::from_v5);
                sink.message(topic, payload, p.qos as u8, p.retain, props);
            }
            Ok(E5::Incoming(P5::Disconnect(d))) => {
                sink.notice(crate::t!("mqtt.server_disconnect", reason = format!("{:?}", d.reason_code)));
            }
            Ok(E5::Outgoing(Outgoing::Disconnect)) => break,
            Ok(_) => {}
            Err(rumqttc::v5::ConnectionError::ConnectionRefused(code)) => {
                sink.status(Status::Error(crate::t!("mqtt.refused", reason = format!("{code:?}"))));
                return;
            }
            Err(e) => {
                revert_unconfirmed(&subs, &sink);
                sink.status(Status::Error(describe_error(&e.to_string())));
                tokio::time::sleep(RECONNECT_DELAY).await;
                // Fresh options mean a fresh random client id for clean sessions (fixed and
                // persistent ids stay): a broker that kept a stale entry for the old id cannot trip
                // over it (rumqttd panics there and then drops every new connection).
                if let Ok(o) = options_v5(&profile) {
                    eventloop.options = o;
                }
                sink.status(Status::Connecting);
            }
        }
    }
    sink.status(Status::Disconnected);
}

fn to_qos5(q: u8) -> rumqttc::v5::mqttbytes::QoS {
    use rumqttc::v5::mqttbytes::QoS as Q;
    match q {
        0 => Q::AtMostOnce,
        1 => Q::AtLeastOnce,
        _ => Q::ExactlyOnce,
    }
}

/// Checks a subscription filter against the MQTT rules, so an invalid one
/// never reaches the broker (which would reject it or drop the connection).
pub fn validate_filter(filter: &str) -> Result<(), String> {
    if filter.is_empty() {
        return Err(crate::t!("filters.empty").to_owned());
    }
    if filter.len() > 65_535 || filter.contains('\0') {
        return Err(crate::t!("filters.invalid_chars", filter = filter));
    }
    let levels: Vec<&str> = filter.split('/').collect();
    for (i, level) in levels.iter().enumerate() {
        if level.contains('#') && (*level != "#" || i + 1 != levels.len()) {
            return Err(crate::t!("filters.bad_hash", filter = filter));
        }
        if level.contains('+') && *level != "+" {
            return Err(crate::t!("filters.bad_plus", filter = filter));
        }
    }
    Ok(())
}

/// MQTT topic filter matching with `+` and `#` wildcards.
pub fn topic_matches(filter: &str, topic: &str) -> bool {
    // Wildcards at the first level must not match system topics.
    if topic.starts_with('$') && (filter.starts_with('#') || filter.starts_with('+')) {
        return false;
    }
    let mut f = filter.split('/');
    let mut t = topic.split('/');
    loop {
        match (f.next(), t.next()) {
            (Some("#"), _) => return true,
            (Some("+"), Some(_)) => {}
            (Some(a), Some(b)) if a == b => {}
            (None, None) => return true,
            _ => return false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{expand, topic_matches, Load};

    #[test]
    fn unconfirmed_filter_change_is_reverted_on_drop() {
        use super::{revert_unconfirmed, SharedInbox, Sink, Subs};
        use std::sync::{Arc, Mutex};
        let inbox = SharedInbox::default();
        let sink = Sink { generation: 0, inbox: inbox.clone(), waker: Arc::new(|_| {}) };
        let subs = Arc::new(Mutex::new(Subs { current: vec!["new/#".into()], previous: Some(vec!["old/#".into()]) }));
        revert_unconfirmed(&subs, &sink);
        assert_eq!(subs.lock().unwrap().current, ["old/#"]);
        assert!(subs.lock().unwrap().previous.is_none());
        let inbox = inbox.lock().unwrap();
        assert_eq!(inbox.reverted.as_deref(), Some(&["old/#".to_string()][..]));
        assert!(inbox.notice.as_deref().is_some_and(|n| n.contains("old/#")));
        drop(inbox);
        // A confirmed state (no previous) stays as it is.
        revert_unconfirmed(&subs, &sink);
        assert_eq!(subs.lock().unwrap().current, ["old/#"]);
    }

    #[test]
    fn load_average() {
        let mut l = Load::default();
        l.update(1_000);
        // A steady 120 msg/min (2 per second) for three hours: all three averages approach 120.
        for t in 1..=10800 {
            l.add();
            l.add();
            l.update(1_000 + t * 1000);
        }
        for avg in l.per_minute {
            assert!((avg - 120.0).abs() < 0.5, "{avg}");
        }
        // One silent minute: the 1-minute average drops to 120 / e, the 15-minute one barely moves.
        l.update(1_000 + 10860 * 1000);
        let e = std::f64::consts::E;
        assert!((l.per_minute[0] - 120.0 / e).abs() < 0.5, "{:?}", l.per_minute);
        assert!((l.per_minute[2] - 120.0 * (-60.0f64 / 900.0).exp()).abs() < 0.5, "{:?}", l.per_minute);
        // Updates closer than a second apart are skipped.
        l.add();
        l.update(1_000 + 10860 * 1000 + 500);
        assert_eq!(l.count, 1);
    }

    #[test]
    fn filter_validation() {
        use super::validate_filter as v;
        for ok in ["#", "a/#", "+", "a/+/c", "+/+", "/a", "a//b", "$SYS/#", "spBv1.0/+/DDATA/#"] {
            assert!(v(ok).is_ok(), "{ok}");
        }
        for bad in ["", "a/#/b", "a#", "#/a", "a/b#", "foo+", "a/+b/c", "a/b+/#"] {
            assert!(v(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn readable_errors() {
        use super::describe_error as d;
        assert!(d("Mqtt state: Io error: Custom { kind: ConnectionAborted, error: \"connection closed by peer\" }")
            .contains("closed"));
        assert!(
            d("I/O: Connection refused (os error 111)").contains("refused")
                || d("I/O: Connection refused (os error 111)").contains("No broker")
        );
        assert!(d("invalid peer certificate: UnknownIssuer").contains("UnknownIssuer"));
        assert_eq!(d("something else"), "something else");
    }

    #[test]
    fn placeholders() {
        assert_eq!(expand("plain", 3), "plain");
        assert_eq!(expand("t/{n}", 7), "t/7");
        let a = expand("{rand}-{rand}", 1);
        let (x, y) = a.split_once('-').unwrap();
        assert!(x.parse::<u32>().is_ok() && y.parse::<u32>().is_ok());
        assert!(expand("{ts}", 1).parse::<i64>().unwrap() > 1_700_000_000_000);
        assert!(expand("{iso}", 1).contains('T'));
    }

    #[test]
    fn wildcards() {
        assert!(topic_matches("#", "a/b/c"));
        assert!(topic_matches("a/#", "a"));
        assert!(topic_matches("a/#", "a/b/c"));
        assert!(topic_matches("a/+/c", "a/b/c"));
        assert!(!topic_matches("a/+/c", "a/b/d"));
        assert!(!topic_matches("a/+", "a/b/c"));
        assert!(topic_matches("a/b", "a/b"));
        assert!(!topic_matches("a/b", "a/b/c"));
        assert!(topic_matches("+/x", "/x"));
        assert!(!topic_matches("#", "$SYS/broker/load"));
        assert!(topic_matches("$SYS/#", "$SYS/broker/load"));
    }
}
