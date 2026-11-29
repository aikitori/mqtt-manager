//! Network side: one tokio task per connection, talking to the UI through channels.

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rumqttc::{AsyncClient, MqttOptions, Outgoing, Packet, QoS, Transport};
use tokio::sync::mpsc as tmpsc;

use crate::config::{Profile, Protocol};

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
    Publish { topic: String, payload: Vec<u8>, qos: u8, retain: bool, props: Option<Props> },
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

    pub fn message(&self, topic: String, payload: Box<[u8]>, qos: u8, retain: bool, props: Option<Box<Props>>) {
        let wake = {
            let mut inbox = self.inbox.lock().expect("inbox");
            if inbox.generation != self.generation {
                return;
            }
            if inbox.messages.len() >= MAX_PENDING {
                inbox.dropped += 1;
                return;
            }
            inbox.messages.push(Incoming { topic, payload, qos, retain, time_ms: now_ms(), props });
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
        match &self.session {
            Some(s) => s.commands.send(Command::Publish { topic, payload, qos, retain, props }).is_ok(),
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

/// Retry delay after a connection error.
const RECONNECT_DELAY: Duration = Duration::from_secs(3);
const MAX_PACKET: usize = 16 * 1024 * 1024;

async fn run_v3(profile: Profile, mut commands: tmpsc::UnboundedReceiver<Command>, sink: Sink) {
    use rumqttc::{SubscribeFilter, SubscribeReasonCode};

    let mut opts = MqttOptions::new(profile.effective_client_id(), profile.host.trim(), profile.port);
    opts.set_keep_alive(Duration::from_secs(30));
    opts.set_max_packet_size(MAX_PACKET, MAX_PACKET);
    if !profile.username.is_empty() {
        opts.set_credentials(profile.username.clone(), profile.password.clone());
    }
    if profile.tls {
        opts.set_transport(Transport::tls_with_default_config());
    }
    let (client, mut eventloop) = AsyncClient::new(opts, 256);
    let filters: Vec<SubscribeFilter> =
        profile.filters().into_iter().map(|f| SubscribeFilter::new(f, to_qos(profile.qos))).collect();

    let publisher = client.clone();
    tokio::spawn(async move {
        while let Some(Command::Publish { topic, payload, qos, retain, .. }) = commands.recv().await {
            let _ = publisher.publish(topic, to_qos(qos), retain, payload).await;
        }
        let _ = publisher.disconnect().await;
    });

    sink.status(Status::Connecting);
    loop {
        match eventloop.poll().await {
            Ok(rumqttc::Event::Incoming(Packet::ConnAck(_))) => {
                sink.status(Status::Connected);
                // Clean session: renew subscriptions after every (re)connect. Sent
                // from a task so a full request queue cannot block or drop them.
                let (client, filters) = (client.clone(), filters.clone());
                tokio::spawn(async move { client.subscribe_many(filters).await });
            }
            Ok(rumqttc::Event::Incoming(Packet::SubAck(ack))) => {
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
                sink.status(Status::Error(e.to_string()));
                tokio::time::sleep(RECONNECT_DELAY).await;
                sink.status(Status::Connecting);
            }
        }
    }
    sink.status(Status::Disconnected);
}

async fn run_v5(profile: Profile, mut commands: tmpsc::UnboundedReceiver<Command>, sink: Sink) {
    use rumqttc::v5::mqttbytes::v5::{Filter, Packet as P5, SubscribeReasonCode};
    use rumqttc::v5::{AsyncClient as Client5, Event as E5, MqttOptions as Options5};

    let mut opts = Options5::new(profile.effective_client_id(), profile.host.trim(), profile.port);
    opts.set_keep_alive(Duration::from_secs(30));
    opts.set_max_packet_size(Some(MAX_PACKET as u32));
    // Topic aliases stay off (topic_alias_max unset): with them enabled, the
    // e2e test against rumqttd lost every message after the first one.
    if !profile.username.is_empty() {
        opts.set_credentials(profile.username.clone(), profile.password.clone());
    }
    if profile.tls {
        opts.set_transport(Transport::tls_with_default_config());
    }
    let (client, mut eventloop) = Client5::new(opts, 256);
    let filters: Vec<Filter> = profile.filters().into_iter().map(|f| Filter::new(f, to_qos5(profile.qos))).collect();

    let publisher = client.clone();
    tokio::spawn(async move {
        while let Some(Command::Publish { topic, payload, qos, retain, props }) = commands.recv().await {
            let _ = match props {
                Some(p) => publisher.publish_with_properties(topic, to_qos5(qos), retain, payload, p.to_v5()).await,
                None => publisher.publish(topic, to_qos5(qos), retain, payload).await,
            };
        }
        let _ = publisher.disconnect().await;
    });

    sink.status(Status::Connecting);
    loop {
        match eventloop.poll().await {
            Ok(E5::Incoming(P5::ConnAck(_))) => {
                sink.status(Status::Connected);
                let (client, filters) = (client.clone(), filters.clone());
                tokio::spawn(async move { client.subscribe_many(filters).await });
            }
            Ok(E5::Incoming(P5::SubAck(ack))) => {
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
                sink.status(Status::Error(e.to_string()));
                tokio::time::sleep(RECONNECT_DELAY).await;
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
    use super::topic_matches;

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
