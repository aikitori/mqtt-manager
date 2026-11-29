//! Network side: one tokio task per connection, talking to the UI through channels.

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rumqttc::{AsyncClient, MqttOptions, Outgoing, Packet, QoS, Transport};
use tokio::sync::mpsc as tmpsc;

use crate::config::Profile;

/// Messages waiting for the UI. Beyond this the inbox drops and counts.
const MAX_PENDING: usize = 500_000;

pub struct Incoming {
    pub topic: String,
    pub payload: Box<[u8]>,
    pub qos: u8,
    pub retain: bool,
    /// Unix time in milliseconds.
    pub time_ms: i64,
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
    Publish { topic: String, payload: Vec<u8>, qos: u8, retain: bool },
}

/// Shared between the network task and the UI. The network side appends,
/// the UI swaps the whole batch out once per frame.
#[derive(Default)]
pub struct Inbox {
    generation: u64,
    pub messages: Vec<Incoming>,
    pub status: Option<Status>,
    pub dropped: u64,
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

    pub fn message(&self, topic: String, payload: Box<[u8]>, qos: u8, retain: bool) {
        let wake = {
            let mut inbox = self.inbox.lock().expect("inbox");
            if inbox.generation != self.generation {
                return;
            }
            if inbox.messages.len() >= MAX_PENDING {
                inbox.dropped += 1;
                return;
            }
            inbox.messages.push(Incoming { topic, payload, qos, retain, time_ms: now_ms() });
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

pub struct Backend {
    runtime: tokio::runtime::Runtime,
    inbox: SharedInbox,
    waker: Waker,
    session: Option<Session>,
}

impl Backend {
    pub fn new(waker: Waker) -> (Self, SharedInbox) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("tokio runtime");
        let inbox = SharedInbox::default();
        (Self { runtime, inbox: inbox.clone(), waker, session: None }, inbox)
    }

    /// Starts a new generation: pending data of older connections is discarded.
    fn next_generation(&self) -> u64 {
        let mut inbox = self.inbox.lock().expect("inbox");
        inbox.generation += 1;
        inbox.messages = Vec::new();
        inbox.status = None;
        inbox.dropped = 0;
        inbox.generation
    }

    pub fn connect(&mut self, profile: &Profile) {
        self.disconnect();
        let sink = Sink { generation: self.next_generation(), inbox: self.inbox.clone(), waker: self.waker.clone() };
        let (commands, rx) = tmpsc::unbounded_channel();
        let profile = profile.clone();
        let task = if profile.is_mock() {
            self.runtime.spawn(crate::mock::run(profile, rx, sink))
        } else {
            self.runtime.spawn(run(profile, rx, sink))
        };
        self.session = Some(Session { commands, task });
    }

    pub fn disconnect(&mut self) {
        if let Some(session) = self.session.take() {
            // Closing the command channel makes the task disconnect cleanly;
            // abort as a fallback when it hangs in a reconnect.
            drop(session.commands);
            let task = session.task;
            self.runtime.spawn(async move {
                tokio::time::sleep(Duration::from_secs(2)).await;
                task.abort();
            });
        }
        self.next_generation();
    }

    pub fn publish(&self, topic: String, payload: Vec<u8>, qos: u8, retain: bool) -> bool {
        match &self.session {
            Some(s) => s.commands.send(Command::Publish { topic, payload, qos, retain }).is_ok(),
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

async fn run(profile: Profile, mut commands: tmpsc::UnboundedReceiver<Command>, sink: Sink) {
    let mut opts = MqttOptions::new(profile.effective_client_id(), profile.host.trim(), profile.port);
    opts.set_keep_alive(Duration::from_secs(30));
    opts.set_max_packet_size(16 * 1024 * 1024, 16 * 1024 * 1024);
    if !profile.username.is_empty() {
        opts.set_credentials(profile.username.clone(), profile.password.clone());
    }
    if profile.tls {
        opts.set_transport(Transport::tls_with_default_config());
    }
    let (client, mut eventloop) = AsyncClient::new(opts, 100);
    let filters = profile.filters();

    let publisher = client.clone();
    tokio::spawn(async move {
        while let Some(cmd) = commands.recv().await {
            match cmd {
                Command::Publish { topic, payload, qos, retain } => {
                    let _ = publisher.publish(topic, to_qos(qos), retain, payload).await;
                }
            }
        }
        let _ = publisher.disconnect().await;
    });

    sink.status(Status::Connecting);
    loop {
        match eventloop.poll().await {
            Ok(rumqttc::Event::Incoming(Packet::ConnAck(_))) => {
                sink.status(Status::Connected);
                // Clean session: subscriptions must be renewed after every (re)connect.
                // Delivered QoS is min(published, subscribed): 0 is cheapest,
                // higher values show the publisher's QoS but cost acks per message.
                for f in &filters {
                    let _ = client.try_subscribe(f.as_str(), to_qos(profile.qos));
                }
            }
            Ok(rumqttc::Event::Incoming(Packet::Publish(p))) => {
                // Copy the payload: a `Bytes` slice would keep the whole network
                // read buffer alive for as long as the message sits in history.
                let payload: Box<[u8]> = p.payload[..].into();
                sink.message(p.topic, payload, p.qos as u8, p.retain);
            }
            Ok(rumqttc::Event::Outgoing(Outgoing::Disconnect)) => break,
            Ok(_) => {}
            Err(e) => {
                sink.status(Status::Error(e.to_string()));
                tokio::time::sleep(Duration::from_secs(3)).await;
                sink.status(Status::Connecting);
            }
        }
    }
    sink.status(Status::Disconnected);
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
