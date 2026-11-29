//! Network side: one tokio task per connection, talking to the UI through channels.

use std::sync::mpsc;
use std::time::Duration;

use chrono::{DateTime, Local};
use eframe::egui;
use rumqttc::{AsyncClient, MqttOptions, Outgoing, Packet, QoS, Transport};
use tokio::sync::mpsc as tmpsc;

use crate::config::Profile;

#[derive(Clone, Debug)]
pub struct Message {
    pub topic: String,
    pub payload: Vec<u8>,
    pub qos: u8,
    pub retain: bool,
    pub time: DateTime<Local>,
    /// Assigned by the topic tree on insert; unique per tree.
    pub seq: u64,
}

impl Message {
    pub fn new(topic: impl Into<String>, payload: Vec<u8>, qos: u8, retain: bool) -> Self {
        Self { topic: topic.into(), payload, qos, retain, time: Local::now(), seq: 0 }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Status {
    Disconnected,
    Connecting,
    Connected,
    Error(String),
}

pub enum AppEvent {
    Status(Status),
    Message(Message),
}

pub enum Command {
    Publish { topic: String, payload: Vec<u8>, qos: u8, retain: bool },
}

/// Sends events to the UI and wakes it up. Events carry the connection generation
/// so the UI can drop late events from a connection it already closed.
#[derive(Clone)]
pub struct Sink {
    generation: u64,
    tx: mpsc::Sender<(u64, AppEvent)>,
    ctx: egui::Context,
}

impl Sink {
    pub fn status(&self, status: Status) {
        self.send(AppEvent::Status(status));
    }

    pub fn message(&self, topic: String, payload: Vec<u8>, qos: u8, retain: bool) {
        self.send(AppEvent::Message(Message::new(topic, payload, qos, retain)));
    }

    fn send(&self, event: AppEvent) {
        if self.tx.send((self.generation, event)).is_ok() {
            self.ctx.request_repaint();
        }
    }
}

struct Session {
    commands: tmpsc::UnboundedSender<Command>,
    task: tokio::task::JoinHandle<()>,
}

pub struct Backend {
    runtime: tokio::runtime::Runtime,
    tx: mpsc::Sender<(u64, AppEvent)>,
    ctx: egui::Context,
    generation: u64,
    session: Option<Session>,
}

impl Backend {
    pub fn new(ctx: egui::Context) -> (Self, mpsc::Receiver<(u64, AppEvent)>) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("tokio runtime");
        let (tx, rx) = mpsc::channel();
        (Self { runtime, tx, ctx, generation: 0, session: None }, rx)
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn connect(&mut self, profile: &Profile) {
        self.disconnect();
        self.generation += 1;
        let sink = Sink { generation: self.generation, tx: self.tx.clone(), ctx: self.ctx.clone() };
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
        self.generation += 1;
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
                // QoS 2 so messages arrive with the QoS they were published with.
                for f in &filters {
                    let _ = client.try_subscribe(f.as_str(), QoS::ExactlyOnce);
                }
            }
            Ok(rumqttc::Event::Incoming(Packet::Publish(p))) => {
                sink.message(p.topic.clone(), p.payload.to_vec(), p.qos as u8, p.retain);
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
