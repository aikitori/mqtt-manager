//! The window: connection bar, virtualized topic tree, topic details with
//! history, publish form, status bar with runtime numbers.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use chrono::{DateTime, Local};
use eframe::egui::{self, Color32, Key, RichText, Sense, Ui};

use mqtt_manager::config::{Config, Profile};
use mqtt_manager::mqtt::{now_ms, Backend, Incoming, SharedInbox, Status, Wake};
use mqtt_manager::payload::{self, View};
use mqtt_manager::tree::{NodeId, TopicTree};

/// How long a node stays highlighted after a new message.
const FLASH: Duration = Duration::from_millis(1200);
const FRESH: Color32 = Color32::from_rgb(60, 180, 100);
/// Window for the per-topic rate.
const TOPIC_RATE_WINDOW_MS: i64 = 10_000;

struct Sent {
    topic: String,
    payload: String,
    qos: u8,
    retain: bool,
}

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

/// Timings of the last frame, shown in the status bar.
#[derive(Default)]
struct Timings {
    frame: Duration,
    ingest: Duration,
    batch: usize,
}

/// Automated screenshot for docs and checks (see README):
/// MQTT_MANAGER_SCREENSHOT=out.ppm [MQTT_MANAGER_SELECT=topic] [MQTT_MANAGER_PROFILES=1]
struct Screenshot {
    path: String,
    select: Option<String>,
    profiles: bool,
    started: Instant,
    stage: u8,
}

pub struct App {
    config: Config,
    backend: Backend,
    inbox: SharedInbox,
    spare: Vec<Incoming>,
    status: Status,
    tree: TopicTree,
    dropped: u64,
    rate: Rate,
    timings: Timings,
    filter: String,
    rows: Vec<NodeId>,
    rows_key: Option<(u64, usize, String)>,
    scroll_to: Option<usize>,
    selected: Option<NodeId>,
    /// Message picked in the history; None follows the newest message.
    history_sel: Option<u64>,
    view: View,
    rendered: Option<(u64, View, String)>,
    pub_topic: String,
    pub_payload: String,
    pub_qos: u8,
    pub_retain: bool,
    sent: Vec<Sent>,
    show_profiles: bool,
    edit: usize,
    notice: Option<String>,
    connection: String,
    screenshot: Option<Screenshot>,
}

fn fmt_time(ms: i64, fmt: &str) -> String {
    DateTime::from_timestamp_millis(ms)
        .map(|t| t.with_timezone(&Local).format(fmt).to_string())
        .unwrap_or_default()
}

fn fmt_bytes(b: usize) -> String {
    match b {
        b if b < 1024 => format!("{b} B"),
        b if b < 1024 * 1024 => format!("{:.1} KiB", b as f64 / 1024.0),
        b => format!("{:.1} MiB", b as f64 / (1024.0 * 1024.0)),
    }
}

fn fmt_delta(ms: i64) -> String {
    match ms {
        m if m < 1000 => format!("+{m} ms"),
        m if m < 60_000 => format!("+{:.1} s", m as f64 / 1000.0),
        m => format!("+{:.0} min", m as f64 / 60_000.0),
    }
}

impl App {
    pub fn new(cc: &eframe::CreationContext<'_>) -> Self {
        let ctx = cc.egui_ctx.clone();
        let waker = std::sync::Arc::new(move |w: Wake| match w {
            Wake::Now => ctx.request_repaint(),
            // Coalesce: one repaint per ~30 ms batch, however many messages arrive.
            Wake::Soon => ctx.request_repaint_after(Duration::from_millis(30)),
        });
        let (backend, inbox) = Backend::new(waker);
        let mut config = Config::load();
        let screenshot = std::env::var("MQTT_MANAGER_SCREENSHOT").ok().map(|path| Screenshot {
            path,
            select: std::env::var("MQTT_MANAGER_SELECT").ok(),
            profiles: std::env::var("MQTT_MANAGER_PROFILES").is_ok(),
            started: Instant::now(),
            stage: 0,
        });
        if let Ok(name) = std::env::var("MQTT_MANAGER_PROFILE") {
            if let Some(i) = config.profiles.iter().position(|p| p.name == name || p.host == name) {
                config.selected = i;
            }
        }
        let budget = config.memory_mb << 20;
        let mut app = Self {
            config,
            backend,
            inbox,
            spare: Vec::new(),
            status: Status::Disconnected,
            tree: TopicTree::new(budget),
            dropped: 0,
            rate: Rate::default(),
            timings: Timings::default(),
            filter: String::new(),
            rows: Vec::new(),
            rows_key: None,
            scroll_to: None,
            selected: None,
            history_sel: None,
            view: View::Auto,
            rendered: None,
            pub_topic: String::new(),
            pub_payload: String::new(),
            pub_qos: 0,
            pub_retain: false,
            sent: Vec::new(),
            show_profiles: false,
            edit: 0,
            notice: None,
            connection: String::new(),
            screenshot,
        };
        if app.screenshot.is_some() {
            app.connect();
        }
        app
    }

    fn profile(&self) -> &Profile {
        &self.config.profiles[self.config.selected.min(self.config.profiles.len() - 1)]
    }

    fn clear(&mut self) {
        self.tree.budget = self.config.memory_mb << 20;
        self.tree.clear();
        self.selected = None;
        self.history_sel = None;
        self.rendered = None;
        self.rows_key = None;
        self.rate = Rate::default();
    }

    fn connect(&mut self) {
        self.clear();
        self.dropped = 0;
        let profile = self.profile().clone();
        self.connection = if profile.is_mock() {
            format!("{} · Filter {}", profile.host.trim(), profile.filters().join(" "))
        } else {
            format!(
                "{}{}:{} · Sub-QoS {} · Filter {}",
                if profile.tls { "mqtts://" } else { "mqtt://" },
                profile.host.trim(),
                profile.port,
                profile.qos,
                profile.filters().join(" ")
            )
        };
        self.backend.connect(&profile);
        self.status = Status::Connecting;
        if self.screenshot.is_none() {
            self.save_config();
        }
    }

    fn disconnect(&mut self) {
        self.backend.disconnect();
        self.status = Status::Disconnected;
    }

    fn save_config(&mut self) {
        self.config.sanitize();
        self.tree.budget = self.config.memory_mb << 20;
        self.notice = self.config.save().err().map(|e| format!("Konfiguration nicht gespeichert: {e}"));
    }

    fn select(&mut self, id: NodeId) {
        if self.selected != Some(id) {
            self.selected = Some(id);
            self.history_sel = None;
        }
    }

    /// Takes everything the network side collected since the last frame.
    fn ingest(&mut self) {
        let start = Instant::now();
        let mut batch = std::mem::take(&mut self.spare);
        let status = {
            let mut inbox = self.inbox.lock().expect("inbox");
            std::mem::swap(&mut inbox.messages, &mut batch);
            self.dropped = inbox.dropped;
            inbox.status.take()
        };
        if let Some(s) = status {
            self.status = s;
        }
        let limit = self.config.history_limit;
        let n = batch.len();
        for m in batch.drain(..) {
            self.tree.insert(&m.topic, m.payload, m.qos, m.retain, m.time_ms, start, limit);
        }
        self.spare = batch;
        if n > 0 || self.timings.batch > 0 {
            self.timings.ingest = start.elapsed();
            self.timings.batch = n;
        }
        self.rate.push(start, self.tree.messages);
    }

    fn publish(&mut self) {
        let topic = self.pub_topic.trim().to_owned();
        let sent = self.backend.publish(
            topic.clone(),
            self.pub_payload.clone().into_bytes(),
            self.pub_qos,
            self.pub_retain,
        );
        if !sent {
            self.notice = Some("Nicht gesendet: keine Verbindung.".into());
            return;
        }
        self.notice = None;
        self.sent.retain(|s| !(s.topic == topic && s.payload == self.pub_payload));
        self.sent.insert(
            0,
            Sent { topic, payload: self.pub_payload.clone(), qos: self.pub_qos, retain: self.pub_retain },
        );
        self.sent.truncate(15);
    }

    fn top_bar(&mut self, ui: &mut Ui) {
        ui.horizontal(|ui| {
            let active = self.status != Status::Disconnected;
            let name = self.profile().name.clone();
            ui.add_enabled_ui(!active, |ui| {
                egui::ComboBox::from_id_salt("profile").selected_text(name).show_ui(ui, |ui| {
                    for (i, p) in self.config.profiles.iter().enumerate() {
                        ui.selectable_value(&mut self.config.selected, i, p.name.as_str());
                    }
                });
            });
            if active {
                if ui.button("Trennen").clicked() {
                    self.disconnect();
                }
            } else if ui.button("Verbinden").clicked() {
                self.connect();
            }

            let (text, color) = match &self.status {
                Status::Disconnected => ("getrennt".to_owned(), ui.visuals().weak_text_color()),
                Status::Connecting => ("verbinde …".to_owned(), Color32::from_rgb(210, 160, 30)),
                Status::Connected => ("verbunden".to_owned(), FRESH),
                Status::Error(e) => (format!("Fehler: {e}"), ui.visuals().error_fg_color),
            };
            ui.label(RichText::new(text).color(color));
            if active {
                ui.label(RichText::new(&self.connection).monospace().weak());
            }
            if let Some(n) = &self.notice {
                let warn = ui.visuals().warn_fg_color;
                ui.label(RichText::new(n).color(warn));
            }

            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui.button("Profile …").clicked() {
                    self.edit = self.config.selected;
                    self.show_profiles = true;
                }
                if ui.button("Leeren").on_hover_text("Baum und Verlauf leeren").clicked() {
                    self.clear();
                }
            });
        });
    }

    fn status_bar(&self, ui: &mut Ui) {
        ui.horizontal(|ui| {
            let t = &self.tree;
            let mut parts = vec![
                format!("{} Topics", t.topics),
                format!("{} Knoten", t.node_count()),
                format!("{} Nachrichten", t.messages),
                format!("{:.0} msg/s", self.rate.per_second()),
                format!("Speicher {} / {}", fmt_bytes(t.bytes), fmt_bytes(t.budget)),
            ];
            if self.dropped > 0 {
                parts.push(format!("{} verworfen (UI zu langsam)", self.dropped));
            }
            ui.label(RichText::new(parts.join("  ·  ")).monospace().small());
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                ui.label(
                    RichText::new(format!(
                        "Frame {:.1} ms · Ingest {} msg in {:.2} ms",
                        self.timings.frame.as_secs_f64() * 1000.0,
                        self.timings.batch,
                        self.timings.ingest.as_secs_f64() * 1000.0
                    ))
                    .monospace()
                    .small()
                    .weak(),
                );
            });
        });
    }

    fn refresh_rows(&mut self) {
        let filter = self.filter.trim();
        // In filter mode new messages on new topics can add rows; in tree mode
        // only structural changes (new nodes, expand/collapse) can.
        let key = (self.tree.structure, if filter.is_empty() { 0 } else { self.tree.topics }, filter.to_owned());
        if self.rows_key.as_ref() != Some(&key) {
            if filter.is_empty() {
                self.tree.visible_rows(&mut self.rows);
            } else {
                self.tree.matching(filter, &mut self.rows);
            }
            self.rows_key = Some(key);
        }
    }

    /// Arrow keys: up/down move, left/right collapse/expand.
    fn tree_keys(&mut self, ctx: &egui::Context) {
        if ctx.wants_keyboard_input() || self.rows.is_empty() {
            return;
        }
        let (up, down, left, right) = ctx.input(|i| {
            (
                i.key_pressed(Key::ArrowUp),
                i.key_pressed(Key::ArrowDown),
                i.key_pressed(Key::ArrowLeft),
                i.key_pressed(Key::ArrowRight),
            )
        });
        if !(up || down || left || right) {
            return;
        }
        let pos = self.selected.and_then(|s| self.rows.iter().position(|&r| r == s));
        let flat = !self.filter.trim().is_empty();
        match pos {
            None => {
                self.select(self.rows[0]);
                self.scroll_to = Some(0);
            }
            Some(p) => {
                let id = self.rows[p];
                let node = self.tree.node(id);
                if up && p > 0 {
                    self.select(self.rows[p - 1]);
                    self.scroll_to = Some(p - 1);
                } else if down && p + 1 < self.rows.len() {
                    self.select(self.rows[p + 1]);
                    self.scroll_to = Some(p + 1);
                } else if !flat && right && !node.children.is_empty() && !node.expanded {
                    self.tree.toggle(id);
                } else if !flat && left {
                    if node.expanded {
                        self.tree.toggle(id);
                    } else if node.depth > 1 {
                        let parent = node.parent;
                        self.select(parent);
                        self.rows_key = None;
                        self.refresh_rows();
                        self.scroll_to = self.rows.iter().position(|&r| r == parent);
                    }
                }
            }
        }
    }

    fn tree_panel(&mut self, ui: &mut Ui) {
        ui.horizontal(|ui| {
            ui.add(
                egui::TextEdit::singleline(&mut self.filter)
                    .hint_text("Topics filtern …")
                    .desired_width(ui.available_width() - 90.0),
            );
            if ui.small_button("+").on_hover_text("Alle aufklappen").clicked() {
                self.tree.set_expanded_all(true);
            }
            if ui.small_button("−").on_hover_text("Alle zuklappen").clicked() {
                self.tree.set_expanded_all(false);
            }
        });
        ui.separator();
        self.refresh_rows();
        self.tree_keys(ui.ctx());
        self.refresh_rows();

        if self.rows.is_empty() {
            let text = if self.tree.node_count() == 0 { "Noch keine Nachrichten." } else { "Kein Topic passt." };
            ui.label(RichText::new(text).weak());
            return;
        }

        let flat = !self.filter.trim().is_empty();
        let row_h = ui.spacing().interact_size.y;
        let icon_w = ui.spacing().icon_width;
        let indent = ui.spacing().indent;
        let now = Instant::now();
        let mut flashing = false;
        let mut toggle = None;
        let mut picked = None;

        let mut area = egui::ScrollArea::both().id_salt("tree").auto_shrink([false, false]);
        if let Some(i) = self.scroll_to.take() {
            let step = row_h + ui.spacing().item_spacing.y;
            area = area.vertical_scroll_offset((i as f32 * step - 3.0 * step).max(0.0));
        }
        // Only the rows on screen are laid out.
        area.show_rows(ui, row_h, self.rows.len(), |ui, range| {
            for &id in &self.rows[range] {
                let node = self.tree.node(id);
                let fresh = node.touched.is_some_and(|t| now.duration_since(t) < FLASH);
                let has_children = !node.children.is_empty();
                let expanded = node.expanded;
                let depth = node.depth;
                let count = if has_children { node.total } else { node.count };
                let has_messages = node.count > 0;
                let label = if flat { node.path.to_string() } else { node.name.to_string() };
                flashing |= fresh;

                ui.horizontal(|ui| {
                    if !flat {
                        ui.add_space(indent * depth.saturating_sub(1) as f32);
                        if has_children {
                            let (_, resp) = ui.allocate_exact_size(egui::vec2(icon_w, row_h), Sense::click());
                            egui::collapsing_header::paint_default_icon(ui, if expanded { 1.0 } else { 0.0 }, &resp);
                            if resp.clicked() {
                                toggle = Some(id);
                            }
                        } else {
                            ui.add_space(icon_w);
                        }
                    }
                    let mut text = RichText::new(if label.is_empty() { "(leer)" } else { label.as_str() });
                    if has_messages {
                        text = text.strong();
                    }
                    if fresh {
                        text = text.color(FRESH);
                    }
                    let resp = ui.selectable_label(self.selected == Some(id), text);
                    if resp.clicked() {
                        picked = Some(id);
                    }
                    if resp.double_clicked() && has_children {
                        toggle = Some(id);
                    }
                    ui.label(RichText::new(count.to_string()).small().weak());
                    if has_messages {
                        let preview = self.tree.preview(id, 48);
                        ui.label(RichText::new(preview).monospace().weak());
                    }
                });
            }
        });
        if let Some(id) = toggle {
            self.tree.toggle(id);
        }
        if let Some(id) = picked {
            self.select(id);
            if flat {
                self.tree.reveal(id);
            }
        }
        if flashing {
            ui.ctx().request_repaint_after(Duration::from_millis(200));
        }
    }

    fn details_panel(&mut self, ui: &mut Ui) {
        let Some(id) = self.selected else {
            ui.centered_and_justified(|ui| {
                ui.label(RichText::new("Links ein Topic auswählen (Pfeiltasten gehen auch).").weak())
            });
            return;
        };
        let path = self.tree.node(id).path.to_string();
        ui.horizontal(|ui| {
            ui.heading(RichText::new(&path).monospace());
            if ui.small_button("Kopieren").clicked() {
                ui.output_mut(|o| o.copied_text = path.clone());
            }
            if ui.small_button("Zum Senden").on_hover_text("Topic ins Sendefeld übernehmen").clicked() {
                self.pub_topic = path.clone();
            }
        });

        let node = self.tree.node(id);
        let Some(newest) = node.last() else {
            ui.label(format!(
                "Keine eigenen Nachrichten · {} Nachrichten in {} direkten Unter-Topics",
                node.total,
                node.children.len()
            ));
            return;
        };
        let msg = self.history_sel.and_then(|s| node.entry(s)).unwrap_or(newest);

        // Topic numbers
        let stored: usize = node.history.iter().map(|e| e.payload.len()).sum();
        let since = now_ms() - TOPIC_RATE_WINDOW_MS;
        let recent = node.history.len() - node.history.partition_point(|e| e.time_ms < since);
        let first = node.history.front().map(|e| e.time_ms).unwrap_or(0);
        ui.label(
            RichText::new(format!(
                "{} empfangen · {} gespeichert ({} Payload) · {:.1} msg/s (10 s) · ältester {}",
                node.count,
                node.history.len(),
                fmt_bytes(stored),
                recent as f64 * 1000.0 / TOPIC_RATE_WINDOW_MS as f64,
                fmt_time(first, "%H:%M:%S"),
            ))
            .monospace()
            .small()
            .weak(),
        );

        ui.horizontal(|ui| {
            for (v, name) in [(View::Auto, "Auto"), (View::Text, "Text"), (View::Json, "JSON"), (View::Hex, "Hex")] {
                ui.radio_value(&mut self.view, v, name);
            }
            ui.separator();
            let live = self.history_sel.is_none();
            if ui.selectable_label(live, "Live").on_hover_text("Immer die neueste Nachricht zeigen").clicked() {
                self.history_sel = None;
            }
        });

        // Selected message numbers
        let prev = node.history.binary_search_by_key(&msg.seq, |e| e.seq).ok().and_then(|i| i.checked_sub(1));
        let delta = prev.map(|i| fmt_delta(msg.time_ms - node.history[i].time_ms)).unwrap_or_else(|| "–".into());
        let kind = match std::str::from_utf8(&msg.payload) {
            Ok(s) if serde_json::from_str::<serde::de::IgnoredAny>(s).is_ok() && !msg.payload.is_empty() => "JSON",
            Ok(_) => "UTF-8",
            Err(_) => "binär",
        };
        ui.label(
            RichText::new(format!(
                "#{}  {}  Δ {}  ·  QoS {}  ·  {}  ·  {} B  ·  {}",
                msg.seq,
                fmt_time(msg.time_ms, "%Y-%m-%d %H:%M:%S%.3f"),
                delta,
                msg.qos,
                if msg.retain { "retain" } else { "no retain" },
                msg.payload.len(),
                kind,
            ))
            .monospace()
            .small(),
        );

        if self.rendered.as_ref().map(|(s, v, _)| (*s, *v)) != Some((msg.seq, self.view)) {
            self.rendered = Some((msg.seq, self.view, payload::render(&msg.payload, self.view)));
        }
        let text = self.rendered.as_ref().map(|r| r.2.as_str()).unwrap_or_default();
        let max_h = ui.available_height() * 0.45;
        egui::ScrollArea::vertical().id_salt("payload").max_height(max_h).auto_shrink([false, true]).show(ui, |ui| {
            let mut s = text;
            ui.add(egui::TextEdit::multiline(&mut s).code_editor().desired_width(f32::INFINITY));
        });

        ui.separator();
        ui.label(
            RichText::new(format!(
                "{:>8}  {:<12}  {:>9}  Q R  {:>7}  Payload",
                "seq", "Zeit", "Δ", "Bytes"
            ))
            .monospace()
            .weak(),
        );
        let n = node.history.len();
        let row_h = ui.spacing().interact_size.y;
        let mut clicked = None;
        egui::ScrollArea::vertical().id_salt("history").auto_shrink([false, false]).show_rows(ui, row_h, n, |ui, range| {
            for i in range {
                let idx = n - 1 - i; // newest first
                let m = &node.history[idx];
                let delta = if idx > 0 { fmt_delta(m.time_ms - node.history[idx - 1].time_ms) } else { String::new() };
                let line = format!(
                    "{:>8}  {:<12}  {:>9}  {} {}  {:>7}  {}",
                    m.seq,
                    fmt_time(m.time_ms, "%H:%M:%S%.3f"),
                    delta,
                    m.qos,
                    if m.retain { "R" } else { "·" },
                    m.payload.len(),
                    payload::preview(&m.payload, 160)
                );
                if ui.selectable_label(m.seq == msg.seq, RichText::new(line).monospace()).clicked() {
                    clicked = Some(m.seq);
                }
            }
        });
        if let Some(seq) = clicked {
            self.history_sel = Some(seq);
        }
    }

    fn send_panel(&mut self, ui: &mut Ui) {
        ui.add_space(6.0);
        ui.horizontal(|ui| {
            ui.label(RichText::new("Senden").strong());
            ui.add(
                egui::TextEdit::singleline(&mut self.pub_topic)
                    .hint_text("Topic, z. B. home/kitchen/light/set")
                    .code_editor()
                    .desired_width(f32::INFINITY),
            );
        });
        ui.add(
            egui::TextEdit::multiline(&mut self.pub_payload)
                .hint_text("Payload")
                .code_editor()
                .desired_rows(4)
                .desired_width(f32::INFINITY),
        );
        ui.horizontal(|ui| {
            egui::ComboBox::from_id_salt("qos").selected_text(format!("QoS {}", self.pub_qos)).show_ui(ui, |ui| {
                for q in 0..=2u8 {
                    ui.selectable_value(&mut self.pub_qos, q, format!("QoS {q}"));
                }
            });
            ui.checkbox(&mut self.pub_retain, "Retain");
            let topic = self.pub_topic.trim();
            let topic_ok = !topic.is_empty() && !topic.contains(['+', '#']);
            let can = topic_ok && self.status == Status::Connected;
            let hint = if !topic_ok {
                "Topic fehlt oder enthält + / #"
            } else if !can {
                "Nicht verbunden"
            } else {
                "Nachricht senden (Strg+Enter)"
            };
            let shortcut = ui.input(|i| i.modifiers.command && i.key_pressed(Key::Enter));
            let resp = ui.add_enabled(can, egui::Button::new("Senden")).on_hover_text(hint).on_disabled_hover_text(hint);
            if can && (resp.clicked() || shortcut) {
                self.publish();
            }
            ui.label(RichText::new(format!("{} B", self.pub_payload.len())).monospace().small().weak());
            if let Some(w) = payload::json_warning(&self.pub_payload) {
                let warn = ui.visuals().warn_fg_color;
                ui.label(RichText::new(w).color(warn));
            }
            if !self.sent.is_empty() {
                let mut pick = None;
                egui::ComboBox::from_id_salt("sent").selected_text("Zuletzt gesendet").show_ui(ui, |ui| {
                    for (i, s) in self.sent.iter().enumerate() {
                        let label = format!(
                            "{}  Q{}{}  {}",
                            s.topic,
                            s.qos,
                            if s.retain { " R" } else { "" },
                            payload::preview(s.payload.as_bytes(), 40)
                        );
                        if ui.selectable_label(false, RichText::new(label).monospace()).clicked() {
                            pick = Some(i);
                        }
                    }
                });
                if let Some(i) = pick {
                    let s = &self.sent[i];
                    self.pub_topic = s.topic.clone();
                    self.pub_payload = s.payload.clone();
                    self.pub_qos = s.qos;
                    self.pub_retain = s.retain;
                }
            }
        });
        ui.add_space(4.0);
    }

    fn profiles_window(&mut self, ctx: &egui::Context) {
        let mut open = self.show_profiles;
        let mut save = false;
        egui::Window::new("Verbindungsprofile")
            .open(&mut open)
            .resizable(false)
            .collapsible(false)
            .show(ctx, |ui| {
                ui.horizontal_wrapped(|ui| {
                    for (i, p) in self.config.profiles.iter().enumerate() {
                        if ui.selectable_label(self.edit == i, p.name.as_str()).clicked() {
                            self.edit = i;
                        }
                    }
                    ui.separator();
                    if ui.small_button("Neu").clicked() {
                        self.config.profiles.push(Profile { name: "Neues Profil".into(), ..Profile::default() });
                        self.edit = self.config.profiles.len() - 1;
                    }
                    let can_delete = self.config.profiles.len() > 1;
                    if ui.add_enabled(can_delete, egui::Button::new("Löschen").small()).clicked() {
                        self.config.profiles.remove(self.edit);
                        self.edit = self.edit.min(self.config.profiles.len() - 1);
                        if self.config.selected >= self.config.profiles.len() {
                            self.config.selected = self.config.profiles.len() - 1;
                        }
                    }
                });
                ui.separator();
                self.edit = self.edit.min(self.config.profiles.len() - 1);
                let p = &mut self.config.profiles[self.edit];
                let field = 320.0;
                egui::Grid::new("profile_form").num_columns(2).spacing([10.0, 6.0]).show(ui, |ui| {
                    ui.label("Name");
                    ui.add(egui::TextEdit::singleline(&mut p.name).desired_width(field));
                    ui.end_row();
                    ui.label("Host");
                    ui.add(egui::TextEdit::singleline(&mut p.host).hint_text("broker.local, mock, mock-stress").desired_width(field));
                    ui.end_row();
                    ui.label("Port");
                    ui.add(egui::DragValue::new(&mut p.port));
                    ui.end_row();
                    ui.label("TLS");
                    ui.checkbox(&mut p.tls, "rustls, System-Zertifikate (meist Port 8883)");
                    ui.end_row();
                    ui.label("Benutzer");
                    ui.add(egui::TextEdit::singleline(&mut p.username).desired_width(field));
                    ui.end_row();
                    ui.label("Passwort");
                    ui.add(egui::TextEdit::singleline(&mut p.password).password(true).desired_width(field));
                    ui.end_row();
                    ui.label("Client-ID");
                    ui.add(egui::TextEdit::singleline(&mut p.client_id).hint_text("leer = mqtt-manager-<zufall>").desired_width(field));
                    ui.end_row();
                    ui.label("Filter");
                    ui.add(egui::TextEdit::singleline(&mut p.topics).hint_text("#  oder  home/#, zigbee2mqtt/+").desired_width(field));
                    ui.end_row();
                    ui.label("Sub-QoS");
                    egui::ComboBox::from_id_salt("sub_qos").width(field).selected_text(p.qos.to_string()).show_ui(ui, |ui| {
                        ui.selectable_value(&mut p.qos, 0, "0 – am schnellsten, QoS-Anzeige immer 0");
                        ui.selectable_value(&mut p.qos, 1, "1 – zeigt QoS 0/1, ein PUBACK pro Nachricht");
                        ui.selectable_value(&mut p.qos, 2, "2 – zeigt echte QoS, vier Pakete pro Nachricht");
                    });
                    ui.end_row();
                });
                ui.add_space(4.0);
                ui.label(RichText::new("„mock“: Beispieldaten · „mock-stress“: ~20.000 msg/s auf 5.000 Topics").small().weak());
                ui.label(RichText::new("Passwort steht im Klartext in config.toml. Gilt ab dem nächsten Verbinden.").small().weak());
                ui.separator();
                egui::Grid::new("limits").num_columns(2).spacing([10.0, 6.0]).show(ui, |ui| {
                    ui.label("Verlauf je Topic");
                    ui.add(egui::DragValue::new(&mut self.config.history_limit).speed(10).suffix(" Nachrichten"));
                    ui.end_row();
                    ui.label("Speicher gesamt");
                    ui.add(egui::DragValue::new(&mut self.config.memory_mb).speed(8).suffix(" MiB"));
                    ui.end_row();
                });
                ui.label(
                    RichText::new("Bei vollem Speicher fallen die ältesten Nachrichten aller Topics weg, der letzte Wert bleibt.")
                        .small()
                        .weak(),
                );
                ui.add_space(4.0);
                if ui.button("Speichern").clicked() {
                    save = true;
                }
            });
        if (save || (self.show_profiles && !open)) && self.screenshot.is_none() {
            self.save_config();
        }
        self.show_profiles = open;
    }

    fn drive_screenshot(&mut self, ctx: &egui::Context) {
        let Some(shot) = &mut self.screenshot else { return };
        let elapsed = shot.started.elapsed();
        if shot.stage == 0 && elapsed > Duration::from_millis(2500) {
            shot.stage = 1;
            let select = shot.select.clone();
            self.show_profiles = shot.profiles;
            self.tree.set_expanded_all(true);
            if let Some(id) = select.and_then(|t| self.tree.get(&t)) {
                self.select(id);
            }
        } else if shot.stage == 1 && elapsed > Duration::from_millis(4000) {
            shot.stage = 2;
            ctx.send_viewport_cmd(egui::ViewportCommand::Screenshot);
        }
        let image = ctx.input(|i| {
            i.raw.events.iter().find_map(|e| match e {
                egui::Event::Screenshot { image, .. } => Some(image.clone()),
                _ => None,
            })
        });
        if let (Some(image), Some(shot)) = (image, &self.screenshot) {
            let [w, h] = image.size;
            let mut out = format!("P6\n{w} {h}\n255\n").into_bytes();
            for p in &image.pixels {
                out.extend_from_slice(&[p.r(), p.g(), p.b()]);
            }
            if let Err(e) = std::fs::write(&shot.path, out) {
                eprintln!("screenshot: {e}");
            }
            ctx.send_viewport_cmd(egui::ViewportCommand::Close);
        }
        ctx.request_repaint_after(Duration::from_millis(100));
    }
}

impl eframe::App for App {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        let start = Instant::now();
        self.ingest();
        self.drive_screenshot(ctx);
        egui::TopBottomPanel::top("top").show(ctx, |ui| {
            ui.add_space(4.0);
            self.top_bar(ui);
            ui.add_space(4.0);
        });
        egui::TopBottomPanel::bottom("status").show(ctx, |ui| self.status_bar(ui));
        egui::SidePanel::left("tree")
            .resizable(true)
            .default_width(460.0)
            .width_range(220.0..=900.0)
            .show(ctx, |ui| self.tree_panel(ui));
        egui::CentralPanel::default().show(ctx, |ui| {
            egui::TopBottomPanel::bottom("send").show_inside(ui, |ui| self.send_panel(ui));
            self.details_panel(ui);
        });
        if self.show_profiles {
            self.profiles_window(ctx);
        }
        // Keep the msg/s figure moving while connected.
        if self.status == Status::Connected {
            ctx.request_repaint_after(Duration::from_millis(500));
        }
        self.timings.frame = start.elapsed();
    }
}
