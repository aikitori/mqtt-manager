//! The window: connection bar, topic tree, topic details with history, publish form.

use std::sync::mpsc::Receiver;
use std::time::{Duration, Instant};

use eframe::egui::{self, Color32, RichText, Ui};

use crate::config::{Config, Profile};
use crate::mqtt::{AppEvent, Backend, Status};
use crate::payload::{self, View};
use crate::tree::{Node, TopicTree};

/// How long a node stays highlighted after a new message.
const FLASH: Duration = Duration::from_millis(1200);
const MAX_EVENTS_PER_FRAME: usize = 20_000;
const FRESH: Color32 = Color32::from_rgb(60, 180, 100);

struct Sent {
    topic: String,
    payload: String,
    qos: u8,
    retain: bool,
}

pub struct App {
    config: Config,
    backend: Backend,
    events: Receiver<(u64, AppEvent)>,
    status: Status,
    tree: TopicTree,
    filter: String,
    selected: Option<String>,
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
}

impl App {
    pub fn new(cc: &eframe::CreationContext<'_>) -> Self {
        let (backend, events) = Backend::new(cc.egui_ctx.clone());
        Self {
            config: Config::load(),
            backend,
            events,
            status: Status::Disconnected,
            tree: TopicTree::default(),
            filter: String::new(),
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
        }
    }

    fn profile(&self) -> &Profile {
        &self.config.profiles[self.config.selected.min(self.config.profiles.len() - 1)]
    }

    fn clear(&mut self) {
        self.tree.clear();
        self.selected = None;
        self.history_sel = None;
        self.rendered = None;
    }

    fn connect(&mut self) {
        self.clear();
        let profile = self.profile().clone();
        self.backend.connect(&profile);
        self.status = Status::Connecting;
        self.save_config();
    }

    fn disconnect(&mut self) {
        self.backend.disconnect();
        self.status = Status::Disconnected;
    }

    fn save_config(&mut self) {
        self.config.sanitize();
        self.notice = self.config.save().err().map(|e| format!("Konfiguration nicht gespeichert: {e}"));
    }

    fn drain_events(&mut self, ctx: &egui::Context) {
        let generation = self.backend.generation();
        let limit = self.config.history_limit;
        for _ in 0..MAX_EVENTS_PER_FRAME {
            match self.events.try_recv() {
                Ok((g, event)) if g == generation => match event {
                    AppEvent::Status(s) => self.status = s,
                    AppEvent::Message(m) => self.tree.insert(m, limit),
                },
                Ok(_) => {}
                Err(_) => return,
            }
        }
        // More waiting: keep the UI responsive and continue next frame.
        ctx.request_repaint();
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
            ui.separator();
            ui.label(format!("{} Topics · {} Nachrichten", self.tree.topics, self.tree.messages));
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

    fn tree_panel(&mut self, ui: &mut Ui) {
        ui.add(
            egui::TextEdit::singleline(&mut self.filter)
                .hint_text("Topics filtern …")
                .desired_width(f32::INFINITY),
        );
        ui.separator();
        let before = self.selected.clone();
        let filter = self.filter.trim().to_lowercase();
        let now = Instant::now();
        let mut flashing = false;
        egui::ScrollArea::both().id_salt("tree").auto_shrink([false, false]).show(ui, |ui| {
            if self.tree.root.children.is_empty() {
                ui.label(RichText::new("Noch keine Nachrichten.").weak());
            } else if filter.is_empty() {
                for (seg, child) in &self.tree.root.children {
                    node_ui(ui, seg, child, None, &mut self.selected, now, &mut flashing);
                }
            } else {
                // Filtering shows a flat list of matching topics.
                for (path, node) in self.tree.topics() {
                    if path.to_lowercase().contains(&filter) {
                        ui.horizontal(|ui| row(ui, &path, &path, node, &mut self.selected, now, &mut flashing));
                    }
                }
            }
        });
        if flashing {
            ui.ctx().request_repaint_after(Duration::from_millis(200));
        }
        if self.selected != before {
            self.history_sel = None;
        }
    }

    fn details_panel(&mut self, ui: &mut Ui) {
        let Some(topic) = self.selected.clone() else {
            ui.centered_and_justified(|ui| ui.label(RichText::new("Links ein Topic auswählen.").weak()));
            return;
        };
        ui.horizontal(|ui| {
            ui.heading(RichText::new(&topic).monospace());
            if ui.small_button("Kopieren").clicked() {
                ui.output_mut(|o| o.copied_text = topic.clone());
            }
            if ui.small_button("Zum Senden").on_hover_text("Topic ins Sendefeld übernehmen").clicked() {
                self.pub_topic = topic.clone();
            }
        });
        let Some(node) = self.tree.get(&topic) else {
            ui.label("Topic nicht mehr vorhanden.");
            return;
        };
        let Some(newest) = node.last() else {
            ui.label(format!("Keine eigenen Nachrichten, {} in Unter-Topics.", node.total));
            return;
        };
        let msg = self
            .history_sel
            .and_then(|s| node.history.iter().find(|m| m.seq == s))
            .unwrap_or(newest);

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
        ui.label(
            RichText::new(format!(
                "{}  ·  QoS {}  ·  {}  ·  {} Bytes",
                msg.time.format("%d.%m.%Y %H:%M:%S%.3f"),
                msg.qos,
                if msg.retain { "retained" } else { "nicht retained" },
                msg.payload.len()
            ))
            .weak(),
        );

        if self.rendered.as_ref().map(|(s, v, _)| (*s, *v)) != Some((msg.seq, self.view)) {
            self.rendered = Some((msg.seq, self.view, payload::render(&msg.payload, self.view)));
        }
        let text = self.rendered.as_ref().map(|r| r.2.as_str()).unwrap_or_default();
        let max_h = ui.available_height() * 0.5;
        egui::ScrollArea::vertical().id_salt("payload").max_height(max_h).auto_shrink([false, true]).show(ui, |ui| {
            let mut s = text;
            ui.add(egui::TextEdit::multiline(&mut s).code_editor().desired_width(f32::INFINITY));
        });

        ui.separator();
        ui.label(
            RichText::new(format!(
                "Verlauf: {} gespeichert, {} empfangen (max. {})",
                node.history.len(),
                node.count,
                self.config.history_limit
            ))
            .strong(),
        );
        let n = node.history.len();
        let row_h = ui.spacing().interact_size.y;
        let mut clicked = None;
        egui::ScrollArea::vertical().id_salt("history").auto_shrink([false, false]).show_rows(ui, row_h, n, |ui, range| {
            for i in range {
                let m = &node.history[n - 1 - i]; // newest first
                let line = format!(
                    "{}  Q{} {}  {}",
                    m.time.format("%H:%M:%S%.3f"),
                    m.qos,
                    if m.retain { "R" } else { " " },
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
                    .desired_width(f32::INFINITY),
            );
        });
        ui.add(
            egui::TextEdit::multiline(&mut self.pub_payload)
                .hint_text("Inhalt")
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
                "Nachricht senden"
            };
            if ui.add_enabled(can, egui::Button::new("Senden")).on_disabled_hover_text(hint).clicked() {
                self.publish();
            }
            if let Some(w) = payload::json_warning(&self.pub_payload) {
                let warn = ui.visuals().warn_fg_color;
                ui.label(RichText::new(w).color(warn));
            }
            if !self.sent.is_empty() {
                let mut pick = None;
                egui::ComboBox::from_id_salt("sent").selected_text("Zuletzt gesendet").show_ui(ui, |ui| {
                    for (i, s) in self.sent.iter().enumerate() {
                        let label = format!("{}  {}", s.topic, payload::preview(s.payload.as_bytes(), 40));
                        if ui.selectable_label(false, label).clicked() {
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
            .resizable(true)
            .default_width(560.0)
            .show(ctx, |ui| {
                ui.horizontal_top(|ui| {
                    ui.vertical(|ui| {
                        ui.set_min_width(150.0);
                        for (i, p) in self.config.profiles.iter().enumerate() {
                            if ui.selectable_label(self.edit == i, p.name.as_str()).clicked() {
                                self.edit = i;
                            }
                        }
                        ui.separator();
                        if ui.button("Neu").clicked() {
                            self.config.profiles.push(Profile { name: "Neues Profil".into(), ..Profile::default() });
                            self.edit = self.config.profiles.len() - 1;
                        }
                        let can_delete = self.config.profiles.len() > 1;
                        if ui.add_enabled(can_delete, egui::Button::new("Löschen")).clicked() {
                            self.config.profiles.remove(self.edit);
                            self.edit = self.edit.min(self.config.profiles.len() - 1);
                            if self.config.selected >= self.config.profiles.len() {
                                self.config.selected = self.config.profiles.len() - 1;
                            }
                        }
                    });
                    ui.separator();
                    ui.vertical(|ui| {
                        self.edit = self.edit.min(self.config.profiles.len() - 1);
                        let p = &mut self.config.profiles[self.edit];
                        egui::Grid::new("profile_form").num_columns(2).spacing([10.0, 6.0]).show(ui, |ui| {
                            ui.label("Name");
                            ui.text_edit_singleline(&mut p.name);
                            ui.end_row();
                            ui.label("Host");
                            ui.add(egui::TextEdit::singleline(&mut p.host).hint_text("broker.local oder mock"));
                            ui.end_row();
                            ui.label("Port");
                            ui.add(egui::DragValue::new(&mut p.port));
                            ui.end_row();
                            ui.label("TLS");
                            ui.checkbox(&mut p.tls, "verschlüsselt (meist Port 8883)");
                            ui.end_row();
                            ui.label("Benutzer");
                            ui.text_edit_singleline(&mut p.username);
                            ui.end_row();
                            ui.label("Passwort");
                            ui.add(egui::TextEdit::singleline(&mut p.password).password(true));
                            ui.end_row();
                            ui.label("Client-ID");
                            ui.add(egui::TextEdit::singleline(&mut p.client_id).hint_text("leer = zufällig"));
                            ui.end_row();
                            ui.label("Abonnieren");
                            ui.add(egui::TextEdit::singleline(&mut p.topics).hint_text("#  oder  home/#, zigbee2mqtt/#"));
                            ui.end_row();
                        });
                        ui.add_space(6.0);
                        ui.label(RichText::new("Host „mock“ startet einen eingebauten Test-Broker mit Beispieldaten.").small().weak());
                        ui.label(RichText::new("Das Passwort steht im Klartext in der Konfigurationsdatei.").small().weak());
                        ui.label(RichText::new("Änderungen gelten beim nächsten Verbinden.").small().weak());
                    });
                });
                ui.separator();
                ui.horizontal(|ui| {
                    ui.label("Verlauf je Topic");
                    ui.add(egui::DragValue::new(&mut self.config.history_limit).speed(10));
                    ui.label("Nachrichten");
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.button("Speichern").clicked() {
                            save = true;
                        }
                    });
                });
            });
        if save || (self.show_profiles && !open) {
            self.save_config();
        }
        self.show_profiles = open;
    }
}

fn node_ui(
    ui: &mut Ui,
    seg: &str,
    node: &Node,
    parent: Option<&str>,
    selected: &mut Option<String>,
    now: Instant,
    flashing: &mut bool,
) {
    let path = match parent {
        Some(p) => format!("{p}/{seg}"),
        None => seg.to_owned(),
    };
    if node.children.is_empty() {
        ui.horizontal(|ui| {
            ui.add_space(ui.spacing().icon_width + ui.spacing().item_spacing.x);
            row(ui, seg, &path, node, selected, now, flashing);
        });
    } else {
        let id = ui.make_persistent_id(("topic", &path));
        egui::collapsing_header::CollapsingState::load_with_default_open(ui.ctx(), id, false)
            .show_header(ui, |ui| row(ui, seg, &path, node, selected, now, flashing))
            .body(|ui| {
                for (s, child) in &node.children {
                    node_ui(ui, s, child, Some(&path), selected, now, flashing);
                }
            });
    }
}

/// One line of the tree: name, message count, preview of the last value.
fn row(
    ui: &mut Ui,
    label: &str,
    path: &str,
    node: &Node,
    selected: &mut Option<String>,
    now: Instant,
    flashing: &mut bool,
) {
    let fresh = node.touched.is_some_and(|t| now.duration_since(t) < FLASH);
    if fresh {
        *flashing = true;
    }
    let mut text = RichText::new(if label.is_empty() { "(leer)" } else { label });
    if node.count > 0 {
        text = text.strong();
    }
    if fresh {
        text = text.color(FRESH);
    }
    let is_selected = selected.as_deref() == Some(path);
    if ui.selectable_label(is_selected, text).clicked() {
        *selected = Some(path.to_owned());
    }
    let count = if node.children.is_empty() { node.count } else { node.total };
    ui.label(RichText::new(count.to_string()).small().weak());
    if let Some(m) = node.last() {
        ui.label(RichText::new(payload::preview(&m.payload, 48)).monospace().weak());
    }
}

impl eframe::App for App {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.drain_events(ctx);
        egui::TopBottomPanel::top("top").show(ctx, |ui| {
            ui.add_space(4.0);
            self.top_bar(ui);
            ui.add_space(4.0);
        });
        egui::SidePanel::left("tree")
            .resizable(true)
            .default_width(440.0)
            .width_range(220.0..=900.0)
            .show(ctx, |ui| self.tree_panel(ui));
        egui::CentralPanel::default().show(ctx, |ui| {
            egui::TopBottomPanel::bottom("send").show_inside(ui, |ui| self.send_panel(ui));
            self.details_panel(ui);
        });
        if self.show_profiles {
            self.profiles_window(ctx);
        }
    }
}
