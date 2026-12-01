//! The window: connection bar, virtualized topic tree, topic details with
//! history, publish form, status bar with runtime numbers.

use std::time::{Duration, Instant};

use eframe::egui::{self, Color32, Key, RichText, Sense, Ui};

use mqtt_manager::config::{Config, Profile};
use mqtt_manager::config::{Protocol, Template, Theme, UiFont};
use mqtt_manager::monitor::{fmt, Monitor};
use mqtt_manager::mqtt::{Props, RepeatSpec, Status, Wake, Waker};
use mqtt_manager::payload::{self, View};
use mqtt_manager::t;
use mqtt_manager::tree::NodeId;
use mqtt_manager::update::{self, SharedUpdate, UpdateState};

/// How long a node stays highlighted after a new message.
const FLASH: Duration = Duration::from_millis(1200);
const FRESH: Color32 = Color32::from_rgb(60, 180, 100);

struct Sent {
    topic: String,
    payload: String,
    qos: u8,
    retain: bool,
    props: PropsForm,
}

/// MQTT 5 publish properties as edited in the form.
#[derive(Clone, Default, PartialEq)]
struct PropsForm {
    content_type: String,
    response_topic: String,
    correlation: String,
    expiry: u32,
    /// One `key=value` per line.
    user: String,
}

impl PropsForm {
    fn to_props(&self) -> Option<Props> {
        let some = |s: &str| Some(s.trim().to_owned()).filter(|s| !s.is_empty());
        let props = Props {
            content_type: some(&self.content_type),
            response_topic: some(&self.response_topic),
            correlation_data: some(&self.correlation).map(String::into_bytes),
            message_expiry: (self.expiry > 0).then_some(self.expiry),
            user: self
                .user
                .lines()
                .filter_map(|l| l.split_once('='))
                .map(|(k, v)| (k.trim().to_owned(), v.trim().to_owned()))
                .filter(|(k, _)| !k.is_empty())
                .collect(),
            ..Props::default()
        };
        (!props.is_empty()).then_some(props)
    }
}

/// Timings of the last frame, shown in the status bar.
#[derive(Default)]
struct Timings {
    frame: Duration,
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

/// Chart lines: (field, [x, y] points).
type Series = Vec<(String, Vec<[f64; 2]>)>;

/// Everything that belongs to one connection.
struct Tab {
    /// Index into `config.profiles`.
    profile: usize,
    /// Unique per tab, keeps scroll positions apart.
    uid: u64,
    mon: Monitor,
    filter: String,
    rows: Vec<NodeId>,
    rows_key: Option<(u64, usize, String)>,
    scroll_to: Option<usize>,
    selected: Option<NodeId>,
    /// Serial of the selected node slot, to notice when the topic was evicted.
    selected_serial: u32,
    /// Message picked in the history; None follows the newest message.
    history_sel: Option<u64>,
    view: View,
    rendered: Option<(u64, View, String)>,
    pub_topic: String,
    pub_payload: String,
    pub_qos: u8,
    pub_retain: bool,
    pub_props: PropsForm,
    show_props: bool,
    sent: Vec<Sent>,
    notice: Option<String>,
    /// Filter field searches payloads (last values) instead of topic names.
    search_payload: bool,
    /// Subscription filters as edited in the connection bar.
    filters_edit: String,
    /// Why the last edited filters were rejected.
    filters_error: Option<String>,
    /// Retained topics waiting for a second click to be deleted.
    confirm_delete: Option<Vec<String>>,
    /// Fields shown in the chart window (several lines, one per field).
    chart_fields: Vec<String>,
    /// (topic, newest seq, field) -> points; rebuilt only when one of them changes.
    chart: Option<(NodeId, u64, Vec<String>, Series)>,
    /// (message seq, series inside a top-level JSON array payload).
    rows_chart: Option<(u64, Option<mqtt_manager::analysis::Rows>)>,
    /// (topic, field) the chart showed last frame: a different series fits the view again.
    chart_shown: Option<(NodeId, Vec<String>)>,
    /// The chart window is open (button, or a key clicked in the payload).
    chart_window: bool,
    show_repeat: bool,
    repeat_interval: u64,
    repeat_count: u64,
}

impl Tab {
    fn new(waker: Waker, config: &Config, profile: usize, uid: u64) -> Self {
        Self {
            profile,
            uid,
            mon: Monitor::new(waker, config.memory_mb << 20, config.history_limit),
            filter: String::new(),
            rows: Vec::new(),
            rows_key: None,
            scroll_to: None,
            selected: None,
            selected_serial: 0,
            history_sel: None,
            view: View::Auto,
            rendered: None,
            pub_topic: String::new(),
            pub_payload: String::new(),
            pub_qos: 0,
            pub_retain: false,
            pub_props: PropsForm::default(),
            show_props: false,
            sent: Vec::new(),
            notice: None,
            search_payload: false,
            filters_edit: String::new(),
            filters_error: None,
            confirm_delete: None,
            chart_fields: Vec::new(),
            chart: None,
            rows_chart: None,
            chart_shown: None,
            chart_window: false,
            show_repeat: false,
            repeat_interval: 1000,
            repeat_count: 10,
        }
    }
}

pub struct App {
    config: Config,
    waker: Waker,
    /// The active tab. Its slot in `tabs` holds an idle placeholder.
    tab: Tab,
    tabs: Vec<Tab>,
    active: usize,
    next_uid: u64,
    timings: Timings,
    show_profiles: bool,
    edit: usize,
    screenshot: Option<Screenshot>,
    update: SharedUpdate,
}

impl App {
    pub fn new(cc: &eframe::CreationContext<'_>) -> Self {
        let ctx = cc.egui_ctx.clone();
        let waker: Waker = std::sync::Arc::new(move |w: Wake| match w {
            Wake::Now => ctx.request_repaint(),
            // Coalesce: one repaint per ~30 ms batch, however many messages arrive.
            Wake::Soon => ctx.request_repaint_after(Duration::from_millis(30)),
        });
        let mut config = Config::load();
        mqtt_manager::i18n::init(&config.language);
        apply_font(&cc.egui_ctx, config.font);
        apply_theme(&cc.egui_ctx, config.theme);
        config.sanitize();
        cc.egui_ctx.set_zoom_factor(config.ui_scale);
        let screenshot = std::env::var("MQTT_MANAGER_SCREENSHOT").ok().map(|path| Screenshot {
            path,
            select: std::env::var("MQTT_MANAGER_SELECT").ok(),
            profiles: std::env::var("MQTT_MANAGER_PROFILES").is_ok(),
            started: Instant::now(),
            stage: 0,
        });
        // Restore the open tabs; MQTT_MANAGER_PROFILE (comma separated) overrides them.
        let mut open: Vec<usize> = config.tabs.iter().filter_map(|n| config.profile_index(n)).collect();
        let mut active = config.active_tab;
        if let Ok(names) = std::env::var("MQTT_MANAGER_PROFILE") {
            open = names
                .split(',')
                .filter_map(|n| config.profiles.iter().position(|p| p.name == n.trim() || p.host == n.trim()))
                .collect();
            active = 0;
        }
        if open.is_empty() {
            open.push(config.selected);
        }
        let active = active.min(open.len() - 1);
        config.selected = open[active];
        let tabs: Vec<Tab> =
            open.iter().enumerate().map(|(i, &profile)| Tab::new(waker.clone(), &config, profile, i as u64)).collect();
        let tab = Tab::new(waker.clone(), &config, open[active], active as u64);
        let mut app = Self {
            next_uid: tabs.len() as u64,
            config,
            waker,
            tab,
            tabs,
            active,
            timings: Timings::default(),
            show_profiles: false,
            edit: 0,
            screenshot,
            update: SharedUpdate::default(),
        };
        if app.config.check_updates && update::allowed_by_env() {
            app.check_updates(&cc.egui_ctx);
        }
        // Screenshots: MQTT_MANAGER_UPDATE_DEMO=0.9.0 shows the hint without a request.
        if let (Some(_), Ok(v)) = (&app.screenshot, std::env::var("MQTT_MANAGER_UPDATE_DEMO")) {
            let url = format!("https://github.com/aikitori/mqtt-manager/releases/tag/v{v}");
            *app.update.lock().expect("update state") = UpdateState::Available(update::Release { version: v, url });
        }
        // `app.tab` is the active tab; its twin in `tabs[active]` serves as the
        // idle placeholder until the next switch.
        if app.screenshot.is_some() {
            for i in 0..app.tabs.len() {
                app.switch_tab(i);
                app.connect();
            }
            app.switch_tab(0);
        }
        app
    }

    fn check_updates(&self, ctx: &egui::Context) {
        let ctx = ctx.clone();
        update::check_in_background(self.update.clone(), move || ctx.request_repaint());
    }

    fn switch_tab(&mut self, i: usize) {
        if i == self.active || i >= self.tabs.len() {
            return;
        }
        std::mem::swap(&mut self.tab, &mut self.tabs[self.active]);
        std::mem::swap(&mut self.tab, &mut self.tabs[i]);
        self.active = i;
    }

    fn new_tab(&mut self) {
        let tab = Tab::new(self.waker.clone(), &self.config, self.config.selected, self.next_uid);
        self.next_uid += 1;
        self.tabs.push(tab);
        let i = self.tabs.len() - 1;
        self.switch_tab(i);
        self.save_config();
    }

    fn close_tab(&mut self, i: usize) {
        if i == self.active {
            self.tab.mon.disconnect();
        } else {
            self.tabs[i].mon.disconnect();
        }
        if self.tabs.len() == 1 {
            // Keep one tab: replace it with a fresh one.
            self.tab = Tab::new(self.waker.clone(), &self.config, self.tab.profile, self.next_uid);
            self.next_uid += 1;
        } else if i == self.active {
            let next = if i + 1 < self.tabs.len() { i + 1 } else { i - 1 };
            self.switch_tab(next);
            self.tabs.remove(i);
            if self.active > i {
                self.active -= 1;
            }
        } else {
            self.tabs.remove(i);
            if self.active > i {
                self.active -= 1;
            }
        }
        self.save_config();
    }

    /// The tab at position `i`, whether active or not.
    fn tab_at(&self, i: usize) -> &Tab {
        if i == self.active {
            &self.tab
        } else {
            &self.tabs[i]
        }
    }

    fn tab_bar(&mut self, ui: &mut Ui) {
        let mut switch = None;
        let mut close = None;
        ui.horizontal(|ui| {
            for i in 0..self.tabs.len() {
                let tab = self.tab_at(i);
                let name = self.config.profiles.get(tab.profile).map_or("?", |p| p.name.as_str());
                let color = match tab.mon.status {
                    Status::Disconnected => ui.visuals().weak_text_color(),
                    Status::Connecting => Color32::from_rgb(210, 160, 30),
                    Status::Connected => FRESH,
                    Status::Error(_) => ui.visuals().error_fg_color,
                };
                let rate = tab.mon.rate();
                let selected = i == self.active;
                let frame = egui::Frame::none()
                    .fill(if selected {
                        ui.visuals().selection.bg_fill.gamma_multiply(0.35)
                    } else {
                        Color32::TRANSPARENT
                    })
                    .rounding(4.0)
                    .inner_margin(egui::Margin::symmetric(6.0, 2.0));
                frame.show(ui, |ui| {
                    ui.horizontal(|ui| {
                        ui.spacing_mut().item_spacing.x = 5.0;
                        let (dot, _) = ui.allocate_exact_size(egui::vec2(8.0, 8.0), Sense::hover());
                        ui.painter().circle_filled(dot.center(), 3.5, color);
                        let mut text = RichText::new(name);
                        if selected {
                            text = text.strong();
                        }
                        if ui.add(egui::Label::new(text).sense(Sense::click())).clicked() {
                            switch = Some(i);
                        }
                        if tab.mon.status == Status::Connected && rate >= 0.5 {
                            ui.label(RichText::new(t!("tabs.rate", rate = format!("{rate:.0}"))).small().weak());
                        }
                        let close_button = egui::Button::new(RichText::new("×").size(16.0))
                            .frame(false)
                            .min_size(egui::vec2(22.0, 22.0));
                        if ui.add(close_button).on_hover_text(t!("tabs.close")).clicked() {
                            close = Some(i);
                        }
                    });
                });
            }
            if ui.add(egui::Button::new("+").frame(false)).on_hover_text(t!("tabs.new")).clicked() {
                self.new_tab();
            }
            let state = self.update.lock().expect("update state").clone();
            if let UpdateState::Available(release) = state {
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    let text = RichText::new(t!("update.available", version = release.version)).color(FRESH).strong();
                    ui.hyperlink_to(text, &release.url).on_hover_text(&release.url);
                });
            }
        });
        if let Some(i) = switch {
            self.switch_tab(i);
        }
        if let Some(i) = close {
            self.close_tab(i);
        }
    }

    fn tab_shortcuts(&mut self, ctx: &egui::Context) {
        let (new, close, next) = ctx.input_mut(|i| {
            (
                i.consume_key(egui::Modifiers::COMMAND, Key::T),
                i.consume_key(egui::Modifiers::COMMAND, Key::W),
                i.consume_key(egui::Modifiers::CTRL, Key::Tab),
            )
        });
        if new {
            self.new_tab();
        }
        if close {
            self.close_tab(self.active);
        }
        if next {
            self.switch_tab((self.active + 1) % self.tabs.len());
        }
    }

    fn profile(&self) -> &Profile {
        &self.config.profiles[self.tab.profile.min(self.config.profiles.len() - 1)]
    }

    fn clear(&mut self) {
        self.tab.mon.clear();
        self.tab.selected = None;
        self.tab.history_sel = None;
        self.tab.rendered = None;
        self.tab.rows_key = None;
    }

    fn connect(&mut self) {
        self.clear();
        let profile = self.profile().clone();
        self.config.selected = self.tab.profile;
        self.tab.mon.connect(&profile);
        self.tab.filters_edit = self.tab.mon.filters.clone();
        self.save_config();
    }

    fn disconnect(&mut self) {
        self.tab.mon.disconnect();
    }

    fn save_config(&mut self) {
        self.config.sanitize();
        let n = self.config.profiles.len();
        let (budget, limit) = (self.config.memory_mb << 20, self.config.history_limit);
        for tab in std::iter::once(&mut self.tab).chain(self.tabs.iter_mut()) {
            tab.profile = tab.profile.min(n - 1);
            tab.mon.tree.budget = budget;
            tab.mon.history_limit = limit;
        }
        self.config.tabs =
            (0..self.tabs.len()).map(|i| self.config.profiles[self.tab_at(i).profile].name.clone()).collect();
        self.config.active_tab = self.active;
        if self.screenshot.is_some() {
            return;
        }
        self.tab.notice = self.config.save().err().map(|e| t!("config.not_saved", error = e));
    }

    fn select(&mut self, id: NodeId) {
        if self.tab.selected != Some(id) {
            self.tab.selected = Some(id);
            self.tab.selected_serial = self.tab.mon.tree.node(id).serial;
            self.tab.history_sel = None;
        }
    }

    fn publish(&mut self) {
        let topic = self.tab.pub_topic.trim().to_owned();
        let props = if self.tab.mon.protocol == Protocol::V5 { self.tab.pub_props.to_props() } else { None };
        let sent = self.tab.mon.publish(
            topic.clone(),
            self.tab.pub_payload.clone().into_bytes(),
            self.tab.pub_qos,
            self.tab.pub_retain,
            props,
        );
        if !sent {
            self.tab.notice = Some(t!("publish.not_sent").into());
            return;
        }
        self.tab.notice = None;
        self.tab
            .sent
            .retain(|s| !(s.topic == topic && s.payload == self.tab.pub_payload && s.props == self.tab.pub_props));
        self.tab.sent.insert(
            0,
            Sent {
                topic,
                payload: self.tab.pub_payload.clone(),
                qos: self.tab.pub_qos,
                retain: self.tab.pub_retain,
                props: self.tab.pub_props.clone(),
            },
        );
        self.tab.sent.truncate(15);
    }

    fn top_bar(&mut self, ui: &mut Ui) {
        let active = self.tab.mon.status != Status::Disconnected;
        // Row 1: connection. Right-hand buttons first, so the left part only gets
        // the remaining width and never slides under them.
        ui.horizontal(|ui| {
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui.button(t!("action.settings")).clicked() {
                    self.edit = self.tab.profile;
                    self.show_profiles = true;
                }
                if ui.button(t!("action.clear")).on_hover_text(t!("action.clear_hint")).clicked() {
                    self.clear();
                }
                ui.with_layout(egui::Layout::left_to_right(egui::Align::Center), |ui| self.connection_row(ui, active));
            });
        });
        // Row 2: tools for the running connection, and notices.
        let notice = self.tab.notice.clone().or_else(|| self.tab.mon.notice.clone());
        if active || notice.is_some() {
            ui.horizontal(|ui| {
                if active {
                    self.session_row(ui);
                }
                if let Some(n) = notice {
                    let warn = ui.visuals().warn_fg_color;
                    ui.add(egui::Label::new(RichText::new(n).color(warn)).truncate());
                }
            });
        }
    }

    fn connection_row(&mut self, ui: &mut Ui, active: bool) {
        let name = self.profile().name.clone();
        let mut create = false;
        ui.add_enabled_ui(!active, |ui| {
            egui::ComboBox::from_id_salt("profile").selected_text(name).show_ui(ui, |ui| {
                for (i, p) in self.config.profiles.iter().enumerate() {
                    ui.selectable_value(&mut self.tab.profile, i, p.name.as_str());
                }
                ui.separator();
                if ui.selectable_label(false, t!("profiles.new_entry")).clicked() {
                    create = true;
                }
            });
        });
        if ui.small_button(t!("profiles.edit_button")).on_hover_text(t!("profiles.edit_hint")).clicked() {
            self.edit = self.tab.profile;
            self.show_profiles = true;
        }
        if ui.small_button(t!("profiles.new_button")).on_hover_text(t!("profiles.new_hint")).clicked() {
            create = true;
        }
        if create {
            self.new_profile(None);
        }
        if active {
            if ui.button(format!("■ {}", t!("action.disconnect"))).clicked() {
                self.disconnect();
            }
        } else {
            // The main action when idle: filled green so it stands out next to the small profile buttons.
            let text = RichText::new(format!("▶ {}", t!("action.connect"))).strong().color(Color32::WHITE);
            if ui.add(egui::Button::new(text).fill(Color32::from_rgb(30, 130, 70))).clicked() {
                self.connect();
            }
        }
        let (text, color) = match &self.tab.mon.status {
            Status::Disconnected => (t!("status.disconnected").to_owned(), ui.visuals().weak_text_color()),
            Status::Connecting => (t!("status.connecting").to_owned(), Color32::from_rgb(210, 160, 30)),
            Status::Connected => (t!("status.connected").to_owned(), FRESH),
            Status::Error(e) => (t!("status.error", error = e), ui.visuals().error_fg_color),
        };
        ui.add(egui::Label::new(RichText::new(text).color(color)).truncate());
        if active {
            ui.add(egui::Label::new(RichText::new(&self.tab.mon.connection).monospace().weak()).truncate());
        }
    }

    fn session_row(&mut self, ui: &mut Ui) {
        let paused = self.tab.mon.paused;
        let label = if paused { t!("pause.resume", n = self.tab.mon.pending()) } else { t!("pause.pause").to_owned() };
        if ui.selectable_label(paused, label).on_hover_text(t!("pause.hint")).clicked() {
            self.tab.mon.paused = !paused;
        }
        ui.separator();
        ui.label(t!("filters.label"));
        let width = (ui.available_width() - 320.0).clamp(120.0, 480.0);
        let resp = ui.add(
            egui::TextEdit::singleline(&mut self.tab.filters_edit)
                .hint_text(t!("filters.hint"))
                .code_editor()
                .desired_width(width),
        );
        resp.clone().on_hover_text(t!("filters.tooltip"));
        let mut apply = None;
        if resp.lost_focus() && ui.input(|i| i.key_pressed(Key::Enter)) {
            apply = Some(self.tab.filters_edit.clone());
        }
        let recent = self.config.profiles[self.tab.profile].recent_filters.clone();
        if !recent.is_empty() {
            egui::ComboBox::from_id_salt("filter_history")
                .selected_text(t!("filters.recent"))
                .show_ui(ui, |ui| {
                    for f in &recent {
                        if ui.selectable_label(false, RichText::new(f).monospace()).clicked() {
                            apply = Some(f.clone());
                        }
                    }
                })
                .response
                .on_hover_text(t!("filters.recent_hint"));
        }
        if let Some(text) = apply {
            self.apply_filters(&text);
        }
        if let Some(e) = &self.tab.filters_error {
            let color = ui.visuals().error_fg_color;
            ui.add(egui::Label::new(RichText::new(e).color(color)).truncate());
        }
        if let Some(r) = self.tab.mon.repeat.filter(|r| r.running) {
            ui.separator();
            let total = if r.total == 0 { "∞".to_owned() } else { r.total.to_string() };
            ui.label(RichText::new(t!("repeat.status", sent = r.sent, total = total)).monospace().small());
            if ui.small_button(t!("repeat.stop")).clicked() {
                self.tab.mon.stop_repeat();
            }
        }
    }

    /// Applies subscription filters live and remembers them in the profile. On
    /// an invalid filter the text stays in the field for correcting.
    fn apply_filters(&mut self, text: &str) {
        match self.tab.mon.set_filters(text) {
            Ok(()) => {
                self.tab.filters_edit = self.tab.mon.filters.clone();
                self.tab.filters_error = None;
                let filters = self.tab.mon.filters.clone();
                self.config.profiles[self.tab.profile].remember_filters(&filters);
                self.save_config();
            }
            Err(e) => {
                self.tab.filters_edit = text.to_owned();
                self.tab.filters_error = Some(e);
            }
        }
    }

    fn status_bar(&self, ui: &mut Ui) {
        ui.horizontal(|ui| {
            let t = &self.tab.mon.tree;
            let mut parts = vec![
                t!("bar.topics", n = t.topics),
                t!("bar.nodes", n = t.node_count()),
                t!("bar.messages", n = t.messages),
                t!("bar.rate", rate = format!("{:.0}", self.tab.mon.rate())),
                t!("bar.memory", used = fmt::bytes(t.bytes), budget = fmt::bytes(t.budget)),
            ];
            let [m1, m5, m15] = self.tab.mon.last_minutes;
            parts.push(t!("bar.last_minutes", m1 = fmt::count(m1), m5 = fmt::count(m5), m15 = fmt::count(m15)));
            if self.tab.mon.dropped > 0 {
                parts.push(t!("bar.dropped", n = self.tab.mon.dropped));
            }
            ui.label(RichText::new(parts.join("  ·  ")).monospace().small());
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                ui.label(
                    RichText::new(t!(
                        "bar.timings",
                        version = env!("CARGO_PKG_VERSION"),
                        frame = format!("{:.1}", self.timings.frame.as_secs_f64() * 1000.0),
                        n = self.tab.mon.ingest_batch,
                        ingest = format!("{:.2}", self.tab.mon.ingest_time.as_secs_f64() * 1000.0)
                    ))
                    .monospace()
                    .small()
                    .weak(),
                );
            });
        });
    }

    /// Drops the selection when its topic was evicted (the slot may be reused).
    fn check_selection(&mut self) {
        if let Some(id) = self.tab.selected {
            if !self.tab.mon.tree.valid(id, self.tab.selected_serial) {
                self.tab.selected = None;
                self.tab.history_sel = None;
                self.tab.rendered = None;
            }
        }
    }

    fn refresh_rows(&mut self) {
        let filter = self.tab.filter.trim();
        // In filter mode new messages on new topics can add rows; in tree mode
        // only structural changes (new nodes, expand/collapse) can.
        // Payload search depends on every new value: refresh it at most 4x per second.
        let second = if filter.is_empty() {
            0
        } else if self.tab.search_payload {
            (mqtt_manager::mqtt::now_ms() / 250) as usize | 1 << 62
        } else {
            self.tab.mon.tree.topics
        };
        let key = (self.tab.mon.tree.structure, second, filter.to_owned());
        if self.tab.rows_key.as_ref() != Some(&key) {
            if filter.is_empty() {
                self.tab.mon.tree.visible_rows(&mut self.tab.rows);
            } else if self.tab.search_payload {
                self.tab.mon.tree.matching_payload(filter, &mut self.tab.rows);
            } else {
                self.tab.mon.tree.matching(filter, &mut self.tab.rows);
            }
            self.tab.rows_key = Some(key);
        }
    }

    /// Arrow keys: up/down move, left/right collapse/expand.
    fn tree_keys(&mut self, ctx: &egui::Context) {
        if ctx.wants_keyboard_input() || self.tab.rows.is_empty() {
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
        let pos = self.tab.selected.and_then(|s| self.tab.rows.iter().position(|&r| r == s));
        let flat = !self.tab.filter.trim().is_empty();
        match pos {
            None => {
                self.select(self.tab.rows[0]);
                self.tab.scroll_to = Some(0);
            }
            Some(p) => {
                let id = self.tab.rows[p];
                let node = self.tab.mon.tree.node(id);
                if up && p > 0 {
                    self.select(self.tab.rows[p - 1]);
                    self.tab.scroll_to = Some(p - 1);
                } else if down && p + 1 < self.tab.rows.len() {
                    self.select(self.tab.rows[p + 1]);
                    self.tab.scroll_to = Some(p + 1);
                } else if !flat && right && !node.children.is_empty() && !node.expanded {
                    self.tab.mon.tree.toggle(id);
                } else if !flat && left {
                    if node.expanded {
                        self.tab.mon.tree.toggle(id);
                    } else if node.depth > 1 {
                        let parent = node.parent;
                        self.select(parent);
                        self.tab.rows_key = None;
                        self.refresh_rows();
                        self.tab.scroll_to = self.tab.rows.iter().position(|&r| r == parent);
                    }
                }
            }
        }
    }

    /// Pinned topics of this profile with their last value, above the tree.
    fn pinned_list(&mut self, ui: &mut Ui) {
        let pinned = &self.config.profiles[self.tab.profile].pinned;
        if pinned.is_empty() {
            return;
        }
        ui.separator();
        let mut pick = None;
        for topic in pinned {
            ui.horizontal(|ui| {
                ui.label(RichText::new("★").small().color(Color32::from_rgb(220, 170, 40)));
                match self.tab.mon.tree.get(topic) {
                    Some(id) => {
                        let selected = self.tab.selected == Some(id);
                        if ui.selectable_label(selected, RichText::new(topic).monospace()).clicked() {
                            pick = Some(id);
                        }
                        let preview = self.tab.mon.tree.preview(id, 40).to_owned();
                        ui.label(RichText::new(preview).monospace().weak());
                    }
                    None => {
                        ui.label(RichText::new(topic).monospace().weak());
                    }
                }
            });
        }
        if let Some(id) = pick {
            self.select(id);
            self.tab.mon.tree.reveal(id);
        }
    }

    fn tree_panel(&mut self, ui: &mut Ui) {
        ui.horizontal(|ui| {
            let hint = if self.tab.search_payload { t!("tree.search_payload") } else { t!("tree.filter") };
            ui.add(
                egui::TextEdit::singleline(&mut self.tab.filter)
                    .hint_text(hint)
                    .desired_width(ui.available_width() - 120.0),
            );
            if ui
                .selectable_label(self.tab.search_payload, "{ }")
                .on_hover_text(t!("tree.search_payload_hint"))
                .clicked()
            {
                self.tab.search_payload = !self.tab.search_payload;
                self.tab.rows_key = None;
            }
            if ui.small_button("+").on_hover_text(t!("action.expand_all")).clicked() {
                self.tab.mon.tree.set_expanded_all(true);
            }
            if ui.small_button("−").on_hover_text(t!("action.collapse_all")).clicked() {
                self.tab.mon.tree.set_expanded_all(false);
            }
        });
        self.pinned_list(ui);
        ui.separator();
        self.refresh_rows();
        self.tree_keys(ui.ctx());
        self.refresh_rows();

        if self.tab.rows.is_empty() {
            let text = if self.tab.mon.tree.node_count() == 0 { t!("tree.empty") } else { t!("tree.no_match") };
            ui.label(RichText::new(text).weak());
            return;
        }

        let flat = !self.tab.filter.trim().is_empty();
        let row_h = ui.spacing().interact_size.y;
        let icon_w = ui.spacing().icon_width;
        let indent = ui.spacing().indent;
        let now = Instant::now();
        let mut flashing = false;
        let mut toggle = None;
        let mut picked = None;

        let mut area = egui::ScrollArea::both().id_salt(("tree", self.tab.uid)).auto_shrink([false, false]);
        if let Some(i) = self.tab.scroll_to.take() {
            let step = row_h + ui.spacing().item_spacing.y;
            area = area.vertical_scroll_offset((i as f32 * step - 3.0 * step).max(0.0));
        }
        // Only the rows on screen are laid out.
        area.show_rows(ui, row_h, self.tab.rows.len(), |ui, range| {
            // Fixed row height is what makes virtualization work: never wrap.
            ui.style_mut().wrap_mode = Some(egui::TextWrapMode::Truncate);
            for &id in &self.tab.rows[range] {
                let node = self.tab.mon.tree.node(id);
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
                            let openness = ui.ctx().animate_bool(resp.id, expanded);
                            paint_chevron(ui, &resp, openness);
                            if resp.clicked() {
                                toggle = Some(id);
                            }
                        } else {
                            ui.add_space(icon_w);
                        }
                    }
                    let mut text =
                        RichText::new(if label.is_empty() { t!("tree.empty_segment") } else { label.as_str() });
                    if has_messages {
                        text = text.strong();
                    }
                    if fresh {
                        text = text.color(FRESH);
                    }
                    let resp = ui.selectable_label(self.tab.selected == Some(id), text);
                    if resp.clicked() {
                        picked = Some(id);
                    }
                    if resp.double_clicked() && has_children {
                        toggle = Some(id);
                    }
                    ui.label(RichText::new(count.to_string()).small().weak());
                    if has_messages {
                        let preview = self.tab.mon.tree.preview(id, 48);
                        ui.label(RichText::new(preview).monospace().weak());
                    }
                });
            }
        });
        if let Some(id) = toggle {
            self.tab.mon.tree.toggle(id);
        }
        if let Some(id) = picked {
            self.select(id);
            if flat {
                self.tab.mon.tree.reveal(id);
            }
        }
        if flashing {
            ui.ctx().request_repaint_after(Duration::from_millis(200));
        }
    }

    /// Pin, export and delete-retained for the selected topic.
    fn topic_actions(&mut self, ui: &mut Ui, id: NodeId, path: &str) {
        let has_children = !self.tab.mon.tree.node(id).children.is_empty();
        let connected = self.tab.mon.status == Status::Connected;
        let mut export = None;
        let mut delete = None;
        ui.horizontal(|ui| {
            let pinned = &mut self.config.profiles[self.tab.profile].pinned;
            let is_pinned = pinned.iter().any(|p| p == path);
            if ui.small_button(if is_pinned { "★" } else { "☆" }).on_hover_text(t!("pin.hint")).clicked() {
                if is_pinned {
                    pinned.retain(|p| p != path);
                } else {
                    pinned.push(path.to_owned());
                }
            }
            if ui.small_button(t!("export.topic")).on_hover_text(t!("export.hint")).clicked() {
                export = Some(false);
            }
            if has_children && ui.small_button(t!("export.subtree")).on_hover_text(t!("export.hint")).clicked() {
                export = Some(true);
            }
            ui.separator();
            match &self.tab.confirm_delete {
                Some(topics) => {
                    let warn = ui.visuals().warn_fg_color;
                    if ui.button(RichText::new(t!("retained.confirm", n = topics.len())).color(warn)).clicked() {
                        delete = Some(topics.clone());
                    }
                    if ui.small_button(t!("retained.cancel")).clicked() {
                        self.tab.confirm_delete = None;
                    }
                }
                None => {
                    for (subtree, label) in [(false, t!("retained.topic")), (true, t!("retained.subtree"))] {
                        if subtree && !has_children {
                            continue;
                        }
                        let button = ui.add_enabled(connected, egui::Button::new(label).small());
                        if button.on_hover_text(t!("retained.hint")).clicked() {
                            let topics = self.tab.mon.retained_topics(id, subtree);
                            if topics.is_empty() {
                                self.tab.notice = Some(t!("retained.none").into());
                            } else {
                                self.tab.confirm_delete = Some(topics);
                            }
                        }
                    }
                }
            }
        });
        if let Some(subtree) = export {
            let name = self.config.profiles[self.tab.profile].name.clone();
            let file = mqtt_manager::monitor::export_path(&name, path);
            self.tab.notice = Some(match self.tab.mon.export(id, subtree, &file) {
                Ok(n) => t!("export.done", n = n, path = file.display()),
                Err(e) => t!("export.failed", error = e),
            });
        }
        if let Some(topics) = delete {
            let n = self.tab.mon.delete_retained(&topics);
            self.tab.notice = Some(t!("retained.deleted", n = n));
            self.tab.confirm_delete = None;
        }
    }

    /// The selected topic's chartable fields, or None. A top-level JSON array charts the values
    /// inside the shown message, anything else numeric values over the stored history.
    fn chart_source(&mut self) -> Option<(NodeId, Vec<String>)> {
        let id = self.tab.selected?;
        let node = self.tab.mon.tree.node(id);
        let newest = node.last()?;
        let msg = self.tab.history_sel.and_then(|s| node.entry(s)).unwrap_or(newest);
        if self.tab.rows_chart.as_ref().map(|r| r.0) != Some(msg.seq) {
            self.tab.rows_chart = Some((msg.seq, mqtt_manager::analysis::rows(&msg.payload)));
        }
        let fields: Vec<String> = match self.tab.rows_chart.as_ref().and_then(|r| r.1.as_ref()) {
            Some(rows) => rows.series.iter().map(|s| s.0.clone()).collect(),
            None if node.history.len() > 1 => mqtt_manager::analysis::numeric_fields(&newest.payload),
            None => Vec::new(),
        };
        (!fields.is_empty()).then_some((id, fields))
    }

    /// Toolbar and plot of the chart, in its window or docked on the right.
    fn chart_contents(&mut self, ui: &mut Ui, id: NodeId, fields: &[String]) {
        let newest_seq = self.tab.mon.tree.node(id).last().map_or(0, |e| e.seq);
        let in_msg = self.tab.rows_chart.as_ref().and_then(|r| r.1.as_ref());
        let mut chosen: Vec<String> = self.tab.chart_fields.iter().filter(|f| fields.contains(f)).cloned().collect();
        if chosen.is_empty() {
            chosen.push(fields[0].clone());
        }
        let mut fit = false;
        let mut dock_changed = false;
        // Wraps in a narrow docked panel instead of pushing the chart past the window edge.
        ui.horizontal_wrapped(|ui| {
            if fields.len() > 1 || !fields[0].is_empty() {
                egui::ComboBox::from_id_salt("chart_fields")
                    .selected_text(chosen.join(", "))
                    .width(ui.available_width().min(260.0))
                    .show_ui(ui, |ui| {
                        for f in fields {
                            let mut on = chosen.contains(f);
                            if ui.checkbox(&mut on, f.as_str()).changed() {
                                if on {
                                    chosen.push(f.clone());
                                } else if chosen.len() > 1 {
                                    chosen.retain(|c| c != f);
                                }
                            }
                        }
                    });
            }
            fit = ui.small_button(t!("chart.fit")).on_hover_text(t!("chart.fit_hint")).clicked();
            let dock = if self.config.chart_docked { t!("chart.undock") } else { t!("chart.dock") };
            if ui.small_button(dock).clicked() {
                self.config.chart_docked = !self.config.chart_docked;
                dock_changed = true;
            }
            if self.config.chart_docked && ui.small_button(t!("chart.close")).clicked() {
                self.tab.chart_window = false;
            }
        });
        self.tab.chart_fields = chosen.clone();
        // Another topic or other fields: zoom to fit instead of keeping the old view.
        let shown = Some((id, chosen.clone()));
        fit |= self.tab.chart_shown != shown;
        self.tab.chart_shown = shown;

        // (name, points) per chosen field; x is Unix seconds unless the rows have no times.
        let (series, time) = match in_msg {
            Some(rows) => {
                let series =
                    chosen.iter().filter_map(|f| rows.series.iter().find(|s| s.0 == *f).cloned()).collect::<Vec<_>>();
                (series, rows.time)
            }
            None => {
                let cached = self.tab.chart.as_ref().map(|c| (c.0, c.1, &c.2));
                if cached != Some((id, newest_seq, &chosen)) {
                    let series = chosen.iter().map(|f| (f.clone(), self.tab.mon.series(id, f))).collect();
                    self.tab.chart = Some((id, newest_seq, chosen.clone(), series));
                }
                (self.tab.chart.as_ref().map(|c| c.3.clone()).unwrap_or_default(), true)
            }
        };

        // Fills the window, so resizing the window resizes the chart.
        let mut plot = egui_plot::Plot::new(("chart", self.tab.uid)).allow_scroll(false);
        if fit {
            plot = plot.reset();
        }
        if series.len() > 1 {
            plot = plot.legend(egui_plot::Legend::default());
        }
        // A flat series (all values equal) has no height; egui_plot would then take the
        // x range (seconds, i.e. huge) as y range. Give it a sensible margin instead.
        let ys = series.iter().flat_map(|(_, p)| p.iter().map(|p| p[1]));
        let (lo, hi) = ys.fold((f64::INFINITY, f64::NEG_INFINITY), |(lo, hi), y| (lo.min(y), hi.max(y)));
        if lo.is_finite() && hi - lo < 1e-9 {
            let pad = (lo.abs() * 0.1).max(1.0);
            plot = plot.include_y(lo - pad).include_y(hi + pad);
        }
        if time {
            // One line: egui_plot draws the label above the pointer, a second line is cut off at the top.
            plot = plot.x_axis_formatter(|mark, range| time_label(mark.value, range)).label_formatter(|name, p| {
                let y = (p.y * 1000.0).round() / 1000.0;
                let at = fmt::time((p.x * 1000.0) as i64, "%d.%m. %H:%M");
                if name.is_empty() {
                    format!("{y} · {at}")
                } else {
                    format!("{name}: {y} · {at}")
                }
            });
        }
        plot.show(ui, |plot| {
            for (name, points) in series {
                plot.line(egui_plot::Line::new(egui_plot::PlotPoints::from(points)).name(name));
            }
        });
        if dock_changed {
            self.save_config();
        }
    }

    fn details_panel(&mut self, ui: &mut Ui) {
        let Some(id) = self.tab.selected else {
            ui.centered_and_justified(|ui| ui.label(RichText::new(t!("details.select")).weak()));
            return;
        };
        let path = self.tab.mon.tree.node(id).path.to_string();
        ui.horizontal(|ui| {
            ui.heading(RichText::new(&path).monospace());
            if ui.small_button(t!("action.copy")).clicked() {
                ui.output_mut(|o| o.copied_text = path.clone());
            }
            if ui.small_button(t!("action.publish_here")).on_hover_text(t!("action.publish_here_hint")).clicked() {
                self.tab.pub_topic = path.clone();
            }
        });
        self.topic_actions(ui, id, &path);
        let fields = self.chart_source().map(|c| c.1).unwrap_or_default();

        let node = self.tab.mon.tree.node(id);
        let Some(newest) = node.last() else {
            ui.label(t!("details.no_messages", total = node.total, children = node.children.len()));
            return;
        };
        let msg = self.tab.history_sel.and_then(|s| node.entry(s)).unwrap_or(newest);

        // Topic numbers
        let stats = self.tab.mon.topic_stats(id);
        ui.label(
            RichText::new(t!(
                "details.stats",
                received = node.count,
                stored = node.history.len(),
                bytes = fmt::bytes(stats.payload_bytes),
                rate = format!("{:.1}", stats.rate),
                oldest = fmt::time(stats.oldest_ms.unwrap_or(0), "%H:%M:%S"),
            ))
            .monospace()
            .small()
            .weak(),
        );

        ui.horizontal(|ui| {
            for v in [View::Auto, View::Text, View::Json, View::Hex] {
                ui.radio_value(&mut self.tab.view, v, v.label());
            }
            let more = !matches!(self.tab.view, View::Auto | View::Text | View::Json | View::Hex);
            egui::ComboBox::from_id_salt("view_more")
                .selected_text(if more { self.tab.view.label() } else { t!("view.more") })
                .show_ui(ui, |ui| {
                    for v in &View::ALL[4..] {
                        ui.selectable_value(&mut self.tab.view, *v, v.label());
                    }
                });
            ui.separator();
            let live = self.tab.history_sel.is_none();
            if ui.selectable_label(live, t!("action.live")).on_hover_text(t!("action.live_hint")).clicked() {
                self.tab.history_sel = None;
            }
        });

        // Selected message numbers
        let prev = node.history.binary_search_by_key(&msg.seq, |e| e.seq).ok().and_then(|i| i.checked_sub(1));
        let delta = prev.map(|i| fmt::delta(msg.time_ms - node.history[i].time_ms)).unwrap_or_else(|| "–".into());
        let kind = fmt::kind(&msg.payload);
        ui.label(
            RichText::new(format!(
                "#{}  {}  Δ {}  ·  QoS {}  ·  {}  ·  {} B  ·  {}",
                msg.seq,
                fmt::time(msg.time_ms, "%Y-%m-%d %H:%M:%S%.3f"),
                delta,
                msg.qos,
                if msg.retain { t!("details.retain") } else { t!("details.no_retain") },
                msg.payload.len(),
                kind,
            ))
            .monospace()
            .small(),
        );

        if let Some(props) = &msg.props {
            egui::CollapsingHeader::new(RichText::new(t!("props.title")).small())
                .id_salt("msg_props")
                .default_open(true)
                .show(ui, |ui| {
                    egui::Grid::new("props_grid").num_columns(2).spacing([12.0, 2.0]).show(ui, |ui| {
                        for (label, value) in fmt::props(props) {
                            ui.label(RichText::new(label).small().weak());
                            ui.label(RichText::new(value).monospace().small());
                            ui.end_row();
                        }
                    });
                });
        }

        // Diff, chart and payload share one scroll area of at most 60 % of the
        // height, so the history below always keeps its space (small windows).
        // History keeps at least five rows, also at large UI scale.
        let room = ui.available_height();
        let upper = (room - ui.spacing().interact_size.y * 7.0).min(room * 0.6).max(0.0);
        egui::ScrollArea::vertical()
            .id_salt(("details", self.tab.uid))
            .max_height(upper)
            .auto_shrink([false, true])
            .show(ui, |ui| {
                // What changed since the previous message of this topic.
                let idx = node.history.binary_search_by_key(&msg.seq, |e| e.seq).unwrap_or(0);
                if idx > 0 {
                    let changes = mqtt_manager::analysis::diff(&node.history[idx - 1].payload, &msg.payload);
                    if !changes.is_empty() {
                        egui::CollapsingHeader::new(RichText::new(t!("diff.title", n = changes.len())).small())
                            .id_salt("msg_diff")
                            .default_open(true)
                            .show(ui, |ui| {
                                for line in &changes {
                                    ui.label(RichText::new(line).monospace().small());
                                }
                            });
                    }
                }

                if !fields.is_empty() {
                    let button = ui.small_button(t!("chart.open")).on_hover_text(t!("chart.hint"));
                    if button.clicked() {
                        self.tab.chart_window = !self.tab.chart_window;
                    }
                }

                if self.tab.rendered.as_ref().map(|(s, v, _)| (*s, *v)) != Some((msg.seq, self.tab.view)) {
                    self.tab.rendered =
                        Some((msg.seq, self.tab.view, payload::render_for(&msg.payload, self.tab.view, &path)));
                }
                let text = self.tab.rendered.as_ref().map(|r| r.2.as_str()).unwrap_or_default();
                let mut s = text;
                let out = egui::TextEdit::multiline(&mut s).code_editor().desired_width(f32::INFINITY).show(ui);
                // Clicking a key ("value": …) charts that field.
                let clicked = out.cursor_range.filter(|_| out.response.clicked());
                let key = clicked.and_then(|c| mqtt_manager::analysis::key_at(text, c.primary.ccursor.index));
                if let Some(f) = key.and_then(|k| mqtt_manager::analysis::field_for_key(&fields, &k)) {
                    // Ctrl/Cmd+click adds or removes the field, a plain click shows it alone.
                    if ui.input(|i| i.modifiers.command) {
                        if self.tab.chart_fields.contains(f) {
                            self.tab.chart_fields.retain(|c| c != f);
                        } else {
                            self.tab.chart_fields.push(f.clone());
                        }
                    } else {
                        self.tab.chart_fields = vec![f.clone()];
                    }
                    self.tab.chart_window = true;
                }
            });

        ui.separator();
        let header =
            format!("{:>8}  {:<12}  {:>9}  Q R  {:>7}  Payload", "seq", t!("history.time"), "Δ", t!("history.bytes"));
        ui.add(egui::Label::new(RichText::new(header).monospace().weak()).truncate());
        let n = node.history.len();
        let row_h = ui.spacing().interact_size.y;
        let mut clicked = None;
        egui::ScrollArea::vertical().id_salt(("history", self.tab.uid)).auto_shrink([false, false]).show_rows(
            ui,
            row_h,
            n,
            |ui, range| {
                ui.style_mut().wrap_mode = Some(egui::TextWrapMode::Truncate);
                for i in range {
                    let idx = n - 1 - i; // newest first
                    let m = &node.history[idx];
                    let delta =
                        if idx > 0 { fmt::delta(m.time_ms - node.history[idx - 1].time_ms) } else { String::new() };
                    let line = format!(
                        "{:>8}  {:<12}  {:>9}  {} {}  {:>7}  {}",
                        m.seq,
                        fmt::time(m.time_ms, "%H:%M:%S%.3f"),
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
            },
        );
        if let Some(seq) = clicked {
            self.tab.history_sel = Some(seq);
        }
    }

    /// Saved messages and repeated publishing below the publish form.
    fn templates_and_repeat(&mut self, ui: &mut Ui) {
        ui.horizontal(|ui| {
            let mut load = None;
            let mut remove = None;
            egui::ComboBox::from_id_salt("templates")
                .selected_text(t!("templates.title", n = self.config.templates.len()))
                .show_ui(ui, |ui| {
                    if self.config.templates.is_empty() {
                        ui.label(RichText::new(t!("templates.empty")).weak());
                    }
                    for (i, tpl) in self.config.templates.iter().enumerate() {
                        ui.horizontal(|ui| {
                            let label = format!("{}  {}", tpl.name, payload::preview(tpl.payload.as_bytes(), 30));
                            if ui.selectable_label(false, RichText::new(label).monospace()).clicked() {
                                load = Some(i);
                            }
                            if ui.small_button("×").on_hover_text(t!("templates.delete")).clicked() {
                                remove = Some(i);
                            }
                        });
                    }
                });
            if let Some(i) = load {
                let tpl = &self.config.templates[i];
                self.tab.pub_topic = tpl.topic.clone();
                self.tab.pub_payload = tpl.payload.clone();
                self.tab.pub_qos = tpl.qos;
                self.tab.pub_retain = tpl.retain;
            }
            if let Some(i) = remove {
                self.config.templates.remove(i);
                self.save_config();
            }
            let can_save = !self.tab.pub_topic.trim().is_empty();
            if ui.add_enabled(can_save, egui::Button::new(t!("templates.save")).small()).clicked() {
                let topic = self.tab.pub_topic.trim().to_owned();
                self.config.templates.retain(|t| t.name != topic);
                self.config.templates.push(Template {
                    name: topic.clone(),
                    topic,
                    payload: self.tab.pub_payload.clone(),
                    qos: self.tab.pub_qos,
                    retain: self.tab.pub_retain,
                });
                self.save_config();
            }
            ui.separator();
            ui.toggle_value(&mut self.tab.show_repeat, t!("repeat.title")).on_hover_text(t!("repeat.hint"));
            if self.tab.show_repeat {
                ui.label(t!("repeat.every"));
                ui.add(egui::DragValue::new(&mut self.tab.repeat_interval).range(1..=3_600_000).suffix(" ms"));
                ui.label(t!("repeat.count"));
                ui.add(egui::DragValue::new(&mut self.tab.repeat_count).range(0..=10_000_000))
                    .on_hover_text(t!("repeat.count_hint"));
                let running = self.tab.mon.repeat.is_some_and(|r| r.running);
                let topic_ok = !self.tab.pub_topic.trim().is_empty() && !self.tab.pub_topic.contains(['+', '#']);
                let can = topic_ok && self.tab.mon.status == Status::Connected;
                if running {
                    if ui.button(t!("repeat.stop")).clicked() {
                        self.tab.mon.stop_repeat();
                    }
                } else if ui.add_enabled(can, egui::Button::new(t!("repeat.start"))).clicked() {
                    let props =
                        if self.tab.mon.protocol == Protocol::V5 { self.tab.pub_props.to_props() } else { None };
                    self.tab.mon.start_repeat(RepeatSpec {
                        topic: self.tab.pub_topic.trim().to_owned(),
                        payload: self.tab.pub_payload.clone(),
                        qos: self.tab.pub_qos,
                        retain: self.tab.pub_retain,
                        props,
                        interval_ms: self.tab.repeat_interval,
                        count: self.tab.repeat_count,
                    });
                }
            }
        });
    }

    fn send_panel(&mut self, ui: &mut Ui) {
        // Consume Ctrl+Enter before the payload editor sees it as a newline.
        let shortcut = ui.input_mut(|i| i.consume_key(egui::Modifiers::COMMAND, Key::Enter));
        ui.add_space(6.0);
        ui.horizontal(|ui| {
            ui.label(RichText::new(t!("publish.title")).strong());
            ui.add(
                egui::TextEdit::singleline(&mut self.tab.pub_topic)
                    .hint_text(t!("publish.topic_hint"))
                    .code_editor()
                    .desired_width(f32::INFINITY),
            );
        });
        ui.add(
            egui::TextEdit::multiline(&mut self.tab.pub_payload)
                .hint_text(t!("publish.payload_hint"))
                .code_editor()
                .desired_rows(4)
                .desired_width(f32::INFINITY),
        );
        ui.horizontal(|ui| {
            egui::ComboBox::from_id_salt("qos").selected_text(format!("QoS {}", self.tab.pub_qos)).show_ui(ui, |ui| {
                for q in 0..=2u8 {
                    ui.selectable_value(&mut self.tab.pub_qos, q, format!("QoS {q}"));
                }
            });
            ui.checkbox(&mut self.tab.pub_retain, t!("publish.retain"));
            if self.tab.mon.protocol == Protocol::V5 {
                ui.toggle_value(&mut self.tab.show_props, t!("publish.props"));
            }
            let topic = self.tab.pub_topic.trim();
            let topic_ok = !topic.is_empty() && !topic.contains(['+', '#']);
            let can = topic_ok && self.tab.mon.status == Status::Connected;
            let hint = if !topic_ok {
                t!("publish.bad_topic")
            } else if !can {
                t!("publish.not_connected")
            } else {
                t!("publish.hint")
            };
            let resp = ui
                .add_enabled(can, egui::Button::new(t!("publish.title")))
                .on_hover_text(hint)
                .on_disabled_hover_text(hint);
            if can && (resp.clicked() || shortcut) {
                self.publish();
            }
            ui.label(RichText::new(format!("{} B", self.tab.pub_payload.len())).monospace().small().weak());
            if let Some(w) = payload::json_warning(&self.tab.pub_payload) {
                let warn = ui.visuals().warn_fg_color;
                ui.label(RichText::new(w).color(warn));
            }
            if !self.tab.sent.is_empty() {
                let mut pick = None;
                egui::ComboBox::from_id_salt("sent").selected_text(t!("publish.recent")).show_ui(ui, |ui| {
                    for (i, s) in self.tab.sent.iter().enumerate() {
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
                    let s = &self.tab.sent[i];
                    self.tab.pub_topic = s.topic.clone();
                    self.tab.pub_payload = s.payload.clone();
                    self.tab.pub_qos = s.qos;
                    self.tab.pub_retain = s.retain;
                    self.tab.pub_props = s.props.clone();
                }
            }
        });
        self.templates_and_repeat(ui);
        if self.tab.show_props && self.tab.mon.protocol == Protocol::V5 {
            let f = &mut self.tab.pub_props;
            egui::Grid::new("pub_props").num_columns(4).spacing([8.0, 4.0]).show(ui, |ui| {
                ui.label(t!("props.content_type"));
                ui.add(
                    egui::TextEdit::singleline(&mut f.content_type).hint_text("application/json").desired_width(180.0),
                );
                ui.label(t!("props.response_topic"));
                ui.add(egui::TextEdit::singleline(&mut f.response_topic).desired_width(220.0));
                ui.end_row();
                ui.label(t!("props.correlation"));
                ui.add(egui::TextEdit::singleline(&mut f.correlation).desired_width(180.0));
                ui.label(t!("props.expiry"));
                ui.add(egui::DragValue::new(&mut f.expiry).suffix(" s"));
                ui.end_row();
            });
            ui.add(
                egui::TextEdit::multiline(&mut f.user)
                    .hint_text(t!("props.user_hint"))
                    .code_editor()
                    .desired_rows(2)
                    .desired_width(f32::INFINITY),
            );
        }
        ui.add_space(4.0);
    }

    /// Adds a profile (empty, or a copy of `from`) and opens it for editing. A
    /// disconnected tab switches to it right away.
    fn new_profile(&mut self, from: Option<usize>) {
        let mut profile = match from {
            // Without the client id: two connections with the same id kick each other off the broker.
            Some(i) => Profile { client_id: String::new(), ..self.config.profiles[i].clone() },
            None => Profile::default(),
        };
        let base = match from {
            Some(_) => t!("profiles.copy_name", name = profile.name),
            None => t!("profiles.new_name").to_owned(),
        };
        let mut name = base.clone();
        let mut n = 2;
        while self.config.profile_index(&name).is_some() {
            name = format!("{base} {n}");
            n += 1;
        }
        profile.name = name;
        self.config.profiles.push(profile);
        self.edit = self.config.profiles.len() - 1;
        if self.tab.mon.status == Status::Disconnected {
            self.tab.profile = self.edit;
        }
        self.show_profiles = true;
    }

    fn delete_profile(&mut self, removed: usize) {
        if self.config.profiles.len() <= 1 {
            return;
        }
        self.config.profiles.remove(removed);
        let len = self.config.profiles.len();
        self.edit = self.edit.min(len - 1);
        for tab in std::iter::once(&mut self.tab).chain(self.tabs.iter_mut()) {
            if tab.profile > removed {
                tab.profile -= 1;
            }
            tab.profile = tab.profile.min(len - 1);
        }
        self.config.selected = self.config.selected.min(len - 1);
    }

    fn profiles_window(&mut self, ctx: &egui::Context) {
        let mut open = self.show_profiles;
        let mut save = false;
        // At large UI scale the window outgrows the screen: scroll so the scale slider stays reachable.
        let screen = ctx.screen_rect().size();
        // Width adjustable by the user, the fields follow it; the height follows the content.
        let window = egui::Window::new(t!("profiles.title")).open(&mut open).collapsible(false);
        window.resizable([true, false]).default_width(460.0).show(ctx, |ui| {
            let (w, h) = (screen.x - 40.0, screen.y - 80.0);
            // min_scrolled_height: use the screen height when needed, else shrink to the content.
            let scroll = egui::ScrollArea::both().max_width(w).max_height(h).min_scrolled_height(h);
            // Fill the window's width instead of shrinking to the content, so widening it has an effect.
            let scroll = scroll.auto_shrink([false, true]);
            scroll.show(ui, |ui| {
                // Which profile is edited, and the actions on profiles, in one row that wraps
                // in a narrow window so the buttons stay visible.
                let mut action = None;
                ui.horizontal_wrapped(|ui| {
                    ui.label(RichText::new(t!("profiles.editing")).strong());
                    let current = self.config.profiles.get(self.edit).map_or(String::new(), |p| p.name.clone());
                    egui::ComboBox::from_id_salt("edit_profile").selected_text(current).width(200.0).show_ui(
                        ui,
                        |ui| {
                            for (i, p) in self.config.profiles.iter().enumerate() {
                                ui.selectable_value(&mut self.edit, i, p.name.as_str());
                            }
                        },
                    );
                    if ui.button(t!("profiles.new_button")).clicked() {
                        action = Some(0);
                    }
                    if ui.button(t!("profiles.duplicate")).clicked() {
                        action = Some(1);
                    }
                    let can_delete = self.config.profiles.len() > 1;
                    if ui.add_enabled(can_delete, egui::Button::new(t!("action.delete"))).clicked() {
                        action = Some(2);
                    }
                });
                match action {
                    Some(0) => self.new_profile(None),
                    Some(1) => self.new_profile(Some(self.edit)),
                    Some(2) => self.delete_profile(self.edit),
                    _ => {}
                }
                ui.separator();
                self.edit = self.edit.min(self.config.profiles.len() - 1);
                let p = &mut self.config.profiles[self.edit];
                // Fields take the window's width beside the labels, with a floor for narrow windows.
                let field = (ui.available_width() - 110.0).max(160.0);
                egui::Grid::new("profile_form").num_columns(2).spacing([10.0, 6.0]).show(ui, |ui| {
                    ui.label(t!("profiles.name"));
                    ui.add(egui::TextEdit::singleline(&mut p.name).desired_width(field));
                    ui.end_row();
                    ui.label(t!("profiles.host"));
                    ui.add(
                        egui::TextEdit::singleline(&mut p.host)
                            .hint_text(t!("profiles.host_hint"))
                            .desired_width(field),
                    );
                    ui.end_row();
                    ui.label(t!("profiles.port"));
                    ui.add(egui::DragValue::new(&mut p.port));
                    ui.end_row();
                    ui.label(t!("profiles.protocol"));
                    ui.horizontal(|ui| {
                        ui.radio_value(&mut p.protocol, Protocol::V311, Protocol::V311.label());
                        ui.radio_value(&mut p.protocol, Protocol::V5, Protocol::V5.label());
                    });
                    ui.end_row();
                    ui.label(t!("profiles.tls"));
                    ui.checkbox(&mut p.tls, t!("profiles.tls_hint"));
                    ui.end_row();
                    ui.label(t!("profiles.username"));
                    ui.add(egui::TextEdit::singleline(&mut p.username).desired_width(field));
                    ui.end_row();
                    ui.label(t!("profiles.password"));
                    ui.add(egui::TextEdit::singleline(&mut p.password).password(true).desired_width(field));
                    ui.end_row();
                    ui.label(t!("profiles.client_id"));
                    ui.add(
                        egui::TextEdit::singleline(&mut p.client_id)
                            .hint_text(t!("profiles.client_id_hint"))
                            .desired_width(field),
                    );
                    ui.end_row();
                    ui.label(t!("profiles.filter"));
                    ui.add(
                        egui::TextEdit::singleline(&mut p.topics)
                            .hint_text(t!("profiles.filter_hint"))
                            .desired_width(field),
                    );
                    ui.end_row();
                    ui.label(t!("profiles.sub_qos"));
                    egui::ComboBox::from_id_salt("sub_qos").width(field).selected_text(p.qos.to_string()).show_ui(
                        ui,
                        |ui| {
                            ui.selectable_value(&mut p.qos, 0, t!("profiles.qos0"));
                            ui.selectable_value(&mut p.qos, 1, t!("profiles.qos1"));
                            ui.selectable_value(&mut p.qos, 2, t!("profiles.qos2"));
                        },
                    );
                    ui.end_row();
                });
                egui::CollapsingHeader::new(t!("profiles.tls_section")).id_salt("tls_section").show(ui, |ui| {
                    egui::Grid::new("tls_form").num_columns(2).spacing([10.0, 6.0]).show(ui, |ui| {
                        for (label, value, hint) in [
                            (t!("profiles.ca_file"), &mut p.ca_file, t!("profiles.ca_file_hint")),
                            (t!("profiles.cert_file"), &mut p.cert_file, t!("profiles.pem_hint")),
                            (t!("profiles.key_file"), &mut p.key_file, t!("profiles.pem_hint")),
                        ] {
                            ui.label(label);
                            ui.add(egui::TextEdit::singleline(value).hint_text(hint).desired_width(field));
                            ui.end_row();
                        }
                        ui.label("");
                        let warn = ui.visuals().warn_fg_color;
                        ui.checkbox(&mut p.tls_insecure, RichText::new(t!("profiles.insecure")).color(warn))
                            .on_hover_text(t!("profiles.insecure_hint"));
                        ui.end_row();
                    });
                });
                egui::CollapsingHeader::new(t!("profiles.connection_section")).id_salt("conn_section").show(ui, |ui| {
                    egui::Grid::new("conn_form").num_columns(2).spacing([10.0, 6.0]).show(ui, |ui| {
                        ui.label(t!("profiles.websocket"));
                        ui.horizontal(|ui| {
                            ui.checkbox(&mut p.websocket, "");
                            ui.add_enabled(
                                p.websocket,
                                egui::TextEdit::singleline(&mut p.ws_path).desired_width(120.0),
                            );
                        });
                        ui.end_row();
                        ui.label(t!("profiles.keep_alive"));
                        ui.add(egui::DragValue::new(&mut p.keep_alive).range(5..=3600).suffix(" s"));
                        ui.end_row();
                        ui.label(t!("profiles.session"));
                        ui.checkbox(&mut p.clean_session, t!("profiles.clean_session"))
                            .on_hover_text(t!("profiles.clean_session_hint"));
                        ui.end_row();
                        if p.protocol == Protocol::V5 {
                            ui.label(t!("profiles.session_expiry"));
                            ui.add(egui::DragValue::new(&mut p.session_expiry).suffix(" s"));
                            ui.end_row();
                        }
                    });
                });
                egui::CollapsingHeader::new(t!("profiles.will_section")).id_salt("will_section").show(ui, |ui| {
                    egui::Grid::new("will_form").num_columns(2).spacing([10.0, 6.0]).show(ui, |ui| {
                        ui.label(t!("profiles.will_topic"));
                        ui.add(
                            egui::TextEdit::singleline(&mut p.will_topic)
                                .hint_text(t!("profiles.will_hint"))
                                .desired_width(field),
                        );
                        ui.end_row();
                        ui.label(t!("profiles.will_payload"));
                        ui.add(egui::TextEdit::singleline(&mut p.will_payload).desired_width(field));
                        ui.end_row();
                        ui.label("");
                        ui.horizontal(|ui| {
                            egui::ComboBox::from_id_salt("will_qos")
                                .selected_text(format!("QoS {}", p.will_qos))
                                .show_ui(ui, |ui| {
                                    for q in 0..=2u8 {
                                        ui.selectable_value(&mut p.will_qos, q, format!("QoS {q}"));
                                    }
                                });
                            ui.checkbox(&mut p.will_retain, t!("publish.retain"));
                        });
                        ui.end_row();
                    });
                });
                ui.add_space(4.0);
                ui.label(RichText::new(t!("profiles.mock_hint")).small().weak());
                if let Some(path) = mqtt_manager::config::path() {
                    let path = path.display().to_string();
                    ui.horizontal(|ui| {
                        ui.label(RichText::new(t!("profiles.config_file")).small().weak());
                        ui.add(egui::Label::new(RichText::new(&path).monospace().small()).selectable(true));
                        if ui.small_button(t!("action.copy")).clicked() {
                            ui.output_mut(|o| o.copied_text = path.clone());
                        }
                    });
                }
                ui.label(RichText::new(t!("profiles.password_hint")).small().weak());
                ui.separator();
                ui.label(RichText::new(t!("profiles.general")).strong());
                egui::Grid::new("limits").num_columns(2).spacing([10.0, 6.0]).show(ui, |ui| {
                    ui.label(t!("profiles.theme"));
                    ui.horizontal(|ui| {
                        let before = self.config.theme;
                        ui.radio_value(&mut self.config.theme, Theme::System, t!("profiles.theme_system"));
                        ui.radio_value(&mut self.config.theme, Theme::Light, t!("profiles.theme_light"));
                        ui.radio_value(&mut self.config.theme, Theme::Dark, t!("profiles.theme_dark"));
                        if self.config.theme != before {
                            apply_theme(ui.ctx(), self.config.theme);
                        }
                    });
                    ui.end_row();
                    ui.label(t!("profiles.scale"));
                    ui.horizontal(|ui| {
                        let resp = ui.add(
                            egui::Slider::new(&mut self.config.ui_scale, 0.5..=3.0)
                                .step_by(0.05)
                                .custom_formatter(|v, _| format!("{:.0} %", v * 100.0)),
                        );
                        // Apply when the drag ends, so the slider does not move under the mouse.
                        if resp.drag_stopped() || (resp.changed() && !resp.dragged()) {
                            ui.ctx().set_zoom_factor(self.config.ui_scale);
                        }
                        if ui.small_button("100 %").clicked() {
                            self.config.ui_scale = 1.0;
                            ui.ctx().set_zoom_factor(1.0);
                        }
                        ui.label(RichText::new(t!("profiles.scale_hint")).small().weak());
                    });
                    ui.end_row();
                    ui.label(t!("profiles.font"));
                    ui.horizontal(|ui| {
                        let before = self.config.font;
                        ui.radio_value(&mut self.config.font, UiFont::Sans, t!("profiles.font_sans"));
                        ui.radio_value(&mut self.config.font, UiFont::Mono, t!("profiles.font_mono"));
                        if self.config.font != before {
                            apply_font(ui.ctx(), self.config.font);
                        }
                    });
                    ui.end_row();
                    ui.label(t!("profiles.language"));
                    let current = if self.config.language == "auto" {
                        t!("profiles.language_auto").to_owned()
                    } else {
                        self.config.language.clone()
                    };
                    egui::ComboBox::from_id_salt("language")
                        .selected_text(current)
                        .show_ui(ui, |ui| {
                            ui.selectable_value(
                                &mut self.config.language,
                                "auto".to_owned(),
                                t!("profiles.language_auto"),
                            );
                            for code in mqtt_manager::i18n::available() {
                                ui.selectable_value(&mut self.config.language, code.to_owned(), code);
                            }
                        })
                        .response
                        .on_hover_text(t!("profiles.language_hint"));
                    ui.end_row();
                    ui.label(t!("update.setting"));
                    ui.horizontal(|ui| {
                        ui.checkbox(&mut self.config.check_updates, t!("update.on_start"))
                            .on_hover_text(t!("update.privacy"));
                        let state = self.update.lock().expect("update state").clone();
                        let checking = state == UpdateState::Checking;
                        if ui.add_enabled(!checking, egui::Button::new(t!("update.check_now")).small()).clicked() {
                            self.check_updates(ui.ctx());
                        }
                        match state {
                            UpdateState::Idle => {}
                            UpdateState::Checking => {
                                ui.spinner();
                            }
                            UpdateState::UpToDate => {
                                ui.label(
                                    RichText::new(t!("update.up_to_date", version = env!("CARGO_PKG_VERSION"))).weak(),
                                );
                            }
                            UpdateState::Available(r) => {
                                ui.hyperlink_to(t!("update.available", version = r.version), &r.url);
                            }
                            UpdateState::Failed(e) => {
                                let color = ui.visuals().error_fg_color;
                                ui.label(RichText::new(t!("update.failed")).color(color)).on_hover_text(e);
                            }
                        }
                    });
                    ui.end_row();
                    ui.label(t!("profiles.history"));
                    ui.add(
                        egui::DragValue::new(&mut self.config.history_limit)
                            .speed(10)
                            .suffix(t!("profiles.history_unit")),
                    );
                    ui.end_row();
                    ui.label(t!("profiles.memory"));
                    ui.add(egui::DragValue::new(&mut self.config.memory_mb).speed(8).suffix(" MiB"));
                    ui.end_row();
                });
                ui.label(RichText::new(t!("profiles.memory_hint")).small().weak());
                ui.add_space(4.0);
                if ui.button(t!("action.save")).clicked() {
                    save = true;
                }
            });
        });
        if save || (self.show_profiles && !open) {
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
            self.tab.mon.tree.set_expanded_all(true);
            if let Some(id) = select.and_then(|t| self.tab.mon.tree.get(&t)) {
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

fn apply_theme(ctx: &egui::Context, theme: Theme) {
    ctx.set_theme(match theme {
        Theme::System => egui::ThemePreference::System,
        Theme::Light => egui::ThemePreference::Light,
        Theme::Dark => egui::ThemePreference::Dark,
    });
}

/// Switches every text style except code between proportional and monospace.
fn apply_font(ctx: &egui::Context, font: UiFont) {
    let family = match font {
        UiFont::Sans => egui::FontFamily::Proportional,
        UiFont::Mono => egui::FontFamily::Monospace,
    };
    ctx.style_mut(|style| {
        for (text_style, id) in style.text_styles.iter_mut() {
            if *text_style != egui::TextStyle::Monospace {
                id.family = family.clone();
            }
        }
    });
}

/// Chart axis label for Unix seconds: the date when the range spans days, seconds when it spans minutes.
fn time_label(secs: f64, range: &std::ops::RangeInclusive<f64>) -> String {
    let span = range.end() - range.start();
    let format = if span > 86_400.0 {
        "%d.%m. %H:%M"
    } else if span < 600.0 {
        "%H:%M:%S"
    } else {
        "%H:%M"
    };
    fmt::time((secs * 1000.0) as i64, format)
}

/// Thin line chevron: `›` when collapsed, rotating to `⌄` when expanded.
fn paint_chevron(ui: &Ui, resp: &egui::Response, openness: f32) {
    let c = resp.rect.center();
    let s = 3.0;
    let angle = openness * std::f32::consts::FRAC_PI_2;
    let rot = egui::emath::Rot2::from_angle(angle);
    let points = [egui::vec2(-s * 0.6, -s), egui::vec2(s * 0.6, 0.0), egui::vec2(-s * 0.6, s)].map(|v| c + rot * v);
    let color = if resp.hovered() { ui.visuals().strong_text_color() } else { ui.visuals().weak_text_color() };
    ui.painter().add(egui::Shape::line(points.to_vec(), egui::Stroke::new(1.4_f32, color)));
}

impl eframe::App for App {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        let start = Instant::now();
        // Ctrl +/- zooms too; keep the setting in step so it is saved.
        let zoom = ctx.zoom_factor();
        if (zoom - self.config.ui_scale).abs() > 0.001 && !self.show_profiles {
            self.config.ui_scale = zoom;
            self.save_config();
        }
        // Background tabs keep receiving; their memory is bounded the same way.
        self.tab.mon.ingest();
        if std::mem::take(&mut self.tab.mon.filters_reverted) {
            // The broker refused the new filters: show and remember the ones in use.
            let bad = std::mem::replace(&mut self.tab.filters_edit, self.tab.mon.filters.clone());
            let profile = &mut self.config.profiles[self.tab.profile];
            profile.recent_filters.retain(|f| *f != bad);
            profile.remember_filters(&self.tab.mon.filters);
            self.save_config();
        }
        for (i, tab) in self.tabs.iter_mut().enumerate() {
            if i != self.active {
                tab.mon.ingest();
            }
        }
        self.check_selection();
        self.tab_shortcuts(ctx);
        self.drive_screenshot(ctx);
        egui::TopBottomPanel::top("top").show(ctx, |ui| {
            ui.add_space(2.0);
            self.tab_bar(ui);
            ui.separator();
            self.top_bar(ui);
            ui.add_space(4.0);
        });
        egui::TopBottomPanel::bottom("status").show(ctx, |ui| self.status_bar(ui));
        // Side panels keep their width when the window shrinks; cap them relative to the window
        // so the details in the middle always keep at least a quarter of it.
        let window_w = ctx.screen_rect().width();
        egui::SidePanel::left("tree")
            .resizable(true)
            .default_width(460.0)
            .width_range(220.0..=(window_w * 0.4).max(220.0))
            .show(ctx, |ui| self.tree_panel(ui));
        let chart = if self.tab.chart_window { self.chart_source() } else { None };
        if self.tab.chart_window && self.config.chart_docked {
            egui::SidePanel::right("chart")
                .resizable(true)
                .default_width(520.0)
                .width_range(260.0..=(window_w * 0.35).max(260.0))
                .show(ctx, |ui| match &chart {
                    Some((id, fields)) => self.chart_contents(ui, *id, fields),
                    None => {
                        ui.label(RichText::new(t!("chart.none")).weak());
                        if ui.small_button(t!("chart.close")).clicked() {
                            self.tab.chart_window = false;
                        }
                    }
                });
        }
        egui::CentralPanel::default().show(ctx, |ui| {
            egui::TopBottomPanel::bottom("send").show_inside(ui, |ui| self.send_panel(ui));
            self.details_panel(ui);
        });
        // Own window: movable and resizable, the details keep their room for the payload.
        if let Some((id, fields)) = chart.filter(|_| !self.config.chart_docked) {
            let path = self.tab.mon.tree.node(id).path.to_string();
            let mut open = true;
            egui::Window::new(format!("{} · {path}", t!("chart.title")))
                .id(egui::Id::new(("chart_window", self.tab.uid)))
                .open(&mut open)
                .default_size([640.0, 320.0])
                .show(ctx, |ui| self.chart_contents(ui, id, &fields));
            if !open {
                self.tab.chart_window = false;
            }
        }
        if self.show_profiles {
            self.profiles_window(ctx);
        }
        // Keep the msg/s figure moving while connected.
        if std::iter::once(&self.tab).chain(self.tabs.iter()).any(|t| t.mon.status == Status::Connected) {
            ctx.request_repaint_after(Duration::from_millis(500));
        }
        self.timings.frame = start.elapsed();
    }
}
