//! Terminal frontend: same core as the GUI, keyboard driven, works over SSH.

use std::io::{self, Write};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mqtt_manager::config::{Config, Profile, Protocol};
use mqtt_manager::monitor::{fmt, Monitor};
use mqtt_manager::mqtt::{Props, RepeatSpec, Status};
use mqtt_manager::payload::{self, View};
use mqtt_manager::tree::NodeId;
use mqtt_manager::update::{self, SharedUpdate, UpdateState};
use mqtt_manager::{i18n, t};
use ratatui::crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Modifier, Style, Stylize};
use ratatui::text::{Line, Span, Text};
use ratatui::widgets::{Block, Clear, Paragraph, Wrap};
use ratatui::{DefaultTerminal, Frame};

/// Redraw at most every 50 ms; new messages are ingested once per frame.
const FRAME: Duration = Duration::from_millis(50);
/// Redraw at least this often while idle (rates, fading highlights).
const IDLE_REDRAW: Duration = Duration::from_millis(500);
const FLASH: Duration = Duration::from_millis(1200);

/// Key bindings shown in the help popup: (keys, locale key of the description).
const KEYS: &[(&str, &str)] = &[
    ("↑↓ / j k", "tui.keys.move"),
    ("← → / h l", "tui.keys.fold"),
    ("Enter / Space", "tui.keys.toggle"),
    ("Tab / Shift+Tab", "tui.keys.pane"),
    ("PgUp PgDn g G", "tui.keys.page"),
    ("/", "tui.keys.filter"),
    ("+ / -", "tui.keys.all"),
    ("v", "tui.keys.view"),
    ("L", "tui.keys.live"),
    ("p", "tui.keys.publish"),
    ("y / Y", "tui.keys.copy"),
    ("c", "tui.keys.connect"),
    ("n / N", "tui.keys.profile"),
    ("x", "tui.keys.clear"),
    ("f", "tui.keys.search_payload"),
    ("s", "tui.keys.subscribe"),
    ("P", "tui.keys.pause"),
    ("* / '", "tui.keys.pin"),
    ("e", "tui.keys.export"),
    ("D", "tui.keys.delete_retained"),
    ("X", "tui.keys.stop_repeat"),
    ("t / w", "tui.keys.tab_new_close"),
    ("[ / ] / 1-9", "tui.keys.tab_switch"),
    ("q / Ctrl+C", "tui.keys.quit"),
];

#[derive(Clone, Copy, PartialEq)]
enum Focus {
    Tree,
    History,
    Payload,
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Normal,
    Filter,
    Publish,
    Help,
    /// Waiting for y/n before deleting the retained topics in `Tui::confirm`.
    Confirm,
    /// Editing the subscription filters in `Tui::sub_edit`.
    Subscribe,
}

#[derive(Default)]
struct PublishForm {
    topic: String,
    payload: String,
    qos: u8,
    retain: bool,
    /// MQTT 5 only.
    content_type: String,
    /// MQTT 5 only: `key=value; key=value`.
    user_props: String,
    repeat_ms: String,
    repeat_count: String,
    field: usize,
}

const FORM_FIELDS: usize = 8;

impl PublishForm {
    fn props(&self) -> Option<Props> {
        let content_type = Some(self.content_type.trim().to_owned()).filter(|s| !s.is_empty());
        let user: Vec<(String, String)> = self
            .user_props
            .split(';')
            .filter_map(|kv| kv.split_once('='))
            .map(|(k, v)| (k.trim().to_owned(), v.trim().to_owned()))
            .filter(|(k, _)| !k.is_empty())
            .collect();
        let props = Props { content_type, user, ..Props::default() };
        (!props.is_empty()).then_some(props)
    }

    fn text_mut(&mut self) -> Option<&mut String> {
        match self.field {
            0 => Some(&mut self.topic),
            1 => Some(&mut self.payload),
            4 => Some(&mut self.content_type),
            5 => Some(&mut self.user_props),
            6 => Some(&mut self.repeat_ms),
            7 => Some(&mut self.repeat_count),
            _ => None,
        }
    }
}

/// Everything that belongs to one connection.
struct Tab {
    profile: Profile,
    mon: Monitor,
    rows: Vec<NodeId>,
    rows_key: Option<(u64, usize, String)>,
    selected: Option<NodeId>,
    /// Serial of the selected node slot, to notice when the topic was evicted.
    selected_serial: u32,
    tree_offset: usize,
    history_sel: Option<u64>,
    history_offset: usize,
    payload_scroll: u16,
    view: View,
    rendered: Option<(u64, View, String)>,
    filter: String,
    /// The filter searches payloads instead of topic names.
    search_payload: bool,
}

impl Tab {
    fn new(config: &Config, profile: Profile) -> Self {
        Self {
            profile,
            mon: Monitor::new(Arc::new(|_| {}), config.memory_mb << 20, config.history_limit),
            rows: Vec::new(),
            rows_key: None,
            selected: None,
            selected_serial: 0,
            tree_offset: 0,
            history_sel: None,
            history_offset: 0,
            payload_scroll: 0,
            view: View::Auto,
            rendered: None,
            filter: String::new(),
            search_payload: false,
        }
    }
}

struct Tui {
    config: Config,
    /// The active tab. Its slot in `tabs` holds an idle placeholder.
    tab: Tab,
    tabs: Vec<Tab>,
    active: usize,
    update: SharedUpdate,
    focus: Focus,
    mode: Mode,
    confirm: Vec<String>,
    sub_edit: String,
    form: PublishForm,
    notice: Option<String>,
    draw_time: Duration,
    /// Heights of the panes from the last draw, for paging.
    tree_height: usize,
    history_height: usize,
    quit: bool,
}

/// Profiles to open as tabs: every -p, an ad-hoc -H connection, or else the
/// tabs open last time in the GUI, or the last used profile.
fn parse_args(config: &mut Config) -> Result<Vec<Profile>, String> {
    let mut args = std::env::args().skip(1);
    let mut profile_names = Vec::new();
    let mut adhoc = Profile { name: "ad hoc".into(), ..Profile::default() };
    let mut host = None;
    let mut port = None;
    let mut topics = Vec::new();
    let mut qos = None;
    let mut protocol = None;
    while let Some(a) = args.next() {
        let mut value = || args.next().ok_or_else(|| t!("tui.arg_needs_value", arg = a));
        match a.as_str() {
            "-h" | "--help" => {
                println!("{}", t!("tui.usage"));
                std::process::exit(0);
            }
            "-l" | "--lang" => {
                value()?;
            }
            "--no-update-check" => config.check_updates = false,
            "-p" | "--profile" => profile_names.push(value()?),
            "-H" | "--host" => host = Some(value()?),
            "-P" | "--port" => port = Some(value()?.parse::<u16>().map_err(|e| format!("--port: {e}"))?),
            "-t" | "--topic" => topics.push(value()?),
            "-u" | "--user" => adhoc.username = value()?,
            "-V" | "--mqtt" => {
                protocol = Some(match value()?.as_str() {
                    "3" | "3.1.1" | "4" => Protocol::V311,
                    "5" => Protocol::V5,
                    other => return Err(t!("tui.bad_protocol", value = other)),
                })
            }
            "-q" | "--qos" => qos = Some(value()?.parse::<u8>().map_err(|e| format!("--qos: {e}"))?.min(2)),
            "--tls" => adhoc.tls = true,
            other => return Err(t!("tui.unknown_option", arg = other)),
        }
    }
    let mut profiles = Vec::new();
    for name in &profile_names {
        let i = config
            .profiles
            .iter()
            .position(|p| p.name.eq_ignore_ascii_case(name) || p.host.eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                let names: Vec<&str> = config.profiles.iter().map(|p| p.name.as_str()).collect();
                t!("tui.profile_not_found", name = name, available = names.join(", "))
            })?;
        config.selected = i;
        profiles.push(config.profiles[i].clone());
    }
    if let Some(h) = host {
        adhoc.host = h;
        adhoc.port = port.unwrap_or(if adhoc.tls { 8883 } else { 1883 });
        adhoc.password = std::env::var("MQTT_PASSWORD").unwrap_or_default();
        profiles.push(adhoc);
    } else if let Some(port) = port {
        for p in &mut profiles {
            p.port = port;
        }
    }
    if profiles.is_empty() {
        profiles =
            config.tabs.iter().filter_map(|n| config.profile_index(n)).map(|i| config.profiles[i].clone()).collect();
    }
    if profiles.is_empty() {
        profiles.push(config.profiles[config.selected].clone());
    }
    for p in &mut profiles {
        if !topics.is_empty() {
            p.topics = topics.join(" ");
        }
        if let Some(q) = qos {
            p.qos = q;
        }
        if let Some(v) = protocol {
            p.protocol = v;
        }
    }
    Ok(profiles)
}

/// Copies text to the terminal's clipboard (works over SSH in most terminals).
fn osc52(text: &str) {
    const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(text.len() * 4 / 3 + 16);
    for chunk in text.as_bytes().chunks(3) {
        let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
        let n = (b[0] as u32) << 16 | (b[1] as u32) << 8 | b[2] as u32;
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(B64[(n >> (18 - 6 * i) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    let mut stdout = io::stdout();
    let _ = write!(stdout, "\x1b]52;c;{out}\x07");
    let _ = stdout.flush();
}

impl Tui {
    fn new(config: Config, profiles: Vec<Profile>) -> Self {
        let tabs: Vec<Tab> = profiles.into_iter().map(|p| Tab::new(&config, p)).collect();
        let tab = Tab::new(&config, tabs[0].profile.clone());
        let mut app = Self {
            config,
            tab,
            tabs,
            active: 0,
            update: SharedUpdate::default(),
            focus: Focus::Tree,
            mode: Mode::Normal,
            form: PublishForm { repeat_ms: "1000".into(), repeat_count: "10".into(), ..PublishForm::default() },
            confirm: Vec::new(),
            sub_edit: String::new(),
            notice: None,
            draw_time: Duration::ZERO,
            tree_height: 10,
            history_height: 10,
            quit: false,
        };
        // Move the first real tab in; its slot keeps the placeholder.
        std::mem::swap(&mut app.tab, &mut app.tabs[0]);
        app
    }

    fn switch_tab(&mut self, i: usize) {
        if i == self.active || i >= self.tabs.len() {
            return;
        }
        std::mem::swap(&mut self.tab, &mut self.tabs[self.active]);
        std::mem::swap(&mut self.tab, &mut self.tabs[i]);
        self.active = i;
        self.mode = Mode::Normal;
    }

    /// Opens a tab with the active tab's profile, disconnected; n/N picks another.
    fn new_tab(&mut self) {
        let tab = Tab::new(&self.config, self.tab.profile.clone());
        self.tabs.push(tab);
        let i = self.tabs.len() - 1;
        self.switch_tab(i);
    }

    fn close_tab(&mut self) {
        self.tab.mon.disconnect();
        if self.tabs.len() == 1 {
            self.tab = Tab::new(&self.config, self.tab.profile.clone());
            return;
        }
        let i = self.active;
        let next = if i + 1 < self.tabs.len() { i + 1 } else { i - 1 };
        self.switch_tab(next);
        self.tabs.remove(i);
        if self.active > i {
            self.active -= 1;
        }
    }

    fn tab_at(&self, i: usize) -> &Tab {
        if i == self.active {
            &self.tab
        } else {
            &self.tabs[i]
        }
    }

    /// Takes in new messages for all tabs; returns true if anything arrived.
    fn ingest_all(&mut self) -> bool {
        let mut any = self.tab.mon.ingest() > 0;
        if std::mem::take(&mut self.tab.mon.filters_reverted) {
            // The broker refused the new filters: remember the ones in use instead.
            let filters = self.tab.mon.filters.clone();
            self.tab.profile.remember_filters(&filters);
            if let Some(i) = self.config.profile_index(&self.tab.profile.name) {
                self.config.profiles[i].remember_filters(&filters);
                let _ = self.config.save();
            }
        }
        for (i, tab) in self.tabs.iter_mut().enumerate() {
            if i != self.active {
                any |= tab.mon.ingest() > 0;
            }
        }
        self.check_selection();
        any
    }

    fn connect(&mut self) {
        self.tab.selected = None;
        self.tab.history_sel = None;
        self.tab.rendered = None;
        self.tab.rows_key = None;
        self.tab.mon.connect(&self.tab.profile);
    }

    fn select(&mut self, id: NodeId) {
        if self.tab.selected != Some(id) {
            self.tab.selected = Some(id);
            self.tab.selected_serial = self.tab.mon.tree.node(id).serial;
            self.tab.history_sel = None;
            self.tab.history_offset = 0;
            self.tab.payload_scroll = 0;
        }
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

    fn flat(&self) -> bool {
        !self.tab.filter.trim().is_empty()
    }

    // ---- keys ------------------------------------------------------------

    fn key(&mut self, k: KeyEvent) {
        if k.modifiers.contains(KeyModifiers::CONTROL) && k.code == KeyCode::Char('c') {
            self.quit = true;
            return;
        }
        match self.mode {
            Mode::Help => self.mode = Mode::Normal,
            Mode::Filter => self.key_filter(k),
            Mode::Publish => self.key_publish(k),
            Mode::Normal => self.key_normal(k),
            Mode::Confirm => {
                if matches!(k.code, KeyCode::Char('y') | KeyCode::Char('Y')) {
                    let n = self.tab.mon.delete_retained(&self.confirm);
                    self.notice = Some(t!("retained.deleted", n = n));
                }
                self.confirm.clear();
                self.mode = Mode::Normal;
            }
            Mode::Subscribe => match k.code {
                KeyCode::Esc => self.mode = Mode::Normal,
                KeyCode::Enter => {
                    let text = self.sub_edit.clone();
                    if let Err(e) = self.tab.mon.set_filters(&text) {
                        // Stay in the prompt so the filter can be corrected.
                        self.notice = Some(e);
                        return;
                    }
                    let filters = self.tab.mon.filters.clone();
                    self.notice = Some(t!("tui.filters_set", filters = filters.clone()));
                    // Remember in the profile (and the saved config) for the next connect.
                    self.tab.profile.remember_filters(&filters);
                    if let Some(i) = self.config.profile_index(&self.tab.profile.name) {
                        self.config.profiles[i].remember_filters(&filters);
                        if let Err(e) = self.config.save() {
                            self.notice = Some(t!("config.not_saved", error = e));
                        }
                    }
                    self.mode = Mode::Normal;
                }
                // Up/Down page through the filters used before.
                KeyCode::Up | KeyCode::Down => {
                    let recent = &self.tab.profile.recent_filters;
                    if !recent.is_empty() {
                        let pos = recent.iter().position(|f| *f == self.sub_edit);
                        let next = match (pos, k.code) {
                            (None, _) => 0,
                            (Some(p), KeyCode::Up) => (p + 1).min(recent.len() - 1),
                            (Some(p), _) => p.saturating_sub(1),
                        };
                        self.sub_edit = recent[next].clone();
                    }
                }
                KeyCode::Backspace => {
                    self.sub_edit.pop();
                }
                KeyCode::Char(c) => self.sub_edit.push(c),
                _ => {}
            },
        }
    }

    /// Pins or unpins the selected topic; stored in the profile and saved.
    fn toggle_pin(&mut self) {
        let Some(id) = self.tab.selected else { return };
        let path = self.tab.mon.tree.node(id).path.to_string();
        let pinned = &mut self.tab.profile.pinned;
        if let Some(i) = pinned.iter().position(|p| *p == path) {
            pinned.remove(i);
        } else {
            pinned.push(path);
        }
        if let Some(i) = self.config.profile_index(&self.tab.profile.name) {
            self.config.profiles[i].pinned = self.tab.profile.pinned.clone();
            if let Err(e) = self.config.save() {
                self.notice = Some(t!("config.not_saved", error = e));
            }
        }
    }

    /// Selects the next pinned topic after the current one.
    fn next_pin(&mut self) {
        let ids: Vec<NodeId> = self.tab.profile.pinned.iter().filter_map(|p| self.tab.mon.tree.get(p)).collect();
        if ids.is_empty() {
            return;
        }
        let pos = self.tab.selected.and_then(|s| ids.iter().position(|&i| i == s));
        let next = ids[pos.map_or(0, |p| (p + 1) % ids.len())];
        self.tab.filter.clear();
        self.tab.mon.tree.reveal(next);
        self.select(next);
    }

    fn key_filter(&mut self, k: KeyEvent) {
        match k.code {
            KeyCode::Esc => {
                self.tab.filter.clear();
                self.mode = Mode::Normal;
            }
            KeyCode::Enter | KeyCode::Down | KeyCode::Tab => self.mode = Mode::Normal,
            KeyCode::Backspace => {
                self.tab.filter.pop();
            }
            KeyCode::Char(c) => self.tab.filter.push(c),
            _ => {}
        }
        self.tab.tree_offset = 0;
    }

    fn key_publish(&mut self, k: KeyEvent) {
        let v5 = self.tab.mon.protocol == mqtt_manager::config::Protocol::V5;
        let ctrl = k.modifiers.contains(KeyModifiers::CONTROL);
        let f = &mut self.form;
        // MQTT 5 fields are skipped for 3.1.1 connections.
        let step = |field: usize, forward: bool| {
            let mut x = field;
            loop {
                x = if forward { (x + 1) % FORM_FIELDS } else { (x + FORM_FIELDS - 1) % FORM_FIELDS };
                if v5 || !(4..=5).contains(&x) {
                    return x;
                }
            }
        };
        match k.code {
            KeyCode::Esc => self.mode = Mode::Normal,
            KeyCode::Tab => f.field = step(f.field, true),
            KeyCode::BackTab => f.field = step(f.field, false),
            KeyCode::Enter => self.send(),
            KeyCode::Char('r') if ctrl => self.start_repeat(),
            KeyCode::Char('j') if ctrl && f.field == 1 => f.payload.push('\n'),
            KeyCode::Char('u') if ctrl => {
                if let Some(t) = f.text_mut() {
                    t.clear();
                }
            }
            KeyCode::Backspace => {
                if let Some(t) = f.text_mut() {
                    t.pop();
                }
            }
            KeyCode::Left if f.field == 2 => f.qos = f.qos.saturating_sub(1),
            KeyCode::Right if f.field == 2 => f.qos = (f.qos + 1).min(2),
            KeyCode::Char(c) => match f.field {
                2 if ('0'..='2').contains(&c) => f.qos = c as u8 - b'0',
                3 if c == ' ' => f.retain = !f.retain,
                6 | 7 if !c.is_ascii_digit() => {}
                _ => {
                    if let Some(t) = f.text_mut() {
                        t.push(c);
                    }
                }
            },
            _ => {}
        }
    }

    fn start_repeat(&mut self) {
        let topic = self.form.topic.trim().to_owned();
        if topic.is_empty() || topic.contains(['+', '#']) {
            self.notice = Some(t!("publish.bad_topic").into());
            return;
        }
        if self.tab.mon.status != Status::Connected {
            self.notice = Some(t!("publish.not_connected").into());
            return;
        }
        let spec = RepeatSpec {
            topic,
            payload: self.form.payload.clone(),
            qos: self.form.qos,
            retain: self.form.retain,
            props: self.form.props(),
            interval_ms: self.form.repeat_ms.parse().unwrap_or(1000).max(1),
            count: self.form.repeat_count.parse().unwrap_or(0),
        };
        self.tab.mon.start_repeat(spec);
        self.mode = Mode::Normal;
    }

    fn send(&mut self) {
        let topic = self.form.topic.trim().to_owned();
        if topic.is_empty() || topic.contains(['+', '#']) {
            self.notice = Some(t!("publish.bad_topic").into());
        } else if self.tab.mon.status != Status::Connected {
            self.notice = Some(t!("publish.not_connected").into());
        } else if self.tab.mon.publish(
            topic.clone(),
            self.form.payload.clone().into_bytes(),
            self.form.qos,
            self.form.retain,
            self.form.props(),
        ) {
            self.notice = Some(t!("publish.sent", topic = topic, n = self.form.payload.len()));
        }
    }

    fn key_normal(&mut self, k: KeyEvent) {
        self.notice = None;
        match k.code {
            KeyCode::Char('q') => self.quit = true,
            KeyCode::Char('t') => self.new_tab(),
            KeyCode::Char('w') => self.close_tab(),
            KeyCode::Char(']') => self.switch_tab((self.active + 1) % self.tabs.len()),
            KeyCode::Char('[') => self.switch_tab((self.active + self.tabs.len() - 1) % self.tabs.len()),
            KeyCode::Char(c @ '1'..='9') => self.switch_tab(c as usize - '1' as usize),
            KeyCode::Char('?') => self.mode = Mode::Help,
            KeyCode::Char('P') => self.tab.mon.paused = !self.tab.mon.paused,
            KeyCode::Char('X') => self.tab.mon.stop_repeat(),
            KeyCode::Char('*') => self.toggle_pin(),
            KeyCode::Char('\'') => self.next_pin(),
            KeyCode::Char('s') => {
                self.sub_edit = self.tab.mon.filters.clone();
                self.mode = Mode::Subscribe;
            }
            KeyCode::Char('f') => {
                self.tab.search_payload = true;
                self.tab.rows_key = None;
                self.mode = Mode::Filter;
                self.focus = Focus::Tree;
            }
            KeyCode::Char('e') => {
                if let Some(id) = self.tab.selected {
                    let path = self.tab.mon.tree.node(id).path.to_string();
                    let file = mqtt_manager::monitor::export_path(&self.tab.profile.name, &path);
                    self.notice = Some(match self.tab.mon.export(id, true, &file) {
                        Ok(n) => t!("export.done", n = n, path = file.display()),
                        Err(e) => t!("export.failed", error = e),
                    });
                }
            }
            KeyCode::Char('D') => {
                if let Some(id) = self.tab.selected {
                    self.confirm = self.tab.mon.retained_topics(id, true);
                    if self.confirm.is_empty() {
                        self.notice = Some(t!("retained.none").into());
                    } else {
                        self.mode = Mode::Confirm;
                    }
                }
            }
            KeyCode::Char('/') => {
                self.tab.search_payload = false;
                self.tab.rows_key = None;
                self.mode = Mode::Filter;
                self.focus = Focus::Tree;
            }
            KeyCode::Esc if !self.tab.filter.is_empty() => {
                self.tab.filter.clear();
                if let Some(id) = self.tab.selected {
                    self.tab.mon.tree.reveal(id);
                }
            }
            KeyCode::Tab => {
                self.focus = match self.focus {
                    Focus::Tree => Focus::History,
                    Focus::History => Focus::Payload,
                    Focus::Payload => Focus::Tree,
                }
            }
            KeyCode::BackTab => {
                self.focus = match self.focus {
                    Focus::Tree => Focus::Payload,
                    Focus::History => Focus::Tree,
                    Focus::Payload => Focus::History,
                }
            }
            KeyCode::Char('v') => {
                self.tab.view = self.tab.view.next();
                self.tab.payload_scroll = 0;
            }
            KeyCode::Char('L') => {
                self.tab.history_sel = None;
                self.tab.history_offset = 0;
            }
            KeyCode::Char('p') => {
                if let Some(id) = self.tab.selected {
                    self.form.topic = self.tab.mon.tree.node(id).path.to_string();
                }
                self.form.field = if self.form.topic.is_empty() { 0 } else { 1 };
                self.mode = Mode::Publish;
            }
            KeyCode::Char('y') => {
                if let Some(id) = self.tab.selected {
                    osc52(&self.tab.mon.tree.node(id).path);
                    self.notice = Some(t!("copy.topic").into());
                }
            }
            KeyCode::Char('Y') => {
                if let Some(e) = self.current_entry() {
                    let text = String::from_utf8_lossy(&e.payload).into_owned();
                    osc52(&text);
                    self.notice = Some(t!("copy.payload", n = text.len()));
                }
            }
            KeyCode::Char('c') => {
                if self.tab.mon.active() {
                    self.tab.mon.disconnect();
                } else {
                    self.connect();
                }
            }
            KeyCode::Char('n') | KeyCode::Char('N') if !self.tab.mon.active() => {
                let n = self.config.profiles.len();
                let step = if k.code == KeyCode::Char('n') { 1 } else { n - 1 };
                self.config.selected = (self.config.selected + step) % n;
                self.tab.profile = self.config.profiles[self.config.selected].clone();
            }
            KeyCode::Char('x') => {
                self.tab.mon.clear();
                self.tab.selected = None;
                self.tab.history_sel = None;
                self.tab.rendered = None;
            }
            KeyCode::Char('+') => self.tab.mon.tree.set_expanded_all(true),
            KeyCode::Char('-') => self.tab.mon.tree.set_expanded_all(false),
            _ => match self.focus {
                Focus::Tree => self.key_tree(k),
                Focus::History => self.key_history(k),
                Focus::Payload => self.key_payload(k),
            },
        }
    }

    fn key_tree(&mut self, k: KeyEvent) {
        self.refresh_rows();
        if self.tab.rows.is_empty() {
            return;
        }
        let last = self.tab.rows.len() - 1;
        let pos = self.tab.selected.and_then(|s| self.tab.rows.iter().position(|&r| r == s));
        let page = self.tree_height.max(1);
        let target = match (k.code, pos) {
            (KeyCode::Up | KeyCode::Char('k'), Some(p)) => Some(p.saturating_sub(1)),
            (KeyCode::Down | KeyCode::Char('j'), Some(p)) => Some((p + 1).min(last)),
            (KeyCode::PageUp, Some(p)) => Some(p.saturating_sub(page)),
            (KeyCode::PageDown, Some(p)) => Some((p + page).min(last)),
            (KeyCode::Home | KeyCode::Char('g'), _) => Some(0),
            (KeyCode::End | KeyCode::Char('G'), _) => Some(last),
            (KeyCode::Up | KeyCode::Down | KeyCode::Char('j' | 'k') | KeyCode::PageUp | KeyCode::PageDown, None) => {
                Some(0)
            }
            _ => None,
        };
        if let Some(t) = target {
            self.select(self.tab.rows[t]);
            return;
        }
        let Some(p) = pos else { return };
        let id = self.tab.rows[p];
        let node = self.tab.mon.tree.node(id);
        let flat = self.flat();
        match k.code {
            KeyCode::Right | KeyCode::Char('l') if !flat && !node.children.is_empty() && !node.expanded => {
                self.tab.mon.tree.toggle(id)
            }
            KeyCode::Enter | KeyCode::Char(' ') if !flat && !node.children.is_empty() => self.tab.mon.tree.toggle(id),
            KeyCode::Enter if flat => {
                // Leave the filter and show the topic in the tree.
                self.tab.filter.clear();
                self.tab.mon.tree.reveal(id);
            }
            KeyCode::Left | KeyCode::Char('h') if !flat => {
                if node.expanded && !node.children.is_empty() {
                    self.tab.mon.tree.toggle(id);
                } else if node.depth > 1 {
                    let parent = node.parent;
                    self.select(parent);
                }
            }
            _ => {}
        }
    }

    fn key_history(&mut self, k: KeyEvent) {
        let Some(id) = self.tab.selected else { return };
        let node = self.tab.mon.tree.node(id);
        let n = node.history.len();
        if n == 0 {
            return;
        }
        // Index counted from the newest entry.
        let cur = self
            .tab
            .history_sel
            .and_then(|s| node.history.binary_search_by_key(&s, |e| e.seq).ok())
            .map(|i| n - 1 - i)
            .unwrap_or(0);
        let page = self.history_height.max(1);
        let next = match k.code {
            KeyCode::Up | KeyCode::Char('k') => cur.saturating_sub(1),
            KeyCode::Down | KeyCode::Char('j') => (cur + 1).min(n - 1),
            KeyCode::PageUp => cur.saturating_sub(page),
            KeyCode::PageDown => (cur + page).min(n - 1),
            KeyCode::Home | KeyCode::Char('g') => 0,
            KeyCode::End | KeyCode::Char('G') => n - 1,
            _ => return,
        };
        self.tab.history_sel = Some(node.history[n - 1 - next].seq);
        self.tab.payload_scroll = 0;
    }

    fn key_payload(&mut self, k: KeyEvent) {
        let s = &mut self.tab.payload_scroll;
        match k.code {
            KeyCode::Up | KeyCode::Char('k') => *s = s.saturating_sub(1),
            KeyCode::Down | KeyCode::Char('j') => *s = s.saturating_add(1),
            KeyCode::PageUp => *s = s.saturating_sub(20),
            KeyCode::PageDown => *s = s.saturating_add(20),
            KeyCode::Home | KeyCode::Char('g') => *s = 0,
            _ => {}
        }
    }

    /// Rows the info pane needs beyond the two fixed lines.
    fn props_rows(&self) -> usize {
        let props = self.current_entry().and_then(|e| e.props.as_deref()).map_or(0, |p| fmt::props(p).len().min(8));
        let extra = match (self.tab.selected, self.current_entry()) {
            (Some(id), Some(e)) => self.extra_info(id, e.seq).len(),
            _ => 0,
        };
        props + extra
    }

    /// Sparkline of the first numeric field and the diff to the previous message.
    fn extra_info(&self, id: NodeId, seq: u64) -> Vec<Line<'static>> {
        const BARS: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
        let dim = Style::new().fg(Color::DarkGray);
        let node = self.tab.mon.tree.node(id);
        let mut out = Vec::new();
        if let Some(newest) = node.last() {
            if let Some(field) = mqtt_manager::analysis::numeric_fields(&newest.payload).into_iter().next() {
                let values: Vec<f64> = node
                    .history
                    .iter()
                    .rev()
                    .take(60)
                    .filter_map(|e| mqtt_manager::analysis::extract(&e.payload, &field))
                    .collect();
                if values.len() > 1 {
                    let (lo, hi) = values.iter().fold((f64::MAX, f64::MIN), |(a, b), v| (a.min(*v), b.max(*v)));
                    let bars: String = values
                        .iter()
                        .rev()
                        .map(|v| {
                            let x = if hi > lo { (v - lo) / (hi - lo) } else { 0.5 };
                            BARS[((x * 7.0).round() as usize).min(7)]
                        })
                        .collect();
                    let name = if field.is_empty() { "value".to_owned() } else { field };
                    out.push(Line::from(vec![
                        Span::styled(format!("{name}: "), dim),
                        Span::styled(bars, Style::new().fg(Color::Cyan)),
                        Span::styled(format!("  {lo} … {hi}"), dim),
                    ]));
                }
            }
        }
        if let Ok(i) = node.history.binary_search_by_key(&seq, |e| e.seq) {
            if i > 0 {
                let changes = mqtt_manager::analysis::diff(&node.history[i - 1].payload, &node.history[i].payload);
                for c in changes.iter().take(3) {
                    out.push(Line::from(vec![Span::styled("Δ ", dim), Span::raw(c.clone())]));
                }
            }
        }
        out
    }

    fn current_entry(&self) -> Option<&mqtt_manager::tree::Entry> {
        let node = self.tab.mon.tree.node(self.tab.selected?);
        self.tab.history_sel.and_then(|s| node.entry(s)).or_else(|| node.last())
    }

    // ---- drawing ---------------------------------------------------------

    fn draw(&mut self, f: &mut Frame) {
        let [tabs, top, main, bottom] =
            Layout::vertical([Constraint::Length(1), Constraint::Length(1), Constraint::Min(0), Constraint::Length(1)])
                .areas(f.area());
        self.draw_tabs(f, tabs);
        let [left, right] = Layout::horizontal([Constraint::Percentage(42), Constraint::Min(0)]).areas(main);
        let [info, body, history] = Layout::vertical([
            Constraint::Length(4 + self.props_rows() as u16),
            Constraint::Percentage(45),
            Constraint::Min(4),
        ])
        .areas(right);

        self.draw_top(f, top);
        self.draw_tree(f, left);
        self.draw_details(f, info, body, history);
        self.draw_status(f, bottom);
        match self.mode {
            Mode::Publish => self.draw_publish(f),
            Mode::Help => draw_help(f),
            Mode::Confirm => {
                let area = centered(f.area(), 70, 5);
                f.render_widget(Clear, area);
                let mut lines = vec![Line::from(t!("retained.confirm", n = self.confirm.len())).bold()];
                lines.push(
                    Line::from(self.confirm.iter().take(3).cloned().collect::<Vec<_>>().join(", ")).fg(Color::DarkGray),
                );
                lines.push(Line::from(t!("tui.confirm_keys")).fg(Color::Yellow));
                f.render_widget(
                    Paragraph::new(lines).block(Block::bordered().border_style(Style::new().fg(Color::Yellow))),
                    area,
                );
            }
            Mode::Subscribe => {
                let area = centered(f.area(), 80, 3);
                f.render_widget(Clear, area);
                let block = Block::bordered()
                    .border_style(Style::new().fg(Color::Cyan))
                    .title(format!(" {} ", t!("filters.tooltip")))
                    .title_bottom(format!(" {} ", t!("tui.filter_history")));
                f.render_widget(Paragraph::new(format!("{}▏", self.sub_edit)).block(block), area);
            }
            _ => {}
        }
    }

    fn pane(&self, title: String, focus: Focus) -> Block<'static> {
        let style = if self.focus == focus && self.mode == Mode::Normal {
            Style::new().fg(Color::Cyan)
        } else {
            Style::new().fg(Color::DarkGray)
        };
        Block::bordered().border_style(style).title(title)
    }

    fn draw_tabs(&self, f: &mut Frame, area: Rect) {
        let mut spans = Vec::new();
        for i in 0..self.tabs.len() {
            let tab = self.tab_at(i);
            let color = match tab.mon.status {
                Status::Disconnected => Color::DarkGray,
                Status::Connecting => Color::Yellow,
                Status::Connected => Color::Green,
                Status::Error(_) => Color::Red,
            };
            let style = if i == self.active { Style::new().bold().bg(Color::Indexed(237)) } else { Style::new() };
            spans.push(Span::styled(format!(" {} ", i + 1), style.fg(Color::DarkGray)));
            spans.push(Span::styled("●", style.fg(color)));
            spans.push(Span::styled(format!(" {} ", tab.profile.name), style));
            let rate = tab.mon.rate();
            if tab.mon.status == Status::Connected && rate >= 0.5 {
                spans.push(Span::styled(format!("{rate:.0}/s "), style.fg(Color::DarkGray)));
            }
            spans.push(Span::raw(" "));
        }
        spans.push(Span::styled(t!("tui.tabs_hint"), Style::new().fg(Color::DarkGray)));
        if let UpdateState::Available(r) = &*self.update.lock().expect("update state") {
            let text = format!("   {}: {}", t!("update.available", version = r.version), r.url);
            spans.push(Span::styled(text, Style::new().fg(Color::Green).bold()));
        }
        f.render_widget(Line::from(spans), area);
    }

    fn draw_top(&self, f: &mut Frame, area: Rect) {
        let (status, color) = match &self.tab.mon.status {
            Status::Disconnected => (t!("status.disconnected").to_string(), Color::DarkGray),
            Status::Connecting => (t!("status.connecting").to_string(), Color::Yellow),
            Status::Connected => (t!("status.connected").to_string(), Color::Green),
            Status::Error(e) => (t!("status.error", error = e), Color::Red),
        };
        let mut spans = vec![
            Span::styled(format!(" {} ", self.tab.profile.name), Style::new().bold().reversed()),
            Span::raw(" "),
            Span::styled(status, Style::new().fg(color).bold()),
        ];
        if self.tab.mon.active() {
            spans.push(Span::styled(format!("  {}", self.tab.mon.connection), Style::new().fg(Color::DarkGray)));
        } else {
            spans.push(Span::styled(format!("  {}", t!("tui.connect_hint")), Style::new().fg(Color::DarkGray)));
        }
        if self.tab.mon.paused {
            let text = format!("  {}", t!("pause.resume", n = self.tab.mon.pending()));
            spans.push(Span::styled(text, Style::new().fg(Color::Black).bg(Color::Yellow)));
        }
        if let Some(r) = self.tab.mon.repeat.filter(|r| r.running) {
            let total = if r.total == 0 { "∞".to_owned() } else { r.total.to_string() };
            spans.push(Span::styled(
                format!("  {} (X)", t!("repeat.status", sent = r.sent, total = total)),
                Style::new().fg(Color::Cyan),
            ));
        }
        if let Some(n) = self.notice.as_ref().or(self.tab.mon.notice.as_ref()) {
            spans.push(Span::styled(format!("  {n}"), Style::new().fg(Color::Yellow)));
        }
        f.render_widget(Line::from(spans), area);
    }

    fn draw_tree(&mut self, f: &mut Frame, area: Rect) {
        self.refresh_rows();
        let flat = self.flat();
        let title = if self.mode == Mode::Filter || flat {
            let filter = format!("{}{}", self.tab.filter, if self.mode == Mode::Filter { "▏" } else { "" });
            let n = self.tab.rows.len();
            let text = if self.tab.search_payload {
                t!("tree.search_title", filter = filter, n = n)
            } else {
                t!("tree.filter_title", filter = filter, n = n)
            };
            format!(" {text} ")
        } else {
            format!(" {} ", t!("tree.title", n = self.tab.mon.tree.topics))
        };
        let block = self.pane(title, Focus::Tree);
        let inner = block.inner(area);
        f.render_widget(block, area);
        let h = inner.height as usize;
        self.tree_height = h;
        if self.tab.rows.is_empty() {
            let text = if self.tab.mon.tree.node_count() == 0 { t!("tree.empty") } else { t!("tree.no_match") };
            f.render_widget(Paragraph::new(text).fg(Color::DarkGray), inner);
            return;
        }

        // Keep the selection on screen; only the visible slice is built.
        if let Some(p) = self.tab.selected.and_then(|s| self.tab.rows.iter().position(|&r| r == s)) {
            if p < self.tab.tree_offset {
                self.tab.tree_offset = p;
            } else if p >= self.tab.tree_offset + h {
                self.tab.tree_offset = p + 1 - h;
            }
        }
        self.tab.tree_offset = self.tab.tree_offset.min(self.tab.rows.len().saturating_sub(h));

        let now = Instant::now();
        let end = (self.tab.tree_offset + h).min(self.tab.rows.len());
        let mut lines = Vec::with_capacity(h);
        for i in self.tab.tree_offset..end {
            let id = self.tab.rows[i];
            let node = self.tab.mon.tree.node(id);
            let fresh = node.touched.is_some_and(|t| now.duration_since(t) < FLASH);
            let has_children = !node.children.is_empty();
            let count = if has_children { node.total } else { node.count };
            let has_messages = node.count > 0;
            let mut spans = Vec::with_capacity(5);
            if !flat {
                let marker = match (has_children, node.expanded) {
                    (false, _) => "  ",
                    (true, true) => "▾ ",
                    (true, false) => "▸ ",
                };
                spans.push(Span::raw(format!("{}{marker}", "  ".repeat(node.depth.saturating_sub(1) as usize))));
            }
            let label = if flat { &*node.path } else { &*node.name };
            if self.tab.profile.pinned.iter().any(|p| **p == *node.path) {
                spans.push(Span::styled("★ ", Style::new().fg(Color::Yellow)));
            }
            let mut style = Style::new();
            if has_messages {
                style = style.add_modifier(Modifier::BOLD);
            }
            if fresh {
                style = style.fg(Color::Green);
            }
            spans.push(Span::styled(
                if label.is_empty() { t!("tree.empty_segment").to_string() } else { label.to_string() },
                style,
            ));
            spans.push(Span::styled(format!(" {count}"), Style::new().fg(Color::DarkGray)));
            let mut line_style = Style::new();
            if self.tab.selected == Some(id) {
                line_style = if self.focus == Focus::Tree {
                    Style::new().bg(Color::Indexed(24))
                } else {
                    Style::new().bg(Color::Indexed(237))
                };
            }
            if has_messages {
                let preview = self.tab.mon.tree.preview(id, 60).to_string();
                spans.push(Span::styled(format!(" {preview}"), Style::new().fg(Color::Gray)));
            }
            lines.push(Line::from(spans).style(line_style));
        }
        f.render_widget(Paragraph::new(lines), inner);
    }

    fn draw_details(&mut self, f: &mut Frame, info: Rect, body: Rect, history: Rect) {
        let Some(id) = self.tab.selected else {
            let block = self.pane(format!(" {} ", t!("details.title")), Focus::Payload);
            let text = Text::from(vec![
                Line::from(t!("details.select_tui")),
                Line::from(""),
                Line::from(t!("details.config", n = self.config.profiles.len())).fg(Color::DarkGray),
                Line::from(mqtt_manager::config::path().map(|p| p.display().to_string()).unwrap_or_default())
                    .fg(Color::DarkGray),
            ]);
            f.render_widget(Paragraph::new(text).block(block), info.union(body).union(history));
            return;
        };
        let stats = self.tab.mon.topic_stats(id);
        let node = self.tab.mon.tree.node(id);
        let path = node.path.to_string();

        let Some(newest) = node.last() else {
            let block = Block::bordered().title(format!(" {path} "));
            let text = format!(
                "No messages on this topic · {} messages in {} direct subtopics",
                node.total,
                node.children.len()
            );
            f.render_widget(Paragraph::new(text).block(block), info.union(body).union(history));
            return;
        };
        let msg = self.tab.history_sel.and_then(|s| node.entry(s)).unwrap_or(newest);
        let idx = node.history.binary_search_by_key(&msg.seq, |e| e.seq).unwrap_or(0);
        let delta = idx.checked_sub(1).map(|i| fmt::delta(msg.time_ms - node.history[i].time_ms));

        let dim = Style::new().fg(Color::DarkGray);
        let info_lines = vec![
            Line::from(vec![
                Span::raw(t!("details.received", n = node.count)),
                Span::styled(
                    format!(
                        " · {} stored ({} payload) · {:.1} msg/s (10 s) · oldest {}",
                        node.history.len(),
                        fmt::bytes(stats.payload_bytes),
                        stats.rate,
                        fmt::time(stats.oldest_ms.unwrap_or(0), "%H:%M:%S")
                    ),
                    dim,
                ),
            ]),
            Line::from(vec![
                Span::styled(format!("#{} ", msg.seq), Style::new().bold()),
                Span::raw(fmt::time(msg.time_ms, "%Y-%m-%d %H:%M:%S%.3f")),
                Span::styled(
                    format!(
                        "  Δ {}  QoS {}  {}  {} B  {}",
                        delta.unwrap_or_else(|| "–".into()),
                        msg.qos,
                        if msg.retain { t!("details.retain") } else { t!("details.no_retain") },
                        msg.payload.len(),
                        fmt::kind(&msg.payload)
                    ),
                    dim,
                ),
                if self.tab.history_sel.is_none() {
                    Span::styled(format!("  {}", t!("details.live_tag")), Style::new().fg(Color::Green).bold())
                } else {
                    Span::styled(format!("  {}", t!("details.live_key")), dim)
                },
            ]),
        ];
        let mut info_lines = info_lines;
        for line in self.extra_info(id, msg.seq) {
            info_lines.push(line);
        }
        if let Some(props) = &msg.props {
            for (label, value) in fmt::props(props).into_iter().take(8) {
                info_lines.push(Line::from(vec![Span::styled(format!("{label}: "), dim), Span::raw(value)]));
            }
        }
        let info_block =
            Block::bordered().border_style(dim).title(Span::styled(format!(" {path} "), Style::new().bold()));
        f.render_widget(Paragraph::new(info_lines).block(info_block), info);

        // Payload
        if self.tab.rendered.as_ref().map(|(s, v, _)| (*s, *v)) != Some((msg.seq, self.tab.view)) {
            self.tab.rendered = Some((msg.seq, self.tab.view, payload::render_for(&msg.payload, self.tab.view, &path)));
        }
        let view = self.tab.view.label();
        let text = self.tab.rendered.as_ref().map(|r| r.2.as_str()).unwrap_or_default();
        let block = self.pane(format!(" {} ", t!("view.title", view = view)), Focus::Payload);
        f.render_widget(Paragraph::new(text).block(block).scroll((self.tab.payload_scroll, 0)), body);

        // History, newest first, only the visible slice.
        let block = self.pane(format!(" {} ", t!("history.title", n = node.history.len())), Focus::History);
        let inner = block.inner(history);
        f.render_widget(block, history);
        let h = (inner.height as usize).saturating_sub(1);
        self.history_height = h;
        let n = node.history.len();
        let cur = n - 1 - idx;
        if cur < self.tab.history_offset {
            self.tab.history_offset = cur;
        } else if cur >= self.tab.history_offset + h {
            self.tab.history_offset = cur + 1 - h;
        }
        let mut lines = vec![Line::from(format!(
            "{:>8}  {:<12}  {:>9}  Q R  {:>7}  Payload",
            "seq",
            t!("history.time"),
            "Δ",
            t!("history.bytes")
        ))
        .style(dim)];
        for i in self.tab.history_offset..(self.tab.history_offset + h).min(n) {
            let j = n - 1 - i;
            let m = &node.history[j];
            let delta = if j > 0 { fmt::delta(m.time_ms - node.history[j - 1].time_ms) } else { String::new() };
            let line = format!(
                "{:>8}  {:<12}  {:>9}  {} {}  {:>7}  {}",
                m.seq,
                fmt::time(m.time_ms, "%H:%M:%S%.3f"),
                delta,
                m.qos,
                if m.retain { "R" } else { "·" },
                m.payload.len(),
                payload::preview(&m.payload, 200)
            );
            let style = if m.seq == msg.seq {
                if self.focus == Focus::History {
                    Style::new().bg(Color::Indexed(24))
                } else {
                    Style::new().bg(Color::Indexed(237))
                }
            } else {
                Style::new()
            };
            lines.push(Line::from(line).style(style));
        }
        f.render_widget(Paragraph::new(lines), inner);
    }

    fn draw_status(&self, f: &mut Frame, area: Rect) {
        let t = &self.tab.mon.tree;
        let mut left = format!(
            " {} · {} · {} · {} · {}",
            t!("bar.topics", n = t.topics),
            t!("bar.nodes", n = t.node_count()),
            t!("bar.messages", n = t.messages),
            t!("bar.rate", rate = format!("{:.0}", self.tab.mon.rate())),
            t!("bar.memory", used = fmt::bytes(t.bytes), budget = fmt::bytes(t.budget)),
        );
        let [m1, m5, m15] = self.tab.mon.last_minutes;
        left.push_str(&format!(
            " · {}",
            t!("bar.last_minutes", m1 = fmt::count(m1), m5 = fmt::count(m5), m15 = fmt::count(m15))
        ));
        if self.tab.mon.dropped > 0 {
            left.push_str(&format!(" · {}", t!("bar.dropped", n = self.tab.mon.dropped)));
        }
        let right = format!(
            "{} ",
            t!(
                "bar.timings_tui",
                version = env!("CARGO_PKG_VERSION"),
                frame = format!("{:.1}", self.draw_time.as_secs_f64() * 1000.0),
                n = self.tab.mon.ingest_batch,
                ingest = format!("{:.2}", self.tab.mon.ingest_time.as_secs_f64() * 1000.0)
            )
        );
        let [l, r] =
            Layout::horizontal([Constraint::Min(0), Constraint::Length(right.chars().count() as u16)]).areas(area);
        f.render_widget(Line::from(left).style(Style::new().fg(Color::Gray).bg(Color::Indexed(235))), l);
        f.render_widget(Line::from(right).style(Style::new().fg(Color::DarkGray).bg(Color::Indexed(235))), r);
    }

    fn draw_publish(&self, f: &mut Frame) {
        let area = centered(f.area(), 84, 17);
        f.render_widget(Clear, area);
        let block =
            Block::bordered().border_style(Style::new().fg(Color::Cyan)).title(format!(" {} ", t!("publish.dialog")));
        let inner = block.inner(area);
        f.render_widget(block, area);
        let fm = &self.form;
        let mark = |i: usize| {
            if fm.field == i {
                Style::new().fg(Color::Cyan).bold()
            } else {
                Style::new().fg(Color::DarkGray)
            }
        };
        let cursor = |i: usize| if fm.field == i { "▏" } else { "" };
        let [t, p, o, v5row, rep_row] = Layout::vertical([
            Constraint::Length(1),
            Constraint::Min(3),
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Length(1),
        ])
        .areas(inner);
        if self.tab.mon.protocol == mqtt_manager::config::Protocol::V5 {
            f.render_widget(
                Line::from(vec![
                    Span::styled(format!("{} ", t!("props.content_type")), mark(4)),
                    Span::raw(format!("{}{}", fm.content_type, cursor(4))),
                    Span::raw("   "),
                    Span::styled(format!("{} ", t!("props.user")), mark(5)),
                    Span::raw(format!("{}{}", fm.user_props, cursor(5))),
                    Span::styled(
                        if fm.user_props.is_empty() { " k=v; k=v" } else { "" },
                        Style::new().fg(Color::DarkGray),
                    ),
                ]),
                v5row,
            );
        }
        f.render_widget(
            Line::from(vec![
                Span::styled(format!("{} ", t!("repeat.title")), Style::new().fg(Color::DarkGray)),
                Span::styled(format!("{} ", t!("repeat.every")), mark(6)),
                Span::raw(format!("{}{} ms", fm.repeat_ms, cursor(6))),
                Span::raw("  "),
                Span::styled(format!("{} ", t!("repeat.count")), mark(7)),
                Span::raw(format!("{}{}", fm.repeat_count, cursor(7))),
                Span::styled(format!("   {}", t!("tui.repeat_hint")), Style::new().fg(Color::DarkGray)),
            ]),
            rep_row,
        );
        f.render_widget(
            Line::from(vec![
                Span::styled(format!("{:<9}", t!("publish.topic_label")), mark(0)),
                Span::raw(format!("{}{}", fm.topic, cursor(0))),
            ]),
            t,
        );
        let payload = Paragraph::new(format!("{}{}", fm.payload, cursor(1))).wrap(Wrap { trim: false }).block(
            Block::bordered().border_style(mark(1)).title(Span::styled(
                format!(
                    " {}{} ",
                    t!("publish.payload_label", n = fm.payload.len()),
                    payload::json_warning(&fm.payload).map(|w| format!(" · {w}")).unwrap_or_default()
                ),
                mark(1),
            )),
        );
        f.render_widget(payload, p);
        f.render_widget(
            Line::from(vec![
                Span::styled("QoS ", mark(2)),
                Span::raw(format!("◂ {} ▸", fm.qos)),
                Span::raw("    "),
                Span::styled(format!("{} ", t!("publish.retain_label")), mark(3)),
                Span::raw(if fm.retain { "[x]" } else { "[ ]" }),
                Span::styled(format!("  {}", t!("publish.space")), Style::new().fg(Color::DarkGray)),
            ]),
            o,
        );
    }
}

fn draw_help(f: &mut Frame) {
    let area = centered(f.area(), 72, KEYS.len() as u16 + 4);
    f.render_widget(Clear, area);
    let lines: Vec<Line> = KEYS
        .iter()
        .map(|(k, d)| {
            Line::from(vec![Span::styled(format!(" {k:<20}"), Style::new().fg(Color::Cyan)), Span::raw(i18n::get(d))])
        })
        .collect();
    let block =
        Block::bordered().border_style(Style::new().fg(Color::Cyan)).title(format!(" {} ", t!("tui.keys_title")));
    f.render_widget(Paragraph::new(lines).block(block), area);
}

fn centered(area: Rect, w: u16, h: u16) -> Rect {
    let w = w.min(area.width);
    let h = h.min(area.height);
    Rect { x: area.x + (area.width - w) / 2, y: area.y + (area.height - h) / 2, width: w, height: h }
}

fn run(term: &mut DefaultTerminal, app: &mut Tui) -> io::Result<()> {
    let mut last_draw = Instant::now() - IDLE_REDRAW;
    let mut dirty = true;
    loop {
        let wait = FRAME.saturating_sub(last_draw.elapsed());
        if event::poll(wait)? {
            // Handle everything queued, then draw once.
            loop {
                match event::read()? {
                    Event::Key(k) if k.kind == KeyEventKind::Press => app.key(k),
                    Event::Resize(..) => {}
                    _ => {}
                }
                dirty = true;
                if app.quit || !event::poll(Duration::ZERO)? {
                    break;
                }
            }
        }
        if app.quit {
            return Ok(());
        }
        if last_draw.elapsed() >= FRAME {
            dirty |= app.ingest_all();
            if dirty || last_draw.elapsed() >= IDLE_REDRAW {
                let start = Instant::now();
                term.draw(|f| app.draw(f))?;
                app.draw_time = start.elapsed();
                last_draw = Instant::now();
                dirty = false;
            }
        }
    }
}

fn main() {
    let mut config = Config::load();
    // The language must be known before --help or argument errors are printed.
    let args: Vec<String> = std::env::args().collect();
    let lang = args
        .iter()
        .position(|a| a == "-l" || a == "--lang")
        .and_then(|i| args.get(i + 1).cloned())
        .unwrap_or_else(|| config.language.clone());
    i18n::init(&lang);
    let profiles = match parse_args(&mut config) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(2);
        }
    };
    let check = config.check_updates && update::allowed_by_env();
    let mut app = Tui::new(config, profiles);
    if check {
        // No wake-up needed: the TUI redraws at least twice a second.
        update::check_in_background(app.update.clone(), || {});
    }
    // Connect every tab, then come back to the first.
    for i in 0..app.tabs.len() {
        app.switch_tab(i);
        app.connect();
    }
    app.switch_tab(0);
    let mut term = ratatui::init();
    let result = run(&mut term, &mut app);
    ratatui::restore();
    if let Err(e) = result {
        eprintln!("{e}");
        std::process::exit(1);
    }
}
