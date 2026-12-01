# Changelog

All notable changes to mqtt-manager. Downloads are on the [releases page](https://github.com/aikitori/mqtt-manager/releases).

## [0.3.8](https://github.com/aikitori/mqtt-manager/releases/tag/v0.3.8) - 2026-12-01

### New

- The **profiles and settings window can be made wider or narrower**; the input fields follow its width.

### Changed

- The footer shows **messages per minute, averaged over 1, 5 and 15 minutes**, computed like Mosquitto's
  `$SYS/broker/load/messages/+/1min|5min|15min` (an exponential moving average), instead of the number of
  messages in the last 1, 5 and 15 minutes.

### Fixed

- In a narrow profiles window the **Duplicate** and **Delete** buttons wrap to the next line instead of running
  off the edge.
- **A copied profile leaves the client id empty**, so original and copy no longer kick each other off the
  broker.

## [0.3.7](https://github.com/aikitori/mqtt-manager/releases/tag/v0.3.7) - 2026-12-01

### Fixed

- **Side panels stay within the window when it shrinks**: the topic tree and the docked chart no longer keep
  their width from a larger window and cover the details. They are capped at 40 % and 35 % of the window,
  and the chart toolbar wraps in a narrow panel.
- End-to-end tests no longer occasionally share a port between two test brokers.

## [0.3.6](https://github.com/aikitori/mqtt-manager/releases/tag/v0.3.6) - 2026-11-30

### New

- **Dock the chart on the right**: *Dock right* turns the chart window into a resizable panel on the right of
  the main window; *Float* makes it a window again. The choice is saved.

### Fixed

- The chart's y axis fits **flat series** (all values equal): a series of ones no longer spans
  -100000 to 100000.
- **Reconnects of clean sessions use a fresh client id** (fixed and persistent ids stay the same). Some
  brokers keep a stale entry for the old id; rumqttd, for example, can then refuse every further connection.
- End-to-end tests wait for the broker's subscription acknowledgement instead of a fixed time.

## [0.3.5](https://github.com/aikitori/mqtt-manager/releases/tag/v0.3.5) - 2026-11-30

### New

- **Several series in one chart**: tick fields in the list of the chart window; each gets its own colour and a
  legend. A click on a key in the payload shows it alone, Ctrl+click (Cmd+click on macOS) adds or removes it.
- **Fit**: switching topic or fields zooms the chart to fit all values; the *Fit* button (or a double-click in
  the chart) does the same at any time.
- The chart over the history shows clock times like the array chart, so series share one time axis; short
  spans show seconds.
- The **version** is shown in the status bar of the GUI and the TUI.

### Fixed

- End-to-end tests no longer fail at random: each test runs its own embedded broker, which avoids a crash in
  rumqttd after a reconnect.

## [0.3.4](https://github.com/aikitori/mqtt-manager/releases/tag/v0.3.4) - 2026-11-30

### New

- **Chart in its own window**: the details show a *Chart …* button instead of the small inline chart. The
  window can be moved and resized, and the chart fills it. Clicking a key in the payload opens it with that
  field.

### Fixed

- The chart's hover label shows the time again (it was cut off at the top) and rounds the value to three
  decimals.

## [0.3.3](https://github.com/aikitori/mqtt-manager/releases/tag/v0.3.3) - 2026-11-30

### New

- **Charts for JSON array payloads**: a payload that is itself a series, such as
  `[{"time": "2024-01-01T00:00:00Z", "value": 1}, …]` or `[[1700000000, {"value": 1}], …]`, is charted from
  its own rows over time, even with a single message. Times may be RFC 3339 strings or Unix seconds or
  milliseconds; `null` values leave a gap. The x axis shows local time.
- **Click a key in the payload** (e.g. `"value"`) to show it in the chart; also works for the chart over the
  history.
- The **Connect** button stands out (filled green with a play icon).

### Fixed

- At large UI scale the settings window no longer runs off the screen: it scrolls, so the scale slider and
  the close button stay reachable.

## [0.3.2](https://github.com/aikitori/mqtt-manager/releases/tag/v0.3.2) - 2026-11-30

### New

- **Update check**: on start the app asks the GitHub API for the latest release and shows a link to it when a
  newer version exists (tab bar and settings in the GUI, tab line in the TUI). It sends one HTTPS request to
  GitHub and downloads nothing; turn it off in the settings or with `--no-update-check` in the TUI.
- **Adjustable UI scale** from 50 % to 300 % in the settings, also with Ctrl + / Ctrl − / Ctrl 0; saved in the
  configuration.

### Fixed

- At large UI scale or in small windows the history keeps at least five rows and its header no longer wraps.

## [0.3.1](https://github.com/aikitori/mqtt-manager/releases/tag/v0.3.1) - 2026-11-30

Fixes and polish after 0.3.0, plus arm64 builds and an own icon.

### Fixed

- **Invalid subscription filters** (e.g. `a/#/b`, `foo+`) are rejected with a clear message before they reach
  the broker. Before, the broker dropped the connection and the filter was sent again on every reconnect.
- If the broker drops the connection right after a subscription change (invalid or not permitted), the
  previous filters come back automatically.
- **Random client IDs no longer collide** on Windows: tabs connecting to the same broker at the same moment
  kicked each other off.
- The connection bar no longer overlaps in narrow windows; the details area keeps the history visible in
  small windows.
- Readable connection errors instead of raw library messages.

### New

- **arm64 builds**: Linux arm64 (tarball and `.deb`, e.g. Raspberry Pi OS 64-bit), Windows arm64, and a
  universal macOS binary for Apple silicon and Intel
- **Own icon** for the window, the Windows executable and the desktop entry
- **Profiles are easier to find**: "+ New profile" and "Edit profile" next to the profile choice; the
  profile window shows where the configuration is saved
- **Subscription filters are remembered** in the profile, with a history of the last 10
  (dropdown in the GUI, Up/Down in the TUI)
- **Footer**: messages in the last 1 / 5 / 15 minutes
- Larger tab close button

### Changed

- The public test broker presets are gone from new configurations.

## [0.3.0](https://github.com/aikitori/mqtt-manager/releases/tag/v0.3.0) - 2026-11-29

Big feature release: more ways to connect, inspect and publish, plus macOS and a Debian package.

### Connecting

- **TLS options**: extra CA file, client certificates (mutual TLS), and an explicit insecure mode for
  self-signed test brokers. A missing system certificate store no longer crashes the app.
- **WebSocket** transport (`ws://`, `wss://`)
- **Last will**, keep-alive, clean or persistent sessions, MQTT 5 session expiry
- **Change subscriptions on the fly**, without reconnecting

### Watching and inspecting

- **Pause** the view; messages keep arriving in a bounded buffer
- **Search inside payloads** (last value of every topic)
- **Pinned topics**
- **Diff** to the previous message, with numeric deltas for JSON fields
- **Chart** of numeric values over the history (GUI), sparkline (TUI)
- **Payload formats**: Base64, MessagePack, CBOR, raw Protobuf and **Sparkplug B**
  (detected automatically on `spBv1.0/` topics)
- **Export** a topic or subtree as JSON Lines

### Publishing

- **Repeated publishing** for load tests, running in the network task, with `{n}`, `{ts}`, `{iso}`, `{rand}`
  placeholders in topic and payload
- **Templates** for saved messages
- **Delete retained** messages of a topic or subtree (only topics known to hold one, with confirmation)
- MQTT 5 content type and user properties now also from the TUI

### Other

- Light, dark or system theme in the GUI
- `config.toml` is readable by your user only (Linux, macOS)
- Fixed: long payloads wrapped in list rows and broke scrolling

## [0.2.0](https://github.com/aikitori/mqtt-manager/releases/tag/v0.2.0) - 2026-11-29

Several brokers at once, in tabs.

### New

- **Tabs**: one tab per connection, each with its own tree, history and publish form. Background tabs keep
  receiving; the tab bar shows status and msg/s. Open tabs are restored on the next start.
  - GUI: `Ctrl+T` new, `Ctrl+W` close, `Ctrl+Tab` next
  - TUI: `t` new, `w` close, `[` / `]` or `1`–`9` to switch; every `-p` on the command line opens a tab
- **Public test broker presets**: Eclipse Mosquitto (`test.mosquitto.org`), HiveMQ (`broker.hivemq.com`) and
  EMQX (`broker.emqx.io`). New configs get them, existing ones via "Add public test brokers" in the profile
  window. Anyone can publish there, so the presets subscribe to narrow filters instead of `#`.
- **Natural topic order**: `dev2` now sorts before `dev10`.

### Changed

- All connections share one network runtime.
- `memory_mb` now applies per connection (tab).

## [0.1.0](https://github.com/aikitori/mqtt-manager/releases/tag/v0.1.0) - 2026-11-29

First release. An MQTT client for developers, with a desktop GUI and a terminal UI, for Linux and Windows.

> A side project, vibecoded for fun. Tested, but expect rough edges.

### Highlights

- Live topic tree with counts, last value and filter
- Per-topic history with sequence numbers, millisecond timestamps, Δt, QoS, retain and size
- Payload view as JSON, text or hex; publish with QoS and retain
- MQTT 3.1.1 and MQTT 5 per profile, MQTT 5 properties shown and settable in the GUI
- Two binaries on one core: `mqtt-manager` (GUI, egui) and `mqtt-manager-tui` (terminal, ratatui, works over SSH)
- Built-in mock broker: `mock` for sample data, `mock-stress` for about 20,000 msg/s
- Bounded memory for long runs (per topic and global budget), sans or monospace UI font
- English UI, more languages can be added as TOML files
