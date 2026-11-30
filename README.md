<img src="assets/icon.svg" width="96" align="right" alt="">

# mqtt-manager

[![build](https://github.com/aikitori/mqtt-manager/actions/workflows/build.yml/badge.svg)](https://github.com/aikitori/mqtt-manager/actions/workflows/build.yml)
[![release](https://img.shields.io/github/v/release/aikitori/mqtt-manager)](https://github.com/aikitori/mqtt-manager/releases/latest)
[![license: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
![Rust](https://img.shields.io/badge/rust-stable-orange.svg)
![MQTT](https://img.shields.io/badge/MQTT-3.1.1%20%7C%205-660066.svg)
![platforms](https://img.shields.io/badge/platform-Linux%20%7C%20Windows%20%7C%20macOS-lightgrey.svg)
![arch](https://img.shields.io/badge/arch-x86__64%20%7C%20arm64-lightgrey.svg)

An MQTT client for developers, with a desktop GUI and a terminal UI. Watch a broker as a live topic tree,
inspect the history of every topic and publish messages, over MQTT 3.1.1 or MQTT 5.

> **Note:** this is a side project, vibecoded for fun. It works for me and is tested, but expect rough edges.

![GUI: stress test tab with chart and diff, second tab in the background](docs/gui.png)

## Features

**Watching**
- Several brokers at once, one tab per connection; background tabs keep receiving
- Live topic tree with counts and last value, new messages highlighted, natural order (`dev2` before `dev10`)
- Filter by topic name or search inside payloads; pin topics to keep them on top
- Pause the view while messages keep arriving in a bounded buffer
- Change subscriptions on the fly, without reconnecting

**Inspecting**
- Per-topic history with sequence numbers, millisecond timestamps, Δt, QoS, retain flag and size
- Payload views: pretty JSON, text, hex, Base64, MessagePack, CBOR, raw Protobuf and Sparkplug B
  (detected automatically on `spBv1.0/` topics)
- What changed since the previous message (JSON field diff with numeric deltas) and a chart of numeric
  values over the history in its own resizable window, several fields at once (sparkline in the TUI); a
  payload that is a JSON array (`[{"time": …, "v": 1}, …]` or `[[1700000000, {…}], …]`) is charted from its
  own rows over time. Click a key in the payload to chart it, Ctrl+click to add it
- MQTT 5 properties: content type, response topic, correlation data, expiry, user properties
- Export a topic or subtree as JSON Lines

**Publishing**
- QoS, retain and MQTT 5 properties; recently published messages and saved templates
- Repeated publishing for load tests, with `{n}`, `{ts}`, `{iso}` and `{rand}` placeholders
- Delete retained messages of a topic or a whole subtree

**Connecting**
- MQTT 3.1.1 and MQTT 5, TCP or WebSocket (`ws://`, `wss://`)
- TLS with system certificates, an extra CA file, client certificates (mutual TLS) or, for self-signed
  test brokers, an explicit insecure mode
- Last will, keep-alive, clean or persistent sessions, MQTT 5 session expiry
- Built-in mock broker: host `mock` for sample data, `mock-stress` for about 20,000 msg/s on 5,000 topics

**Built for developers**
- Runtime numbers: msg/s, messages in the last 1 / 5 / 15 minutes, memory, dropped messages, frame and
  ingest time
- Light, dark or system theme; adjustable UI scale (also Ctrl + / Ctrl −); sans or monospace font;
  English UI, more languages as TOML files
- Optional update check on start: a hint with a link to the new release, nothing is downloaded

| Terminal UI | Sparkplug B | Profiles |
|---|---|---|
| ![TUI with payload search, sparkline and diff](docs/tui.png) | ![Sparkplug B decoding](docs/stress.png) | ![Profiles](docs/profiles.png) |

## Install

Download from the [latest release](https://github.com/aikitori/mqtt-manager/releases/latest):

| File | |
|---|---|
| `mqtt-manager_<version>_amd64.deb`, `…_arm64.deb` | Debian/Ubuntu package with desktop entry (`sudo apt install ./mqtt-manager_*.deb`) |
| `…-linux-x86_64.tar.gz`, `…-linux-arm64.tar.gz` | Linux binaries (glibc 2.35 or newer), arm64 e.g. for Raspberry Pi OS 64-bit |
| `…-windows-x86_64.zip`, `…-windows-arm64.zip` | Windows binaries |
| `…-macos-universal.tar.gz` | macOS binaries for Apple silicon and Intel (unsigned: `xattr -d com.apple.quarantine mqtt-manager*`) |

Or build from source:

```sh
cargo install --git https://github.com/aikitori/mqtt-manager
```

Each release archive has a SHA-256 checksum and a build provenance attestation:
`gh attestation verify <file> --repo aikitori/mqtt-manager` checks that it was built by this repository's
release workflow. The Windows executables are not code-signed yet (see [docs/RELEASING.md](docs/RELEASING.md)),
so SmartScreen may warn on first start.

| Binary | Feature | |
|---|---|---|
| `mqtt-manager` | `gui` | Desktop window |
| `mqtt-manager-tui` | `tui` | Terminal, works over SSH |

Both share one core library and the same `config.toml`. For a headless machine, build only the TUI:

```sh
cargo install --git https://github.com/aikitori/mqtt-manager --no-default-features --features tui
```

## Usage

```sh
mqtt-manager                                   # GUI: "+ New profile" next to the profile choice
mqtt-manager-tui -p mock                       # TUI with sample data
mqtt-manager-tui -p mock -p mock-stress        # two tabs
mqtt-manager-tui -H broker.local -t 'home/#'   # ad-hoc connection
mqtt-manager-tui -H broker.local --tls -V 5 -u me   # MQTT 5 over TLS, password from MQTT_PASSWORD
```

Tabs: `Ctrl+T` new, `Ctrl+W` close, `Ctrl+Tab` next in the GUI; `t`, `w`, `[`/`]` and `1`–`9` in the TUI.
Open tabs are remembered and restored on the next start.

TUI keys:

| Key | | Key | |
|---|---|---|---|
| arrows, `hjkl` | move, fold | `Tab` | switch pane |
| `/` | filter topics | `f` | search payloads |
| `v` | payload view | `L` | live |
| `p` | publish (`Ctrl+R` repeats) | `X` | stop repeating |
| `s` | change subscriptions | `P` | pause |
| `*` / `'` | pin / next pinned | `e` | export subtree |
| `D` | delete retained in subtree | `y` / `Y` | copy topic / payload (OSC 52) |
| `c` | connect | `n` / `N` | change profile |
| `?` | all keys | `q` | quit |

## Configuration

Profiles live in `config.toml` in the platform config directory
(`~/.config/mqtt-manager/` on Linux, `%APPDATA%\mqtt-manager\config\` on Windows):

```toml
history_limit = 1000   # messages kept per topic
memory_mb = 512        # memory for stored messages, per connection
language = "auto"      # or a code from locales/, e.g. "en"
font = "sans"          # GUI font: "sans" or "mono"
theme = "system"       # "system", "light" or "dark"
ui_scale = 1.0         # GUI scale, 0.5 to 3.0
check_updates = true   # ask the GitHub API for a newer release on start (TUI: --no-update-check)

[[profiles]]
name = "Home broker"
host = "broker.local"
port = 8883
protocol = "5"         # "3.1.1" or "5"
tls = true
username = "viewer"
password = ""          # stored in plain text
topics = "home/#, devices/#"
qos = 0                # subscription QoS
ca_file = ""           # extra CA (PEM); cert_file / key_file for mutual TLS
tls_insecure = false   # accept any server certificate (self-signed test brokers only)
websocket = false      # ws:// or wss://, path in ws_path (default "/mqtt")
keep_alive = 30
clean_session = true   # false keeps the broker session (stable client ID is derived if empty)
session_expiry = 0     # MQTT 5, seconds
will_topic = ""        # last will; will_payload, will_qos, will_retain
pinned = ["home/livingroom/climate"]
```

## Performance and memory

- The network task appends to a shared inbox; the UI takes the whole batch once per frame.
- The topic tree is an arena with a hash index over full topic paths: a message for a known topic costs one
  lookup and a walk up the parents, no allocation besides the history entry.
- All connections share one small network runtime. Memory is bounded per topic (history length) and per
  connection (`memory_mb`, counting payloads, entries and nodes). The oldest history entries across all topics go first; once only last values are left, the topics
  that have been quiet longest are removed. Churning topic names cannot grow memory over time.
- Only rows on screen are laid out, previews are cached, large payloads are cut for display.

Measured on a small Intel NUC: about 1.2 million tree inserts per second
(`cargo test --release -- --ignored --nocapture bench`), the GUI keeps up with the 20k msg/s stress mock at
about 1 ms per frame, and a 3-minute soak at 20k msg/s with `memory_mb = 32` stays flat at 62 MiB RSS.

## Languages

All UI texts are in [`locales/en.toml`](locales/en.toml). To add a language, copy it to
`locales/<code>.toml`, translate the values and rebuild; missing keys fall back to English.
The language follows the system locale, `MQTT_MANAGER_LANG`, the `language` setting or `--lang` in the TUI.
`cargo test` checks that every key used in the code exists and that placeholders match.

## Development

```sh
cargo test          # unit tests and end-to-end tests against an in-process rumqttd broker (3.1.1 and 5)
cargo clippy --all-targets
cargo fmt
```

Linux needs the usual windowing headers for the GUI, e.g. on Debian/Ubuntu:

```sh
sudo apt install build-essential libxkbcommon-dev libgl1-mesa-dev libwayland-dev
```

Cross-compiling for Windows from Linux:

```sh
sudo apt install mingw-w64
rustup target add x86_64-pc-windows-gnu
cargo build --release --target x86_64-pc-windows-gnu
```

The GUI can capture itself for screenshots:
`MQTT_MANAGER_SCREENSHOT=out.ppm MQTT_MANAGER_PROFILE=mock MQTT_MANAGER_SELECT=devices/motion1 mqtt-manager`
(add `MQTT_MANAGER_PROFILES=1` to open the profile window). It connects, waits a few seconds, writes a PPM
and exits.

## Known limitations

- MQTT 5 topic aliases are not offered to the broker.
- Passwords are stored in plain text in `config.toml` (the file is readable by your user only on Linux and
  macOS). A system keyring would need D-Bus on Linux and is left out for now.
- The TUI publishes MQTT 5 content type and user properties; the GUI also response topic, correlation data
  and expiry.

## License

[MIT](LICENSE)
