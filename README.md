# mqtt-manager

[![build](https://github.com/aikitori/mqtt-manager/actions/workflows/build.yml/badge.svg)](https://github.com/aikitori/mqtt-manager/actions/workflows/build.yml)
[![release](https://img.shields.io/github/v/release/aikitori/mqtt-manager)](https://github.com/aikitori/mqtt-manager/releases/latest)
[![license: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
![Rust](https://img.shields.io/badge/rust-stable-orange.svg)
![MQTT](https://img.shields.io/badge/MQTT-3.1.1%20%7C%205-660066.svg)
![platforms](https://img.shields.io/badge/platform-Linux%20%7C%20Windows-lightgrey.svg)

An MQTT client for developers, with a desktop GUI and a terminal UI. Watch a broker as a live topic tree,
inspect the history of every topic and publish messages, over MQTT 3.1.1 or MQTT 5.

> **Note:** this is a side project, vibecoded for fun. It works for me and is tested, but expect rough edges.

![GUI with three connections in tabs](docs/gui.png)

## Features

- Several brokers at once, one tab per connection; background tabs keep receiving
- Live topic tree with message counts and last value, new messages highlighted, filter as you type,
  natural order (`dev2` before `dev10`)
- Per-topic history with sequence numbers, millisecond timestamps, Δt, QoS, retain flag and size
- Payload view as pretty JSON, text or hex dump
- Publish with QoS and retain; recently published messages can be resent
- MQTT 3.1.1 and MQTT 5 per profile; MQTT 5 properties (content type, response topic, correlation data,
  message expiry, user properties) are shown and can be set when publishing
- Runtime numbers for developers: msg/s, memory, dropped messages, frame and ingest time
- Connection profiles: TLS via rustls with system certificates, username/password, subscription filters,
  subscription QoS
- Built-in mock broker: host `mock` for sample data, `mock-stress` for about 20,000 msg/s on 5,000 topics
- Presets for public test brokers (test.mosquitto.org, broker.hivemq.com, broker.emqx.io)
- Sans or monospace UI font, English UI; more languages can be added as plain TOML files

| Terminal UI | Stress test (20k msg/s) | Profiles |
|---|---|---|
| ![TUI](docs/tui.png) | ![Stress test](docs/stress.png) | ![Profiles](docs/profiles.png) |

## Install

Download the binaries for Linux or Windows from the
[latest release](https://github.com/aikitori/mqtt-manager/releases/latest), or build from source:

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
mqtt-manager                                   # GUI, profiles under "Profiles …"
mqtt-manager-tui -p mock                       # TUI with sample data
mqtt-manager-tui -p mock -p "HiveMQ (public)"  # two tabs
mqtt-manager-tui -H broker.local -t 'home/#'   # ad-hoc connection
mqtt-manager-tui -H broker.local --tls -V 5 -u me   # MQTT 5 over TLS, password from MQTT_PASSWORD
```

Tabs: `Ctrl+T` new, `Ctrl+W` close, `Ctrl+Tab` next in the GUI; `t`, `w`, `[`/`]` and `1`–`9` in the TUI.
Open tabs are remembered and restored on the next start.

TUI keys: arrows or `hjkl` to move, `Tab` to switch pane, `/` filter, `v` payload view, `L` live, `p` publish,
`y`/`Y` copy topic/payload (OSC 52, works over SSH), `c` connect, `n`/`N` change profile, `?` all keys.

## Configuration

Profiles live in `config.toml` in the platform config directory
(`~/.config/mqtt-manager/` on Linux, `%APPDATA%\mqtt-manager\config\` on Windows):

```toml
history_limit = 1000   # messages kept per topic
memory_mb = 512        # memory for stored messages, per connection
language = "auto"      # or a code from locales/, e.g. "en"
font = "sans"          # GUI font: "sans" or "mono"

[[profiles]]
name = "Home broker"
host = "broker.local"
port = 8883
protocol = "5"         # "3.1.1" or "5"
tls = true
username = "viewer"
password = ""          # stored in plain text
topics = "home/#, zigbee2mqtt/#"
qos = 0                # subscription QoS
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
`MQTT_MANAGER_SCREENSHOT=out.ppm MQTT_MANAGER_PROFILE=mock MQTT_MANAGER_SELECT=zigbee2mqtt/motion_hall mqtt-manager`
(add `MQTT_MANAGER_PROFILES=1` to open the profile window). It connects, waits a few seconds, writes a PPM
and exits.

## Known limitations

- TLS uses the system certificate store; custom CA files and client certificates are not supported yet.
- The TUI publishes without MQTT 5 properties (it shows received ones).
- MQTT 5 topic aliases are not offered to the broker.
- Passwords are stored in plain text.
- The public test broker presets are untested from the development environment (outbound MQTT is blocked
  there); anyone can publish on those brokers, so the presets use narrow filters.

## License

[MIT](LICENSE)
