# mqtt-manager

An MQTT client for developers, with a desktop GUI and a terminal UI, for Linux and Windows.
Written in Rust with [egui](https://github.com/emilk/egui), [ratatui](https://ratatui.rs) and [rumqttc](https://github.com/bytebeamio/rumqtt).

![GUI](docs/gui.png)
![TUI](docs/tui.png)

- Live topic tree with message counts and last value, new messages highlighted
- Per-topic history with sequence numbers, timestamps, Δt, QoS, retain and size
- Payload view as JSON / text / hex, publish with QoS and retain
- Runtime numbers: msg/s, memory, dropped messages, frame and ingest time
- Connection profiles (TLS via rustls, username/password, subscription filters, subscription QoS)
- Built-in mock broker: host `mock` for sample data, `mock-stress` for ~20,000 msg/s on 5,000 topics

The UI is in German.

## Binaries

| Binary | Feature | |
|---|---|---|
| `mqtt-manager` | `gui` | Desktop window |
| `mqtt-manager-tui` | `tui` | Terminal, works over SSH |

Both share the core library (connection, topic tree, payload formatting, profiles) and the same `config.toml`.

```sh
cargo run --release --bin mqtt-manager
cargo run --release --bin mqtt-manager-tui -- -p mock
cargo run --release --bin mqtt-manager-tui -- -H broker.local -t 'home/#' -u me   # password from MQTT_PASSWORD
```

For a headless machine, build the TUI alone: `cargo build --release --no-default-features --features tui`.

TUI keys: arrows or `hjkl` to move, `Tab` to switch pane, `/` filter, `v` payload view, `L` live, `p` publish,
`y`/`Y` copy topic/payload (OSC 52), `c` connect, `?` all keys.

## Performance

- The network task appends to a shared inbox; the UI swaps the whole batch out once per frame.
- The topic tree is an arena with a hash index over full paths: a message for a known topic costs one lookup
  and a walk up the parents, no allocation besides the history entry.
- Memory is bounded per topic (history length) and globally (MiB budget, oldest entries across all topics
  are evicted first, the last value of each topic is kept).
- Only rows on screen are laid out, previews are cached, large payloads are cut for display.
- Subscription QoS 0 by default; QoS 1/2 show the publisher's QoS at the cost of acks per message.

`cargo test --release -- --ignored --nocapture bench` measures tree inserts (about 1.2 M msg/s on a small NUC).

## Build

Linux needs the usual windowing headers for the GUI, e.g. on Debian/Ubuntu:

```sh
sudo apt install build-essential libxkbcommon-dev libgl1-mesa-dev libwayland-dev
```

Windows: build natively with `cargo build --release`, or cross-compile from Linux:

```sh
sudo apt install mingw-w64
rustup target add x86_64-pc-windows-gnu
cargo build --release --target x86_64-pc-windows-gnu
```

The CI workflow builds and tests both and uploads the binaries as artifacts.

## Configuration

Profiles live in `config.toml` in the platform config directory
(`~/.config/mqtt-manager/` on Linux, `%APPDATA%\mqtt-manager\config\` on Windows).
Passwords are stored in plain text.

## Screenshots

The GUI can capture itself, which is how the images above were made:

```sh
MQTT_MANAGER_SCREENSHOT=out.ppm MQTT_MANAGER_PROFILE=mock-stress \
MQTT_MANAGER_SELECT=stress/site2/dev17/sensor3 mqtt-manager
```

`MQTT_MANAGER_PROFILES=1` opens the profile window as well. The app connects, waits a few seconds,
writes a PPM and exits.

## License

MIT
