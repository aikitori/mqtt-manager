# mqtt-manager

A small desktop MQTT client for Linux and Windows, written in Rust with [egui](https://github.com/emilk/egui) and [rumqttc](https://github.com/bytebeamio/rumqtt).

- Live topic tree with message counts and last value, new messages highlighted
- Per-topic history (bounded ring buffer), payload view as JSON / text / hex
- Publish with QoS and retain, recently sent messages
- Connection profiles (TLS, username/password, subscription filters)
- Built-in mock broker: set the host to `mock` to try it without a broker

The UI is in German.

## Build

```sh
cargo run --release
cargo test
```

Linux needs the usual windowing headers, e.g. on Debian/Ubuntu:

```sh
sudo apt install build-essential libxkbcommon-dev libgl1-mesa-dev libwayland-dev
```

### Windows

Build natively with `cargo build --release`, or cross-compile from Linux:

```sh
sudo apt install mingw-w64
rustup target add x86_64-pc-windows-gnu
cargo build --release --target x86_64-pc-windows-gnu
```

The CI workflow builds both and uploads the binaries as artifacts.

## Configuration

Profiles are stored in `config.toml` in the platform config directory
(`~/.config/mqtt-manager/` on Linux, `%APPDATA%\mqtt-manager\config\` on Windows).
Passwords are stored in plain text.

## License

MIT
