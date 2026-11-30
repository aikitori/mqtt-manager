//! Frontend-independent core: MQTT connection, topic tree, payload formatting,
//! profiles and the built-in mock broker. Used by the GUI and the TUI.

pub mod analysis;
pub mod config;
pub mod decode;
pub mod i18n;
pub mod mock;
pub mod monitor;
pub mod mqtt;
pub mod payload;
pub mod tls;
pub mod tree;
pub mod update;
