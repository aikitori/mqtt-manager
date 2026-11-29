//! Frontend-independent core: MQTT connection, topic tree, payload formatting,
//! profiles and the built-in mock broker. Used by the GUI and the TUI.

pub mod config;
pub mod i18n;
pub mod monitor;
pub mod mock;
pub mod mqtt;
pub mod payload;
pub mod tree;
