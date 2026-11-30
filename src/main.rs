#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod app;

use eframe::egui;

/// Default window size; MQTT_MANAGER_WINDOW=WIDTHxHEIGHT overrides it (screenshots).
fn window_size() -> [f32; 2] {
    std::env::var("MQTT_MANAGER_WINDOW")
        .ok()
        .and_then(|v| {
            let (w, h) = v.split_once('x')?;
            Some([w.parse().ok()?, h.parse().ok()?])
        })
        .unwrap_or([1200.0, 800.0])
}

fn main() -> eframe::Result<()> {
    let mut viewport = egui::ViewportBuilder::default()
        .with_title("MQTT Manager")
        .with_app_id("mqtt-manager")
        .with_inner_size(window_size())
        .with_min_inner_size([640.0, 400.0]);
    // Own icon instead of egui's default "e" (taskbar, window switcher, title bar).
    if let Ok(icon) = eframe::icon_data::from_png_bytes(include_bytes!("../assets/icon-256.png")) {
        viewport = viewport.with_icon(icon);
    }
    let options = eframe::NativeOptions { viewport, ..Default::default() };
    eframe::run_native("MQTT Manager", options, Box::new(|cc| Ok(Box::new(app::App::new(cc)))))
}
