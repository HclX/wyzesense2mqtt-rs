use crate::config::dongles::DonglesConfig;
use crate::engine::EnginesMap;
use crate::gateway::mqtt::DongleStatus;
use crate::protocol::sensor::SensorManager;
use axum::{
    Router,
    extract::State,
    response::{
        Html, IntoResponse,
        sse::{Event, Sse},
    },
    routing::{delete, get, post},
};
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, LazyLock};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;
use tower_http::cors::{Any, CorsLayer};
use tracing::info;

use super::bridge::*;
use super::firmware::*;
use super::gateways::*;
use super::roaming::*;
use super::sensors::*;

pub struct WebState {
    pub engines: EnginesMap,
    pub sensor_manager: Arc<std::sync::Mutex<SensorManager>>,
    /// User-assigned dongle names, persisted in config/dongles.yaml.
    pub dongle_names: Arc<std::sync::Mutex<DonglesConfig>>,
    pub dongle_config_path: String,
    pub broadcast_tx: tokio::sync::broadcast::Sender<()>,
    pub event_tx: tokio::sync::mpsc::Sender<crate::protocol::telemetry::DongleEvent>,
    /// Bridge dongle connects/disconnects, for the MQTT dongle status topic.
    pub dongle_status_tx: tokio::sync::mpsc::Sender<DongleStatus>,
    /// Optional auth token required for WebSocket bridge connections.
    pub bridge_auth_token: Option<String>,
    pub bridge: BridgeSettings,
    /// Roaming coordinator, when roaming is enabled.
    pub roaming: Option<Arc<crate::roaming::Roaming>>,
    /// OpenWyzeSense firmware install/update/restore for local USB dongles.
    pub firmware: Option<Arc<crate::firmware::Firmware>>,
}

impl WebState {
    pub(super) fn session_context(&self) -> crate::session::SessionContext {
        crate::session::SessionContext {
            engines: Arc::clone(&self.engines),
            sensor_manager: Arc::clone(&self.sensor_manager),
            event_tx: self.event_tx.clone(),
            dongle_status_tx: self.dongle_status_tx.clone(),
            broadcast_tx: self.broadcast_tx.clone(),
            roaming: self.roaming.clone(),
        }
    }
}

#[derive(Serialize, Deserialize)]
pub struct SuccessResponse {
    pub success: bool,
    pub message: String,
}

#[derive(Deserialize)]
pub struct RenameRequest {
    pub name: String,
}

/// Starts the Axum web server binding to the given port and sharing Engine/SensorManager handles.
pub async fn start_web_server(
    engines: EnginesMap,
    sensor_manager: Arc<std::sync::Mutex<SensorManager>>,
    broadcast_tx: tokio::sync::broadcast::Sender<()>,
    event_tx: tokio::sync::mpsc::Sender<crate::protocol::telemetry::DongleEvent>,
    port: u16,
    bridge_auth_token: Option<String>,
    dongle_status_tx: tokio::sync::mpsc::Sender<DongleStatus>,
    roaming: Option<Arc<crate::roaming::Roaming>>,
    firmware: Option<Arc<crate::firmware::Firmware>>,
    dongle_config_path: String,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let dongle_names = DonglesConfig::load_from_yaml(&dongle_config_path).unwrap_or_else(|e| {
        tracing::error!(
            "Could not read {}: {}. Gateway names are not used, and changes are not saved, until it is corrected and the daemon restarted.",
            dongle_config_path,
            e
        );
        DonglesConfig::default()
    });
    let shared_state = Arc::new(WebState {
        engines,
        sensor_manager,
        dongle_names: Arc::new(std::sync::Mutex::new(dongle_names)),
        dongle_config_path,
        broadcast_tx,
        event_tx,
        dongle_status_tx,
        bridge_auth_token,
        bridge: BridgeSettings::default(),
        roaming,
        firmware,
    });

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    let listener = tokio::net::TcpListener::bind(addr).await?;
    info!("Web interface successfully started. Listening on http://{}", addr);

    axum::serve(listener, router(shared_state).into_make_service_with_connect_info::<SocketAddr>()).await?;
    Ok(())
}

fn router(shared_state: Arc<WebState>) -> Router {
    let cors = CorsLayer::new().allow_origin(Any).allow_methods(Any).allow_headers(Any);

    Router::new()
        .route("/", get(serve_dashboard))
        .route("/api/dongle", get(get_dongle_state))
        .route("/api/dongles", get(list_dongles))
        .route("/api/sensors", get(list_sensors))
        .route("/api/sensors/cached", get(list_cached_sensors))
        .route("/api/sensors/:mac", delete(unpair_sensor))
        .route("/api/sensors/:mac/rename", post(rename_sensor))
        .route("/api/sensors/:mac/battery-chemistry", post(set_sensor_battery_chemistry))
        .route("/api/dongles/:mac", delete(forget_dongle))
        .route("/api/dongles/:mac/rename", post(rename_dongle))
        .route("/api/scan", get(get_scan_status).post(toggle_scan))
        .route("/api/verify", post(verify_scanned_sensor))
        .route("/api/chime/:mac", post(trigger_chime))
        .route("/api/fix", post(fix_sensors))
        .route("/api/raw", post(send_raw_packet))
        .route("/api/events", get(sse_handler))
        .route("/api/roaming", get(roaming_status))
        .route("/api/roaming/join", post(roaming_join))
        .route("/api/roaming/set-primary", post(roaming_set_primary))
        .route("/api/roaming/network-key", post(roaming_network_key))
        .route("/api/roaming/enroll-secured", post(roaming_enroll_secured))
        .route("/api/roaming/migrate-sensors", post(roaming_migrate_sensors))
        .route("/api/firmware", get(firmware_status))
        .route("/api/firmware/check", post(firmware_check))
        .route("/api/firmware/plan", post(firmware_plan))
        .route("/api/firmware/install", post(firmware_install))
        .route("/api/firmware/confirm", post(firmware_confirm))
        .route("/api/firmware/cancel", post(firmware_cancel))
        .route("/api/firmware/dismiss", post(firmware_dismiss))
        .route("/api/firmware/restore", post(firmware_restore))
        .route("/api/firmware/relay", post(firmware_relay))
        .route("/api/firmware/gateways/batch", post(firmware_gateways_batch))
        .route("/api/firmware/gateways/batch/cancel", post(firmware_gateways_batch_cancel))
        .route("/api/firmware/gateways/batch/dismiss", post(firmware_gateways_batch_dismiss))
        .route("/api/firmware/sensors", post(firmware_sensors))
        .route("/api/firmware/sensors/cancel", post(firmware_sensors_cancel))
        .route("/api/firmware/sensors/dismiss", post(firmware_sensors_dismiss))
        .route("/api/firmware/sensors/:mac/refresh-info", post(firmware_sensor_refresh_info))
        .route("/api/firmware/sensors/:mac/config", get(firmware_sensor_config_get).post(firmware_sensor_config_set))
        .route("/api/firmware/sensors/:mac/config/refresh", post(firmware_sensor_config_refresh))
        .route("/api/firmware/sensors/:mac/action", post(firmware_sensor_action))
        .route("/api/downlinks/cancel", post(downlinks_cancel))
        .route("/api/firmware/overrides", get(firmware_overrides_get))
        .route("/api/firmware/overrides/device", post(firmware_overrides_set_device))
        .route("/api/firmware/overrides/device/:mac", delete(firmware_overrides_delete_device))
        .route("/api/firmware/overrides/rule", post(firmware_overrides_upsert_rule))
        .route("/api/firmware/overrides/rule/:id", delete(firmware_overrides_delete_rule))
        .route(
            "/api/firmware/local",
            post(firmware_local_upload).layer(axum::extract::DefaultBodyLimit::max(4 * 1024 * 1024)),
        )
        .route("/api/firmware/local/:id", delete(firmware_local_delete))
        .route("/ws/bridge", get(ws_bridge_handler))
        .layer(cors)
        .with_state(shared_state)
}

// --- GET / serving HTML packed UI ---
async fn serve_dashboard() -> impl IntoResponse {
    Html(HTML_CONTENT.as_str())
}

// --- GET /api/events ---
async fn sse_handler(
    State(state): State<Arc<WebState>>,
) -> Sse<impl tokio_stream::Stream<Item = Result<Event, Infallible>>> {
    let rx = state.broadcast_tx.subscribe();
    let stream = BroadcastStream::new(rx).filter_map(|res| match res {
        Ok(_) => Some(Ok(Event::default().data("update"))),
        Err(_) => None,
    });
    Sse::new(stream).keep_alive(axum::response::sse::KeepAlive::default())
}

/// The dashboard: `static/index.html` with its style, its script and the version put in, so that it stays one answer and
/// one binary.
static HTML_CONTENT: LazyLock<String> = LazyLock::new(|| {
    include_str!("static/index.html")
        .replace("@@STYLE@@", include_str!("static/dashboard.css"))
        .replace("@@VERSION@@", env!("CARGO_PKG_VERSION"))
        .replace("@@GIT_SUFFIX@@", env!("W2M_GIT_SUFFIX"))
        .replace("@@BUILD_TIME_SUFFIX@@", env!("W2M_BUILD_TIME_SUFFIX"))
        .replace("@@SCRIPT@@", include_str!("static/dashboard.js"))
});

#[cfg(test)]
mod tests;
