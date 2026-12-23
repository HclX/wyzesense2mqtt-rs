use crate::engine::{Engine, EnginesMap};
use crate::protocol::packet::Packet;

use crate::protocol::telemetry::SensorType;
use crate::transport::GatewayTransport;
use serde_json::json;

use axum::{
    extract::{Path, State},
    extract::ws::WebSocketUpgrade,
    http::StatusCode,
    response::{Html, IntoResponse, sse::{Event, Sse}},
    routing::{delete, get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamExt;
use std::convert::Infallible;
use std::sync::Arc;
use std::net::SocketAddr;

use axum::extract::ws::{CloseFrame, Message, WebSocket};
use futures_util::SinkExt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tower_http::cors::{Any, CorsLayer};
use tracing::{info, debug, error, warn};

use crate::protocol::sensor::SensorManager;
use crate::config::dongles::DonglesConfig;
use crate::gateway::mqtt::DongleStatus;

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

/// Timing for `/ws/bridge` connections.
pub struct BridgeSettings {
    /// Time allowed for the whole dongle handshake.
    pub handshake_timeout: Duration,
    /// How long each handshake Inquiry waits before it is retried.
    pub inquiry_timeout: Duration,
    /// How often each bridge client is pinged.
    pub ping_interval: Duration,
    /// Consecutive unanswered pings after which the client is dropped.
    pub max_missed_pongs: u32,
}

impl Default for BridgeSettings {
    fn default() -> Self {
        Self {
            handshake_timeout: crate::engine::HANDSHAKE_TIMEOUT,
            inquiry_timeout: Duration::from_secs(2),
            ping_interval: Duration::from_secs(30),
            max_missed_pongs: 3,
        }
    }
}

type BridgeReader = Arc<tokio::sync::Mutex<crate::transport::WsStream>>;
type BridgeWriter = Arc<tokio::sync::Mutex<crate::transport::WsSink>>;

#[derive(Serialize, Deserialize)]
pub struct DongleStateResponse {
    pub connected: bool,
    pub mac: Option<String>,
    pub version: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub struct SensorsListResponse {
    pub sensors: Vec<crate::config::state::PersistedSensorState>,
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

#[derive(Deserialize)]
pub struct BatteryChemistryRequest {
    /// `"auto"` / `null` / empty clears the override; otherwise `"coin_3v"`,
    /// `"alkaline_2x"`, `"alkaline_1x"`, or `"mains"`.
    #[serde(default)]
    pub battery_chemistry: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub struct ScanRequest {
    pub enable: bool,
    pub dongle_mac: String,
}

#[derive(Serialize, Deserialize)]
pub struct ScanResponse {
    pub scan_active: bool,
}

#[derive(Serialize, Deserialize)]
pub struct VerifyRequest {
    pub mac: String,
    pub sensor_type: String,
    pub dongle_mac: String,
}

#[derive(Serialize, Deserialize, Default)]
pub struct FixRequest {
    #[serde(default)]
    pub dongle_mac: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub struct RawPacketRequest {
    pub bytes: Vec<u8>,
    pub dongle_mac: String,
}

#[derive(Serialize, Deserialize)]
pub struct RawPacketResponse {
    pub response_bytes: Vec<u8>,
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
    let dongle_names = DonglesConfig::load_from_yaml(&dongle_config_path).unwrap_or_default();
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
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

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
        .route(
            "/api/firmware/sensors/:mac/config",
            get(firmware_sensor_config_get).post(firmware_sensor_config_set),
        )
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

// --- GET /ws/bridge ---
async fn ws_bridge_handler(
    ws: WebSocketUpgrade,
    axum::extract::Query(params): axum::extract::Query<std::collections::HashMap<String, String>>,
    axum::extract::ConnectInfo(addr): axum::extract::ConnectInfo<SocketAddr>,
    State(state): State<Arc<WebState>>,
) -> axum::response::Response {
    // Validate bridge auth token if configured
    if let Some(ref expected_token) = state.bridge_auth_token {
        match params.get("token") {
            Some(token) if token == expected_token => { /* ok */ }
            _ => {
                warn!("Bridge auth rejected from {}", addr);
                return (StatusCode::UNAUTHORIZED, "Invalid or missing auth token").into_response();
            }
        }
    }

    let remote_addr = addr.to_string();
    let device_path = params.get("device").cloned();
    ws.on_upgrade(move |socket| handle_bridge_connection(socket, state, remote_addr, device_path))
        .into_response()
}

async fn handle_bridge_connection(
    socket: WebSocket,
    state: Arc<WebState>,
    remote_addr: String,
    device_path: Option<String>,
) {
    use futures_util::StreamExt;
    info!("New WebSocket bridge connection from {} (device: {:?})", remote_addr, device_path);

    let (writer, reader) = socket.split();
    let reader: BridgeReader = Arc::new(tokio::sync::Mutex::new(Box::new(reader)));
    let writer: BridgeWriter = Arc::new(tokio::sync::Mutex::new(Box::new(writer)));
    let pongs = Arc::new(AtomicU64::new(0));
    let transport = GatewayTransport::WebSocket {
        reader: Arc::clone(&reader),
        writer: Arc::clone(&writer),
        pending: Arc::new(tokio::sync::Mutex::new(std::collections::VecDeque::new())),
        pongs: Arc::clone(&pongs),
    };

    let mut engine = Engine::new(transport, state.event_tx.clone());
    engine.transport_label = "bridge".to_string();
    engine.device_path = device_path;
    engine.remote_addr = Some(remote_addr.clone());
    engine.inquiry_timeout = state.bridge.inquiry_timeout;
    engine.attach_peer_context(&state.engines, &state.sensor_manager);
    // Held for the life of the connection; dropping it stops the engine worker.
    let exit_tx = engine.start();

    let handshake = match tokio::time::timeout(state.bridge.handshake_timeout, engine.initialize_handshake()).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(e.to_string()),
        Err(_) => Err("timed out".to_string()),
    };
    if let Err(reason) = handshake {
        error!("WebSocket bridge handshake with {} failed: {}", remote_addr, reason);
        drop(exit_tx);
        // Without a close frame the client keeps thinking it is connected and
        // never reconnects for a new handshake.
        close_bridge(&reader, &writer, 1011, &format!("handshake failed: {}", reason)).await;
        return;
    }

    let mac = engine.dongle_mac().unwrap_or("unknown").to_string();
    let version = engine.dongle_version().map(|s| s.to_string());
    info!("WebSocket bridge dongle registered: MAC={}", mac);
    engine.set_auto_verify(true);

    // Warm up sensor cache from dongle NVRAM
    info!("Warming up sensors cache for bridge dongle {}...", mac);
    match engine.get_sensor_list().await {
        Ok(mut sensors_list) => {
            crate::engine::purge_sensors_claimed_by_online_dongles(
                &state.engines,
                &state.sensor_manager,
                &mac,
                &mut engine,
                &mut sensors_list,
            )
            .await;
            let mut manager = state.sensor_manager.lock().unwrap();
            // Assign NVRAM sensors to this dongle in the single source of truth
            manager.assign_dongle(&mac, &sensors_list);
            info!("Assigned {} NVRAM sensors to bridge dongle {}", sensors_list.len(), mac);

            // Inject dummy events to trigger MQTT discovery for assigned sensors
            inject_discovery_events(&manager, &state.event_tx, &sensors_list);
        }
        Err(e) => {
            error!("Failed to get sensor list for bridge dongle {}: {}", mac, e);
        }
    }

    // Register in engines map
    let disconnect_notify = Arc::clone(&engine.disconnect_notify);
    state.engines.lock().await.insert(mac.clone(), engine);
    let _ = state.dongle_status_tx.try_send(DongleStatus { mac: mac.clone(), online: true, version });
    let _ = state.broadcast_tx.send(());
    if let Some(r) = &state.roaming {
        // In the background: the heartbeat below must start right away.
        let (r, mac) = (Arc::clone(r), mac.clone());
        tokio::spawn(async move { r.gateway_connected(&mac).await });
    }

    // Wait for the transport to die (WebSocket close / broken pipe; the reader
    // loop fires disconnect_notify) or for the client to stop answering pings,
    // which is how a half-open TCP connection shows up.
    tokio::select! {
        _ = disconnect_notify.notified() => {
            info!("Bridge dongle {} disconnected, cleaning up", mac);
        }
        _ = heartbeat(&writer, &pongs, state.bridge.ping_interval, state.bridge.max_missed_pongs) => {
            warn!("Bridge dongle {} missed {} pings, dropping connection", mac, state.bridge.max_missed_pongs);
            close_bridge(&reader, &writer, 1011, "heartbeat timeout").await;
        }
    }
    drop(exit_tx);

    // Remove engine from the shared map, unless the client has already
    // reconnected and a new connection registered the same dongle.
    let still_ours = {
        let mut map = state.engines.lock().await;
        let ours = map.get(&mac).is_some_and(|e| Arc::ptr_eq(&e.disconnect_notify, &disconnect_notify));
        if ours {
            map.remove(&mac);
        }
        ours
    };
    if !still_ours {
        info!("Bridge dongle {} already re-registered by a newer connection", mac);
        return;
    }

    if let Some(r) = &state.roaming {
        r.gateway_disconnected(&mac);
    }

    // Cleanup: unassign sensors from disconnected dongle
    {
        let mut manager = state.sensor_manager.lock().unwrap();
        manager.unassign_dongle(&mac);
        info!("Unassigned sensors from disconnected bridge dongle {}", mac);
    }
    let _ = state.dongle_status_tx.try_send(DongleStatus { mac, online: false, version: None });
    let _ = state.broadcast_tx.send(());
}

/// Pings the bridge client every `interval` and returns once `max_missed`
/// pings in a row went unanswered (or a ping could not be sent).
async fn heartbeat(writer: &BridgeWriter, pongs: &AtomicU64, interval: Duration, max_missed: u32) {
    let mut missed = 0;
    loop {
        let before = pongs.load(Ordering::SeqCst);
        // A send that blocks for a whole interval (full TCP buffer) counts as dead too.
        let sent = tokio::time::timeout(interval, async {
            writer.lock().await.send(Message::Ping(Vec::new())).await
        })
        .await;
        if !matches!(sent, Ok(Ok(()))) {
            return;
        }
        tokio::time::sleep(interval).await;
        if pongs.load(Ordering::SeqCst) == before {
            missed += 1;
            debug!("Bridge client missed ping ({}/{})", missed, max_missed);
            if missed >= max_missed {
                return;
            }
        } else {
            missed = 0;
        }
    }
}

/// Sends a close frame so the bridge client knows to reconnect.
async fn close_bridge(reader: &BridgeReader, writer: &BridgeWriter, code: u16, reason: &str) {
    // Close reasons are limited to 123 bytes.
    let mut end = reason.len().min(123);
    while !reason.is_char_boundary(end) {
        end -= 1;
    }
    let frame = CloseFrame { code, reason: reason[..end].to_string().into() };
    let sent = tokio::time::timeout(Duration::from_secs(5), async {
        writer.lock().await.send(Message::Close(Some(frame))).await
    })
    .await;
    if !matches!(sent, Ok(Ok(()))) {
        debug!("Could not send close frame to bridge client");
        return;
    }
    // Keep the socket open briefly until the peer completes the close
    // handshake; dropping it at once while the peer still has Pong/Close frames
    // in flight makes the kernel answer with a TCP RST that discards our Close.
    let (reader, writer) = (Arc::clone(reader), Arc::clone(writer));
    tokio::spawn(async move {
        let _ = tokio::time::timeout(Duration::from_secs(1), async {
            let mut r = reader.lock().await;
            while let Some(Ok(msg)) = r.next().await {
                if matches!(msg, Message::Close(_)) {
                    break;
                }
            }
        })
        .await;
        drop(writer);
    });
}

/// Injects dummy events for each sensor MAC to trigger initial MQTT discovery & state sync.
/// Used during both local dongle startup and bridge dongle connection.
fn inject_discovery_events(
    manager: &crate::protocol::sensor::SensorManager,
    event_tx: &tokio::sync::mpsc::Sender<crate::protocol::telemetry::DongleEvent>,
    sensor_macs: &[String],
) {
    for sensor_mac in sensor_macs {
        if let Some(sensor) = manager.get_sensors().get(sensor_mac) {
            let dummy = crate::protocol::telemetry::DongleEvent {
                mac: sensor.mac.clone(),
                timestamp: std::time::SystemTime::now(),
                sensor_type: sensor.sensor_type,
                event_type: 0xFF,
                data: crate::protocol::telemetry::TelemetryData::UnknownEvent(Vec::new()),
                dongle_mac: None, overheard_short: None,
            };
            let _ = event_tx.try_send(dummy);
        }
    }
}

// --- GET / serving HTML packed UI ---
async fn serve_dashboard() -> impl IntoResponse {
    Html(HTML_CONTENT)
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

// --- GET /api/dongle ---
async fn get_dongle_state(
    State(state): State<Arc<WebState>>,
) -> impl IntoResponse {
    let engines = state.engines.lock().await;
    if let Some((_mac, engine)) = engines.iter().next() {
        Json(DongleStateResponse {
            connected: true,
            mac: engine.dongle_mac().map(|s| s.to_string()),
            version: engine.dongle_version().map(|s| s.to_string()),
        })
    } else {
        Json(DongleStateResponse {
            connected: false,
            mac: None,
            version: None,
        })
    }
}

// --- GET /api/dongles ---
async fn list_dongles(
    State(state): State<Arc<WebState>>,
) -> impl IntoResponse {
    // Sensors sharing a short address with another (they can't roam; pair them again)
    let conflicts = state.roaming.as_ref().map(|r| r.status_json()["address_conflicts"].clone()).unwrap_or_default();
    let with_conflict = |mut j: serde_json::Value| {
        if let Some(c) = j["mac"].as_str().and_then(|m| conflicts.get(m)).cloned() {
            j["address_conflict"] = c;
        }
        j
    };
    let engines = state.engines.lock().await;
    // Roaming's view of each gateway, asked before the sensor manager is locked:
    // roaming takes its own lock and then the sensors', so never the reverse.
    let ows: std::collections::HashMap<String, Option<serde_json::Value>> = engines
        .keys()
        .map(|mac| (mac.clone(), state.roaming.as_ref().and_then(|r| r.gateway_json(mac))))
        .collect();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let mut manager = state.sensor_manager.lock().unwrap();
    let names = state.dongle_names.lock().unwrap();

    // Persist connected gateways so they remain visible (with online=false) during OTA reboots or outages.
    for (mac, engine) in engines.iter() {
        let ows_entry = ows.get(mac).and_then(|o| o.as_ref());
        manager.upsert_gateway(crate::config::state::PersistedGatewayState {
            mac: mac.clone(),
            transport: engine.transport_label.clone(),
            version: engine.dongle_version().map(|s| s.to_string()),
            device_path: engine.device_path.clone(),
            remote_addr: engine.remote_addr.clone(),
            last_seen: now,
            ows_version: ows_entry
                .and_then(|o| o.get("version"))
                .and_then(|v| v.as_str())
                .map(|s| s.to_string()),
            roaming: ows_entry
                .and_then(|o| o.get("roaming"))
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
        });
    }

    // Group sensors by dongle_mac from the single source of truth (SensorManager)
    let mut listed_macs: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut dongles: Vec<serde_json::Value> = engines.iter().map(|(mac, engine)| {
        listed_macs.insert(mac.clone());
        let sensors: Vec<serde_json::Value> = manager.get_sensors().values()
            .filter(|s| s.dongle_mac.as_deref() == Some(mac.as_str()))
            .map(|s| with_conflict(sensor_info_to_json(s)))
            .collect();
        let sensor_count = sensors.len();

        serde_json::json!({
            "mac": mac,
            "name": names.name_of(mac),
            "version": engine.dongle_version(),
            "scanning": engine.is_scanning(),
            "last_pair_event": engine.last_pair_event(),
            "transport": engine.transport_label,
            "device_path": engine.device_path,
            "remote_addr": engine.remote_addr,
            "online": true,
            "last_seen": now,
            "sensors": sensors,
            "sensor_count": sensor_count,
            // OpenWyzeSense firmware details, null for a stock dongle
            "openwyzesense": ows.get(mac).cloned().flatten(),
        })
    }).collect();

    // Include persisted offline gateways (e.g. currently rebooting for OTA or disconnected).
    for (mac, gw) in manager.get_gateways().iter() {
        if engines.contains_key(mac) {
            continue;
        }
        listed_macs.insert(mac.clone());
        let sensors: Vec<serde_json::Value> = manager.get_sensors().values()
            .filter(|s| s.dongle_mac.as_deref() == Some(mac.as_str()))
            .map(|s| with_conflict(sensor_info_to_json(s)))
            .collect();
        let sensor_count = sensors.len();
        let ows_offline = gw.ows_version.as_ref().map(|v| serde_json::json!({
            "version": v,
            "roaming": gw.roaming,
        }));
        dongles.push(serde_json::json!({
            "mac": mac,
            "name": names.name_of(mac),
            "version": gw.version,
            "scanning": false,
            "transport": gw.transport,
            "device_path": gw.device_path,
            "remote_addr": gw.remote_addr,
            "online": false,
            "last_seen": gw.last_seen,
            "sensors": sensors,
            "sensor_count": sensor_count,
            "openwyzesense": ows_offline,
        }));
    }

    dongles.sort_by_key(|d| {
        let mac = d["mac"].as_str().unwrap_or("");
        let label = d["name"].as_str().filter(|s| !s.is_empty()).unwrap_or(mac);
        (label.to_ascii_lowercase(), mac.to_string())
    });

    // Unassociated sensors: dongle_mac is None or points to a gateway not in `dongles`
    let unassociated: Vec<serde_json::Value> = manager.get_sensors().values()
        .filter(|s| s.dongle_mac.as_deref().is_none_or(|m| !listed_macs.contains(m)))
        .map(|s| with_conflict(sensor_info_to_json(s)))
        .collect();

    let dongle_names: std::collections::HashMap<String, String> = names
        .dongles
        .iter()
        .map(|(k, v)| (k.clone(), v.name.clone()))
        .collect();

    Json(json!({
        "dongles": dongles,
        "unassociated_sensors": unassociated,
        "dongle_names": dongle_names,
    }))
}

fn sensor_info_to_json(s: &crate::protocol::sensor::WyzeSensor) -> serde_json::Value {
    let mut heard: Vec<serde_json::Value> = s
        .heard
        .iter()
        .map(|(mac, (rssi, at))| serde_json::json!({ "mac": mac, "rssi": rssi, "at": at }))
        .collect();
    // Strongest first, so the dashboard can show the useful ones without sorting.
    heard.sort_by_key(|h| std::cmp::Reverse(h["rssi"].as_i64().unwrap_or(i64::MIN)));

    let ows_info = s.ows_info.as_ref().map(|info| {
        serde_json::json!({
            "version": info.version_string(),
            "version_u32": info.version_u32,
            "board": info.board_name(),
            "board_display": info.board_display_name(),
            "product": info.product_name(),
            "board_id": format!("{:08X}", info.board_id),
            "slot": info.slot_label(),
            "confirmed": info.confirmed,
            "gw_ours": info.gw_ours,
            "ota_window": info.ota_window,
            "secured": info.secured,
            "reported_at": info.reported_at,
        })
    });

    serde_json::json!({
        "mac": s.mac,
        "name": s.friendly_name,
        "sensor_type": s.sensor_type.as_str(),
        "sw_version": s.sw_version,
        "ows_info": ows_info,
        "last_seen": s.last_seen,
        "battery": s.battery_pct,
        "battery_raw": s.battery_raw,
        "battery_chemistry": s.battery_chemistry,
        "bat_debug": s.bat_debug,
        "signal": s.rssi_dbm,
        "die_temperature_c": s.die_temperature_c,
        "event_sequence": s.event_sequence,
        "state": s.state,
        "dongle_mac": s.dongle_mac,
        "heard": heard,
        // Offline = not heard from within its timeout (see WyzeSensor::is_online).
        // Matches `online` in the MQTT state payload; derived live, not persisted.
        "online": s.is_online,
    })
}

// --- GET /api/sensors ---
async fn list_sensors(
    State(state): State<Arc<WebState>>,
) -> impl IntoResponse {
    let manager = state.sensor_manager.lock().unwrap();
    let mut sensors: Vec<crate::config::state::PersistedSensorState> = manager
        .get_sensors()
        .values()
        .map(|sensor| crate::config::state::PersistedSensorState {
            mac: sensor.mac.clone(),
            sensor_type: sensor.sensor_type.as_str().to_string(),
            last_seen: sensor.last_seen,
            battery: sensor.battery_pct,
            battery_raw: sensor.battery_raw,
            signal: sensor.rssi_dbm,
            die_temperature_c: sensor.die_temperature_c,
            event_sequence: sensor.event_sequence,
            state: sensor.state.clone(),
            dongle_mac: sensor.dongle_mac.clone(),
            heard: Default::default(),
            ows_info: sensor.ows_info.clone(),
        })
        .collect();
    sensors.sort_by(|a, b| {
        // Newest first; MAC breaks ties so the order is deterministic.
        b.last_seen.cmp(&a.last_seen).then_with(|| a.mac.cmp(&b.mac))
    });
    (StatusCode::OK, Json(SensorsListResponse { sensors })).into_response()
}

// --- GET /api/sensors/cached ---
async fn list_cached_sensors(
    State(state): State<Arc<WebState>>,
) -> impl IntoResponse {
    let manager = state.sensor_manager.lock().unwrap();
    let mut sensors: Vec<crate::config::state::PersistedSensorState> = manager.get_sensors().values().map(|sensor| {
        crate::config::state::PersistedSensorState {
            mac: sensor.mac.clone(),
            sensor_type: sensor.sensor_type.as_str().to_string(),
            last_seen: sensor.last_seen,
            battery: sensor.battery_pct,
            battery_raw: sensor.battery_raw,
            signal: sensor.rssi_dbm,
            die_temperature_c: sensor.die_temperature_c,
            event_sequence: sensor.event_sequence,
            state: sensor.state.clone(),
            dongle_mac: sensor.dongle_mac.clone(),
            heard: Default::default(),
            ows_info: sensor.ows_info.clone(),
        }
    }).collect();
    sensors.sort_by(|a, b| {
        // Newest first; MAC breaks ties so the order is deterministic.
        b.last_seen.cmp(&a.last_seen).then_with(|| a.mac.cmp(&b.mac))
    });
    (StatusCode::OK, Json(SensorsListResponse { sensors })).into_response()
}

// --- DELETE /api/sensors/:mac ---
async fn unpair_sensor(
    Path(mac): Path<String>,
    State(state): State<Arc<WebState>>,
) -> impl IntoResponse {
    // Clone engines to avoid holding lock across await
    let engine_clones: Vec<Engine> = {
        let engines = state.engines.lock().await;
        engines.values().cloned().collect()
    };
    for mut engine in engine_clones {
        let _ = engine.delete_sensor(&mac).await;
    }
    {
        let mut manager = state.sensor_manager.lock().unwrap();
        let _ = manager.delete_and_persist_sensor(&mac);
    }
    if let Some(r) = &state.roaming {
        r.remove_sensor(&mac);
    }
    let _ = state.broadcast_tx.send(());
    (
        StatusCode::OK,
        Json(SuccessResponse {
            success: true,
            message: format!("Sensor {} successfully unlinked", mac),
        }),
    )
        .into_response()
}

// --- POST /api/sensors/:mac/rename ---
async fn rename_sensor(
    Path(mac): Path<String>,
    State(state): State<Arc<WebState>>,
    Json(req): Json<RenameRequest>,
) -> impl IntoResponse {
    let name = req.name.trim().to_string();
    if name.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "name must not be empty" }))).into_response();
    }

    let result = {
        let mut manager = state.sensor_manager.lock().unwrap();
        manager.rename_sensor(&mac, &name)
    };

    match result {
        Ok(()) => {
            let _ = state.broadcast_tx.send(());
            (StatusCode::OK, Json(json!({ "success": true, "name": name }))).into_response()
        }
        Err(e) => (StatusCode::NOT_FOUND, Json(json!({ "error": e }))).into_response(),
    }
}

// --- POST /api/sensors/:mac/battery-chemistry ---
async fn set_sensor_battery_chemistry(
    Path(mac): Path<String>,
    State(state): State<Arc<WebState>>,
    Json(req): Json<BatteryChemistryRequest>,
) -> impl IntoResponse {
    let raw = req.battery_chemistry.as_deref().map(str::trim);
    let effective = match raw {
        None | Some("") | Some("auto") => None,
        Some(v) => {
            if crate::protocol::battery::BatteryChemistryOverride::parse(v).is_none() {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({
                        "error": format!(
                            "Invalid battery_chemistry '{}' (expected auto, coin_3v, alkaline_2x, alkaline_1x, or mains)",
                            v
                        )
                    })),
                )
                    .into_response();
            }
            Some(v)
        }
    };

    let result = {
        let mut manager = state.sensor_manager.lock().unwrap();
        manager.set_battery_chemistry(&mac, effective)
    };

    match result {
        Ok((pct, normalized)) => {
            let _ = state.broadcast_tx.send(());
            (
                StatusCode::OK,
                Json(json!({
                    "success": true,
                    "battery": pct,
                    "battery_chemistry": normalized,
                })),
            )
                .into_response()
        }
        Err(e) => (StatusCode::NOT_FOUND, Json(json!({ "error": e }))).into_response(),
    }
}

// --- DELETE /api/dongles/:mac ---
async fn forget_dongle(
    Path(mac): Path<String>,
    State(state): State<Arc<WebState>>,
) -> impl IntoResponse {
    let mac_up = mac.trim().to_ascii_uppercase();
    {
        let engines = state.engines.lock().await;
        if engines.contains_key(&mac_up) {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "error": format!("Gateway {} is currently online; disconnect it before forgetting", mac_up) })),
            )
                .into_response();
        }
    }
    let removed = {
        let mut manager = state.sensor_manager.lock().unwrap();
        manager.forget_gateway(&mac_up)
    };
    if let Some(r) = &state.roaming {
        r.forget_gateway(&mac_up);
    }
    let name_removed = {
        let mut names = state.dongle_names.lock().unwrap();
        let had = names.dongles.remove(&mac_up).is_some();
        if had {
            let _ = names.save_to_yaml_atomic(&state.dongle_config_path);
        }
        had
    };
    match removed {
        Ok(was_known) if was_known || name_removed => {
            let _ = state.broadcast_tx.send(());
            (StatusCode::OK, Json(json!({ "success": true, "mac": mac_up }))).into_response()
        }
        Ok(_) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("Offline gateway {} not found", mac_up) })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("Could not forget gateway: {}", e) })),
        )
            .into_response(),
    }
}

// --- POST /api/dongles/:mac/rename ---
async fn rename_dongle(
    Path(mac): Path<String>,
    State(state): State<Arc<WebState>>,
    Json(req): Json<RenameRequest>,
) -> impl IntoResponse {
    let name = req.name.trim().to_string();
    if name.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "name must not be empty" }))).into_response();
    }

    let result = {
        let mut names = state.dongle_names.lock().unwrap();
        names.set_name(&mac, &name);
        names.save_to_yaml_atomic(&state.dongle_config_path)
    };

    match result {
        Ok(()) => {
            let _ = state.broadcast_tx.send(());
            (StatusCode::OK, Json(json!({ "success": true, "name": name }))).into_response()
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": format!("could not save dongle name: {}", e) })),
        )
            .into_response(),
    }
}

// --- GET /api/scan ---
async fn get_scan_status(
    State(state): State<Arc<WebState>>,
) -> impl IntoResponse {
    let engines = state.engines.lock().await;
    let scanning = engines.values().any(|e| e.is_scanning());
    (StatusCode::OK, Json(ScanResponse { scan_active: scanning })).into_response()
}

// --- POST /api/scan ---
async fn toggle_scan(
    State(state): State<Arc<WebState>>,
    Json(payload): Json<ScanRequest>,
) -> impl IntoResponse {
    let dongle_mac = payload.dongle_mac;

    // Enforce exclusive scan mode: reject if another dongle is already scanning
    if payload.enable {
        let engines = state.engines.lock().await;
        for (mac, engine) in engines.iter() {
            if mac != &dongle_mac && engine.is_scanning() {
                return (
                    StatusCode::CONFLICT,
                    Json(json!({ "error": format!("Dongle {} is already scanning. Only one dongle may scan at a time.", mac) })),
                ).into_response();
            }
        }
        drop(engines);
    }

    // Clone engine to avoid holding lock across await
    let mut engine = {
        let engines = state.engines.lock().await;
        match engines.get(&dongle_mac) {
            Some(e) => e.clone(),
            None => {
                return (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "error": format!("Dongle {} not found", dongle_mac) })),
                ).into_response();
            }
        }
    };
    if let (true, Some(r)) = (payload.enable, &state.roaming) {
        if let Err(e) = r.prepare_pairing(&dongle_mac).await {
            return (
                StatusCode::CONFLICT,
                Json(json!({ "error": format!("Cannot pair on dongle {}: {}", dongle_mac, e) })),
            ).into_response();
        }
    }
    match engine.set_scan(payload.enable).await {
        Ok(_) => {
            let _ = state.broadcast_tx.send(());
            (
                StatusCode::OK,
                Json(ScanResponse {
                    scan_active: payload.enable,
                }),
            )
                .into_response()
        },
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

// --- GET /api/roaming ---
async fn roaming_status(State(state): State<Arc<WebState>>) -> impl IntoResponse {
    match &state.roaming {
        Some(r) => (StatusCode::OK, Json(json!({ "enabled": true, "status": r.status_json() }))),
        None => (StatusCode::OK, Json(json!({ "enabled": false }))),
    }
}

#[derive(Deserialize)]
struct RoamingJoinRequest {
    gateway: String,
    #[serde(default)]
    confirm_wipe: bool,
}

#[derive(Deserialize)]
struct RoamingSetPrimaryRequest {
    gateway: String,
}

// --- POST /api/roaming/join ---
async fn roaming_join(
    State(state): State<Arc<WebState>>,
    Json(req): Json<RoamingJoinRequest>,
) -> impl IntoResponse {
    let Some(r) = &state.roaming else {
        return (StatusCode::NOT_FOUND, Json(json!({ "error": "roaming is not enabled" })));
    };
    match r.join_primary_network(&req.gateway, req.confirm_wipe).await {
        Ok(res) => (StatusCode::OK, Json(res)),
        Err(crate::roaming::JoinError::NeedsConfirmation {
            gateway,
            target_network,
            sensors,
        }) => (
            StatusCode::CONFLICT,
            Json(json!({
                "needs_confirm": true,
                "gateway": gateway,
                "target_network": target_network,
                "affected_sensors": sensors,
                "error": format!("Gateway {} currently has {} paired sensor(s) that will be cleared and require re-pairing.", gateway, sensors.len()),
            })),
        ),
        Err(crate::roaming::JoinError::Error(msg)) => {
            (StatusCode::BAD_REQUEST, Json(json!({ "error": msg })))
        }
    }
}

// --- POST /api/roaming/set-primary ---
async fn roaming_set_primary(
    State(state): State<Arc<WebState>>,
    Json(req): Json<RoamingSetPrimaryRequest>,
) -> impl IntoResponse {
    let Some(r) = &state.roaming else {
        return (StatusCode::NOT_FOUND, Json(json!({ "error": "roaming is not enabled" })));
    };
    match r.set_primary_network(&req.gateway).await {
        Ok(res) => (StatusCode::OK, Json(res)),
        Err(msg) => (StatusCode::BAD_REQUEST, Json(json!({ "error": msg }))),
    }
}

#[derive(Deserialize, Default)]
struct NetworkKeyRequest {
    #[serde(default)]
    passphrase: Option<String>,
    #[serde(default)]
    generate_random: bool,
    #[serde(default)]
    key_hex: Option<String>,
    #[serde(default)]
    confirm_overwrite: bool,
    #[serde(default)]
    skip: bool,
}

// --- POST /api/roaming/network-key ---
async fn roaming_network_key(
    State(state): State<Arc<WebState>>,
    Json(req): Json<NetworkKeyRequest>,
) -> impl IntoResponse {
    let Some(r) = &state.roaming else {
        return (StatusCode::NOT_FOUND, Json(json!({ "error": "roaming is not enabled" })));
    };
    let action = if req.skip {
        crate::roaming::NetworkKeyAction::Skip
    } else if req.generate_random {
        crate::roaming::NetworkKeyAction::GenerateRandom {
            confirm_overwrite: req.confirm_overwrite,
        }
    } else if let Some(passphrase) = req.passphrase.filter(|s| !s.is_empty()) {
        crate::roaming::NetworkKeyAction::Passphrase {
            passphrase,
            confirm_overwrite: req.confirm_overwrite,
        }
    } else if let Some(key_hex) = req.key_hex.filter(|s| !s.trim().is_empty()) {
        crate::roaming::NetworkKeyAction::HexKey {
            key_hex,
            confirm_overwrite: req.confirm_overwrite,
        }
    } else if req.confirm_overwrite {
        crate::roaming::NetworkKeyAction::ConfirmOverwrite
    } else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "provide passphrase, generate_random, key_hex, confirm_overwrite, or skip" })),
        );
    };
    match r.configure_network_key(action).await {
        Ok(res) => (StatusCode::OK, Json(res)),
        Err(msg) => (StatusCode::BAD_REQUEST, Json(json!({ "error": msg }))),
    }
}

#[derive(Deserialize, Default)]
struct EnrollSecuredRequest {
    #[serde(default)]
    mac: Option<String>,
}

// --- POST /api/roaming/enroll-secured {mac?} ---
async fn roaming_enroll_secured(
    State(state): State<Arc<WebState>>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let req: EnrollSecuredRequest = if body.iter().all(|b| b.is_ascii_whitespace()) {
        EnrollSecuredRequest::default()
    } else {
        serde_json::from_slice(&body).unwrap_or_default()
    };
    let Some(f) = &state.firmware else {
        return firmware_unavailable();
    };
    match f.enroll_secured_sensors(req.mac.as_deref()).await {
        Ok(res) => (StatusCode::OK, Json(res)),
        Err(msg) => (StatusCode::BAD_REQUEST, Json(json!({ "error": msg }))),
    }
}

#[derive(Deserialize, Default)]
struct MigrateSensorsRequest {
    #[serde(default)]
    gateway: Option<String>,
    #[serde(default)]
    mac: Option<String>,
}

// --- POST /api/roaming/migrate-sensors {gateway?, mac?} ---
async fn roaming_migrate_sensors(
    State(state): State<Arc<WebState>>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let req: MigrateSensorsRequest = if body.iter().all(|b| b.is_ascii_whitespace()) {
        MigrateSensorsRequest::default()
    } else {
        serde_json::from_slice(&body).unwrap_or_default()
    };
    let Some(f) = &state.firmware else {
        return firmware_unavailable();
    };
    match f
        .migrate_sensors_to_roaming(req.gateway.as_deref(), req.mac.as_deref())
        .await
    {
        Ok(res) => (StatusCode::OK, Json(res)),
        Err(msg) => (StatusCode::BAD_REQUEST, Json(json!({ "error": msg }))),
    }
}

// --- OpenWyzeSense firmware for local USB dongles ---

#[derive(Deserialize)]
struct FirmwareRequest {
    dongle: String,
    /// A relay's admin password, when it has one (never stored).
    #[serde(default)]
    password: Option<String>,
    /// Plan hash returned by `POST /api/firmware/plan`, ensuring confirmed target matches.
    #[serde(default)]
    plan_hash: Option<String>,
}

#[derive(Deserialize)]
struct GatewayBatchItemRequest {
    kind: crate::firmware::GatewayBatchKind,
    mac: String,
    #[serde(default)]
    plan_hash: Option<String>,
}

#[derive(Deserialize)]
struct GatewayBatchRequest {
    items: Vec<GatewayBatchItemRequest>,
    #[serde(default)]
    password: Option<String>,
}

#[derive(Deserialize)]
struct FirmwarePlanRequest {
    /// `"dongle"`, `"relay"`, `"gateways"`, or `"sensors"`.
    kind: String,
    #[serde(default)]
    mac: Option<String>,
    #[serde(default)]
    macs: Vec<String>,
    #[serde(default)]
    gateway: Option<String>,
    #[serde(default)]
    items: Vec<GatewayBatchItemRequest>,
}

fn firmware_result(r: Result<crate::firmware::Job, String>) -> (StatusCode, Json<serde_json::Value>) {
    match r {
        Ok(job) => (StatusCode::OK, Json(json!({ "job": job }))),
        Err(e) => (StatusCode::CONFLICT, Json(json!({ "error": e }))),
    }
}

fn firmware_unavailable() -> (StatusCode, Json<serde_json::Value>) {
    (StatusCode::NOT_FOUND, Json(json!({ "error": "firmware updates are not available here" })))
}

// GET /api/firmware
async fn firmware_status(State(state): State<Arc<WebState>>) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => (StatusCode::OK, Json(f.status().await)),
        None => (StatusCode::OK, Json(json!({ "release": crate::firmware::RELEASE_VERSION, "job": null, "dongles": {} }))),
    }
}

// POST /api/firmware/check: trigger an immediate catalog refresh & optional pre-cache
async fn firmware_check(State(state): State<Arc<WebState>>) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => match f.sync_catalog().await {
            Ok(catalog) => (StatusCode::OK, Json(json!({ "catalog": catalog }))),
            Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": e }))),
        },
        None => firmware_unavailable(),
    }
}

// POST /api/firmware/plan: resolve fresh pre-flight plan(s) for explicit confirmation dialog
async fn firmware_plan(
    State(state): State<Arc<WebState>>,
    Json(req): Json<FirmwarePlanRequest>,
) -> impl IntoResponse {
    let Some(f) = &state.firmware else { return firmware_unavailable() };
    match req.kind.as_str() {
        "dongle" => {
            let Some(mac) = req.mac else {
                return (StatusCode::BAD_REQUEST, Json(json!({ "error": "mac is required" })));
            };
            match f.plan_for_dongle(&mac).await {
                Ok(plan) => (StatusCode::OK, Json(json!({ "plans": [plan] }))),
                Err(e) => (StatusCode::CONFLICT, Json(json!({ "error": e }))),
            }
        }
        "relay" => {
            let Some(mac) = req.mac else {
                return (StatusCode::BAD_REQUEST, Json(json!({ "error": "mac is required" })));
            };
            match f.plan_for_relay(&mac).await {
                Ok(plan) => (StatusCode::OK, Json(json!({ "plans": [plan] }))),
                Err(e) => (StatusCode::CONFLICT, Json(json!({ "error": e }))),
            }
        }
        "gateways" => {
            if req.items.is_empty() {
                return (StatusCode::BAD_REQUEST, Json(json!({ "error": "choose at least one gateway" })));
            }
            let mut plans = Vec::new();
            for item in &req.items {
                let res = match item.kind {
                    crate::firmware::GatewayBatchKind::Dongle => f.plan_for_dongle(&item.mac).await,
                    crate::firmware::GatewayBatchKind::Relay => f.plan_for_relay(&item.mac).await,
                };
                match res {
                    Ok(p) => plans.push(p),
                    Err(e) => return (StatusCode::CONFLICT, Json(json!({ "error": e }))),
                }
            }
            (StatusCode::OK, Json(json!({ "plans": plans })))
        }
        "sensors" => {
            let mut macs = req.macs;
            if let Some(m) = req.mac {
                if !macs.contains(&m) {
                    macs.push(m);
                }
            }
            if macs.is_empty() {
                return (StatusCode::BAD_REQUEST, Json(json!({ "error": "choose at least one sensor" })));
            }
            let gw = req.gateway.as_deref();
            let mut plans = Vec::new();
            for m in &macs {
                match f.plan_for_sensor(m, gw).await {
                    Ok(p) => plans.push(p),
                    Err(e) => return (StatusCode::CONFLICT, Json(json!({ "error": e }))),
                }
            }
            (StatusCode::OK, Json(json!({ "plans": plans })))
        }
        other => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("unknown plan kind {:?}", other) }))),
    }
}

// POST /api/firmware/install {dongle, plan_hash?}: download, back up, then wait for confirm
async fn firmware_install(State(state): State<Arc<WebState>>, Json(req): Json<FirmwareRequest>) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => firmware_result(f.start_install_confirmed(&req.dongle.to_uppercase(), req.plan_hash.as_deref()).await),
        None => firmware_unavailable(),
    }
}

// POST /api/firmware/confirm: flash the job in review
async fn firmware_confirm(State(state): State<Arc<WebState>>) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => firmware_result(f.confirm().await),
        None => firmware_unavailable(),
    }
}

// POST /api/firmware/cancel: drop the job in review
async fn firmware_cancel(State(state): State<Arc<WebState>>) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => match f.cancel() {
            Ok(()) => (StatusCode::OK, Json(json!({ "job": f.job() }))),
            Err(e) => (StatusCode::CONFLICT, Json(json!({ "error": e }))),
        },
        None => firmware_unavailable(),
    }
}

// POST /api/firmware/restore {dongle}: stock firmware back from its backup
async fn firmware_restore(State(state): State<Arc<WebState>>, Json(req): Json<FirmwareRequest>) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => firmware_result(f.start_restore(&req.dongle.to_uppercase()).await),
        None => firmware_unavailable(),
    }
}

// POST /api/firmware/relay {dongle, password?, plan_hash?}: a bridged relay's own firmware
async fn firmware_relay(State(state): State<Arc<WebState>>, Json(req): Json<FirmwareRequest>) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => firmware_result(
            f.start_relay_update_confirmed(&req.dongle.to_uppercase(), req.password, req.plan_hash.as_deref()).await,
        ),
        None => firmware_unavailable(),
    }
}

// POST /api/firmware/gateways/batch {items: [{kind, mac, plan_hash?}], password?}: rolling gateway update
async fn firmware_gateways_batch(
    State(state): State<Arc<WebState>>,
    Json(req): Json<GatewayBatchRequest>,
) -> impl IntoResponse {
    let Some(f) = &state.firmware else { return firmware_unavailable() };
    let items = req
        .items
        .into_iter()
        .map(|it| (it.kind, it.mac, it.plan_hash))
        .collect();
    match f.start_gateway_batch(items, req.password).await {
        Ok(batch) => (StatusCode::OK, Json(json!({ "gateway_batch": batch }))),
        Err(e) => (StatusCode::CONFLICT, Json(json!({ "error": e }))),
    }
}

// POST /api/firmware/gateways/batch/cancel: cancel remaining queued gateways in the active rolling batch
async fn firmware_gateways_batch_cancel(State(state): State<Arc<WebState>>) -> impl IntoResponse {
    let Some(f) = &state.firmware else { return firmware_unavailable() };
    match f.cancel_gateway_batch() {
        Ok(batch) => (StatusCode::OK, Json(json!({ "gateway_batch": batch }))),
        Err(e) => (StatusCode::CONFLICT, Json(json!({ "error": e }))),
    }
}

// POST /api/firmware/gateways/batch/dismiss: dismiss a finished rolling gateway batch banner
async fn firmware_gateways_batch_dismiss(State(state): State<Arc<WebState>>) -> impl IntoResponse {
    let Some(f) = &state.firmware else { return firmware_unavailable() };
    let dismissed = f.dismiss_gateway_batch();
    (StatusCode::OK, Json(json!({ "dismissed": dismissed })))
}

#[derive(Deserialize)]
struct SensorUpdateRequest {
    #[serde(default)]
    gateway: Option<String>,
    sensors: Vec<String>,
    #[serde(default)]
    board: Option<String>,
    #[serde(default)]
    expected_plans: Option<std::collections::HashMap<String, String>>,
    #[serde(default, alias = "confirm")]
    confirmed: Option<bool>,
}

// POST /api/firmware/sensors: enqueue confirmed sensor OTA updates into persistent pending queue
async fn firmware_sensors(State(state): State<Arc<WebState>>, Json(req): Json<SensorUpdateRequest>) -> impl IntoResponse {
    let Some(f) = &state.firmware else { return firmware_unavailable() };
    let gw_up = req.gateway.as_deref().map(|g| g.to_ascii_uppercase());
    if req.confirmed == Some(false) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "explicit user confirmation (confirmed: true) is required to start sensor OTA" })),
        );
    }
    if req.confirmed == Some(true) {
        let expected = req.expected_plans.as_ref().map(|m| {
            m.iter()
                .map(|(k, v)| (k.to_ascii_uppercase(), v.clone()))
                .collect::<std::collections::HashMap<String, String>>()
        });
        match f.enqueue_sensor_updates(req.sensors, gw_up.as_deref(), expected.as_ref()).await {
            Ok(queued) => (StatusCode::OK, Json(json!({ "queued": queued, "sensor_job": f.sensor_job() }))),
            Err(e) => (StatusCode::CONFLICT, Json(json!({ "error": e }))),
        }
    } else if let Some(board) = req.board {
        let gw = gw_up.unwrap_or_default();
        match f.start_sensor_update(&gw, req.sensors, &board).await {
            Ok(job) => (StatusCode::OK, Json(json!({ "sensor_job": job }))),
            Err(e) => (StatusCode::CONFLICT, Json(json!({ "error": e }))),
        }
    } else {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "explicit user confirmation (confirmed: true) is required to start sensor OTA" })),
        )
    }
}

#[derive(Deserialize, Default)]
struct SensorCancelRequest {
    #[serde(default)]
    mac: Option<String>,
}

// POST /api/firmware/sensors/cancel {mac?}
async fn firmware_sensors_cancel(
    State(state): State<Arc<WebState>>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let req: SensorCancelRequest = if body.iter().all(|b| b.is_ascii_whitespace()) {
        SensorCancelRequest::default()
    } else {
        serde_json::from_slice(&body).unwrap_or_default()
    };
    match &state.firmware {
        Some(f) => match f.cancel_pending_sensor(req.mac.as_deref()) {
            Ok(()) => (StatusCode::OK, Json(json!({ "ok": true }))),
            Err(e) => (StatusCode::CONFLICT, Json(json!({ "error": e }))),
        },
        None => firmware_unavailable(),
    }
}

#[derive(Deserialize, Default)]
struct DismissRequest {
    #[serde(default)]
    id: Option<u64>,
}

// POST /api/firmware/dismiss {id?}
async fn firmware_dismiss(
    State(state): State<Arc<WebState>>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let req: DismissRequest = if body.iter().all(|b| b.is_ascii_whitespace()) {
        DismissRequest::default()
    } else {
        serde_json::from_slice(&body).unwrap_or_default()
    };
    match &state.firmware {
        Some(f) => {
            let dismissed = f.dismiss_job(req.id);
            (StatusCode::OK, Json(json!({ "ok": true, "dismissed": dismissed })))
        }
        None => firmware_unavailable(),
    }
}

// POST /api/firmware/sensors/dismiss {id?}
async fn firmware_sensors_dismiss(
    State(state): State<Arc<WebState>>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let req: DismissRequest = if body.iter().all(|b| b.is_ascii_whitespace()) {
        DismissRequest::default()
    } else {
        serde_json::from_slice(&body).unwrap_or_default()
    };
    match &state.firmware {
        Some(f) => {
            let removed = f.dismiss_sensor_queue(req.id);
            (StatusCode::OK, Json(json!({ "ok": true, "removed": removed })))
        }
        None => firmware_unavailable(),
    }
}

// POST /api/firmware/sensors/:mac/refresh-info: request OWS_SUB_REQ_SENSOR_INFO (0x25, 8-byte MAC)
async fn firmware_sensor_refresh_info(
    Path(mac): Path<String>,
    State(state): State<Arc<WebState>>,
) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => match f.request_sensor_info(&mac).await {
            Ok(queued) => (StatusCode::OK, Json(json!({ "ok": queued }))),
            Err(e) => (StatusCode::CONFLICT, Json(json!({ "error": e }))),
        },
        None => firmware_unavailable(),
    }
}

// GET /api/firmware/sensors/:mac/config: read sensor runtime config shadow (desired, reported, supported)
async fn firmware_sensor_config_get(
    Path(mac): Path<String>,
    State(state): State<Arc<WebState>>,
) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => (StatusCode::OK, Json(json!(f.sensor_config_view(&mac)))),
        None => firmware_unavailable(),
    }
}

#[derive(Deserialize)]
struct SensorConfigSetRequest {
    #[serde(default)]
    params: std::collections::BTreeMap<u8, crate::protocol::ows::TlvValue>,
    #[serde(default)]
    reset_all: bool,
}

// POST /api/firmware/sensors/:mac/config: update desired config shadow and stage CFG_SET (0x06)
async fn firmware_sensor_config_set(
    Path(mac): Path<String>,
    State(state): State<Arc<WebState>>,
    Json(req): Json<SensorConfigSetRequest>,
) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => match f.set_sensor_config(&mac, req.params, req.reset_all).await {
            Ok(view) => (StatusCode::OK, Json(json!(view))),
            Err(e) => (StatusCode::CONFLICT, Json(json!({ "error": e }))),
        },
        None => firmware_unavailable(),
    }
}

// POST /api/firmware/sensors/:mac/config/refresh: stage CFG_LIST + CFG_GET
async fn firmware_sensor_config_refresh(
    Path(mac): Path<String>,
    State(state): State<Arc<WebState>>,
) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => match f.refresh_sensor_config(&mac).await {
            Ok(queued) => (StatusCode::OK, Json(json!({ "ok": queued }))),
            Err(e) => (StatusCode::CONFLICT, Json(json!({ "error": e }))),
        },
        None => firmware_unavailable(),
    }
}

#[derive(Deserialize)]
struct SensorActionRequest {
    action: String,
    #[serde(default)]
    seconds: Option<u8>,
}

// POST /api/firmware/sensors/:mac/action: one-shot APP_OWS_CMD (identify, reboot, ping)
async fn firmware_sensor_action(
    Path(mac): Path<String>,
    State(state): State<Arc<WebState>>,
    Json(req): Json<SensorActionRequest>,
) -> impl IntoResponse {
    let Some(f) = &state.firmware else { return firmware_unavailable() };
    let (op, data): (u8, Vec<u8>) = match req.action.as_str() {
        "identify" => {
            let sec = req.seconds.unwrap_or(5).clamp(1, 30);
            (crate::protocol::ows::CMD_IDENTIFY, vec![sec])
        }
        "reboot" => (crate::protocol::ows::CMD_REBOOT, vec![]),
        "ping" => (crate::protocol::ows::CMD_PING, b"w2m".to_vec()),
        other => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("unknown sensor action {:?}", other) })),
            );
        }
    };
    match f.send_sensor_action(&mac, op, &data).await {
        Ok(queued) => (StatusCode::OK, Json(json!({ "ok": queued }))),
        Err(e) => (StatusCode::CONFLICT, Json(json!({ "error": e }))),
    }
}

#[derive(Deserialize)]
struct CancelDownlinkRequest {
    kind: String,
    mac: String,
    #[serde(default)]
    op: Option<u8>,
}

// POST /api/downlinks/cancel: cancel a pending downlink (config, action, enroll, migrate)
async fn downlinks_cancel(
    State(state): State<Arc<WebState>>,
    Json(req): Json<CancelDownlinkRequest>,
) -> impl IntoResponse {
    let Some(f) = &state.firmware else { return firmware_unavailable() };
    match f.cancel_pending_downlink(&req.kind, &req.mac, req.op) {
        Ok(removed) => (StatusCode::OK, Json(json!({ "ok": true, "removed": removed }))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
    }
}

// GET /api/firmware/overrides
async fn firmware_overrides_get(State(state): State<Arc<WebState>>) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => (StatusCode::OK, Json(json!({ "overrides": f.overrides() }))),
        None => firmware_unavailable(),
    }
}

#[derive(Deserialize)]
struct DeviceOverrideRequest {
    mac: String,
    #[serde(flatten)]
    override_cfg: crate::firmware::DeviceOverride,
}

// POST /api/firmware/overrides/device
async fn firmware_overrides_set_device(
    State(state): State<Arc<WebState>>,
    Json(req): Json<DeviceOverrideRequest>,
) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => match f.set_device_override(&req.mac, req.override_cfg) {
            Ok(overrides) => (StatusCode::OK, Json(json!({ "overrides": overrides }))),
            Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
        },
        None => firmware_unavailable(),
    }
}

// DELETE /api/firmware/overrides/device/:mac
async fn firmware_overrides_delete_device(
    Path(mac): Path<String>,
    State(state): State<Arc<WebState>>,
) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => match f.delete_device_override(&mac) {
            Ok(overrides) => (StatusCode::OK, Json(json!({ "overrides": overrides }))),
            Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
        },
        None => firmware_unavailable(),
    }
}

// POST /api/firmware/overrides/rule
async fn firmware_overrides_upsert_rule(
    State(state): State<Arc<WebState>>,
    Json(rule): Json<crate::firmware::CatalogRule>,
) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => match f.upsert_local_rule(rule) {
            Ok(overrides) => (StatusCode::OK, Json(json!({ "overrides": overrides }))),
            Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
        },
        None => firmware_unavailable(),
    }
}

// DELETE /api/firmware/overrides/rule/:id
async fn firmware_overrides_delete_rule(
    Path(id): Path<String>,
    State(state): State<Arc<WebState>>,
) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => match f.delete_local_rule(&id) {
            Ok(overrides) => (StatusCode::OK, Json(json!({ "overrides": overrides }))),
            Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
        },
        None => firmware_unavailable(),
    }
}

#[derive(Deserialize)]
struct LocalArtifactUploadFile {
    filename: String,
    data_b64: String,
}

#[derive(Deserialize)]
struct LocalArtifactUploadRequest {
    id: String,
    product: String,
    #[serde(default)]
    version: Option<String>,
    #[serde(default)]
    note: Option<String>,
    files: Vec<LocalArtifactUploadFile>,
}

// POST /api/firmware/local: upload & validate a custom/hotfix local firmware artifact
async fn firmware_local_upload(
    State(state): State<Arc<WebState>>,
    Json(req): Json<LocalArtifactUploadRequest>,
) -> impl IntoResponse {
    let Some(f) = &state.firmware else { return firmware_unavailable() };
    let mut decoded = Vec::with_capacity(req.files.len());
    for file in req.files {
        match crate::firmware::catalog::decode_base64(&file.data_b64) {
            Ok(bytes) => decoded.push((file.filename, bytes)),
            Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{}: {}", file.filename, e) }))),
        }
    }
    match f
        .register_local_artifact(&req.id, &req.product, req.version.as_deref(), req.note, decoded)
        .await
    {
        Ok(artifact) => (StatusCode::OK, Json(json!({ "artifact": artifact }))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
    }
}

// DELETE /api/firmware/local/:id
async fn firmware_local_delete(
    Path(id): Path<String>,
    State(state): State<Arc<WebState>>,
) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => match f.delete_local_artifact(&id).await {
            Ok(()) => (StatusCode::OK, Json(json!({ "ok": true }))),
            Err(e) => (StatusCode::NOT_FOUND, Json(json!({ "error": e }))),
        },
        None => firmware_unavailable(),
    }
}

// --- POST /api/verify ---
async fn verify_scanned_sensor(
    State(state): State<Arc<WebState>>,
    Json(payload): Json<VerifyRequest>,
) -> impl IntoResponse {
    // Clone engine to avoid holding lock across await
    let mut engine = {
        let engines = state.engines.lock().await;
        match engines.get(&payload.dongle_mac) {
            Some(e) => e.clone(),
            None => {
                return (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "error": format!("Dongle {} not found", payload.dongle_mac) })),
                ).into_response();
            }
        }
    };
    let sensor_type = payload.sensor_type.parse::<SensorType>().unwrap_or(SensorType::Unknown(0x00));

    // Match the pairing sequence in Engine's auto-verify worker:
    // 1. Exchange R1 token with the sensor
    if let Err(e) = engine.get_sensor_r1(&payload.mac).await {
        return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response();
    }
    // 2. Disable scan mode before committing verification
    let _ = engine.set_scan(false).await;
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;

    // 3. Commit sensor verification to NVRAM and emit Paired event
    match engine.verify_sensor(&payload.mac, sensor_type).await {
        Ok(_) => {
            // If the sensor was paired with another dongle, remove it there
            // first, so it is not left paired in two places. Best-effort:
            // a failure here must not fail this pairing.
            let _ = crate::engine::detach_sensor_from_previous_dongle(
                &state.engines,
                &state.sensor_manager,
                &payload.mac,
                &payload.dongle_mac,
            )
            .await;
            let paired_evt = crate::protocol::telemetry::DongleEvent {
                mac: payload.mac.clone(),
                timestamp: std::time::SystemTime::now(),
                sensor_type,
                event_type: 0xFE,
                data: crate::protocol::telemetry::TelemetryData::Paired { version: 0 },
                dongle_mac: Some(payload.dongle_mac.clone()),
                overheard_short: None,
            };
            let _ = state.event_tx.send(paired_evt).await;
            let _ = state.broadcast_tx.send(());
            (
                StatusCode::OK,
                Json(SuccessResponse {
                    success: true,
                    message: format!("Sensor {} verified successfully", payload.mac),
                }),
            )
                .into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

// --- POST /api/chime/:mac ---
async fn trigger_chime(
    Path(mac): Path<String>,
    State(state): State<Arc<WebState>>,
) -> impl IntoResponse {
    // Clone engines to avoid holding lock across await
    let engine_clones: Vec<Engine> = {
        let engines = state.engines.lock().await;
        engines.values().cloned().collect()
    };
    for mut engine in engine_clones {
        let _ = engine.play_chime(&mac).await;
    }
    (
        StatusCode::OK,
        Json(SuccessResponse {
            success: true,
            message: format!("Chime triggered on {}", mac),
        }),
    )
        .into_response()
}

// --- POST /api/fix ---
async fn fix_sensors(
    State(state): State<Arc<WebState>>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let req: FixRequest = if body.iter().all(|b| b.is_ascii_whitespace()) {
        FixRequest::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(r) => r,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": e.to_string() })),
                )
                    .into_response();
            }
        }
    };
    // Clone targeted engine (or all engines when dongle_mac is omitted) to avoid holding lock across await
    let mut engine_clones: Vec<Engine> = {
        let engines = state.engines.lock().await;
        match req.dongle_mac.as_deref() {
            Some(mac) if !mac.is_empty() => match engines.get(mac) {
                Some(e) => vec![e.clone()],
                None => {
                    return (
                        StatusCode::NOT_FOUND,
                        Json(json!({ "error": format!("Dongle {} not found", mac) })),
                    )
                        .into_response();
                }
            },
            _ => engines.values().cloned().collect(),
        }
    };
    let mut purged = Vec::new();
    let invalid_ghosts = ["00000000", "\0\0\0\0\0\0\0\0"];
    // Fix algorithm: iterate all engines, list sensors, identify invalid MAC patterns, and delete them
    for engine in engine_clones.iter_mut() {
        match engine.get_sensor_list().await {
            Ok(sensors) => {
                for mac in sensors {
                    let is_invalid = mac.chars().any(|c| !c.is_alphanumeric()) || invalid_ghosts.contains(&mac.as_str());
                    if is_invalid {
                        if engine.delete_sensor(&mac).await.is_ok() {
                            purged.push(mac.clone());
                            {
                                let mut manager = state.sensor_manager.lock().unwrap();
                                let _ = manager.delete_and_persist_sensor(&mac);
                            }
                            if let Some(r) = &state.roaming {
                                r.remove_sensor(&mac);
                            }
                        }
                    }
                }
            }
            Err(e) => {
                debug!("Failed to get sensor list from engine during fix: {}", e);
            }
        }
    }
    if !purged.is_empty() {
        let _ = state.broadcast_tx.send(());
    }
    (
        StatusCode::OK,
        Json(json!({
            "success": true,
            "purged_count": purged.len(),
            "purged_macs": purged
        })),
    )
        .into_response()
}

// --- POST /api/raw ---
async fn send_raw_packet(
    State(state): State<Arc<WebState>>,
    Json(payload): Json<RawPacketRequest>,
) -> impl IntoResponse {
    // Clone engine to avoid holding lock across await
    let mut engine = {
        let engines = state.engines.lock().await;
        match engines.get(&payload.dongle_mac) {
            Some(e) => e.clone(),
            None => {
                return (
                    StatusCode::NOT_FOUND,
                    format!("Dongle {} not found", payload.dongle_mac),
                ).into_response();
            }
        }
    };
    debug!("Web API sending raw packet bytes: {:?}", payload.bytes);

    // Attempt to parse the raw packet to identify what response packet ID we should wait for
    match Packet::parse(&payload.bytes) {
        Ok((pkt, _)) => {
            let expected_response = match (pkt.cmd(), pkt.payload_bytes().and_then(|b| b.first())) {
                (crate::protocol::ows::CMD_OWS, Some(&sub)) => crate::protocol::ows::response_key(sub),
                (crate::protocol::packet::commands::CMD_GET_SENSOR_LIST, _)
                | (crate::protocol::packet::commands::CMD_SEND_KEYPAD, _) => pkt.cmd(),
                (cmd, _) => cmd + 1,
            };
            match engine.do_command(pkt, expected_response).await {
                Ok(resp) => (
                    StatusCode::OK,
                    Json(RawPacketResponse {
                        response_bytes: resp.to_bytes(),
                    }),
                )
                    .into_response(),
                Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, format!("Dongle failed raw execution: {}", e)).into_response(),
            }
        }
        Err(e) => (StatusCode::BAD_REQUEST, format!("Failed to parse input bytes as Packet structure: {}", e)).into_response(),
    }
}

// Serving beautiful packed HTML Single-Page UI
const HTML_CONTENT: &str = concat!(r##"
<!DOCTYPE html>
<html lang="en" class="dark">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Wyze Sense Bridge — Control Panel</title>
    <script src="https://cdn.tailwindcss.com"></script>
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap" rel="stylesheet">
    <style>
        body { font-family: 'Inter', sans-serif; }
        .chevron { transition: transform .2s ease; display: inline-block; }
        .chevron.open { transform: rotate(90deg); }
        .detail-wrap { display: grid; grid-template-rows: 0fr; transition: grid-template-rows .25s ease; }
        .detail-wrap.open { grid-template-rows: 1fr; }
        .detail-inner { overflow: hidden; min-height: 0; }
        .dongle-detail { display: grid; grid-template-rows: 0fr; transition: grid-template-rows .25s ease; }
        .dongle-detail.open { grid-template-rows: 1fr; }
        .dongle-detail-inner { overflow: hidden; min-height: 0; }
        .sensor-row { transition: background-color .15s ease; }
        .sensor-row:hover, .sensor-row.open { background: rgba(30, 41, 59, .35); }
        .sensor-row.offline { background: rgba(127, 29, 29, .22); }
        .sensor-row.offline:hover, .sensor-row.offline.open { background: rgba(127, 29, 29, .32); }
        .sensor-card { transition: border-color .2s ease; }
        .sensor-card.offline { background: rgba(127, 29, 29, .12); }
        .sensor-card.open { border-color: rgba(45, 212, 191, .35); }
        .tag { display: inline-flex; align-items: center; gap: 4px; font-size: .65rem; padding: 2px 8px; border-radius: 9999px; font-weight: 600; white-space: nowrap; }
        .modal-backdrop { position: fixed; inset: 0; background: rgba(0, 0, 0, .6); backdrop-filter: blur(4px); z-index: 100; display: none; align-items: center; justify-content: center; }
        .modal-backdrop.open { display: flex; }
        .modal-panel { background: #0f172a; border: 1px solid #1e293b; border-radius: 1rem; width: 90%; max-width: 460px; max-height: 85vh; overflow-y: auto; box-shadow: 0 25px 50px rgba(0, 0, 0, .5); }
        .modal-panel.wide { max-width: 760px; }
        /* Touch: keep controls at least 40px tall on phones, except compact header/inline pills. */
        @media (max-width: 639px) {
            button { min-height: 40px; }
            header button, .compact-btn { min-height: 0; }
            .modal-panel { width: calc(100% - 1.5rem); }
        }
    </style>
</head>
<body class="bg-slate-950 text-slate-100 min-h-screen flex flex-col">
    <header class="border-b border-slate-800 bg-slate-900/50 backdrop-blur sticky top-0 z-50">
        <div class="max-w-5xl w-full mx-auto px-3 sm:px-6 py-2.5 sm:py-3 flex items-center justify-between gap-2">
            <div class="flex items-center space-x-2 sm:space-x-3 min-w-0">
                <span class="text-xl sm:text-2xl">📡</span>
                <h1 class="text-base sm:text-xl font-bold tracking-tight text-teal-400 truncate"><span class="sm:hidden">WyzeSense</span><span class="hidden sm:inline">Wyze Sense Bridge</span></h1>
                <span class="hidden sm:inline text-xs text-slate-400 font-mono">v"##, env!("CARGO_PKG_VERSION"), r##"</span>
            </div>
            <div class="flex items-center gap-1.5 sm:gap-2.5 shrink-0">
                <button onclick="loadDongles()" title="Refresh" aria-label="Refresh" class="inline-flex items-center justify-center gap-1 h-8 bg-slate-800 hover:bg-slate-700 border border-slate-700 px-2.5 sm:px-3 rounded-full text-xs font-semibold leading-none text-slate-300 transition">
                    <span class="text-sm leading-none">↻</span><span class="hidden sm:inline">Refresh</span>
                </button>
                <button id="updates-btn" onclick="openOtaManager('updates')" class="inline-flex items-center gap-1.5 h-8 bg-slate-800 hover:bg-slate-700 border border-slate-700 px-2.5 sm:px-3 rounded-full text-xs font-semibold leading-none text-slate-300 transition">
                    <span class="leading-none">⬆️</span><span id="updates-btn-text">OTA</span>
                </button>
                <div class="inline-flex items-center space-x-1.5 sm:space-x-2 h-8 bg-slate-800 border border-transparent px-2.5 sm:px-3 rounded-full text-xs font-semibold leading-none text-slate-400" id="header-badge">
                    <span class="w-2 h-2 rounded-full bg-slate-600" id="status-dot"></span>
                    <span id="status-text">Connecting...</span>
                </div>
            </div>
        </div>
    </header>

    <main class="flex-1 max-w-5xl w-full mx-auto px-3 sm:px-6 py-4 sm:py-6 flex flex-col gap-4 sm:gap-5">
        <div id="dongles-container" class="space-y-4">
            <div class="text-center text-sm text-slate-500 py-12">Loading devices...</div>
        </div>
    </main>

    <footer class="border-t border-slate-800 bg-slate-900/20 py-3">
        <div class="max-w-5xl w-full mx-auto px-4 sm:px-6 text-center text-xs text-slate-500">
            Wyze Sense to MQTT Bridge (Rust) <span class="font-mono text-slate-400">v"##, env!("CARGO_PKG_VERSION"), env!("W2M_GIT_SUFFIX"), r##"</span> — Multi-Dongle WebSocket Architecture
        </div>
    </footer>

    <div id="rename-modal" class="modal-backdrop" onmousedown="this.dataset.bd=(event.target===this?'1':'')" onclick="if(event.target===this&&this.dataset.bd==='1')closeRename()">
        <div class="modal-panel p-5">
            <div class="flex items-center justify-between mb-1">
                <h3 id="rename-title" class="font-bold text-base text-teal-400">✏️ Rename</h3>
                <button onclick="closeRename()" class="text-slate-500 hover:text-slate-300 text-xl leading-none px-2">✕</button>
            </div>
            <div class="text-xs text-slate-500 font-mono mb-4" id="rename-subtitle"></div>
            <label class="block text-[10px] uppercase tracking-wide text-slate-600 mb-1">Name</label>
            <input id="rename-input" maxlength="64" autocomplete="off" class="w-full bg-slate-950 border border-slate-800 text-sm rounded-xl px-3 py-2.5 focus:outline-none focus:border-teal-500" onkeydown="if(event.key==='Enter'){event.preventDefault();saveRename()}else if(event.key==='Escape')closeRename()">
            <div class="mt-1 text-[11px] text-rose-400 hidden" id="rename-error">A name is required.</div>
            <div class="flex justify-end gap-2 mt-5">
                <button onclick="closeRename()" class="py-2 px-4 bg-slate-800 hover:bg-slate-700 text-slate-300 text-sm font-semibold rounded-xl border border-slate-700">Cancel</button>
                <button onclick="saveRename()" class="py-2 px-4 bg-teal-600 hover:bg-teal-500 text-white text-sm font-semibold rounded-xl">Save</button>
            </div>
        </div>
    </div>

    <div id="sensor-cfg-modal" class="modal-backdrop" onmousedown="this.dataset.bd=(event.target===this?'1':'')" onclick="if(event.target===this&&this.dataset.bd==='1')closeSensorCfg()">
        <div class="w-full max-w-2xl rounded-2xl border border-slate-800 bg-slate-950 shadow-2xl overflow-hidden max-h-[90vh] flex flex-col">
            <div class="flex items-center justify-between px-5 py-4 border-b border-slate-800">
                <div>
                    <h3 id="scfg-title" class="text-base font-bold text-white">Sensor Configuration</h3>
                    <div id="scfg-sub" class="text-xs text-slate-400 mt-0.5"></div>
                </div>
                <button onclick="closeSensorCfg()" class="text-slate-500 hover:text-slate-300 text-xl leading-none px-1">&times;</button>
            </div>
            <div id="scfg-body" class="p-5 space-y-4 overflow-y-auto text-xs text-slate-300"></div>
            <div class="flex flex-wrap items-center justify-between gap-2 px-5 py-3.5 border-t border-slate-800 bg-slate-900/40">
                <div class="flex flex-wrap items-center gap-1.5">
                    <button onclick="scfgAction('identify')" class="py-1.5 px-2.5 bg-slate-800 hover:bg-slate-700 text-slate-200 text-xs font-semibold rounded-lg border border-slate-700 transition">💡 Identify</button>
                    <button onclick="scfgRefresh()" class="py-1.5 px-2.5 bg-slate-800 hover:bg-slate-700 text-slate-200 text-xs font-semibold rounded-lg border border-slate-700 transition">↻ Read</button>
                    <button onclick="scfgResetAll()" class="py-1.5 px-2.5 bg-amber-950/40 hover:bg-amber-900/50 text-amber-300 text-xs font-semibold rounded-lg border border-amber-900/60 transition">↺ Reset Defaults</button>
                    <button onclick="scfgAction('reboot')" class="py-1.5 px-2.5 bg-rose-950/40 hover:bg-rose-900/50 text-rose-300 text-xs font-semibold rounded-lg border border-rose-900/60 transition">⚡ Reboot</button>
                </div>
                <div class="flex items-center gap-2">
                    <button onclick="closeSensorCfg()" class="py-2 px-3 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg transition">Close</button>
                    <button onclick="scfgSave()" class="py-2 px-4 bg-teal-600 hover:bg-teal-500 text-white text-xs font-semibold rounded-lg transition">Save &amp; Queue</button>
                </div>
            </div>
        </div>
    </div>

    <div id="ota-confirm-modal" class="modal-backdrop" style="z-index:60" onmousedown="this.dataset.bd=(event.target===this?'1':'')" onclick="if(event.target===this&&this.dataset.bd==='1')closeOtaConfirm()">
        <div class="modal-panel wide p-5">
            <div class="flex items-center justify-between mb-2">
                <h3 id="ota-confirm-title" class="font-bold text-base text-emerald-400">⬆️ Confirm Firmware Update</h3>
                <button onclick="closeOtaConfirm()" class="text-slate-500 hover:text-slate-300 text-xl leading-none px-2">✕</button>
            </div>
            <div id="ota-confirm-body" class="text-xs text-slate-300 space-y-3"></div>
            <div id="ota-confirm-actions" class="flex flex-wrap justify-end gap-2 mt-5"></div>
        </div>
    </div>

    <div id="ota-manager-modal" class="modal-backdrop" onmousedown="this.dataset.bd=(event.target===this?'1':'')" onclick="if(event.target===this&&this.dataset.bd==='1')closeOtaManager()">
        <div class="modal-panel wide p-4 sm:p-5">
            <div class="flex items-center justify-between gap-2 mb-1.5">
                <h3 class="font-bold text-base text-teal-400 truncate">⬆️ Firmware &amp; OTA</h3>
                <button onclick="closeOtaManager()" aria-label="Close" class="compact-btn inline-flex items-center justify-center w-8 h-8 rounded-lg text-slate-400 hover:text-slate-100 hover:bg-slate-800 text-lg leading-none shrink-0 transition">✕</button>
            </div>
            <div class="flex items-center justify-between gap-2 mb-3">
                <div id="ota-manager-sub" class="text-[11px] text-slate-400 min-w-0 truncate"></div>
                <button onclick="fwCheckCatalog()" class="compact-btn shrink-0 inline-flex items-center gap-1 h-7 px-2.5 bg-slate-800 hover:bg-slate-700 text-teal-300 text-[11px] font-semibold rounded-lg border border-slate-700 transition">↻ Check</button>
            </div>
            <div class="flex items-center gap-1.5 overflow-x-auto border-b border-slate-800 pb-2.5 mb-3.5 text-xs" id="ota-manager-tabs"></div>
            <div id="ota-manager-body" class="space-y-3.5"></div>
        </div>
    </div>

    <div id="pair-confirm-modal" class="modal-backdrop" onmousedown="this.dataset.bd=(event.target===this?'1':'')" onclick="if(event.target===this&&this.dataset.bd==='1')closePairConfirm()">
        <div class="modal-panel p-5">
            <div class="flex items-center justify-between mb-1">
                <h3 id="pair-confirm-title" class="font-bold text-base text-teal-400">✅ Sensor paired</h3>
                <button onclick="closePairConfirm()" class="text-slate-500 hover:text-slate-300 text-xl leading-none px-2">✕</button>
            </div>
            <p id="pair-confirm-subtitle" class="text-xs text-slate-500 mb-4">The following sensor was just paired. Check the details before you put it to use.</p>
            <div id="pair-confirm-list" class="flex flex-col gap-2"></div>
            <div class="flex justify-end gap-2 mt-5">
                <button onclick="closePairConfirm()" class="py-2 px-4 bg-teal-600 hover:bg-teal-500 text-white text-sm font-semibold rounded-xl">Done</button>
            </div>
        </div>
    </div>

    <div id="roaming-join-modal" class="modal-backdrop" onmousedown="this.dataset.bd=(event.target===this?'1':'')" onclick="if(event.target===this&&this.dataset.bd==='1')closeRoamingJoinModal()">
        <div class="modal-panel p-5">
            <div class="flex items-center justify-between mb-2">
                <h3 id="roaming-join-title" class="font-bold text-base text-amber-400">🔄 Join Roaming Network</h3>
                <button onclick="closeRoamingJoinModal()" class="text-slate-500 hover:text-slate-300 text-xl leading-none px-2">✕</button>
            </div>
            <div id="roaming-join-body" class="text-xs text-slate-300 space-y-3"></div>
            <div id="roaming-join-actions" class="flex flex-wrap justify-end gap-2 mt-5"></div>
        </div>
    </div>

    <div id="generic-modal" class="modal-backdrop" onmousedown="this.dataset.bd=(event.target===this?'1':'')" onclick="if(event.target===this&&this.dataset.bd==='1')closeModal()">
        <div class="modal-panel p-5">
            <div class="flex items-center justify-between mb-3">
                <h3 id="generic-modal-title" class="font-bold text-base text-slate-100"></h3>
                <button onclick="closeModal()" class="text-slate-500 hover:text-slate-300 text-xl leading-none px-2">✕</button>
            </div>
            <div id="generic-modal-body"></div>
        </div>
    </div>

    <script>
        const API = "";
        let donglesData = { dongles: [], unassociated_sensors: [] };
        let fwData = { release: null, catalog: null, overrides: { devices: {}, rules: [] }, plans: { dongles: {}, relays: {}, sensors: {} }, summary: {}, job: null, sensor_job: null, sensor_queue: [], history: [], dongles: {} };
        let roamingData = { enabled: false };
        let fwDismissed = null;
        let sensorDismissed = new Set();
        let otaManagerTab = "updates";
        let otaSelectedSensors = new Set();
        let otaSelectedGateways = new Set();
        let otaConfirmCtx = null;
        let scanState = {};
        let openSensors = new Set();
        let openDongles = new Set();
        let gatewaysFolderOpen = false;
        let sensorsFolderOpen = true;
        let heardExpanded = new Set();
        let hexLogs = {};
        let renameTarget = null;
        let pendingRender = false;
        // Default sort: sensor name, ascending (A-Z).
        let sensorSort = { key: "name", dir: "asc" };
        const SORT_COLS = [
            { key: "name", label: "Sensor" },
            { key: "gateway", label: "Gateway" },
            { key: "type", label: "Type" },
            { key: "state", label: "State" },
            { key: "battery", label: "Battery" },
            { key: "signal", label: "Signal" },
            { key: "seen", label: "Seen" },
        ];

        // ===== Helpers =====
        const esc = (t) => String(t ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));

        function seenAge(ts) {
            if (!ts) return null;
            const d = Math.floor(Date.now() / 1000) - ts;
            return d < 0 ? 0 : d;
        }
        function relSeen(ts) {
            const d = seenAge(ts);
            if (d == null) return "Never";
            if (d < 60) return d < 5 ? "Just now" : `${d}s ago`;
            if (d < 3600) return `${Math.floor(d / 60)}m ago`;
            if (d < 86400) return `${Math.floor(d / 3600)}h ago`;
            return `${Math.floor(d / 86400)}d ago`;
        }
        function absSeen(ts) {
            if (!ts) return "Never";
            return new Date(ts * 1000).toLocaleString();
        }

        function dongleByMac(mac) {
            if (!mac) return null;
            const m = String(mac).toUpperCase();
            return (donglesData.dongles || []).find(d => String(d.mac || "").toUpperCase() === m) || null;
        }
        function allSensors() {
            return [...(donglesData.dongles || []).flatMap(d => d.sensors || []), ...(donglesData.unassociated_sensors || [])];
        }
        function sensorByMac(mac) { return allSensors().find(s => s.mac === mac) || null; }
        function dongleName(mac) {
            if (!mac) return "";
            const d = dongleByMac(mac);
            if (d?.name) return d.name;
            const cfgName = donglesData.dongle_names?.[String(mac).toUpperCase()];
            return cfgName || mac;
        }
        function sensorName(mac) { const s = sensorByMac(mac); return s?.name || mac; }

        function typeLabel(t) {
            return {
                switch: "Contact v1", switchv2: "Contact v2",
                motion: "Motion v1", motionv2: "Motion v2",
                leak: "Leak v2", climate: "Climate v2", chime: "Chime v1",
                keypad: "Keypad",
            }[t] || (t ? String(t) : "Unknown");
        }
        function typeTag(s) {
            const t = (s.sensor_type || "").toLowerCase();
            if (t.includes("contact") || t.includes("switch")) return `<span class="tag border border-cyan-900 bg-cyan-950/20 text-cyan-400">🚪 Contact</span>`;
            if (t.includes("motion")) return `<span class="tag border border-purple-900 bg-purple-950/20 text-purple-400">🏃 Motion</span>`;
            if (t.includes("climate")) return `<span class="tag border border-sky-900 bg-sky-950/20 text-sky-400">🌡️ Climate</span>`;
            if (t.includes("leak")) return `<span class="tag border border-blue-900 bg-blue-950/20 text-blue-400">💧 Leak</span>`;
            if (t.includes("keypad")) return `<span class="tag border border-fuchsia-900 bg-fuchsia-950/20 text-fuchsia-400">⌨️ Keypad</span>`;
            return `<span class="tag border border-slate-800 bg-slate-900 text-slate-300">${esc(s.sensor_type || "unknown")}</span>`;
        }
        // Offline = the gateway has not heard from this sensor within its timeout
        // (online === false in /api/dongles). Missing data does not mark it offline.
        function isOffline(s) { return s.online === false; }
        function offlineReason(s) {
            const d = seenAge(s.last_seen);
            const span = d == null ? null
                : d < 60 ? `${d}s`
                : d < 3600 ? `${Math.floor(d / 60)}m`
                : d < 86400 ? `${Math.floor(d / 3600)}h`
                : `${Math.floor(d / 86400)}d`;
            return span
                ? `No report in ${span}; check its battery or whether it's in range`
                : "Never heard from; check its battery or whether it's in range";
        }
        function offlineTag(s) {
            return isOffline(s)
                ? `<span class="tag border border-rose-900 bg-rose-950/40 text-rose-400" title="${esc(offlineReason(s))}">Offline</span>`
                : "";
        }
        function stateTag(s) {
            const st = s.state;
            if (!st) return `<span class="text-slate-500 italic text-xs">—</span>`;
            switch (st.kind) {
                case "Contact": return st.is_open ? `<span class="text-rose-400 font-bold text-xs">Open</span>` : `<span class="text-emerald-400 font-bold text-xs">Closed</span>`;
                case "Motion": return st.is_active ? `<span class="text-rose-400 font-bold text-xs">Active</span>` : `<span class="text-emerald-400 font-bold text-xs">Clear</span>`;
                case "Leak": return st.is_wet ? `<span class="text-blue-400 font-bold text-xs">Wet</span>` : `<span class="text-emerald-400 font-bold text-xs">Dry</span>`;
                case "Keypad": return st.motion_active ? `<span class="text-rose-400 font-bold text-xs">Motion</span>` : `<span class="text-emerald-400 font-bold text-xs">Clear</span>`;
                case "Climate": {
                    const t = Number(st.temperature);
                    return `<span class="text-cyan-400 font-mono text-xs">${isFinite(t) ? t.toFixed(1) : "—"}°C / ${esc(st.humidity ?? "—")}%</span>`;
                }
            }
            return `<span class="text-slate-500 italic text-xs">—</span>`;
        }
        function sigText(rssi) {
            let cls = "text-slate-400", label = "Fair";
            if (rssi > -50) { cls = "text-teal-400 font-semibold"; label = "Excellent"; }
            else if (rssi > -65) { cls = "text-emerald-400"; label = "Good"; }
            else if (rssi < -80) { cls = "text-rose-400 font-semibold"; label = "Weak"; }
            return {cls, label};
        }
        function signalBars(rssi) {
            const lvl = rssi > -50 ? 4 : rssi > -65 ? 3 : rssi > -80 ? 2 : 1;
            return `<svg viewBox="0 0 11 8" class="w-4 h-3 shrink-0" aria-hidden="true">${[2,4,6,8].map((h,i) => `<rect x="${i*3}" y="${8-h}" width="2" height="${h}" rx="1" fill="currentColor" opacity="${i < lvl ? 1 : .22}"/>`).join('')}</svg>`;
        }
        function signalInline(rssi) {
            const s = sigText(rssi);
            return `<span class="inline-flex items-center gap-1 font-mono ${s.cls}">${signalBars(rssi)}<span>${rssi} dBm</span></span>`;
        }
        function batteryIcon(pct) {
            const w = pct == null ? 0 : Math.max(pct > 0 ? 1 : 0, Math.round(pct / 100 * 11));
            return `<svg viewBox="0 0 18 10" class="w-[17px] h-[10px] shrink-0" aria-hidden="true">
                <rect x=".5" y=".5" width="14" height="9" rx="2" fill="none" stroke="currentColor"/>
                <rect x="16" y="3" width="1.6" height="4" rx=".6" fill="currentColor"/>
                <rect x="2" y="2" width="${w}" height="6" rx="1" fill="currentColor"/>
            </svg>`;
        }
        function batteryTag(pct) {
            if (pct == null) return `<span class="tag border border-slate-800 text-slate-500">${batteryIcon(null)}N/A</span>`;
            let c = "text-emerald-400 bg-emerald-950/30 border-emerald-900/30";
            if (pct < 20) c = "text-rose-400 bg-rose-950/30 border-rose-900/30";
            else if (pct < 50) c = "text-amber-400 bg-amber-950/30 border-amber-900/30";
            return `<span class="tag border ${c}">${batteryIcon(pct)}${pct}%</span>`;
        }
        function detailCell(label, value, sub, cls = "") {
            return `<div class="min-w-0 ${cls}">
                <div class="text-[10px] uppercase tracking-wide text-slate-600">${label}</div>
                <div class="mt-0.5 text-xs text-slate-300 break-words">${value}${sub ? `<span class="text-slate-600"> · ${sub}</span>` : ''}</div>
            </div>`;
        }
        function owsMicroTag(s) {
            if (!s.ows_info) return "";
            const lock = s.ows_info.secured ? "🔒" : "";
            return `<span class="inline-flex items-center px-1.5 py-0.5 rounded text-[10px] font-bold tracking-wide bg-teal-950/70 text-teal-300 border border-teal-800/60 shrink-0" title="OpenWyzeSense firmware${s.ows_info.secured ? ' (AES-CCM secured)' : ''}">OWS${lock}</span>`;
        }
        function typeIcon(t) {
            const s = (t || "").toLowerCase();
            if (s.includes("contact") || s.includes("switch")) return "🚪";
            if (s.includes("motion")) return "🏃";
            if (s.includes("climate")) return "🌡️";
            if (s.includes("leak")) return "💧";
            if (s.includes("keypad")) return "⌨️";
            return "📡";
        }
        function conflictText(c) {
            const gw = dongleName(c.gateway);
            return c.held_by
                ? `It uses short address ${c.short}, which ${sensorName(c.held_by)} holds on ${gw}`
                : `Gateway ${gw} answers it without holding it in its table`;
        }

        // ===== OTA / firmware state =====
        function fwBusy() {
            return !!(
                (fwData.job && ["download","backup","review","flash","replug","restart"].includes(fwData.job.step))
                || fwData.gateway_batch?.active
            );
        }
        function sensorPlan(mac) {
            return fwData.plans?.sensors?.[mac] || null;
        }
        function sensorQueueItem(mac) {
            const list = fwData.sensor_queue || [];
            const item = [...list].reverse().find(q => q.mac === mac);
            if (!item || sensorDismissed.has(item.id)) return null;
            return item;
        }
        function sensorOtaSection(s, d) {
            const emac = esc(s.mac);
            const q = sensorQueueItem(s.mac);
            if (q) {
                const active = ["queued", "pending_check_in", "updating", "cooling_down"].includes(q.state);
                const verifying = q.state === "verifying";
                const pct = q.total ? Math.floor(q.done * 100 / q.total) : null;
                const barPct = ["done", "verified", "verifying"].includes(q.state) ? 100 : (pct ?? 0);
                const label = {
                    queued: "Queued (waiting for wave slot)",
                    pending_check_in: q.legacy_button_hint
                        ? "Staged — legacy firmware: short-press button (< 1 s) once to start"
                        : "Staged — will start on next sensor check-in (or short-press button to start now)",
                    updating: q.resumed_offset ? `Resuming firmware transfer (from ${Math.floor(q.resumed_offset / 1024)} KB)` : "Transferring firmware",
                    cooling_down: `Cooling down (retry ${q.retry_count || 1}/4)`,
                    verifying: "Rebooting into new slot — waiting for confirmation…",
                    done: "Transfer completed",
                    verified: "Verified",
                    rolled_back: "Rolled back to previous firmware",
                    refused: "Turned down by sensor",
                    failed: "Failed",
                    timed_out: "Timed out waiting for check-in",
                    stopped: "Cancelled",
                };
                const color = {
                    pending_check_in: "text-teal-300 font-semibold",
                    updating: "text-emerald-300 font-semibold",
                    cooling_down: "text-amber-300 font-semibold",
                    verifying: "text-sky-300 font-semibold",
                    done: "text-emerald-400",
                    verified: "text-emerald-400 font-semibold",
                    rolled_back: "text-rose-400 font-semibold",
                    refused: "text-amber-400",
                    failed: "text-rose-400",
                    timed_out: "text-amber-400",
                    stopped: "text-slate-400",
                };
                const statusText = `${label[q.state] || esc(q.state)}${q.state === "updating" && pct !== null ? ` ${pct}%` : ""}${q.message ? ` — ${esc(q.message)}` : ""}`;
                const showBar = active || verifying || q.state === "done" || q.state === "verified";
                const bar = showBar
                    ? `<div class="w-full bg-slate-800 rounded-full h-1.5 mt-2"><div class="${q.state === "verifying" ? "bg-sky-500 animate-pulse" : "bg-emerald-500"} h-1.5 rounded-full transition-all" style="width:${barPct}%"></div></div>`
                    : "";
                const btn = active
                    ? `<button onclick="fwCancelSensor('${emac}')" class="shrink-0 py-1.5 px-3 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700 transition">Cancel</button>`
                    : (!verifying ? `<button onclick="fwDismissSensor(${q.id})" class="shrink-0 py-1.5 px-3 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700 transition">Dismiss</button>` : "");
                return `<div data-sensor-ota="${emac}" class="mt-3 rounded-xl border border-emerald-900/60 bg-emerald-950/20 px-3 py-2.5">
                    <div class="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-2">
                        <div class="text-xs min-w-0">
                            <div class="font-semibold text-emerald-400">📶 ${esc(q.board)} → ${esc(q.target_version)} · gateway ${esc(dongleName(q.gateway))} <span class="text-slate-500 font-normal">(${esc(q.rule_source)})</span></div>
                            <div class="mt-0.5 break-words ${color[q.state] || "text-slate-300"}">${statusText}</div>
                        </div>
                        ${btn}
                    </div>
                    ${bar}
                </div>`;
            }
            const plan = sensorPlan(s.mac);
            if (!plan) return "";
            const gwMac = d?.mac || s.dongle_mac || "";
            if (plan.status === "update_available") {
                return `<div data-sensor-ota="${emac}" class="mt-3 flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3 rounded-xl border border-emerald-900/60 bg-emerald-950/20 px-3 py-2.5">
                    <div class="text-xs min-w-0">
                        <div class="font-semibold text-emerald-400">⬆️ OpenWyzeSense ${esc(plan.target_version)} available</div>
                        <div class="text-slate-400 mt-0.5">Current ${esc(plan.current_version || s.sw_version || "unknown")} · ${esc(plan.rule_source)}${plan.reason ? ` · ${esc(plan.reason)}` : ""}</div>
                    </div>
                    <div class="flex items-center gap-2 shrink-0">
                        <button onclick="openOtaManager('overrides', '${emac}')" class="py-2 px-3 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700 transition">Override</button>
                        <button onclick="openOtaConfirm('sensors', {macs:['${emac}'], gateway:'${esc(gwMac)}'})" class="ota-btn-${emac} py-2 px-4 bg-emerald-700 hover:bg-emerald-600 text-white text-xs font-semibold rounded-lg transition">⬆️ Update…</button>
                    </div>
                </div>`;
            }
            if (plan.status === "blocked") {
                return `<div data-sensor-ota="${emac}" class="mt-3 flex flex-col sm:flex-row sm:items-center sm:justify-between gap-2 rounded-xl border border-amber-900/50 bg-amber-950/20 px-3 py-2.5 text-xs">
                    <div class="min-w-0">
                        <div class="font-semibold text-amber-400">⚠️ OTA blocked (${esc(plan.rule_source)})</div>
                        <div class="text-amber-200/80 mt-0.5">${(plan.blockers || []).map(esc).join(" · ")}</div>
                    </div>
                    <button onclick="openOtaManager('overrides', '${emac}')" class="shrink-0 py-1.5 px-3 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700 transition">Override</button>
                </div>`;
            }
            if (plan.status === "held") {
                return `<div data-sensor-ota="${emac}" class="mt-3 flex items-center justify-between gap-2 rounded-xl border border-slate-800 bg-slate-900/40 px-3 py-2 text-xs">
                    <span class="text-slate-400">⏸️ OTA held by override${plan.reason ? `: ${esc(plan.reason)}` : ""}</span>
                    <button onclick="openOtaManager('overrides', '${emac}')" class="shrink-0 py-1 px-2.5 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700 transition">Manage</button>
                </div>`;
            }
            if (plan.status === "legacy_manual") {
                return `<details class="mt-3 rounded-xl border border-slate-800/80 bg-slate-900/30 px-3 py-2 text-xs">
                    <summary class="cursor-pointer text-slate-500 hover:text-slate-300 select-none">Legacy pre-v0.2.8 OpenWyzeSense sensor? Manual OTA / Override…</summary>
                    <div class="mt-2 flex flex-col sm:flex-row sm:items-center sm:justify-between gap-2 text-slate-400">
                        <div>No OpenWyzeSense version info received yet (stock sensors ignore OTA). If this sensor already runs legacy OWS firmware, you can offer ${esc(plan.target_version || "latest")} manually.</div>
                        <div class="flex items-center gap-2 shrink-0">
                            <button onclick="openOtaManager('overrides', '${emac}')" class="py-1.5 px-3 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700 transition">Override</button>
                            <button onclick="openOtaConfirm('sensors', {macs:['${emac}'], gateway:'${esc(gwMac)}'})" class="py-1.5 px-3 bg-emerald-800 hover:bg-emerald-700 text-white text-xs font-semibold rounded-lg transition">Offer ${esc(plan.target_version || "")}…</button>
                        </div>
                    </div>
                </details>`;
            }
            if (plan.status === "up_to_date") {
                return `<div class="mt-3 flex items-center justify-between gap-2 rounded-xl border border-slate-800/70 bg-slate-900/30 px-3 py-2 text-xs">
                    <span class="text-slate-400">✓ Firmware up to date (${esc(plan.current_version || s.sw_version)}) · ${esc(plan.rule_source)}</span>
                    <button onclick="openOtaManager('overrides', '${emac}')" class="shrink-0 py-1 px-2.5 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700 transition">Override</button>
                </div>`;
            }
            return "";
        }

        // ===== Heard-by gateways =====
        function heardBlock(s) {
            if (!roamingData.enabled) return '';
            const rows = [...(s.heard || [])].sort((a, b) => b.rssi - a.rssi);
            if (!rows.length) return '';
            const n = rows.length;
            const best = rows[0].rssi;
            const open = heardExpanded.has(s.mac);
            const emac = esc(s.mac);
            const visible = open ? rows : rows.slice(0, 3);
            const items = rows.map((h, i) => {
                const hidden = !open && i >= 3;
                const owner = s.dongle_mac === h.mac;
                const cls = sigText(h.rssi).cls;
                const hName = dongleName(h.mac);
                const hNamed = hName && hName !== h.mac;
                return `<div data-heard-extra="${emac}" class="${hidden ? 'hidden ' : ''}flex items-center justify-between gap-2 rounded-lg border ${owner ? 'border-teal-800/60 bg-teal-950/20' : 'border-slate-800 bg-slate-900/40'} px-3 py-1.5 text-xs">
                    <div class="flex items-center gap-2 min-w-0">
                        <span class="w-1.5 h-1.5 rounded-full ${owner ? 'bg-teal-400' : 'bg-slate-600'} shrink-0"></span>
                        <span class="${hNamed ? 'font-semibold text-slate-200' : 'font-mono text-slate-300'} truncate" title="${esc(h.mac)}">${esc(hName)}</span>
                        ${owner ? '<span class="tag border border-teal-900 bg-teal-950/30 text-teal-400">owner</span>' : (h.rssi === best ? '<span class="tag border border-emerald-900 bg-emerald-950/20 text-emerald-400">best</span>' : '')}
                    </div>
                    <div class="flex items-center gap-2 shrink-0">
                        ${signalInline(h.rssi)}
                        <span class="text-slate-600">${relSeen(h.at)}</span>
                    </div>
                </div>`;
            }).join('');
            return `<div class="mt-4">
                <div class="flex items-center gap-2 mb-1.5 flex-wrap">
                    <div class="text-[10px] uppercase tracking-wide text-slate-600">Heard by ${n} gateway${n !== 1 ? 's' : ''}</div>
                    <span class="tag border border-teal-900 bg-teal-950/20 text-teal-400">roaming${n > 1 ? ` · best ${best} dBm` : ''}</span>
                </div>
                <div class="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-1.5">${items}</div>
                ${n > 3 ? `<button type="button" data-heard-btn="${emac}" data-total="${n}" onclick="toggleHeardList('${emac}', this)" class="mt-2 text-[11px] font-semibold text-teal-400 hover:text-teal-300 px-1">${open ? 'Show less' : `Show all ${n}`}</button>` : ''}
            </div>`;
        }
        function toggleHeardList(mac, btn) {
            const extras = document.querySelectorAll(`[data-heard-extra="${CSS.escape(mac)}"]`);
            const hidden = [...extras].some(el => el.classList.contains('hidden'));
            extras.forEach(el => el.classList.toggle('hidden', !hidden));
            const total = btn ? btn.dataset.total : "";
            document.querySelectorAll(`[data-heard-btn="${CSS.escape(mac)}"]`).forEach(b => {
                b.textContent = hidden ? "Show less" : `Show all ${b.dataset.total || total}`;
            });
            if (hidden) heardExpanded.add(mac); else heardExpanded.delete(mac);
        }

        // ===== Sensor detail =====
        function detailCard(s, d) {
            const gatewayMac = d?.mac || s.dongle_mac || null;
            const gatewayLabel = gatewayMac ? (d?.name || dongleName(gatewayMac)) : null;
            const gatewayNamed = gatewayMac && gatewayLabel && gatewayLabel !== gatewayMac;
            const gatewayValue = gatewayLabel
                ? `<span class="${gatewayNamed ? 'font-semibold text-slate-200' : 'font-mono'}">${esc(gatewayLabel)}</span>`
                : "—";
            const gatewaySub = gatewayNamed ? `<span class="font-mono">${esc(gatewayMac)}</span>` : null;
            const emac = esc(s.mac);
            const volts = s.battery_raw != null ? (s.battery_raw / 32).toFixed(2) + " V" : null;
            const batDebugSub = s.bat_debug
                ? `idle ${(s.bat_debug.idle_mv / 1000).toFixed(2)} V · sag ${s.bat_debug.delta_mv} mV`
                : null;
            const batSub = [volts, batDebugSub].filter(Boolean).join(" · ") || null;
            const chemVal = s.battery_chemistry || "auto";
            const chemSelect = `<select onchange="setSensorBatteryChemistry('${emac}', this.value)" onclick="event.stopPropagation()" class="bg-slate-900 border border-slate-700 text-slate-200 text-xs rounded-lg px-2 py-1 focus:outline-none focus:border-teal-500 max-w-full">
                <option value="auto"${chemVal === "auto" ? " selected" : ""}>Auto${s.ows_info ? " (OWS)" : ""}</option>
                <option value="coin_3v"${chemVal === "coin_3v" ? " selected" : ""}>3V Coin (CR)</option>
                <option value="alkaline_2x"${chemVal === "alkaline_2x" ? " selected" : ""}>2×AA / 2×AAA</option>
                <option value="alkaline_1x"${chemVal === "alkaline_1x" ? " selected" : ""}>1×AAA</option>
                <option value="mains"${chemVal === "mains" ? " selected" : ""}>Mains / USB</option>
            </select>`;
            const conflict = s.address_conflict;
            return `<div class="sm:rounded-xl sm:border sm:border-slate-800 sm:bg-slate-950/70 border-t border-slate-800/60 pt-3 sm:p-4">
                <div class="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-2 mb-3">
                    <div class="hidden sm:block min-w-0">
                        <div class="flex items-center gap-1.5 min-w-0">
                            <span class="font-semibold text-sm text-slate-200 truncate">${esc(s.name || s.mac)}</span>
                            ${owsMicroTag(s)}
                        </div>
                        <div class="font-mono text-[11px] text-teal-500/80">${emac}</div>
                    </div>
                    <div class="grid grid-cols-3 sm:flex sm:shrink-0 items-center gap-1.5 w-full sm:w-auto">
                        ${s.ows_info && !s.ows_info.secured && roamingData.status?.security?.state === "active" && !(fwData.enrolling_secured || []).includes(s.mac) ? `<button onclick="enrollSecured('${emac}')" class="inline-flex items-center justify-center gap-1 py-1.5 px-2.5 sm:px-3 bg-emerald-950/50 hover:bg-emerald-900/60 text-emerald-300 text-xs font-semibold rounded-lg border border-emerald-800/60 transition">🔒 Enroll</button>` : ""}
                        ${s.ows_info ? `<button onclick="openSensorCfg('${emac}')" class="inline-flex items-center justify-center gap-1 py-1.5 px-2.5 sm:px-3 bg-teal-950/40 hover:bg-teal-900/60 text-teal-300 text-xs font-semibold rounded-lg border border-teal-800/60 transition">⚙️ Config</button>` : ""}
                        <button onclick="openRename('${emac}')" class="inline-flex items-center justify-center gap-1 py-1.5 px-2.5 sm:px-3 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700 transition">✏️ Rename</button>
                        <button onclick="deleteSensor('${emac}')" class="inline-flex items-center justify-center gap-1 py-1.5 px-2.5 sm:px-3 bg-rose-950/40 hover:bg-rose-900/60 text-rose-300 text-xs font-semibold rounded-lg border border-rose-900/50 transition">🗑️ Delete</button>
                    </div>
                </div>
                <div class="grid grid-cols-2 sm:grid-cols-4 gap-x-3 sm:gap-x-4 gap-y-2.5 sm:gap-y-3">
                    ${detailCell("Sensor type", esc(typeLabel(s.sensor_type)))}
                    ${detailCell(
                        "Firmware",
                        s.ows_info
                            ? `${esc(s.sw_version)} <button onclick="fwRefreshSensorInfo('${emac}')" title="Request version check-in on next poll" class="compact-btn ml-1 text-teal-400 hover:text-teal-300">↻</button>`
                            : esc(s.sw_version || "Unknown"),
                        s.ows_info ? `Slot ${esc(s.ows_info.slot)} · ${s.ows_info.confirmed ? "confirmed" : "probation"}${s.ows_info.board ? ` · ${esc(s.ows_info.board)}` : ""}` : "Stock"
                    )}
                    ${detailCell("MAC", `<span class="font-mono">${emac}</span>`)}
                    ${detailCell("Gateway", gatewayValue, gatewaySub)}
                    ${detailCell("Status", isOffline(s) ? `<span class="text-rose-400 font-bold text-xs" title="${esc(offlineReason(s))}">● Offline</span>` : `<span class="text-emerald-400 font-bold text-xs">● Online</span>`)}
                    ${detailCell("Last seen", esc(absSeen(s.last_seen)), esc(relSeen(s.last_seen)))}
                    ${detailCell("Signal", signalInline(s.signal), sigText(s.signal).label)}
                    ${detailCell("Battery", s.battery == null ? `${batteryIcon(null)} External power` : batteryTag(s.battery), batSub, "col-span-2 sm:col-span-1")}
                    ${detailCell("Battery type", chemSelect)}
                    ${detailCell("Die temperature", s.die_temperature_c == null ? "—" : `${esc(s.die_temperature_c)} °C`)}
                    ${detailCell("Event sequence", s.event_sequence == null ? "—" : `#${esc(s.event_sequence)}`)}
                    ${detailCell("State", stateTag(s))}
                </div>
                ${sensorOtaSection(s, d)}
                ${heardBlock(s)}
                ${conflict ? `<div class="mt-3 text-xs text-amber-400 bg-amber-950/20 border border-amber-900/40 rounded-lg px-3 py-2">
                    This sensor ${esc(conflictText(conflict))}. It shares a short address with another sensor and can't roam — pair it again.
                </div>` : ''}
            </div>`;
        }

        function updateBadge(s, d) {
            const q = sensorQueueItem(s.mac);
            if (q && ["queued", "pending_check_in", "updating", "cooling_down", "verifying"].includes(q.state)) {
                const pct = q.total ? ` ${Math.floor(q.done * 100 / q.total)}%` : "";
                const txt = q.state === "updating" ? `🔄 ${pct.trim() ? `OTA ${pct.trim()}` : "OTA"}` : q.state === "verifying" ? "🔍 verifying" : "⏳ OTA pending";
                return `<span class="tag border border-sky-900 bg-sky-950/30 text-sky-300">${txt}</span>`;
            }
            const plan = sensorPlan(s.mac);
            if (!plan) return '';
            if (plan.status === "update_available") {
                return `<span class="tag border border-emerald-900 bg-emerald-950/20 text-emerald-400" title="${esc(plan.rule_source)}">⬆️ ${esc(plan.target_version || "update")}</span>`;
            }
            if (plan.status === "blocked") {
                return `<span class="tag border border-amber-900 bg-amber-950/30 text-amber-400" title="${esc((plan.blockers || []).join('; '))}">⚠️ OTA</span>`;
            }
            return '';
        }
        function conflictBadge(s) {
            return s.address_conflict
                ? `<span class="tag border border-amber-900 bg-amber-950/30 text-amber-400" title="${esc(conflictText(s.address_conflict))}">⚠ address</span>`
                : '';
        }
        function securityBadge(s) {
            if (!s.ows_info) return '';
            const migBadge = (fwData.migrating_roaming || []).includes(s.mac)
                ? `<span class="tag border border-violet-800 bg-violet-950/30 text-violet-300" title="Remote cross-PAN Roaming migration staged — waiting for sensor check-in">⏳ Migrating…</span>`
                : '';
            if (s.ows_info.secured) {
                return `${migBadge}<span class="tag border border-emerald-900 bg-emerald-950/20 text-emerald-400" title="Secured link active (AES-CCM)">🔒 Secured</span>`;
            }
            if ((fwData.enrolling_secured || []).includes(s.mac)) {
                return `${migBadge}<span class="tag border border-sky-900 bg-sky-950/30 text-sky-300" title="Remote Secured Link enrollment staged — waiting for sensor check-in">⏳ Enrolling…</span>`;
            }
            if (roamingData.status?.security?.state === "active") {
                return `${migBadge}<span class="tag border border-amber-900 bg-amber-950/20 text-amber-300" title="Gateway has network key, but sensor is not enrolled yet — click Enroll or re-pair once to enable AES-CCM">🔓 Unsecured</span>`;
            }
            return migBadge;
        }
        function gatewayLabel(s, d) {
            const mac = d?.mac || s.dongle_mac || null;
            if (!d && !mac) return "Unassociated";
            return d?.name || dongleName(mac);
        }
        function gatewayTag(s, d) {
            const mac = d?.mac || s.dongle_mac || null;
            if (!d && !mac) {
                return `<span class="tag border border-slate-700 bg-slate-900/60 text-slate-400">📦 Unassociated</span>`;
            }
            const label = gatewayLabel(s, d);
            if (!d) {
                return `<span class="tag border border-slate-700 bg-slate-900/60 text-slate-400" title="${esc(mac)}">📦 ${esc(label)}</span>`;
            }
            const title = label !== mac ? `${label} (${mac})` : mac;
            return `<span class="tag border border-slate-800 bg-slate-950/60 text-slate-300" title="${esc(title)}">🕹️ ${esc(label)}</span>`;
        }

        // ===== Sensor sorting =====
        function sensorSortName(s) {
            return String(s.name || s.mac || "").toLowerCase();
        }
        function sensorStateRank(s) {
            const st = s.state;
            if (!st) return 3;
            switch (st.kind) {
                case "Contact": return st.is_open ? 0 : 1;
                case "Motion": return st.is_active ? 0 : 1;
                case "Leak": return st.is_wet ? 0 : 1;
                case "Keypad": return st.motion_active ? 0 : 1;
                case "Climate": return 2;
            }
            return 3;
        }
        function decorateSensor(s, d) {
            const temp = Number(s.state?.temperature);
            return {
                s,
                d,
                nameKey: sensorSortName(s),
                gwKey: gatewayLabel(s, d).toLowerCase(),
                typeKey: typeLabel(s.sensor_type).toLowerCase(),
                stateRank: sensorStateRank(s),
                temp: Number.isFinite(temp) ? temp : null,
                battery: s.battery,
                signal: s.signal,
                seen: seenAge(s.last_seen),
            };
        }
        function compareNullableNumber(va, vb, dir, byName) {
            if (va == null && vb == null) return dir * byName();
            if (va == null) return 1;
            if (vb == null) return -1;
            return dir * ((va - vb) || byName());
        }
        function compareSensors(a, b) {
            const dir = sensorSort.dir === "desc" ? -1 : 1;
            const byName = () => a.nameKey.localeCompare(b.nameKey);
            switch (sensorSort.key) {
                case "name":
                    return dir * byName();
                case "gateway":
                    return dir * (a.gwKey.localeCompare(b.gwKey) || byName());
                case "type":
                    return dir * (a.typeKey.localeCompare(b.typeKey) || byName());
                case "state": {
                    if (a.stateRank !== b.stateRank) return dir * (a.stateRank - b.stateRank);
                    if (a.stateRank === 2) return compareNullableNumber(a.temp, b.temp, dir, byName);
                    return dir * byName();
                }
                case "battery":
                    return compareNullableNumber(a.battery, b.battery, dir, byName);
                case "signal":
                    return compareNullableNumber(a.signal, b.signal, dir, byName);
                case "seen":
                    return compareNullableNumber(a.seen, b.seen, dir, byName);
            }
            return 0;
        }
        function clickSensorSort(key) {
            if (sensorSort.key === key) {
                sensorSort.dir = sensorSort.dir === "asc" ? "desc" : "asc";
            } else {
                sensorSort.key = key;
                sensorSort.dir = "asc";
            }
            render();
        }
        function changeSensorSortKey(key) {
            sensorSort.key = key;
            // "Seen" only makes sense newest-first (ascending age).
            if (key === "seen") sensorSort.dir = "asc";
            render();
        }
        function toggleSensorSortDir() {
            sensorSort.dir = sensorSort.dir === "asc" ? "desc" : "asc";
            render();
        }

        // ===== Sensor rows / cards =====
        function desktopRow(s, d) {
            const open = openSensors.has(s.mac);
            const emac = esc(s.mac);
            return `<tr data-sensor-row="${emac}" class="sensor-row cursor-pointer text-xs border-t border-slate-800/40${open ? ' open' : ''}${isOffline(s) ? ' offline' : ''}" onclick="toggleSensor('${emac}')" onkeydown="if(event.key==='Enter'||event.key===' '){event.preventDefault();toggleSensor('${emac}')}" tabindex="0">
                    <td class="py-2.5 pl-3 pr-1 w-6"><span data-sensor-chev="${emac}" class="chevron text-slate-500 text-[10px]${open ? ' open' : ''}">▶</span></td>
                    <td class="py-2.5 px-2">
                        <div class="flex items-center gap-1.5 min-w-0">
                            <span class="font-semibold text-slate-200 truncate max-w-[11rem]">${esc(s.name || s.mac)}</span>
                            ${owsMicroTag(s)}
                        </div>
                        <div class="font-mono text-[11px] text-teal-500/80">${emac}</div>
                        ${isOffline(s) ? `<div class="mt-1">${offlineTag(s)}</div>` : ""}
                    </td>
                    <td class="py-2.5 px-2">${gatewayTag(s, d)}</td>
                    <td class="py-2.5 px-2">${typeTag(s)}${securityBadge(s)}${updateBadge(s, d)}${conflictBadge(s)}</td>
                    <td class="py-2.5 px-2">${stateTag(s)}</td>
                    <td class="py-2.5 px-2">${batteryTag(s.battery)}</td>
                    <td class="py-2.5 px-2">${signalInline(s.signal)}</td>
                    <td class="py-2.5 px-2 text-slate-400">${relSeen(s.last_seen)}</td>
                </tr>
                <tr data-sensor-detail-tr="${emac}" class="${open ? '' : 'hidden'}">
                    <td colspan="8" class="p-0">
                        <div data-sensor-wrap="${emac}" class="detail-wrap${open ? ' open' : ''}"><div class="detail-inner"><div class="px-3 pb-3 pt-0">${detailCard(s, d)}</div></div></div>
                    </td>
                </tr>`;
        }

        function mobileCard(s, d) {
            const open = openSensors.has(s.mac);
            const emac = esc(s.mac);
            const batInline = s.battery == null
                ? `<span class="text-sky-400 font-medium">🔌 Mains</span>`
                : `<span class="font-semibold ${s.battery <= 15 ? 'text-rose-400' : s.battery <= 35 ? 'text-amber-400' : 'text-emerald-400'}">🔋 ${s.battery}%</span>`;
            const sigInline = s.signal != null
                ? `<span class="font-mono ${sigText(s.signal).cls}">${s.signal} dBm</span>`
                : "";
            const alerts = `${updateBadge(s, d)}${conflictBadge(s)}${offlineTag(s)}`;
            return `<div data-sensor-row="${emac}" class="sensor-card border-b border-slate-800/50 last:border-b-0 border-l-2 ${s.ows_info ? 'border-l-teal-500/70' : 'border-l-transparent'}${open ? ' open' : ''}${isOffline(s) ? ' offline' : ''}">
                <button class="w-full text-left px-3 py-2.5 flex items-start gap-2.5" onclick="toggleSensor('${emac}')">
                    <span data-sensor-chev="${emac}" class="chevron ${open ? 'open ' : ''}mt-1 text-slate-500 text-[10px]">▶</span>
                    <div class="min-w-0 flex-1">
                        <div class="flex items-center justify-between gap-2">
                            <div class="flex items-center gap-1.5 min-w-0">
                                <span class="font-semibold text-sm text-slate-100 truncate">${esc(s.name || s.mac)}</span>
                                ${owsMicroTag(s)}
                            </div>
                            <div class="shrink-0">${stateTag(s)}</div>
                        </div>
                        <div class="mt-1 flex items-center flex-wrap gap-x-2 gap-y-0.5 text-[11px] text-slate-400">
                            <span>${typeIcon(s.sensor_type)} ${esc(typeLabel(s.sensor_type).split(" ")[0])}</span>
                            <span class="text-slate-700">·</span>
                            ${batInline}
                            ${sigInline ? `<span class="text-slate-700">·</span>${sigInline}` : ""}
                            <span class="text-slate-700">·</span>
                            <span class="text-slate-500">${relSeen(s.last_seen)}</span>
                        </div>
                        ${alerts ? `<div class="mt-1.5 flex flex-wrap items-center gap-1">${alerts}</div>` : ""}
                    </div>
                </button>
                <div data-sensor-wrap="${emac}" class="detail-wrap${open ? ' open' : ''}"><div class="detail-inner"><div class="px-3 pb-3">${detailCard(s, d)}</div></div></div>
            </div>`;
        }

        function sensorsCard(dongles, orphans) {
            const items = [
                ...(dongles || []).flatMap(d => (d.sensors || []).map(s => decorateSensor(s, d))),
                ...(orphans || []).map(s => decorateSensor(s, null)),
            ].sort(compareSensors);
            const ths = SORT_COLS.map(c => {
                const active = sensorSort.key === c.key;
                const arrow = active ? (sensorSort.dir === "asc" ? " ▲" : " ▼") : "";
                return `<th onclick="clickSensorSort('${c.key}')" class="py-1.5 px-2 cursor-pointer select-none hover:text-slate-300 transition ${active ? 'text-teal-400 font-bold' : ''}">${c.label}${arrow}</th>`;
            }).join("");
            const sortControls = `<div class="flex items-center gap-1 sm:gap-1.5 text-xs shrink-0" onclick="event.stopPropagation()" onkeydown="event.stopPropagation()">
                <span class="hidden sm:inline text-slate-500">Sort:</span>
                <select onchange="changeSensorSortKey(this.value)" class="h-8 bg-slate-950 border border-slate-800 text-slate-200 text-xs font-semibold rounded-lg px-2 sm:px-2.5 focus:outline-none focus:border-teal-500">
                    ${SORT_COLS.map(c => `<option value="${c.key}" ${sensorSort.key === c.key ? 'selected' : ''}>${c.label}</option>`).join("")}
                </select>
                <button onclick="toggleSensorSortDir()" class="compact-btn inline-flex items-center justify-center h-8 px-2.5 bg-slate-800 hover:bg-slate-700 text-slate-200 text-xs font-semibold leading-none rounded-lg border border-slate-700 transition" title="Toggle sort direction"><span class="sm:hidden">${sensorSort.dir === "asc" ? "▲" : "▼"}</span><span class="hidden sm:inline">${sensorSort.dir === "asc" ? "▲ Asc" : "▼ Desc"}</span></button>
            </div>`;
            const offlineCount = items.filter(({s}) => isOffline(s)).length;
            const body = !items.length
                ? `<div class="text-center text-xs text-slate-500 py-6 italic">No sensors</div>`
                : `<table class="hidden sm:table w-full text-left text-slate-300">
                    <thead class="text-slate-500 text-[11px] uppercase">
                        <tr>
                            <th class="py-1.5 pl-3 pr-1"></th>
                            ${ths}
                        </tr>
                    </thead>
                    <tbody>${items.map(({s, d}) => desktopRow(s, d)).join("")}</tbody>
                </table>
                <div class="sm:hidden">${items.map(({s, d}) => mobileCard(s, d)).join("")}</div>`;
            return `<div class="bg-slate-900 rounded-2xl border border-slate-800 shadow-xl overflow-hidden">
                <div class="px-4 sm:px-5 py-3 flex flex-wrap items-center justify-between gap-2 cursor-pointer hover:bg-slate-800/40 transition" onclick="toggleSensorsFolder()" onkeydown="if(event.target===event.currentTarget&&(event.key==='Enter'||event.key===' ')){event.preventDefault();toggleSensorsFolder()}" tabindex="0">
                    <div class="flex items-center gap-2.5">
                        <span id="sensors-folder-chev" class="chevron text-slate-500 text-[10px] shrink-0${sensorsFolderOpen ? ' open' : ''}">▶</span>
                        <span class="font-bold text-sm text-slate-200">📡 Sensors</span>
                        <span class="tag border border-slate-800 text-slate-400">${items.length}</span>
                        ${offlineCount ? `<span class="tag border border-rose-900 bg-rose-950/40 text-rose-400">${offlineCount} offline</span>` : ""}
                    </div>
                    ${sortControls}
                </div>
                <div id="sensors-folder-body" class="dongle-detail${sensorsFolderOpen ? ' open' : ''}">
                    <div class="dongle-detail-inner">
                        <div class="border-t border-slate-800/60 sm:px-2 py-0.5 sm:py-1">${body}</div>
                    </div>
                </div>
            </div>`;
        }

        function toggleSensorsFolder() {
            sensorsFolderOpen = !sensorsFolderOpen;
            document.getElementById("sensors-folder-body")?.classList.toggle("open", sensorsFolderOpen);
            document.getElementById("sensors-folder-chev")?.classList.toggle("open", sensorsFolderOpen);
        }

        function toggleSensor(mac) {
            const open = !openSensors.has(mac);
            if (open) openSensors.add(mac); else openSensors.delete(mac);
            const sel = CSS.escape(mac);
            document.querySelectorAll(`[data-sensor-wrap="${sel}"]`).forEach(el => el.classList.toggle('open', open));
            document.querySelectorAll(`[data-sensor-chev="${sel}"]`).forEach(el => el.classList.toggle('open', open));
            document.querySelectorAll(`[data-sensor-row="${sel}"]`).forEach(el => el.classList.toggle('open', open));
            document.querySelectorAll(`[data-sensor-detail-tr="${sel}"]`).forEach(el => el.classList.toggle('hidden', !open));
        }

        // ===== Dongle =====
        function dongleDetails(d) {
            const o = d.openwyzesense;
            const conn = d.transport === "bridge" ? (d.remote_addr || "—") : (d.device_path || "—");
            const emac = esc(d.mac);
            const offline = d.online === false;
            const updating = gatewayIsUpdating(d.mac);
            const forgetBtn = offline && !updating
                ? `<button onclick="forgetDongle('${emac}')" class="shrink-0 inline-flex items-center gap-1.5 py-1.5 px-3 bg-rose-950/40 hover:bg-rose-900/60 text-rose-300 text-xs font-semibold rounded-lg border border-rose-900/50 transition">🗑️ Forget</button>`
                : "";
            return `<div class="border-t border-slate-800/50 bg-slate-950/40 px-3 sm:px-5 py-3 sm:py-4">
                <div class="flex items-center justify-between gap-2 mb-3">
                    <div class="hidden sm:block min-w-0">
                        <div class="text-[10px] uppercase tracking-wide text-slate-600 mb-1">Dongle</div>
                        <div class="font-semibold text-sm text-slate-200 break-all">${esc(d.name || ("Dongle " + d.mac))}</div>
                        <div class="font-mono text-[11px] text-teal-500/80">${emac}</div>
                    </div>
                    <div class="flex items-center gap-2 w-full sm:w-auto">
                        <button data-pair-btn="${emac}" ${offline ? 'disabled' : ''} onclick="toggleScan('${emac}')" class="sm:hidden flex-1 py-1.5 px-3 disabled:opacity-40 disabled:cursor-not-allowed ${scanState[d.mac]?.active ? 'bg-rose-700 hover:bg-rose-600' : 'bg-teal-600 hover:bg-teal-500'} text-white text-xs font-semibold rounded-lg transition">${scanState[d.mac]?.active ? `⏹ Stop scan${scanState[d.mac]?.secondsLeft != null ? ` (${scanState[d.mac].secondsLeft}s)` : ""}` : '📡 Pair sensor'}</button>
                        <button onclick="openDongleRename('${emac}')" class="shrink-0 inline-flex items-center gap-1.5 py-1.5 px-3 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700 transition">✏️ Rename</button>
                        ${forgetBtn}
                    </div>
                </div>
                <div class="grid grid-cols-2 sm:grid-cols-4 gap-x-4 gap-y-3">
                    ${detailCell("Status", updating ? `<span class="text-sky-400 font-bold text-xs">● Updating</span>` : (offline ? `<span class="text-rose-400 font-bold text-xs">● Offline</span>` : `<span class="text-emerald-400 font-bold text-xs">● Online</span>`), d.last_seen ? relSeen(d.last_seen) : null)}
                    ${detailCell("Transport", d.transport === "bridge" ? "🌐 Bridge" : "🔌 Local")}
                    ${detailCell("Connection", `<span class="font-mono break-all">${esc(conn)}</span>`)}
                    ${detailCell("Firmware", esc(d.version || "Unknown"))}
                    ${detailCell("OpenWyzeSense", o ? `${esc(o.version || "—")} <span class="text-slate-600">· ${esc(o.build?.product || "")}</span>` : "Stock")}
                    ${detailCell("Network", `<span class="font-mono text-[11px] break-all">${esc(o?.network || "—")}</span>`)}
                    ${detailCell("Roaming", o ? (o.roaming ? "On" : "Off") : "Not supported")}
                    ${detailCell("Flags", o ? `<span class="font-mono text-[11px]">${esc(o.flags_supported || "—")} / ${esc(o.flags_enabled || "—")}</span>` : "—", o ? "supported / enabled" : null)}
                </div>
                ${offline ? "" : dongleFirmware(d)}
                ${offline ? "" : dongleActions(d)}
            </div>`;
        }

        function relayFirmware(d, r, busy) {
            if (!r) return '';
            const emac = esc(d.mac);
            const plan = fwData.plans?.relays?.[d.mac];
            const target = plan?.target_version || fwData.catalog?.relay_latest || "";
            const gwPlan = fwData.plans?.dongles?.[d.mac];
            const gwTarget = gwPlan?.target_version;
            const gwUpToDate = gwPlan?.status === "up_to_date";
            const gwBtn = gwTarget
                ? `<div class="flex gap-2 mb-2"><button ${busy ? 'disabled' : ''} onclick="openOtaConfirm('dongle', {mac:'${emac}'})" class="flex-1 py-2.5 bg-teal-700 hover:bg-teal-600 disabled:opacity-40 text-white text-xs font-semibold rounded-lg transition">${gwUpToDate ? `Reinstall CC1310 ${esc(gwTarget)}…` : `Update CC1310 to ${esc(gwTarget)}…`}</button></div>`
                : "";
            const upToDate = plan?.status === "up_to_date";
            const label = target ? (upToDate ? `Reinstall relay ${esc(target)}…` : `Update relay to ${esc(target)}…`) : "Update relay…";
            return `<div class="mt-4 border-t border-slate-800/60 pt-3">
                <div class="flex items-center justify-between gap-2 mb-1.5 flex-wrap">
                    <div class="text-[10px] uppercase tracking-wide text-slate-600">🔧 Relay &amp; CC1310 firmware</div>
                    ${plan ? `<span class="text-[11px] text-slate-500">${esc(plan.rule_source)}</span>` : ""}
                </div>
                <p class="text-xs text-slate-500 mb-2 break-words">${esc(r.name || "")}: <span class="text-slate-300">${esc(r.chip || "")} · ${esc(r.build || "")}</span>${d.openwyzesense?.version ? ` · CC1310 <span class="text-slate-300">${esc(d.openwyzesense.version)}</span>` : ""}.</p>
                ${gwBtn}
                ${r.product ? `<div class="flex gap-2"><button ${busy || !target ? 'disabled' : ''} onclick="openOtaConfirm('relay', {mac:'${emac}', auth:${r.auth ? 'true' : 'false'}})" class="flex-1 py-2.5 bg-emerald-700 hover:bg-emerald-600 disabled:opacity-40 text-white text-xs font-semibold rounded-lg transition">${label}</button><button onclick="openOtaManager('overrides', '${emac}')" class="py-2.5 px-3 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700 transition">Override</button></div>`
                    : `<p class="text-xs text-amber-400">No relay firmware for a ${esc(r.chip || "unknown")}.</p>`}
            </div>`;
        }

        function dongleFirmware(d) {
            const f = fwData.dongles?.[d.mac];
            if (!f) return '';
            const busy = fwBusy();
            if (d.transport === "bridge") return relayFirmware(d, f.relay, busy);
            const emac = esc(d.mac);
            const ows = !!d.openwyzesense;
            const plan = fwData.plans?.dongles?.[d.mac];
            const release = esc(plan?.target_version || fwData.release || "");
            const install = ows ? `Update / reinstall OpenWyzeSense ${release}…` : `Install OpenWyzeSense ${release}…`;
            const restore = ows && f.can_restore_stock
                ? `<button ${busy ? 'disabled' : ''} onclick="fwRestore('${emac}')" class="w-full mt-2 py-2.5 bg-slate-800 hover:bg-slate-700 disabled:opacity-40 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700 transition">Restore stock firmware</button>`
                : '';
            const backups = (f.backups || []).length;
            return `<div class="mt-4 border-t border-slate-800/60 pt-3">
                <div class="flex items-center justify-between gap-2 mb-1.5 flex-wrap">
                    <div class="flex items-center gap-2">
                        <div class="text-[10px] uppercase tracking-wide text-slate-600">🔧 Firmware</div>
                        ${busy ? '<span class="tag border border-amber-900 bg-amber-950/20 text-amber-400">job running</span>' : ''}
                    </div>
                    ${plan ? `<span class="text-[11px] text-slate-500">${esc(plan.rule_source)}</span>` : ""}
                </div>
                <p class="text-xs text-slate-500 mb-2 break-words">Running: <span class="text-slate-300">${esc(f.firmware || "unknown")}</span>.
                    The dongle is backed up first (the only way back to stock), then you see which sensors carry over before anything is written.
                    It is offline for about a minute.${backups ? ` ${backups} backup${backups > 1 ? 's' : ''} saved.` : ''}</p>
                <div class="flex gap-2">
                    <button ${busy ? 'disabled' : ''} onclick="openOtaConfirm('dongle', {mac:'${emac}'})" class="flex-1 py-2.5 bg-emerald-700 hover:bg-emerald-600 disabled:opacity-40 text-white text-xs font-semibold rounded-lg transition">${install}</button>
                    <button onclick="openOtaManager('overrides', '${emac}')" class="py-2.5 px-3 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700 transition">Override</button>
                </div>
                ${restore}
            </div>`;
        }

        function dongleActions(d) {
            const ss = scanState[d.mac] || {active: false};
            const scanning = !!ss.active;
            const emac = esc(d.mac);
            const hasOwsGw = (donglesData.dongles || []).some(g => !!g.openwyzesense);
            const owsOnGw = (d.sensors || []).filter(s => !!s.ows_info).length;
            const needsJoinBanner = d.openwyzesense && d.openwyzesense.roaming_status === "needs_join"
                ? `<div class="mb-3 rounded-xl border border-amber-800/70 bg-amber-950/30 p-3 flex flex-col sm:flex-row sm:items-center justify-between gap-2">
                    <div class="text-xs text-amber-200">
                        <div class="font-semibold">🔄 Not on the primary Roaming network</div>
                        <div class="text-[11px] text-amber-300/80 mt-0.5">This gateway is on <span class="font-mono">${esc(d.openwyzesense.network || "")}</span> instead of <span class="font-mono">${esc(d.openwyzesense.primary_network || "")}</span>. ${owsOnGw > 0 ? `Migrate its ${owsOnGw} OWS sensor(s) first, or re-initialize it to join Roaming.` : "Re-initialize it to enable seamless Roaming."}</div>
                    </div>
                    <div class="flex flex-wrap items-center gap-2 shrink-0">
                        ${owsOnGw > 0 ? `<button onclick="migrateRoamingSensors('${emac}')" class="py-2 px-3 bg-violet-600 hover:bg-violet-500 text-white text-xs font-semibold rounded-lg transition">📡 Migrate ${owsOnGw} OWS Sensor${owsOnGw === 1 ? '' : 's'}</button>` : ''}
                        <button onclick="openRoamingJoinModal('${emac}')" class="py-2 px-3 bg-amber-600 hover:bg-amber-500 text-white text-xs font-semibold rounded-lg transition">Join Roaming Network…</button>
                    </div>
                </div>`
                : (!d.openwyzesense && d.transport !== 'bridge' && hasOwsGw
                    ? `<div class="mb-3 rounded-xl border border-slate-700/80 bg-slate-900/60 p-2.5 text-[11px] text-slate-400">💡 Stock firmware cannot participate in Roaming. Install OpenWyzeSense firmware below to join the Roaming network.</div>`
                    : '');
            const pairBtn = `<button data-pair-btn="${emac}" onclick="toggleScan('${emac}')" class="w-full py-2.5 ${scanning ? 'bg-rose-700 hover:bg-rose-600' : 'bg-teal-600 hover:bg-teal-500'} text-white text-xs font-semibold rounded-lg transition">${scanning ? `⏹ Stop scan${ss.secondsLeft != null ? ` (${ss.secondsLeft}s)` : ""}` : "📡 Pair new sensor"}</button>`;
            return `<div class="mt-4 border-t border-slate-800/60 pt-3">
                ${needsJoinBanner}
                <div class="hidden sm:block text-[10px] uppercase tracking-wide text-slate-600 mb-2">⚙️ Actions</div>
                <div class="hidden sm:grid grid-cols-1 lg:grid-cols-2 gap-3">
                    <div class="rounded-xl border border-slate-800 bg-slate-900/40 p-3">
                        <div class="text-xs font-semibold text-slate-300 mb-1">📡 Pairing center</div>
                        <p class="text-[11px] text-slate-500 mb-2">Put the sensor in pairing mode, then start scanning. Scan auto-stops after 60 seconds.</p>
                        ${pairBtn}
                    </div>
                    <div class="rounded-xl border border-slate-800 bg-slate-900/40 p-3">
                        <div class="text-xs font-semibold text-slate-300 mb-1">🧹 Maintenance</div>
                        <p class="text-[11px] text-slate-500 mb-2">Remove invalid or ghost sensor entries from the dongle's NVRAM.</p>
                        <button onclick="runFix('${emac}', this)" class="w-full py-2.5 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700 transition">Purge ghost sensors</button>
                    </div>
                    <div class="rounded-xl border border-slate-800 bg-slate-900/40 p-3 lg:col-span-2">
                        <div class="text-xs font-semibold text-slate-300 mb-1">💻 Hex console</div>
                        <p class="text-[11px] text-slate-500 mb-2">Send a raw packet and see the dongle's reply.</p>
                        <div class="flex gap-2">
                            <input data-hex-input="${emac}" placeholder="AA,55,43..." class="flex-1 min-w-0 bg-slate-950 border border-slate-800 text-xs rounded-lg px-3 py-2 font-mono focus:outline-none focus:border-teal-500">
                            <button onclick="sendRaw('${emac}')" class="shrink-0 py-2 px-4 bg-slate-800 hover:bg-slate-700 font-semibold text-xs rounded-lg border border-slate-700 transition">Send</button>
                        </div>
                        <div data-hex-log="${emac}" class="rounded-lg border border-slate-800 bg-slate-950 p-2 mt-2 font-mono text-[11px] text-emerald-400 min-h-[44px] max-h-[120px] overflow-y-auto overflow-x-hidden break-all space-y-0.5">${hexLogHtml(d.mac)}</div>
                    </div>
                </div>
                <details class="sm:hidden rounded-xl border border-slate-800 bg-slate-900/40">
                    <summary class="px-3 py-2.5 text-xs font-semibold text-slate-300 cursor-pointer select-none flex items-center justify-between">
                        <span>⚙️ Advanced &amp; Debug</span>
                        <span class="text-[11px] font-normal text-slate-500">Purge · Hex console</span>
                    </summary>
                    <div class="px-3 pb-3 pt-1 space-y-3 border-t border-slate-800/60">
                        <div>
                            <div class="text-xs font-semibold text-slate-300 mb-1">🧹 Maintenance</div>
                            <p class="text-[11px] text-slate-500 mb-2">Remove invalid or ghost sensor entries from the dongle's NVRAM.</p>
                            <button onclick="runFix('${emac}', this)" class="w-full py-2 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700 transition">Purge ghost sensors</button>
                        </div>
                        <div>
                            <div class="text-xs font-semibold text-slate-300 mb-1">💻 Hex console</div>
                            <div class="flex gap-2">
                                <input data-hex-input="${emac}" placeholder="AA,55,43..." class="flex-1 min-w-0 bg-slate-950 border border-slate-800 text-xs rounded-lg px-2.5 py-1.5 font-mono focus:outline-none focus:border-teal-500">
                                <button onclick="sendRaw('${emac}')" class="shrink-0 py-1.5 px-3 bg-slate-800 hover:bg-slate-700 font-semibold text-xs rounded-lg border border-slate-700 transition">Send</button>
                            </div>
                            <div data-hex-log="${emac}" class="rounded-lg border border-slate-800 bg-slate-950 p-2 mt-2 font-mono text-[11px] text-emerald-400 min-h-[40px] max-h-[100px] overflow-y-auto overflow-x-hidden break-all space-y-0.5">${hexLogHtml(d.mac)}</div>
                        </div>
                    </div>
                </details>
            </div>`;
        }

        function hexLogHtml(mac) {
            const lines = hexLogs[mac] || [];
            if (!lines.length) return `<div class="text-slate-500 italic">[Console ready]</div>`;
            return lines.map(l => `<div class="${l.cls || ''}">${esc(l.text)}</div>`).join('');
        }
        function pushHex(mac, text, cls) {
            if (!hexLogs[mac]) hexLogs[mac] = [];
            hexLogs[mac].push({text, cls: cls || ''});
            if (hexLogs[mac].length > 200) hexLogs[mac].shift();
            const html = hexLogHtml(mac);
            document.querySelectorAll(`[data-hex-log="${CSS.escape(mac)}"]`).forEach(el => {
                el.innerHTML = html;
                el.scrollTop = el.scrollHeight;
            });
        }

        async function fwDismissGatewayUpdate(jobId) {
            if (jobId != null) {
                fwDismissed = jobId;
                await fwPost("dismiss", {id: jobId});
            }
            if (fwData.gateway_batch && !fwData.gateway_batch.active) {
                await fwPost("gateways/batch/dismiss");
            }
        }
        function gatewayBatchItemFor(mac) {
            const items = fwData.gateway_batch?.items || [];
            // Prefer an active/failed item if both dongle and relay exist for the same MAC.
            return items.find(i => i.mac === mac && ["running", "settling", "failed", "queued"].includes(i.status))
                || items.find(i => i.mac === mac)
                || null;
        }
        function gatewayIsUpdating(mac) {
            const j = fwData.job;
            if (j && j.dongle === mac && j.id !== fwDismissed && ["download", "backup", "review", "flash", "restart", "replug"].includes(j.step)) {
                return true;
            }
            const bi = gatewayBatchItemFor(mac);
            return !!(bi && ["running", "settling"].includes(bi.status));
        }
        function gatewayNeedsInput(mac) {
            const j = fwData.job;
            if (j && j.dongle === mac && j.id !== fwDismissed && ["review", "replug", "failed"].includes(j.step)) {
                return true;
            }
            const bi = gatewayBatchItemFor(mac);
            return !!(bi && bi.status === "failed");
        }
        function gatewayOtaBadge(d) {
            const j = fwData.job;
            const activeJob = j && j.dongle === d.mac && j.id !== fwDismissed && j.step !== "cancelled" ? j : null;
            const bi = gatewayBatchItemFor(d.mac);
            if (activeJob) {
                if (activeJob.step === "review" || activeJob.step === "replug") {
                    return `<span class="tag border border-amber-700 bg-amber-950/50 text-amber-300" title="User action required">⚠️ Action needed</span>`;
                }
                if (activeJob.step === "failed") {
                    return `<span class="tag border border-amber-700 bg-amber-950/50 text-amber-300" title="${esc(activeJob.message || 'Update failed')}">⚠️ Failed</span>`;
                }
                if (["download", "backup", "flash", "restart"].includes(activeJob.step)) {
                    const pct = activeJob.total ? ` ${Math.floor(activeJob.done * 100 / activeJob.total)}%` : "";
                    return `<span class="tag border border-sky-800 bg-sky-950/40 text-sky-300">🔄 OTA${pct}</span>`;
                }
            }
            if (bi) {
                if (bi.status === "failed") return `<span class="tag border border-amber-700 bg-amber-950/50 text-amber-300" title="${esc(bi.message || 'Update failed')}">⚠️ Failed</span>`;
                if (bi.status === "running") return `<span class="tag border border-sky-800 bg-sky-950/40 text-sky-300">🔄 OTA</span>`;
                if (bi.status === "settling") return `<span class="tag border border-teal-800 bg-teal-950/40 text-teal-300">⏳ Reconnecting</span>`;
                if (bi.status === "queued") return `<span class="tag border border-sky-900 bg-sky-950/30 text-sky-300">⏳ Queued</span>`;
                if (bi.status === "done") return `<span class="tag border border-emerald-900 bg-emerald-950/25 text-emerald-400">✓ Updated</span>`;
                if (bi.status === "skipped") return `<span class="tag border border-amber-900 bg-amber-950/25 text-amber-300">⏭ Skipped</span>`;
            }
            return "";
        }
        function dongleOtaStrip(d) {
            const j = fwData.job;
            const activeJob = j && j.dongle === d.mac && j.id !== fwDismissed && j.step !== "cancelled" ? j : null;
            const bi = gatewayBatchItemFor(d.mac);
            if (!activeJob && !bi) return "";

            const needsAction = gatewayNeedsInput(d.mac);
            const borderCls = needsAction
                ? "border-amber-700/70 bg-amber-950/25"
                : (activeJob?.step === "done" || bi?.status === "done")
                    ? "border-emerald-900/70 bg-emerald-950/20"
                    : "border-sky-900/70 bg-sky-950/20";

            let msg = "";
            let bar = "";
            let actions = "";
            if (activeJob) {
                const pct = activeJob.total ? Math.floor(activeJob.done * 100 / activeJob.total) : null;
                if (pct !== null && ["backup", "flash"].includes(activeJob.step)) {
                    bar = `<div class="w-full bg-slate-800 rounded-full h-1.5 mt-2"><div class="bg-sky-400 h-1.5 rounded-full transition-all" style="width:${pct}%"></div></div>`;
                }
                const targetTxt = activeJob.target ? ` → <span class="font-mono text-emerald-300">${esc(activeJob.target)}</span>` : "";
                switch (activeJob.step) {
                    case "download": msg = `🔄 Downloading firmware${targetTxt}…`; break;
                    case "backup": msg = `🔄 Backing up flash${pct !== null ? ` (${pct}%)` : ""}…`; break;
                    case "review":
                        msg = `⚠️ <b>Confirmation required</b>: backed up (${esc(activeJob.backup || "")}). Confirm to flash${targetTxt}.`;
                        actions = `<button onclick="fwConfirm()" class="compact-btn h-7 px-3 bg-emerald-700 hover:bg-emerald-600 text-white text-xs font-semibold rounded-lg">Install now</button>
                            <button onclick="fwCancel()" class="compact-btn h-7 px-3 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700">Cancel</button>`;
                        break;
                    case "flash": msg = `🔄 Writing firmware (${esc(activeJob.phase || "flashing")}${pct !== null ? ` · ${pct}%` : ""})…`; break;
                    case "restart": msg = `🔄 Restarting gateway into new firmware…`; break;
                    case "replug": msg = `⚠️ <b>Action needed</b>: unplug the USB dongle and plug it back in to finish.`; break;
                    case "done":
                        msg = `✓ Firmware update complete${targetTxt}.`;
                        actions = `<button onclick="fwDismissGatewayUpdate(${activeJob.id})" class="compact-btn h-7 px-2.5 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700">Dismiss</button>`;
                        break;
                    case "failed":
                        msg = `⚠️ <b>Update failed</b>: ${esc(activeJob.message || "unknown error")}`;
                        actions = `<button onclick="fwDismissGatewayUpdate(${activeJob.id})" class="compact-btn h-7 px-2.5 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700">Dismiss</button>`;
                        break;
                }
            } else if (bi) {
                const canDismissBatch = !fwData.gateway_batch?.active;
                const dismissBatchBtn = canDismissBatch
                    ? `<button onclick="fwDismissGatewayUpdate(null)" class="compact-btn h-7 px-2.5 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700">Dismiss</button>`
                    : "";
                if (bi.status === "queued") {
                    msg = `⏳ Queued for rolling update (${bi.kind === "relay" ? "Relay" : "Gateway"})`;
                    if (fwData.gateway_batch?.active) {
                        actions = `<button onclick="fwCancelGatewayBatch()" class="compact-btn h-7 px-2.5 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700">Cancel</button>`;
                    }
                } else if (bi.status === "running") {
                    msg = `🔄 Starting ${bi.kind === "relay" ? "relay" : "gateway"} update…`;
                } else if (bi.status === "settling") {
                    msg = `⏳ ${esc(bi.message || "Waiting for gateway to reconnect…")}`;
                } else if (bi.status === "done") {
                    msg = `✓ Rolling update complete.`;
                    actions = dismissBatchBtn;
                } else if (bi.status === "failed") {
                    msg = `⚠️ <b>Update failed</b>: ${esc(bi.message || "unknown error")}`;
                    actions = dismissBatchBtn;
                } else if (bi.status === "skipped") {
                    msg = `⏭ Skipped: ${esc(bi.message || "previous gateway failed")}`;
                    actions = dismissBatchBtn;
                } else if (bi.status === "cancelled") {
                    msg = `Cancelled before starting.`;
                    actions = dismissBatchBtn;
                }
            }
            if (!msg) return "";
            return `<div class="mx-3 sm:mx-5 mb-2.5 rounded-xl border ${borderCls} px-3 py-2 text-xs text-slate-200" onclick="event.stopPropagation()">
                <div class="flex flex-wrap items-center justify-between gap-2">
                    <div class="min-w-0 break-words">${msg}</div>
                    ${actions ? `<div class="flex items-center gap-1.5 shrink-0">${actions}</div>` : ""}
                </div>
                ${bar}
            </div>`;
        }

        function dongleCard(d) {
            const n = (d.sensors || []).length;
            const open = openDongles.has(d.mac);
            const emac = esc(d.mac);
            const isUpdating = gatewayIsUpdating(d.mac);
            const isOfflineGw = d.online === false && !isUpdating;
            const dot = `<span class="w-2.5 h-2.5 rounded-full shrink-0 ${isUpdating ? 'bg-sky-400 animate-pulse' : isOfflineGw ? 'bg-rose-500' : d.scanning ? 'bg-amber-400 animate-pulse' : 'bg-teal-400'}"></span>`;
            const tr = d.transport === "bridge"
                ? `<span class="tag border border-violet-900 bg-violet-950/20 text-violet-400">🌐 Bridge</span><span class="text-xs text-slate-500 font-mono ml-1">${esc(d.remote_addr || "?")}</span>`
                : `<span class="tag border border-teal-900 bg-teal-950/20 text-teal-400">🔌 Local</span><span class="text-xs text-slate-500 font-mono ml-1">${esc(d.device_path || "?")}</span>`;
            const mobileSummary = [
                isOfflineGw ? `Offline${d.last_seen ? ` · ${relSeen(d.last_seen)}` : ""}` : (d.openwyzesense ? `OWS ${esc(d.openwyzesense.version || "")}`.trim() : "Stock"),
                `${n} sensor${n !== 1 ? 's' : ''}`,
                d.transport === "bridge" ? "Bridge" : "USB",
                !isOfflineGw && d.openwyzesense?.net_key_loaded ? "🔒" : (!isOfflineGw && d.openwyzesense && roamingData.status?.security?.state === 'active' ? "⚠️ No key" : ""),
            ].filter(Boolean).join(" · ");
            const otaBadge = gatewayOtaBadge(d);
            const otaStrip = dongleOtaStrip(d);
            const offlineTagGw = isOfflineGw ? `<span class="tag border border-rose-900 bg-rose-950/40 text-rose-400">Offline</span>` : "";
            return `<div class="border-t border-slate-800/60 first:border-t-0${isOfflineGw ? ' bg-rose-950/15' : ''}">
                <div class="px-3 sm:px-5 py-2.5 sm:py-3.5 flex items-center gap-2.5 sm:gap-3 cursor-pointer hover:bg-slate-800/40 transition" onclick="toggleDongleDetails('${emac}')" onkeydown="if(event.key==='Enter'||event.key===' '){event.preventDefault();toggleDongleDetails('${emac}')}" tabindex="0">
                    <span data-dongle-chev="${emac}" class="chevron text-slate-500 text-[10px] shrink-0${open ? ' open' : ''}">▶</span>
                    ${dot}
                    <div class="min-w-0 flex-1">
                        <div class="sm:hidden">
                            <div class="flex items-center justify-between gap-2">
                                <span class="font-bold text-sm text-slate-100 truncate">${esc(d.name || ("Dongle " + d.mac))}</span>
                                <div class="shrink-0 flex items-center gap-1">
                                    ${otaBadge}
                                    ${offlineTagGw}
                                    ${d.scanning ? '<span class="tag border border-amber-900 bg-amber-950/20 text-amber-400">SCAN</span>' : ''}
                                    ${!isOfflineGw && d.openwyzesense?.roaming_status === 'needs_join' ? '<span class="tag border border-amber-800 bg-amber-950/40 text-amber-300">Join</span>' : (otaBadge || offlineTagGw ? '' : `<span class="font-mono text-[11px] text-slate-500">${emac}</span>`)}
                                </div>
                            </div>
                            <div class="text-[11px] text-slate-400 truncate mt-0.5">${mobileSummary}</div>
                        </div>
                        <div class="hidden sm:block">
                            <div class="flex items-center gap-2 flex-wrap">
                                <span class="font-bold text-sm break-all">🕹️ ${esc(d.name || ("Dongle " + d.mac))}</span>
                                ${otaBadge}
                                ${offlineTagGw}
                                ${d.scanning ? '<span class="tag border border-amber-900 bg-amber-950/20 text-amber-400">SCANNING</span>' : ''}
                                <span class="tag border border-slate-800 text-slate-400">${n} sensor${n !== 1 ? 's' : ''}</span>
                                ${d.openwyzesense ? `<span class="tag border border-emerald-900 bg-emerald-950/20 text-emerald-400">OpenWyzeSense ${esc(d.openwyzesense.version || "")}${d.openwyzesense.roaming ? ' · roaming' : ''}</span>` : (d.transport !== 'bridge' ? '<span class="tag border border-slate-800 text-slate-500">Stock firmware</span>' : '')}
                                ${d.openwyzesense && d.openwyzesense.net_key_loaded ? `<span class="tag border border-emerald-900 bg-emerald-950/20 text-emerald-400" title="Secured-link network key loaded in gateway RAM">🔒 Key loaded</span>` : (d.openwyzesense && roamingData.status?.security?.state === 'active' ? `<span class="tag border border-amber-800 bg-amber-950/40 text-amber-300" title="Network key not loaded on this gateway yet">⚠️ No key</span>` : '')}
                                ${d.openwyzesense && d.openwyzesense.roaming_status === 'needs_join' ? `<span class="tag border border-amber-800 bg-amber-950/40 text-amber-300">Not on Roaming network</span>` : ''}
                            </div>
                            <div class="flex items-center gap-2 mt-0.5 flex-wrap">
                                <span class="text-xs text-slate-500 font-mono">${emac}</span>
                                <span class="text-slate-700">·</span>
                                <span class="text-xs text-slate-500 font-mono">${esc(d.version || 'Unknown firmware')}</span>
                                <span class="text-slate-700">·</span> ${tr}
                            </div>
                        </div>
                    </div>
                </div>
                ${otaStrip}
                <div data-dongle-detail="${emac}" class="dongle-detail${open ? ' open' : ''}"><div class="dongle-detail-inner">${dongleDetails(d)}</div></div>
            </div>`;
        }

        function gatewaysCard(dongles) {
            const list = dongles || [];
            if (!list.length) return '';
            const anyScanning = list.some(d => d.scanning);
            const offlineGwCount = list.filter(d => d.online === false && !gatewayIsUpdating(d.mac)).length;
            const anyGwAttention = list.some(d => gatewayNeedsInput(d.mac));
            const gwBatch = fwData.gateway_batch;
            const gwBatchBadge = gwBatch?.active
                ? `<span class="tag border border-sky-800 bg-sky-950/40 text-sky-300">🔄 OTA ${gwBatch.items.filter(i => i.status === "done").length}/${gwBatch.items.length}</span>`
                : "";
            const unjoined = list.filter(d => d.openwyzesense && d.openwyzesense.roaming_status === "needs_join");
            const allNames = list.map(d => d.name || d.mac);
            const shownNames = allNames.slice(0, 2).map(esc).join(", ");
            const extraCount = allNames.length > 2 ? ` <span class="text-slate-400">+${allNames.length - 2}</span>` : "";
            const unjoinedBanner = unjoined.length
                ? `<div class="border-t border-amber-900/50 bg-amber-950/25 px-4 sm:px-5 py-2.5 flex flex-wrap items-center justify-between gap-2 text-xs text-amber-200">
                    <span>🔄 <strong>${unjoined.length}</strong> gateway${unjoined.length > 1 ? 's' : ''} (${unjoined.map(g => esc(g.name || g.mac)).join(', ')}) ${unjoined.length > 1 ? 'are' : 'is'} not on the primary Roaming network yet.</span>
                    <button onclick="event.stopPropagation();openRoamingJoinModal('${esc(unjoined[0].mac)}')" class="py-1 px-2.5 bg-amber-600 hover:bg-amber-500 text-white text-[11px] font-semibold rounded-lg transition">Join Roaming…</button>
                </div>`
                : '';
            return `<div class="bg-slate-900 rounded-2xl border border-slate-800 shadow-xl overflow-hidden">
                <div class="px-4 sm:px-5 py-3 flex items-center justify-between gap-2 cursor-pointer hover:bg-slate-800/40 transition" onclick="toggleGatewaysFolder()" onkeydown="if(event.target===event.currentTarget&&(event.key==='Enter'||event.key===' ')){event.preventDefault();toggleGatewaysFolder()}" tabindex="0">
                    <div class="flex items-center gap-2.5 shrink-0">
                        <span id="gateways-folder-chev" class="chevron text-slate-500 text-[10px] shrink-0${gatewaysFolderOpen ? ' open' : ''}">▶</span>
                        <span class="font-bold text-sm text-slate-200">🕹️ Gateways</span>
                        <span class="tag border border-slate-800 text-slate-400">${list.length}</span>
                        ${offlineGwCount ? `<span class="tag border border-rose-900 bg-rose-950/40 text-rose-400">${offlineGwCount} offline</span>` : ''}
                        ${anyGwAttention ? '<span class="tag border border-amber-700 bg-amber-950/50 text-amber-300">⚠️</span>' : ''}
                        ${gwBatchBadge}
                        ${anyScanning ? '<span class="tag border border-amber-900 bg-amber-950/20 text-amber-400">SCANNING</span>' : ''}
                        ${unjoined.length ? `<span class="tag border border-amber-800 bg-amber-950/40 text-amber-300">${unjoined.length} needs join</span>` : ''}
                    </div>
                    <div class="text-xs text-slate-500 font-mono truncate min-w-0" title="${esc(allNames.join(', '))}">${shownNames}${extraCount}</div>
                </div>
                ${unjoinedBanner}
                <div id="gateways-folder-body" class="dongle-detail${gatewaysFolderOpen ? ' open' : ''}">
                    <div class="dongle-detail-inner">
                        <div class="border-t border-slate-800/60">${list.map(dongleCard).join("")}</div>
                    </div>
                </div>
            </div>`;
        }

        function toggleGatewaysFolder() {
            gatewaysFolderOpen = !gatewaysFolderOpen;
            document.getElementById("gateways-folder-body")?.classList.toggle("open", gatewaysFolderOpen);
            document.getElementById("gateways-folder-chev")?.classList.toggle("open", gatewaysFolderOpen);
        }

        function toggleDongleDetails(mac) {
            const open = !openDongles.has(mac);
            if (open) openDongles.add(mac); else openDongles.delete(mac);
            const sel = CSS.escape(mac);
            document.querySelectorAll(`[data-dongle-detail="${sel}"]`).forEach(el => el.classList.toggle('open', open));
            document.querySelectorAll(`[data-dongle-chev="${sel}"]`).forEach(el => el.classList.toggle('open', open));
        }

        // ===== Rename =====
        async function postJson(path, body) {
            const r = await fetch(`${API}${path}`, {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(body || {})});
            const data = await r.json().catch(() => ({}));
            return {ok: r.ok, status: r.status, data};
        }

        function openRename(mac) {
            const s = sensorByMac(mac);
            if (!s) return;
            renameTarget = {kind: "sensor", key: mac};
            document.getElementById("rename-title").textContent = "✏️ Rename sensor";
            document.getElementById("rename-subtitle").textContent = mac;
            showRename(s.name || "");
        }
        function openDongleRename(mac) {
            const d = dongleByMac(mac);
            if (!d) return;
            renameTarget = {kind: "dongle", key: mac};
            document.getElementById("rename-title").textContent = "✏️ Rename dongle";
            document.getElementById("rename-subtitle").textContent = `${mac} · ${d.transport === "bridge" ? "Bridge" : "Local"}`;
            showRename(d.name || "");
        }
        function showRename(value) {
            document.getElementById("rename-error").classList.add("hidden");
            document.getElementById("rename-input").value = value;
            document.getElementById("rename-modal").classList.add("open");
            setTimeout(() => { const i = document.getElementById("rename-input"); i.focus(); i.select(); }, 0);
        }
        function closeRename() {
            document.getElementById("rename-modal").classList.remove("open");
            renameTarget = null;
        }
        async function saveRename() {
            if (!renameTarget) return;
            const input = document.getElementById("rename-input");
            const name = input.value.trim();
            if (!name) {
                document.getElementById("rename-error").classList.remove("hidden");
                input.focus();
                return;
            }
            const path = renameTarget.kind === "sensor"
                ? `/api/sensors/${encodeURIComponent(renameTarget.key)}/rename`
                : `/api/dongles/${encodeURIComponent(renameTarget.key)}/rename`;
            const {ok, data} = await postJson(path, {name});
            if (!ok) {
                toast(data.error || `Rename failed (${data.status || "error"})`, "error");
                return;
            }
            closeRename();
            await loadDongles();
            toast(`Renamed to "${name}"`, "ok");
        }

        // ===== Scan =====
        function clearScanTimers(mac) {
            const s = scanState[mac];
            if (!s) return;
            clearInterval(s.timer);
            clearInterval(s.poll);
        }
        function updatePairButton(mac) {
            const s = scanState[mac] || {active: false};
            document.querySelectorAll(`[data-pair-btn="${CSS.escape(mac)}"]`).forEach(btn => {
                btn.textContent = s.active ? `⏹ Stop scan${s.secondsLeft != null ? ` (${s.secondsLeft}s)` : ""}` : "📡 Pair new sensor";
                btn.classList.toggle("bg-rose-700", !!s.active);
                btn.classList.toggle("hover:bg-rose-600", !!s.active);
                btn.classList.toggle("bg-teal-600", !s.active);
                btn.classList.toggle("hover:bg-teal-500", !s.active);
            });
        }
        function closeRoamingJoinModal() {
            const m = document.getElementById("roaming-join-modal");
            if (m) m.classList.remove("open");
        }
        function openRoamingJoinModal(mac) {
            const d = (donglesData.dongles || []).find(g => g.mac === mac);
            if (!d || !d.openwyzesense) return;
            const emac = esc(mac);
            const sensors = d.sensors || [];
            const targetNet = d.openwyzesense.primary_network || roamingData?.status?.primary_network?.network || "(primary)";
            const title = document.getElementById("roaming-join-title");
            const body = document.getElementById("roaming-join-body");
            const actions = document.getElementById("roaming-join-actions");
            title.textContent = `🔄 Join Roaming Network — ${d.name || mac}`;
            const affectedHtml = sensors.length
                ? `<div class="rounded-xl border border-rose-900/70 bg-rose-950/30 p-3 space-y-1.5">
                    <div class="font-semibold text-rose-300">⚠️ ${sensors.length} sensor${sensors.length > 1 ? 's' : ''} currently paired on this gateway will be cleared and must be re-paired:</div>
                    <ul class="list-disc pl-5 text-[11px] text-rose-200/90 space-y-0.5">${sensors.map(s => `<li><strong>${esc(s.name || s.mac)}</strong> <span class="font-mono text-rose-300/70">(${esc(s.mac)})</span></li>`).join('')}</ul>
                </div>`
                : `<div class="rounded-xl border border-emerald-900/60 bg-emerald-950/20 p-3 text-emerald-300">This gateway has no paired sensors. Joining is non-destructive and applies live without replugging.</div>`;
            body.innerHTML = `<p>Re-initialize <strong>${esc(d.name || mac)}</strong> (<span class="font-mono">${emac}</span>) from <span class="font-mono text-slate-400">${esc(d.openwyzesense.network || "")}</span> to the primary Roaming network <span class="font-mono text-teal-300">${esc(targetNet)}</span>?</p>${affectedHtml}`;
            actions.innerHTML = `<button onclick="setPrimaryGateway('${emac}')" class="mr-auto py-2 px-3 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-xl border border-slate-700">Make this gateway primary instead</button>
                <button onclick="closeRoamingJoinModal()" class="py-2 px-3 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-xl">Cancel</button>
                <button onclick="confirmRoamingJoin('${emac}', ${sensors.length > 0 ? 'true' : 'false'})" class="py-2 px-4 ${sensors.length ? 'bg-rose-600 hover:bg-rose-500' : 'bg-amber-600 hover:bg-amber-500'} text-white text-xs font-semibold rounded-xl">${sensors.length ? 'Wipe & Join Roaming Network' : 'Confirm & Join'}</button>`;
            document.getElementById("roaming-join-modal").classList.add("open");
        }
        async function confirmRoamingJoin(mac, confirmWipe) {
            try {
                const {ok, data} = await postJson("/api/roaming/join", {gateway: mac, confirm_wipe: !!confirmWipe});
                if (!ok) {
                    toast(data.error || "Failed to join Roaming network", "error");
                    return;
                }
                closeRoamingJoinModal();
                toast(`${dongleName(mac)} joined Roaming network (${data.network || ""})`, "ok");
                await loadDongles();
            } catch (e) { toast("Failed to join Roaming network", "error"); }
        }
        async function setPrimaryGateway(mac) {
            try {
                const {ok, data} = await postJson("/api/roaming/set-primary", {gateway: mac});
                if (!ok) { toast(data.error || "Failed to set primary network", "error"); return; }
                closeRoamingJoinModal();
                toast(`Primary Roaming network switched to ${dongleName(mac)}`, "ok");
                await loadDongles();
            } catch (e) { toast("Failed to set primary network", "error"); }
        }
        async function toggleScan(mac, skipJoinPrompt) {
            const ss = scanState[mac] || {active: false};
            if (!ss.active && !skipJoinPrompt) {
                const d = (donglesData.dongles || []).find(g => g.mac === mac);
                if (d && d.openwyzesense && d.openwyzesense.roaming_status === "needs_join") {
                    const emac = esc(mac);
                    document.getElementById("roaming-join-title").textContent = "⚠️ Gateway not on Roaming network";
                    document.getElementById("roaming-join-body").innerHTML = `<p><strong>${esc(d.name || mac)}</strong> is not on the primary Roaming network yet. Sensors paired on it now will need to be re-paired if you join Roaming later.</p>`;
                    document.getElementById("roaming-join-actions").innerHTML = `<button onclick="closeRoamingJoinModal()" class="py-2 px-3 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-xl">Cancel</button>
                        <button onclick="closeRoamingJoinModal();toggleScan('${emac}', true)" class="py-2 px-3 bg-slate-700 hover:bg-slate-600 text-slate-200 text-xs font-semibold rounded-xl">Pair Anyway</button>
                        <button onclick="openRoamingJoinModal('${emac}')" class="py-2 px-4 bg-amber-600 hover:bg-amber-500 text-white text-xs font-semibold rounded-xl">Join Roaming First</button>`;
                    document.getElementById("roaming-join-modal").classList.add("open");
                    return;
                }
            }
            try {
                const stopping = !!ss.active;
                if (stopping) ss.manualStop = true;
                const {ok, data} = await postJson("/api/scan", {enable: !ss.active, dongle_mac: mac});
                if (!ok) {
                    if (stopping) ss.manualStop = false;
                    toast(data.error || "Scan toggle failed", "error");
                    return;
                }
                if (data.scan_active) {
                    clearScanTimers(mac);
                    const cur = dongleByMac(mac);
                    scanState[mac] = {
                        active: true,
                        secondsLeft: 60,
                        beforeSensors: snapshotSensors(),
                        beforePairSeq: cur?.last_pair_event?.seq || 0,
                        manualStop: false,
                        timedOut: false,
                    };
                    scanState[mac].timer = setInterval(() => {
                        const s = scanState[mac];
                        if (!s) return;
                        s.secondsLeft--;
                        if (s.secondsLeft <= 0) forceStopScan(mac); else updatePairButton(mac);
                    }, 1000);
                    scanState[mac].poll = setInterval(async () => {
                        try {
                            const r = await fetch(`${API}/api/scan`);
                            const d = await r.json();
                            if (!d.scan_active) {
                                await new Promise(res => setTimeout(res, 300));
                                await loadDongles();
                            }
                        } catch (e) {}
                    }, 1500);
                    toast(`Scanning on ${dongleName(mac)} (60s)`, "ok");
                } else {
                    clearScanTimers(mac);
                    scanState[mac] = {active: false};
                }
                updatePairButton(mac);
                await loadDongles();
            } catch (e) { toast("Scan toggle failed", "error"); }
        }
        async function forceStopScan(mac) {
            const ss = scanState[mac];
            clearScanTimers(mac);
            if (ss) ss.timedOut = true;
            try { await postJson("/api/scan", {enable: false, dongle_mac: mac}); } catch (e) {}
            await loadDongles();
            if (scanState[mac]?.active) {
                const d = dongleByMac(mac) || { mac, name: dongleName(mac) };
                scanState[mac] = {active: false};
                updatePairButton(mac);
                showPairFailed(d, "timeout");
            }
        }

        // ===== Maintenance / raw =====
        async function runFix(mac, btn) {
            toast(`Purging ghost sensors on ${dongleName(mac)}…`, "ok");
            try {
                const {ok, data: d} = await postJson("/api/fix", {dongle_mac: mac});
                if (!ok) { toast(d.error || "Purge failed", "error"); return; }
                toast(`Purged ${d.purged_count || 0} ghost sensor${d.purged_count === 1 ? "" : "s"}`, "ok");
                await loadDongles();
            } catch (e) { toast("Purge failed", "error"); }
        }
        async function sendRaw(mac) {
            const inputs = [...document.querySelectorAll(`[data-hex-input="${CSS.escape(mac)}"]`)];
            const input = inputs.find(el => el.offsetParent !== null) || inputs.find(el => el.value.trim()) || inputs[0];
            if (!input) return;
            const raw = input.value.trim();
            if (!raw) return;
            const bytes = raw.split(",").map(s => s.trim()).filter(Boolean).map(s => parseInt(s, 16));
            if (!bytes.length || bytes.some(isNaN)) { toast("Invalid hex bytes", "error"); return; }
            const ts = new Date().toLocaleTimeString();
            pushHex(mac, `[${ts}] ===> [${raw.toUpperCase()}]`);
            try {
                const r = await fetch(`${API}/api/raw`, {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify({bytes, dongle_mac: mac})});
                if (!r.ok) { pushHex(mac, `[${ts}] <=== error: ${await r.text()}`, "text-rose-400"); return; }
                const d = await r.json();
                const hex = (d.response_bytes || []).map(b => b.toString(16).padStart(2, "0").toUpperCase()).join(", ");
                pushHex(mac, `[${ts}] <=== [${hex}]`, "text-slate-400");
                input.value = "";
            } catch (e) { pushHex(mac, `[${ts}] <=== send failed`, "text-rose-400"); }
        }

        // ===== Firmware =====
        async function fwPost(path, body) {
            const {ok, data} = await postJson(`/api/firmware/${path}`, body);
            await loadDongles();
            if (!ok) toast(data.error || "Firmware request failed", "error");
            return {ok, data};
        }
        async function fwDelete(path) {
            const r = await fetch(`${API}/api/firmware/${path}`, {method: "DELETE"});
            const data = await r.json().catch(() => ({}));
            await loadDongles();
            if (!r.ok) toast(data.error || "Delete failed", "error");
            return {ok: r.ok, data};
        }
        async function fwConfirm() { await fwPost("confirm"); }
        async function fwCancel() { await fwPost("cancel"); }
        async function fwRestore(mac) {
            if (!confirm(`Restore stock firmware on dongle ${dongleName(mac)}? Sensors paired since the backup will need pairing again.`)) return;
            fwDismissed = null;
            if ((await fwPost("restore", {dongle: mac})).ok) toast(`Restoring stock firmware on ${dongleName(mac)}`, "ok");
        }
        async function fwCancelSensor(mac) {
            const q = fwData.sensor_queue || [];
            if (mac) {
                const item = [...q].reverse().find(i => i.mac === mac && ["queued","pending_check_in","updating","cooling_down"].includes(i.state));
                const msg = item?.state === "updating"
                    ? `Abort the in-progress RF firmware transfer for ${sensorName(mac)}?`
                    : `Cancel the pending firmware update for ${sensorName(mac)}?`;
                if (!confirm(msg)) return;
            } else {
                const active = q.filter(i => ["queued","pending_check_in","updating","cooling_down"].includes(i.state));
                const updating = active.filter(i => i.state === "updating").length;
                const msg = updating > 0
                    ? `Cancel all ${active.length} sensor update(s), including ${updating} actively transferring over RF?`
                    : `Cancel all ${active.length || "pending"} sensor update(s)?`;
                if (!confirm(msg)) return;
            }
            const body = mac ? {mac} : {};
            if ((await fwPost("sensors/cancel", body)).ok) {
                toast(mac ? `Cancelled OTA for ${sensorName(mac)}` : "Cancelled all pending sensor updates", "ok");
                renderOtaManager();
            }
        }
        async function fwDismissJob(id) {
            fwDismissed = id;
            render();
            await fwPost("dismiss", id != null ? {id} : {});
        }
        async function fwDismissSensor(id) {
            if (id != null) {
                sensorDismissed.add(id);
            } else {
                for (const i of (fwData.sensor_queue || [])) {
                    if (!["queued","pending_check_in","updating","cooling_down","verifying"].includes(i.state)) {
                        sensorDismissed.add(i.id);
                    }
                }
            }
            render();
            renderOtaManager();
            await fwPost("sensors/dismiss", id != null ? {id} : {});
            renderOtaManager();
        }
        async function fwRefreshSensorInfo(mac) {
            const {ok} = await fwPost(`sensors/${encodeURIComponent(mac)}/refresh-info`, {});
            if (ok) toast(`Version check-in requested for ${sensorName(mac)} (arrives on next poll)`, "ok");
        }

        // ===== Runtime Sensor Configuration Modal (0xC6/0xC7 TLV) =====
        let scfgMac = null;
        const ROLE_PRESETS = {
            default: {type: 0, invert: 0, pull: 255, debounce: 0},
            leak_int: {type: 3, invert: 1, pull: 0, debounce: 100},
            leak_ext: {type: 3, invert: 1, pull: 1, debounce: 100},
            contact_no: {type: 1, invert: 1, pull: 0, debounce: 40},
            contact_nc: {type: 1, invert: 0, pull: 0, debounce: 40},
            motion: {type: 2, invert: 0, pull: 1, debounce: 50},
        };
        const POWER_PRESETS = {
            coin: {heartbeat: 0, low_bat: 0, ota_min: 0, bat_debug: 0},
            aa: {heartbeat: 300, low_bat: 2100, ota_min: 0, bat_debug: 0},
            mains: {heartbeat: 60, low_bat: 1900, ota_min: 0, bat_debug: 0},
        };
        function scfgVal(view, id, fallback) {
            const src = (view.desired && view.desired[id] !== undefined) ? view.desired[id] : (view.reported ? view.reported[id] : undefined);
            if (!src || src.size === "reset") return fallback;
            return src.value;
        }
        async function openSensorCfg(mac) {
            scfgMac = mac;
            const res = await fetch(`${API}/api/firmware/sensors/${encodeURIComponent(mac)}/config`);
            const view = res.ok ? await res.json() : {mac, status: "idle", desired: {}, reported: {}, supported_ids: []};
            document.getElementById("scfg-title").textContent = `Configure ${sensorName(mac)}`;
            const stBadge = view.status === "pending_sync"
                ? `<span class="text-amber-400 font-semibold">⏳ Pending Sync</span>`
                : view.status === "synced"
                ? `<span class="text-emerald-400 font-semibold">✓ Synced</span>`
                : view.status === "refused" || view.status === "error"
                ? `<span class="text-rose-400 font-semibold">✗ ${esc(view.status)}</span>`
                : `<span class="text-slate-500">Idle</span>`;
            document.getElementById("scfg-sub").innerHTML = `<span class="font-mono">${esc(mac)}</span> · ${stBadge}${view.last_message ? ` — ${esc(view.last_message)}` : ""}`;
            const vType = scfgVal(view, 1, 0);
            const vInv = scfgVal(view, 2, 0);
            const vPull = scfgVal(view, 3, 255);
            const vDeb = scfgVal(view, 4, 0);
            const vPulse = scfgVal(view, 5, 0);
            const vTx = scfgVal(view, 16, 0);
            const vLowBat = scfgVal(view, 17, 0);
            const vOtaMin = scfgVal(view, 18, 0);
            const vHb = scfgVal(view, 24, 0);
            const vDbg = scfgVal(view, 25, 0);
            document.getElementById("scfg-body").innerHTML = `
                <div class="grid grid-cols-1 sm:grid-cols-2 gap-3 p-3 rounded-xl border border-slate-800 bg-slate-900/40">
                    <div>
                        <label class="block text-[10px] uppercase tracking-wide text-slate-500 mb-1">Sensor Role Preset</label>
                        <select id="scfg-role-preset" onchange="applyRolePreset(this.value)" class="w-full bg-slate-950 border border-slate-800 rounded-lg px-2.5 py-2 text-slate-200">
                            <option value="">— Apply role preset —</option>
                            <option value="default">Board Default</option>
                            <option value="leak_int">DIY Leak (Internal Pull-up)</option>
                            <option value="leak_ext">DIY Leak (External 1MΩ Pull-up / pull=none)</option>
                            <option value="contact_no">DIY Contact (Normally Open)</option>
                            <option value="contact_nc">DIY Contact (Normally Closed)</option>
                            <option value="motion">DIY PIR Motion</option>
                        </select>
                    </div>
                    <div>
                        <label class="block text-[10px] uppercase tracking-wide text-slate-500 mb-1">Power Preset</label>
                        <select id="scfg-power-preset" onchange="applyPowerPreset(this.value)" class="w-full bg-slate-950 border border-slate-800 rounded-lg px-2.5 py-2 text-slate-200">
                            <option value="">— Apply power preset —</option>
                            <option value="coin">Board Default (Coin Cell)</option>
                            <option value="aa">2x AA / AAA (5 min check-in, 2.1V warn)</option>
                            <option value="mains">Mains / USB (60 s check-in, 1.9V warn)</option>
                        </select>
                    </div>
                </div>
                <div class="grid grid-cols-2 sm:grid-cols-3 gap-3">
                    <div>
                        <label class="block text-[10px] uppercase tracking-wide text-slate-500 mb-1">Logical Type</label>
                        <select id="scfg-type" class="w-full bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2 text-slate-200">
                            <option value="0" ${vType === 0 ? "selected" : ""}>Board Default</option>
                            <option value="1" ${vType === 1 ? "selected" : ""}>Contact v1 (0x01)</option>
                            <option value="2" ${vType === 2 ? "selected" : ""}>Motion v1 (0x02)</option>
                            <option value="3" ${vType === 3 ? "selected" : ""}>Leak v2 (0x03)</option>
                            <option value="7" ${vType === 7 ? "selected" : ""}>Climate v2 (0x07)</option>
                            <option value="14" ${vType === 14 ? "selected" : ""}>Contact v2 (0x0E)</option>
                            <option value="15" ${vType === 15 ? "selected" : ""}>Motion v2 (0x0F)</option>
                        </select>
                    </div>
                    <div>
                        <label class="block text-[10px] uppercase tracking-wide text-slate-500 mb-1">Internal Pull</label>
                        <select id="scfg-pull" class="w-full bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2 text-slate-200">
                            <option value="255" ${vPull === 255 ? "selected" : ""}>Board Default</option>
                            <option value="0" ${vPull === 0 ? "selected" : ""}>Pull-Up</option>
                            <option value="1" ${vPull === 1 ? "selected" : ""}>None (External)</option>
                            <option value="2" ${vPull === 2 ? "selected" : ""}>Pull-Down</option>
                        </select>
                    </div>
                    <div>
                        <label class="block text-[10px] uppercase tracking-wide text-slate-500 mb-1">Invert Input</label>
                        <select id="scfg-invert" class="w-full bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2 text-slate-200">
                            <option value="0" ${vInv === 0 ? "selected" : ""}>Normal (0)</option>
                            <option value="1" ${vInv === 1 ? "selected" : ""}>Inverted (1)</option>
                        </select>
                    </div>
                    <div>
                        <label class="block text-[10px] uppercase tracking-wide text-slate-500 mb-1">Debounce (ms, 0=def)</label>
                        <input id="scfg-debounce" type="number" min="0" max="5000" value="${vDeb}" placeholder="0" onfocus="this.select();this.dataset.sel='1'" onmouseup="if(this.dataset.sel){delete this.dataset.sel;return false;}" class="w-full bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2 text-slate-200 font-mono">
                    </div>
                    <div>
                        <label class="block text-[10px] uppercase tracking-wide text-slate-500 mb-1">Pulse Sample (ms, 0=off)</label>
                        <input id="scfg-pulse" type="number" min="0" max="60000" value="${vPulse}" placeholder="0" onfocus="this.select();this.dataset.sel='1'" onmouseup="if(this.dataset.sel){delete this.dataset.sel;return false;}" class="w-full bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2 text-slate-200 font-mono">
                    </div>
                    <div>
                        <label class="block text-[10px] uppercase tracking-wide text-slate-500 mb-1">TX Power (dBm)</label>
                        <select id="scfg-tx" class="w-full bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2 text-slate-200">
                            <option value="0" ${vTx === 0 ? "selected" : ""}>Board Default</option>
                            <option value="10" ${vTx === 10 ? "selected" : ""}>10 dBm</option>
                            <option value="12" ${vTx === 12 ? "selected" : ""}>12 dBm</option>
                            <option value="14" ${vTx === 14 ? "selected" : ""}>14 dBm</option>
                        </select>
                    </div>
                    <div>
                        <label class="block text-[10px] uppercase tracking-wide text-slate-500 mb-1">Heartbeat (s, 0=def, ≤18000)</label>
                        <input id="scfg-hb" type="number" min="0" max="18000" value="${vHb}" placeholder="0" onfocus="this.select();this.dataset.sel='1'" onmouseup="if(this.dataset.sel){delete this.dataset.sel;return false;}" class="w-full bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2 text-slate-200 font-mono">
                    </div>
                    <div>
                        <label class="block text-[10px] uppercase tracking-wide text-slate-500 mb-1">Low-Bat Warn (mV, 0=def)</label>
                        <input id="scfg-lowbat" type="number" min="0" max="3200" value="${vLowBat}" placeholder="0" onfocus="this.select();this.dataset.sel='1'" onmouseup="if(this.dataset.sel){delete this.dataset.sel;return false;}" class="w-full bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2 text-slate-200 font-mono">
                    </div>
                    <div>
                        <label class="block text-[10px] uppercase tracking-wide text-slate-500 mb-1">OTA Min Voltage (mV, 0=def)</label>
                        <input id="scfg-otamin" type="number" min="0" max="3000" value="${vOtaMin}" placeholder="0" onfocus="this.select();this.dataset.sel='1'" onmouseup="if(this.dataset.sel){delete this.dataset.sel;return false;}" class="w-full bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2 text-slate-200 font-mono">
                    </div>
                    <div>
                        <label class="block text-[10px] uppercase tracking-wide text-slate-500 mb-1">Bat Debug (s, 0=off, 30..3600)</label>
                        <input id="scfg-batdbg" type="number" min="0" max="3600" value="${vDbg}" placeholder="0" onfocus="this.select();this.dataset.sel='1'" onmouseup="if(this.dataset.sel){delete this.dataset.sel;return false;}" class="w-full bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2 text-slate-200 font-mono">
                    </div>
                </div>
                <div class="text-[11px] text-slate-500">Changes are queued on the owning gateway and applied on the sensor's next event, heartbeat, or short button press (via MAC Frame-Pending wakeup). Values are clamped by sensor safety bounds.</div>
            `;
            document.getElementById("sensor-cfg-modal").classList.add("open");
        }
        function closeSensorCfg() {
            document.getElementById("sensor-cfg-modal").classList.remove("open");
        }
        function applyRolePreset(key) {
            const p = ROLE_PRESETS[key];
            if (!p) return;
            document.getElementById("scfg-type").value = String(p.type);
            document.getElementById("scfg-invert").value = String(p.invert);
            document.getElementById("scfg-pull").value = String(p.pull);
            document.getElementById("scfg-debounce").value = String(p.debounce);
        }
        function applyPowerPreset(key) {
            const p = POWER_PRESETS[key];
            if (!p) return;
            document.getElementById("scfg-hb").value = String(p.heartbeat);
            document.getElementById("scfg-lowbat").value = String(p.low_bat);
            document.getElementById("scfg-otamin").value = String(p.ota_min);
            document.getElementById("scfg-batdbg").value = String(p.bat_debug);
        }
        async function scfgSave() {
            if (!scfgMac) return;
            const num = id => Math.max(0, parseInt(document.getElementById(id)?.value || "0", 10) || 0);
            const params = {
                1: {size: "u8", value: num("scfg-type")},
                2: {size: "u8", value: num("scfg-invert")},
                3: {size: "u8", value: num("scfg-pull")},
                4: {size: "u16", value: num("scfg-debounce")},
                5: {size: "u16", value: num("scfg-pulse")},
                16: {size: "u8", value: num("scfg-tx")},
                17: {size: "u16", value: num("scfg-lowbat")},
                18: {size: "u16", value: num("scfg-otamin")},
                24: {size: "u16", value: num("scfg-hb")},
                25: {size: "u16", value: num("scfg-batdbg")},
            };
            const {ok, data} = await postJson(`/api/firmware/sensors/${encodeURIComponent(scfgMac)}/config`, {params});
            if (ok) {
                toast(`Queued config for ${sensorName(scfgMac)}`, "ok");
                openSensorCfg(scfgMac);
            } else {
                toast(data.error || "Failed to save sensor config", "error");
            }
        }
        async function scfgRefresh() {
            if (!scfgMac) return;
            const {ok, data} = await postJson(`/api/firmware/sensors/${encodeURIComponent(scfgMac)}/config/refresh`, {});
            toast(ok ? `Queued config read for ${sensorName(scfgMac)}` : (data.error || "Failed"), ok ? "ok" : "error");
        }
        async function scfgResetAll() {
            if (!scfgMac) return;
            const {ok, data} = await postJson(`/api/firmware/sensors/${encodeURIComponent(scfgMac)}/config`, {reset_all: true});
            if (ok) {
                toast(`Queued reset-to-defaults for ${sensorName(scfgMac)}`, "ok");
                openSensorCfg(scfgMac);
            } else {
                toast(data.error || "Failed", "error");
            }
        }
        async function scfgAction(action) {
            if (!scfgMac) return;
            const {ok, data} = await postJson(`/api/firmware/sensors/${encodeURIComponent(scfgMac)}/action`, {action});
            toast(ok ? `Queued ${action} for ${sensorName(scfgMac)}` : (data.error || "Failed"), ok ? "ok" : "error");
        }
        async function fwCheckCatalog() {
            toast("Checking for firmware updates…", "ok");
            const {ok} = await fwPost("check", {});
            if (ok) {
                toast("Firmware catalog refreshed", "ok");
                renderOtaManager();
            }
        }

        // ===== Unified Explicit Confirmation Modal =====
        async function openOtaConfirm(kind, opts) {
            const req = {kind, ...(opts || {})};
            const {ok, data} = await postJson("/api/firmware/plan", req);
            if (!ok) {
                toast(data.error || "Could not prepare update plan", "error");
                return;
            }
            const plans = data.plans || [];
            if (!plans.length) {
                toast("No devices to update", "error");
                return;
            }
            otaConfirmCtx = {kind, opts: opts || {}, plans};
            closeOtaManager();
            const titleEl = document.getElementById("ota-confirm-title");
            const bodyEl = document.getElementById("ota-confirm-body");
            const actEl = document.getElementById("ota-confirm-actions");
            titleEl.textContent = kind === "sensors"
                ? `⬆️ Confirm Sensor OTA (${plans.length} sensor${plans.length > 1 ? "s" : ""})`
                : kind === "gateways"
                    ? `⬆️ Confirm Rolling Gateway Update (${plans.length})`
                    : kind === "relay" ? "⬆️ Confirm Relay Firmware Update"
                    : "⬆️ Confirm USB Dongle Firmware Update";

            const hasBlockers = plans.some(p => (p.blockers || []).length > 0);
            const allWarnings = [...new Set(plans.flatMap(p => p.warnings || []))];
            const secBadge = (sec) => {
                if (sec === "authenticated") return `<span class="tag border border-emerald-900 bg-emerald-950/30 text-emerald-400">🔒 Authenticated link</span>`;
                if (sec === "plaintext") return `<span class="tag border border-amber-900 bg-amber-950/30 text-amber-300">⚠️ Plaintext link (unauthenticated)</span>`;
                if (sec === "local_usb") return `<span class="tag border border-teal-900 bg-teal-950/30 text-teal-300">🔌 Local USB</span>`;
                return `<span class="tag border border-violet-900 bg-violet-950/30 text-violet-300">🌐 LAN HTTP</span>`;
            };

            const rowsHtml = plans.map(p => {
                const name = kind === "sensors" ? sensorName(p.mac) : dongleName(p.mac);
                const blk = (p.blockers || []).length
                    ? `<div class="mt-1.5 text-[11px] text-rose-300 bg-rose-950/40 border border-rose-900/60 rounded-lg px-2.5 py-1.5">⛔ ${(p.blockers || []).map(esc).join("<br>")}</div>`
                    : "";
                return `<div class="rounded-xl border border-slate-800 bg-slate-950/70 p-3">
                    <div class="flex flex-wrap items-center justify-between gap-2">
                        <div class="min-w-0">
                            <span class="font-semibold text-slate-100">${esc(name)}</span>
                            <span class="font-mono text-[11px] text-teal-500/80 ml-1.5">${esc(p.mac)}</span>
                        </div>
                        <div class="flex items-center gap-1.5 flex-wrap">
                            ${secBadge(p.link_security)}
                            <span class="tag border border-slate-700 text-slate-300">${esc(p.rule_source)}</span>
                        </div>
                    </div>
                    <div class="mt-1.5 text-xs text-slate-400">
                        <span class="font-mono text-slate-300">${esc(p.current_version || "unknown")}</span>
                        <span class="mx-1.5 text-emerald-400">→</span>
                        <span class="font-mono font-semibold text-emerald-400">${esc(p.target_version || "—")}</span>
                        <span class="text-slate-600 ml-2">${esc(p.product)}</span>
                    </div>
                    ${p.summary ? `<div class="mt-1 text-[11px] text-slate-400">${esc(p.summary)}${p.release_url ? ` · <a href="${esc(p.release_url)}" target="_blank" rel="noopener" class="text-teal-400 hover:underline">Release notes</a>` : ""}</div>` : ""}
                    ${p.reason ? `<div class="mt-1 text-[11px] text-sky-300">${esc(p.reason)}</div>` : ""}
                    ${blk}
                </div>`;
            }).join("");

            const warnHtml = allWarnings.length
                ? `<div class="rounded-xl border border-amber-900/60 bg-amber-950/25 px-3 py-2.5 text-amber-200 space-y-1">
                    <div class="font-semibold text-amber-400 text-[11px] uppercase tracking-wide">⚠️ Pre-flight notices</div>
                    <ul class="list-disc ml-4 space-y-0.5 text-[11px]">${allWarnings.map(w => `<li>${esc(w)}</li>`).join("")}</ul>
                </div>`
                : "";

            const howHtml = kind === "sensors"
                ? `<div class="rounded-xl border border-slate-800 bg-slate-900/50 px-3 py-2 text-[11px] text-slate-400">
                    After confirming, updates are persisted in the pending queue and start automatically on each sensor's next heartbeat/wake-up (~2.5 min transfer per sensor; short-press &lt; 1 s if you want it to start right away).
                </div>`
                : kind === "gateways"
                    ? `<div class="rounded-xl border border-slate-800 bg-slate-900/50 px-3 py-2 text-[11px] text-slate-400">
                        Gateways update <b>sequentially (one at a time)</b> so your RF network stays covered. Each gateway must finish and reconnect before the next starts; if any gateway fails, the remaining batch stops automatically.
                    </div>${opts?.auth ? `<div><label class="block text-[10px] uppercase tracking-wide text-slate-500 mb-1">Relay admin password (optional, not stored)</label><input id="ota-confirm-relay-pw" type="password" placeholder="Leave blank to try bridge auth token" class="w-full bg-slate-950 border border-slate-800 text-sm rounded-xl px-3 py-2 focus:outline-none focus:border-teal-500"></div>` : ""}`
                : kind === "relay"
                    ? `<div class="rounded-xl border border-slate-800 bg-slate-900/50 px-3 py-2 text-[11px] text-slate-400">
                        The relay uploads the image, reboots (~1 min), syncs its contact-board radio, and automatically rolls back if it cannot rejoin Wi-Fi.
                    </div>${opts?.auth ? `<div><label class="block text-[10px] uppercase tracking-wide text-slate-500 mb-1">Relay admin password (not stored)</label><input id="ota-confirm-relay-pw" type="password" placeholder="Leave blank to try bridge auth token" class="w-full bg-slate-950 border border-slate-800 text-sm rounded-xl px-3 py-2 focus:outline-none focus:border-teal-500"></div>` : ""}`
                    : (plans[0]?.product === "gateway-contact-v1")
                    ? `<div class="rounded-xl border border-slate-800 bg-slate-900/50 px-3 py-2 text-[11px] text-slate-400">
                        Streams the new CC1310 gateway firmware through the relay (with <code class="text-slate-300">keep=1</code> so startup auto-sync will not overwrite it), preserving paired sensors and MAC.
                    </div>`
                    : `<div class="rounded-xl border border-slate-800 bg-slate-900/50 px-3 py-2 text-[11px] text-slate-400">
                        Automatically backs up the full dongle flash, flashes the new firmware, and restores your paired sensors with no further confirmation needed.
                    </div>`;

            bodyEl.innerHTML = `<div class="space-y-2 max-h-[42vh] overflow-y-auto pr-0.5">${rowsHtml}</div>${warnHtml}${howHtml}`;
            actEl.innerHTML = `<button onclick="closeOtaConfirm()" class="py-2 px-4 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-xl border border-slate-700">Cancel</button>
                <button ${hasBlockers ? "disabled" : ""} onclick="executeOtaConfirm()" class="py-2 px-4 bg-emerald-700 hover:bg-emerald-600 disabled:opacity-40 disabled:cursor-not-allowed text-white text-xs font-semibold rounded-xl">✓ Confirm &amp; Start Update</button>`;
            document.getElementById("ota-confirm-modal").classList.add("open");
        }
        function closeOtaConfirm() {
            document.getElementById("ota-confirm-modal").classList.remove("open");
            otaConfirmCtx = null;
        }
        async function executeOtaConfirm() {
            if (!otaConfirmCtx) return;
            const {kind, opts, plans} = otaConfirmCtx;
            let ok = false;
            if (kind === "dongle") {
                fwDismissed = null;
                ok = (await fwPost("install", {dongle: plans[0].mac, plan_hash: plans[0].plan_hash})).ok;
                if (ok) toast(`Backup & install started on ${dongleName(plans[0].mac)}`, "ok");
            } else if (kind === "relay") {
                fwDismissed = null;
                const password = document.getElementById("ota-confirm-relay-pw")?.value || null;
                ok = (await fwPost("relay", {dongle: plans[0].mac, password, plan_hash: plans[0].plan_hash})).ok;
                if (ok) toast(`Relay update started on ${dongleName(plans[0].mac)}`, "ok");
            } else if (kind === "gateways") {
                fwDismissed = null;
                const password = document.getElementById("ota-confirm-relay-pw")?.value || null;
                const items = (opts.items || []).map((it, idx) => ({
                    kind: it.kind,
                    mac: it.mac,
                    plan_hash: plans[idx]?.plan_hash || null,
                }));
                ok = (await fwPost("gateways/batch", {items, password})).ok;
                if (ok) {
                    otaSelectedGateways.clear();
                    gatewaysFolderOpen = true;
                    toast(`Started rolling update for ${items.length} gateway${items.length > 1 ? "s" : ""}`, "ok");
                }
            } else if (kind === "sensors") {
                const expected_plans = {};
                const sensors = plans.map(p => { expected_plans[p.mac] = p.plan_hash; return p.mac; });
                ok = (await fwPost("sensors", {gateway: opts.gateway || null, sensors, expected_plans, confirmed: true})).ok;
                if (ok) {
                    otaSelectedSensors.clear();
                    toast(`Queued ${sensors.length} sensor${sensors.length > 1 ? "s" : ""} for OTA`, "ok");
                }
            }
            if (ok) {
                closeOtaConfirm();
                renderOtaManager();
            }
        }

        function toggleOtaGatewaySel(key, checked) {
            if (checked) otaSelectedGateways.add(key); else otaSelectedGateways.delete(key);
            renderOtaManager();
        }
        function toggleSelectAllOtaGateways(keys) {
            const allSelected = keys.every(k => otaSelectedGateways.has(k));
            if (allSelected) keys.forEach(k => otaSelectedGateways.delete(k));
            else keys.forEach(k => otaSelectedGateways.add(k));
            renderOtaManager();
        }
        function openSelectedGatewaysConfirm() {
            const items = [...otaSelectedGateways].map(k => {
                const [kind, mac] = k.split(":");
                return {kind, mac};
            }).filter(it => it.kind && it.mac);
            if (!items.length) return;
            const anyRelayAuth = items.some(it => it.kind === "relay" && !!fwData.dongles?.[it.mac]?.relay?.auth);
            if (items.length === 1) {
                const only = items[0];
                openOtaConfirm(only.kind, {mac: only.mac, auth: anyRelayAuth});
            } else {
                openOtaConfirm("gateways", {items, auth: anyRelayAuth});
            }
        }

        // ===== OTA & Firmware Manager Modal =====
        function openOtaManager(tab, prefillMac) {
            otaManagerTab = tab || "updates";
            document.getElementById("ota-manager-modal").classList.add("open");
            renderOtaManager(prefillMac);
        }
        function closeOtaManager() {
            document.getElementById("ota-manager-modal").classList.remove("open");
        }
        function renderOtaManager(prefillMac) {
            const modal = document.getElementById("ota-manager-modal");
            if (!modal || !modal.classList.contains("open")) return;
            const cat = fwData.catalog || {};
            const sum = fwData.summary || {};
            const subEl = document.getElementById("ota-manager-sub");
            const fullSub = `Channel: ${cat.channel || "stable"} · OWS: ${cat.ows_latest || "—"} · Relay: ${cat.relay_latest || "—"} · Checked ${cat.last_checked ? relSeen(cat.last_checked) : "never"}`;
            subEl.textContent = `${cat.channel || "stable"} · OWS ${cat.ows_latest || "—"} · ${cat.last_checked ? relSeen(cat.last_checked) : "never"}`;
            subEl.title = fullSub;

            const tabs = [
                {id: "updates", label: `Updates${sum.total_updates ? ` (${sum.total_updates})` : ""}`},
                {id: "queue", label: `Queue${sum.pending_sensors ? ` (${sum.pending_sensors})` : ""}`},
                {id: "overrides", label: "Overrides"},
                {id: "local", label: `Local (${(cat.local_artifacts || []).length})`},
            ];
            document.getElementById("ota-manager-tabs").innerHTML = tabs.map(t =>
                `<button onclick="otaManagerTab='${t.id}';renderOtaManager()" class="compact-btn shrink-0 h-8 px-2.5 sm:px-3 rounded-lg font-semibold transition ${otaManagerTab === t.id ? "bg-teal-900/50 text-teal-300 border border-teal-700/60" : "bg-slate-900 text-slate-400 hover:text-slate-200 border border-slate-800"}">${t.label}</button>`
            ).join("");

            const body = document.getElementById("ota-manager-body");
            if (otaManagerTab === "updates") {
                const dPlans = Object.values(fwData.plans?.dongles || {}).filter(p => p.status === "update_available");
                const rPlans = Object.values(fwData.plans?.relays || {}).filter(p => p.status === "update_available");
                const sPlans = Object.values(fwData.plans?.sensors || {}).filter(p => p.status === "update_available");
                const activeSet = new Set((fwData.sensor_queue || []).filter(q => ["queued","pending_check_in","updating","cooling_down","verifying"].includes(q.state)).map(q => q.mac));
                const availSensors = sPlans.filter(p => !activeSet.has(p.mac));

                let html = "";
                if (cat.last_error) {
                    html += `<div class="rounded-xl border border-amber-900/60 bg-amber-950/20 px-3 py-2 text-xs text-amber-300">Catalog notice: ${esc(cat.last_error)}</div>`;
                }
                if (!dPlans.length && !rPlans.length && !availSensors.length) {
                    html += `<div class="text-center py-8 text-xs text-slate-500">All identified devices are up to date (or already queued).</div>`;
                }
                if (dPlans.length || rPlans.length) {
                    const allGwPlans = [
                        ...dPlans.map(p => ({kind: "dongle", key: `dongle:${p.mac}`, icon: "🔌", p})),
                        ...rPlans.map(p => ({kind: "relay", key: `relay:${p.mac}`, icon: "🌐", p})),
                    ];
                    const allKeys = allGwPlans.map(x => x.key);
                    const selCount = allGwPlans.filter(x => otaSelectedGateways.has(x.key)).length;
                    const busy = fwBusy();
                    html += `<div class="space-y-2">
                        <div class="flex items-center justify-between gap-2">
                            <div class="text-[10px] uppercase tracking-wide text-slate-500">Gateways &amp; Relays (${allGwPlans.length})</div>
                            <button onclick="toggleSelectAllOtaGateways(${JSON.stringify(allKeys).replace(/"/g, '&quot;')})" class="compact-btn text-xs text-teal-400 hover:underline font-medium">${selCount === allGwPlans.length ? "Clear all" : "Select all"}</button>
                        </div>`
                        + allGwPlans.map(({kind, key, icon, p}) => {
                            const checked = otaSelectedGateways.has(key);
                            const rinfo = kind === "relay" ? fwData.dongles?.[p.mac]?.relay : null;
                            const singleOpts = kind === "relay"
                                ? `{mac:'${esc(p.mac)}',auth:${rinfo?.auth ? 'true' : 'false'}}`
                                : `{mac:'${esc(p.mac)}'}`;
                            return `<label class="flex items-center justify-between gap-2.5 rounded-xl border ${checked ? "border-emerald-800 bg-emerald-950/20" : "border-slate-800 bg-slate-950/60"} px-3 py-2.5 text-xs cursor-pointer">
                                <div class="flex items-center gap-2.5 min-w-0">
                                    <input type="checkbox" ${checked ? "checked" : ""} onchange="toggleOtaGatewaySel('${esc(key)}', this.checked)" class="accent-emerald-500 shrink-0">
                                    <div class="min-w-0">
                                        <div class="font-semibold text-slate-200 truncate">${icon} ${esc(dongleName(p.mac))}</div>
                                        <div class="text-[11px] text-slate-400 truncate">${esc(p.current_version || (kind === "dongle" ? "stock" : "?"))} → <span class="text-emerald-400 font-mono font-semibold">${esc(p.target_version)}</span> <span class="text-slate-600">· ${esc(p.mac)}</span></div>
                                    </div>
                                </div>
                                <button type="button" ${busy ? "disabled" : ""} onclick="event.preventDefault();openOtaConfirm('${kind}',${singleOpts})" class="compact-btn shrink-0 h-8 px-3 bg-emerald-700/90 hover:bg-emerald-600 disabled:opacity-40 text-white font-semibold rounded-lg transition">Update</button>
                            </label>`;
                        }).join("")
                        + (allGwPlans.length > 1
                            ? `<button ${selCount && !busy ? "" : "disabled"} onclick="openSelectedGatewaysConfirm()" class="w-full py-2 px-3 bg-emerald-700 hover:bg-emerald-600 disabled:opacity-40 text-white text-xs font-semibold rounded-xl transition">⬆️ Update selected (${selCount})</button>`
                            : "")
                        + `</div>`;
                }
                if (availSensors.length) {
                    const selCount = availSensors.filter(p => otaSelectedSensors.has(p.mac)).length;
                    html += `<div class="space-y-2">
                        <div class="flex items-center justify-between gap-2">
                            <div class="text-[10px] uppercase tracking-wide text-slate-500">Sensors (${availSensors.length})</div>
                            <button onclick="toggleSelectAllOtaSensors(${JSON.stringify(availSensors.map(p => p.mac)).replace(/"/g, '&quot;')})" class="compact-btn text-xs text-teal-400 hover:underline font-medium">${selCount === availSensors.length ? "Clear all" : "Select all"}</button>
                        </div>`
                        + availSensors.map(p => {
                            const checked = otaSelectedSensors.has(p.mac);
                            return `<label class="flex items-center justify-between gap-2.5 rounded-xl border ${checked ? "border-emerald-800 bg-emerald-950/20" : "border-slate-800 bg-slate-950/60"} px-3 py-2.5 text-xs cursor-pointer">
                                <div class="flex items-center gap-2.5 min-w-0">
                                    <input type="checkbox" ${checked ? "checked" : ""} onchange="toggleOtaSensorSel('${esc(p.mac)}', this.checked)" class="accent-emerald-500 shrink-0">
                                    <div class="min-w-0">
                                        <div class="font-semibold text-slate-200 truncate">${esc(sensorName(p.mac))}</div>
                                        <div class="text-[11px] text-slate-400 truncate">${esc(p.current_version || "?")} → <span class="text-emerald-400 font-mono font-semibold">${esc(p.target_version)}</span> <span class="text-slate-600">· ${esc(p.mac)}</span></div>
                                    </div>
                                </div>
                                <button type="button" onclick="event.preventDefault();openOtaConfirm('sensors',{macs:['${esc(p.mac)}']})" class="compact-btn shrink-0 h-8 px-3 bg-emerald-700/90 hover:bg-emerald-600 text-white font-semibold rounded-lg transition">Update</button>
                            </label>`;
                        }).join("")
                        + (availSensors.length > 1
                            ? `<button ${selCount ? "" : "disabled"} onclick="openOtaConfirm('sensors',{macs:[...otaSelectedSensors]})" class="w-full py-2 px-3 bg-emerald-700 hover:bg-emerald-600 disabled:opacity-40 text-white text-xs font-semibold rounded-xl transition">⬆️ Update selected (${selCount})</button>`
                            : "")
                        + `</div>`;
                }
                body.innerHTML = html;
            } else if (otaManagerTab === "queue") {
                const q = (fwData.sensor_queue || []).filter(i => !sensorDismissed.has(i.id));
                const isActiveState = s => ["queued","pending_check_in","updating","cooling_down"].includes(s);
                const isInProgress = s => isActiveState(s) || s === "verifying";
                const activeCount = q.filter(i => isActiveState(i.state)).length;
                const finishedCount = q.filter(i => !isInProgress(i.state)).length;
                const hist = fwData.history || [];
                body.innerHTML = `<div class="space-y-3">
                    <div class="flex items-center justify-between gap-2">
                        <div class="text-[10px] uppercase tracking-wide text-slate-500">Sensor OTA Queue (${q.length})</div>
                        <div class="flex items-center gap-2">
                            ${finishedCount ? `<button onclick="fwDismissSensor(null)" class="py-1 px-3 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700">Clear finished</button>` : ""}
                            ${activeCount ? `<button onclick="fwCancelSensor(null)" class="py-1 px-3 bg-rose-900/50 hover:bg-rose-800/60 text-rose-200 text-xs font-semibold rounded-lg border border-rose-800">Cancel all active</button>` : ""}
                        </div>
                    </div>
                    ${q.length ? q.map(i => `<div class="flex flex-wrap items-center justify-between gap-2 rounded-xl border border-slate-800 bg-slate-950/60 px-3 py-2 text-xs">
                        <div class="min-w-0">
                            <div class="font-semibold text-slate-200">${esc(sensorName(i.mac))} <span class="font-mono text-slate-500">${esc(i.mac)}</span> · ${esc(i.target_version)}${i.retry_count ? ` <span class="text-amber-400">(retry ${i.retry_count}/4)</span>` : ""}</div>
                            <div class="text-slate-400">${esc(i.state)}${i.total ? ` (${Math.floor(i.done*100/i.total)}%)` : ""}${i.resumed_offset ? ` · resumed @ ${i.resumed_offset}B` : ""} · gw ${esc(dongleName(i.gateway))}${i.message ? ` · ${esc(i.message)}` : ""}</div>
                        </div>
                        ${isActiveState(i.state)
                            ? `<button onclick="fwCancelSensor('${esc(i.mac)}')" class="py-1 px-2.5 bg-slate-800 hover:bg-slate-700 text-slate-300 rounded-lg border border-slate-700">Cancel</button>`
                            : (!isInProgress(i.state) ? `<button onclick="fwDismissSensor(${i.id})" class="py-1 px-2.5 bg-slate-800 hover:bg-slate-700 text-slate-300 rounded-lg border border-slate-700">Dismiss</button>` : "")}
                    </div>`).join("") : `<div class="text-xs text-slate-500 italic">No sensor updates in queue.</div>`}
                    <div class="text-[10px] uppercase tracking-wide text-slate-500 pt-2 border-t border-slate-800">Recent OTA History (${hist.length})</div>
                    ${hist.length ? `<div class="space-y-1.5 max-h-60 overflow-y-auto">${hist.slice(0, 30).map(h => `<div class="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-slate-800/70 bg-slate-950/40 px-3 py-1.5 text-[11px]">
                        <div><span class="font-mono text-teal-400">${esc(h.mac)}</span> · ${esc(h.from_version || "?")} → <b>${esc(h.target_version || "?")}</b> <span class="text-slate-500">(${esc(h.rule_source)})</span>${h.message ? `<div class="text-slate-500">${esc(h.message)}</div>` : ""}</div>
                        <div class="text-right"><span class="tag border border-slate-700 ${h.outcome === "verified" || h.outcome === "done" ? "text-emerald-400" : "text-amber-400"}">${esc(h.outcome)}</span> <span class="text-slate-600 ml-1">${relSeen(h.time)}</span></div>
                    </div>`).join("")}</div>` : `<div class="text-xs text-slate-500 italic">No OTA history yet.</div>`}
                </div>`;
            } else if (otaManagerTab === "overrides") {
                const ovr = fwData.overrides || {devices: {}, rules: []};
                const devEntries = Object.entries(ovr.devices || {});
                const rules = ovr.rules || [];
                const locals = fwData.catalog?.local_artifacts || [];
                const allVersions = [...new Set([...(fwData.catalog?.ows_versions || []), ...(fwData.catalog?.relay_versions || [])])];
                body.innerHTML = `<div class="space-y-4 text-xs">
                    <div class="rounded-xl border border-slate-800 bg-slate-950/60 p-3 space-y-2">
                        <div class="font-semibold text-slate-200">Add / Edit Device Override (by MAC)</div>
                        <div class="grid grid-cols-1 sm:grid-cols-2 gap-2">
                            <input id="ovr-mac" value="${esc(prefillMac || "")}" placeholder="Device MAC (e.g. 777B42DF)" class="bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2 font-mono">
                            <select id="ovr-mode" onchange="toggleOvrMode()" class="bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2">
                                <option value="version">Pin catalog version</option>
                                <option value="local">Use custom local firmware</option>
                                <option value="hold">Hold (suppress updates)</option>
                                <option value="channel">Override channel (prerelease)</option>
                            </select>
                            <input id="ovr-target" list="ovr-ver-list" placeholder="Target version (e.g. v0.2.8)" class="bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2 font-mono">
                            <datalist id="ovr-ver-list">${allVersions.map(v => `<option value="${esc(v)}">`).join("")}</datalist>
                            <select id="ovr-local" class="hidden bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2">${locals.length ? locals.map(a => `<option value="${esc(a.id)}">${esc(a.id)} (${esc(a.product)} ${esc(a.version)})</option>`).join("") : `<option value="">No local artifacts uploaded</option>`}</select>
                            <input id="ovr-note" placeholder="Reason / note (optional)" class="bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2 sm:col-span-2">
                        </div>
                        <button onclick="saveDeviceOverride()" class="py-1.5 px-4 bg-teal-600 hover:bg-teal-500 text-white font-semibold rounded-lg">Save device override</button>
                    </div>
                    <div class="space-y-1.5">
                        <div class="text-[10px] uppercase tracking-wide text-slate-500">Active Device Overrides (${devEntries.length})</div>
                        ${devEntries.length ? devEntries.map(([mac, d]) => `<div class="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/50 px-3 py-2">
                            <div><span class="font-mono text-teal-400">${esc(mac)}</span> · ${d.hold ? "<b>HOLD</b>" : d.local_artifact ? `local: <b>${esc(d.local_artifact)}</b>` : d.target_version ? `version: <b>${esc(d.target_version)}</b>` : `channel: <b>${esc(d.channel || "stable")}</b>`}${d.note ? ` <span class="text-slate-500">— ${esc(d.note)}</span>` : ""}</div>
                            <button onclick="deleteDeviceOverride('${esc(mac)}')" class="py-1 px-2.5 bg-slate-800 hover:bg-rose-900/60 text-rose-300 rounded-lg border border-slate-700">Remove</button>
                        </div>`).join("") : `<div class="text-slate-500 italic">None configured.</div>`}
                    </div>
                    <div class="rounded-xl border border-slate-800 bg-slate-950/60 p-3 space-y-2">
                        <div class="font-semibold text-slate-200">Add Version Rule (Product + From Version)</div>
                        <div class="grid grid-cols-1 sm:grid-cols-2 gap-2">
                            <input id="rule-id" placeholder="Rule ID (e.g. fix-motion-026)" class="bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2 font-mono">
                            <input id="rule-product" placeholder="Product (e.g. sensor-motion-v1 or sensor-*)" class="bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2 font-mono">
                            <input id="rule-from" placeholder="From version (e.g. <0.2.8, ==0.2.6, unknown)" class="bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2 font-mono">
                            <select id="rule-action" class="bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2">
                                <option value="target">target (redirect to version/artifact)</option>
                                <option value="block">block (prevent upgrade)</option>
                                <option value="annotate">annotate (warning / min gateway)</option>
                            </select>
                            <input id="rule-target" placeholder="Target version (optional)" class="bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2 font-mono">
                            <input id="rule-local" placeholder="Or local artifact ID (optional)" class="bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2 font-mono">
                            <input id="rule-reason" placeholder="Reason shown to user (optional)" class="bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2 sm:col-span-2">
                        </div>
                        <button onclick="saveLocalRule()" class="py-1.5 px-4 bg-teal-600 hover:bg-teal-500 text-white font-semibold rounded-lg">Save version rule</button>
                    </div>
                    <div class="space-y-1.5">
                        <div class="text-[10px] uppercase tracking-wide text-slate-500">Active Local Version Rules (${rules.length})</div>
                        ${rules.length ? rules.map(r => `<div class="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/50 px-3 py-2">
                            <div><b>${esc(r.id)}</b> · <span class="font-mono text-slate-300">${esc(r.product)}</span> (${esc(r.from_version || "*")}) → <b>${esc(r.action)}</b> ${esc(r.local_artifact || r.target_version || "")}${r.reason ? ` <span class="text-slate-500">— ${esc(r.reason)}</span>` : ""}</div>
                            <button onclick="deleteLocalRule('${esc(r.id)}')" class="py-1 px-2.5 bg-slate-800 hover:bg-rose-900/60 text-rose-300 rounded-lg border border-slate-700">Remove</button>
                        </div>`).join("") : `<div class="text-slate-500 italic">None configured.</div>`}
                    </div>
                </div>`;
            } else if (otaManagerTab === "local") {
                const locals = fwData.catalog?.local_artifacts || [];
                body.innerHTML = `<div class="space-y-4 text-xs">
                    <div class="rounded-xl border border-slate-800 bg-slate-950/60 p-3 space-y-2.5">
                        <div class="font-semibold text-slate-200">Upload Custom / Hotfix Firmware</div>
                        <p class="text-[11px] text-slate-500">Sensor firmware requires both Slot A and Slot B <code>.img</code> files (OWSI header, board ID, version, and CRC-32 are validated automatically).</p>
                        <div class="grid grid-cols-1 sm:grid-cols-2 gap-2">
                            <input id="loc-id" placeholder="Artifact ID (e.g. contact-hotfix-029)" class="bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2 font-mono">
                            <select id="loc-product" onchange="toggleLocalUploadFields()" class="bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2">
                                <option value="sensor-contact-v1">sensor-contact-v1 (Slot A + B)</option>
                                <option value="sensor-motion-v1">sensor-motion-v1 (Slot A + B)</option>
                                <option value="sensor-leak-v2">sensor-leak-v2 (Slot A + B)</option>
                                <option value="sensor-climate-v2">sensor-climate-v2 (Slot A + B)</option>
                                <option value="sensor-launchpad">sensor-launchpad (Slot A + B)</option>
                                <option value="gateway-dongle">gateway-dongle (.bin)</option>
                                <option value="relay-esp32s3-ota">relay-esp32s3-ota (.bin)</option>
                                <option value="relay-esp32-ota">relay-esp32-ota (.bin)</option>
                                <option value="relay-esp8266">relay-esp8266 (.bin)</option>
                            </select>
                            <input id="loc-note" placeholder="Note (optional)" class="bg-slate-900 border border-slate-800 rounded-lg px-2.5 py-2 sm:col-span-2">
                            <div><label class="block text-[10px] uppercase text-slate-500 mb-1" id="loc-f1-lbl">Slot A .img</label><input id="loc-f1" type="file" class="w-full text-[11px] text-slate-300"></div>
                            <div id="loc-f2-wrap"><label class="block text-[10px] uppercase text-slate-500 mb-1">Slot B .img</label><input id="loc-f2" type="file" class="w-full text-[11px] text-slate-300"></div>
                        </div>
                        <button onclick="uploadLocalArtifact()" class="py-1.5 px-4 bg-emerald-700 hover:bg-emerald-600 text-white font-semibold rounded-lg">Validate &amp; Upload</button>
                    </div>
                    <div class="space-y-1.5">
                        <div class="text-[10px] uppercase tracking-wide text-slate-500">Stored Local Firmware (${locals.length})</div>
                        ${locals.length ? locals.map(a => `<div class="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/50 px-3 py-2">
                            <div><b>${esc(a.id)}</b> · <span class="font-mono text-emerald-400">${esc(a.version)}</span> · <span class="font-mono text-slate-400">${esc(a.product)}</span>${a.note ? ` <span class="text-slate-500">— ${esc(a.note)}</span>` : ""}</div>
                            <button onclick="deleteLocalArtifact('${esc(a.id)}')" class="py-1 px-2.5 bg-slate-800 hover:bg-rose-900/60 text-rose-300 rounded-lg border border-slate-700">Delete</button>
                        </div>`).join("") : `<div class="text-slate-500 italic">No custom local firmware uploaded yet.</div>`}
                    </div>
                </div>`;
            }
        }
        function toggleOtaSensorSel(mac, checked) {
            if (checked) otaSelectedSensors.add(mac); else otaSelectedSensors.delete(mac);
            renderOtaManager();
        }
        function toggleSelectAllOtaSensors(macs) {
            const allSelected = macs.every(m => otaSelectedSensors.has(m));
            if (allSelected) macs.forEach(m => otaSelectedSensors.delete(m));
            else macs.forEach(m => otaSelectedSensors.add(m));
            renderOtaManager();
        }
        function toggleOvrMode() {
            const mode = document.getElementById("ovr-mode")?.value;
            document.getElementById("ovr-target")?.classList.toggle("hidden", mode !== "version");
            document.getElementById("ovr-local")?.classList.toggle("hidden", mode !== "local");
        }
        function toggleLocalUploadFields() {
            const prod = document.getElementById("loc-product")?.value || "";
            const isSensor = prod.startsWith("sensor-");
            const lbl = document.getElementById("loc-f1-lbl");
            if (lbl) lbl.textContent = isSensor ? "Slot A .img" : "Firmware .bin";
            document.getElementById("loc-f2-wrap")?.classList.toggle("hidden", !isSensor);
        }
        async function saveDeviceOverride() {
            const mac = document.getElementById("ovr-mac")?.value.trim().toUpperCase();
            const mode = document.getElementById("ovr-mode")?.value;
            const note = document.getElementById("ovr-note")?.value.trim() || null;
            if (!mac) { toast("MAC is required", "error"); return; }
            const payload = {mac, note, hold: mode === "hold"};
            if (mode === "version") payload.target_version = document.getElementById("ovr-target")?.value.trim() || null;
            if (mode === "local") payload.local_artifact = document.getElementById("ovr-local")?.value || null;
            if (mode === "channel") payload.channel = "prerelease";
            if ((await fwPost("overrides/device", payload)).ok) {
                toast(`Saved override for ${mac}`, "ok");
                renderOtaManager();
            }
        }
        async function deleteDeviceOverride(mac) {
            if ((await fwDelete(`overrides/device/${encodeURIComponent(mac)}`)).ok) {
                toast(`Removed override for ${mac}`, "ok");
                renderOtaManager();
            }
        }
        async function saveLocalRule() {
            const id = document.getElementById("rule-id")?.value.trim();
            const product = document.getElementById("rule-product")?.value.trim();
            const from_version = document.getElementById("rule-from")?.value.trim() || null;
            const action = document.getElementById("rule-action")?.value;
            const target_version = document.getElementById("rule-target")?.value.trim() || null;
            const local_artifact = document.getElementById("rule-local")?.value.trim() || null;
            const reason = document.getElementById("rule-reason")?.value.trim() || null;
            if (!id || !product) { toast("Rule ID and product are required", "error"); return; }
            if ((await fwPost("overrides/rule", {id, product, from_version, action, target_version, local_artifact, reason})).ok) {
                toast(`Saved rule ${id}`, "ok");
                renderOtaManager();
            }
        }
        async function deleteLocalRule(id) {
            if ((await fwDelete(`overrides/rule/${encodeURIComponent(id)}`)).ok) {
                toast(`Removed rule ${id}`, "ok");
                renderOtaManager();
            }
        }
        function fileToBase64(file) {
            return new Promise((resolve, reject) => {
                const reader = new FileReader();
                reader.onload = () => {
                    const bytes = new Uint8Array(reader.result);
                    let bin = "";
                    for (let i = 0; i < bytes.length; i += 0x8000) {
                        bin += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
                    }
                    resolve(btoa(bin));
                };
                reader.onerror = reject;
                reader.readAsArrayBuffer(file);
            });
        }
        async function uploadLocalArtifact() {
            const id = document.getElementById("loc-id")?.value.trim();
            const product = document.getElementById("loc-product")?.value;
            const note = document.getElementById("loc-note")?.value.trim() || null;
            const f1 = document.getElementById("loc-f1")?.files?.[0];
            const f2 = document.getElementById("loc-f2")?.files?.[0];
            if (!id || !f1) { toast("Artifact ID and firmware file are required", "error"); return; }
            if (product.startsWith("sensor-") && !f2) { toast("Both Slot A and Slot B .img files are required", "error"); return; }
            const files = [{filename: f1.name, data_b64: await fileToBase64(f1)}];
            if (product.startsWith("sensor-") && f2) files.push({filename: f2.name, data_b64: await fileToBase64(f2)});
            if ((await fwPost("local", {id, product, note, files})).ok) {
                toast(`Uploaded & validated ${id}`, "ok");
                renderOtaManager();
            }
        }
        async function deleteLocalArtifact(id) {
            if ((await fwDelete(`local/${encodeURIComponent(id)}`)).ok) {
                toast(`Deleted ${id}`, "ok");
                renderOtaManager();
            }
        }

        function updatesBanner() {
            const s = fwData.summary || {};
            const total = s.total_updates || 0;
            const pending = s.pending_sensors || 0;
            if (!total && !pending) return "";
            const parts = [];
            if (s.dongles) parts.push(`${s.dongles} dongle${s.dongles > 1 ? "s" : ""}`);
            if (s.relays) parts.push(`${s.relays} relay${s.relays > 1 ? "s" : ""}`);
            if (s.sensors) parts.push(`${s.sensors} sensor${s.sensors > 1 ? "s" : ""}`);
            return `<div class="bg-slate-900 rounded-2xl border border-emerald-900/70 shadow-lg px-4 sm:px-5 py-3 flex flex-wrap items-center justify-between gap-3">
                <div class="text-xs min-w-0">
                    ${total ? `<span class="font-bold text-emerald-400">⬆️ ${total} firmware update${total > 1 ? "s" : ""} available</span> <span class="text-slate-400">(${parts.join(", ")})</span>` : ""}
                    ${total && pending ? `<span class="text-slate-600 mx-1.5">·</span>` : ""}
                    ${pending ? `<span class="font-semibold text-sky-300">⏳ ${pending} sensor OTA${pending > 1 ? "s" : ""} pending / active</span>` : ""}
                </div>
                <div class="flex items-center gap-2 shrink-0">
                    <button onclick="fwCheckCatalog()" class="py-1.5 px-3 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700 transition">↻ Check</button>
                    <button onclick="openOtaManager('${pending && !total ? "queue" : "updates"}')" class="py-1.5 px-3.5 bg-emerald-700 hover:bg-emerald-600 text-white text-xs font-semibold rounded-lg transition">Manage updates</button>
                </div>
            </div>`;
        }

        async function fwCancelGatewayBatch() {
            const {ok, data} = await fwPost("gateways/batch/cancel");
            if (!ok) { toast(data?.error || "Cancel failed", "error"); return; }
            toast("Remaining gateway updates cancelled (active gateway will finish safely)", "ok");
        }
        async function fwDismissGatewayBatch() {
            await fwPost("gateways/batch/dismiss");
        }
        function fwGatewayBatchCard() {
            const b = fwData.gateway_batch;
            if (!b || !(b.items || []).length) return "";
            const total = b.items.length;
            const done = b.items.filter(i => i.status === "done").length;
            const failed = b.items.filter(i => i.status === "failed").length;
            const pill = (st) => {
                if (st === "done") return `<span class="tag border border-emerald-900 bg-emerald-950/30 text-emerald-400">✓ done</span>`;
                if (st === "running") return `<span class="tag border border-sky-800 bg-sky-950/40 text-sky-300">🔄 updating</span>`;
                if (st === "settling") return `<span class="tag border border-teal-800 bg-teal-950/40 text-teal-300">⏳ reconnecting</span>`;
                if (st === "failed") return `<span class="tag border border-rose-900 bg-rose-950/40 text-rose-300">✕ failed</span>`;
                if (st === "skipped") return `<span class="tag border border-amber-900 bg-amber-950/30 text-amber-300">⏭ skipped</span>`;
                if (st === "cancelled") return `<span class="tag border border-slate-700 bg-slate-800 text-slate-400">cancelled</span>`;
                return `<span class="tag border border-slate-800 bg-slate-900 text-slate-400">queued</span>`;
            };
            const rows = b.items.map(it => `<div class="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-slate-800/80 bg-slate-950/50 px-3 py-1.5 text-xs">
                <div class="min-w-0">
                    <span class="font-semibold text-slate-200">${it.kind === "relay" ? "🌐" : "🔌"} ${esc(dongleName(it.mac))}</span>
                    <span class="font-mono text-[11px] text-slate-500 ml-1">${esc(it.mac)}</span>
                    ${it.message ? `<div class="text-[11px] text-slate-400 mt-0.5 break-words">${esc(it.message)}</div>` : ""}
                </div>
                ${pill(it.status)}
            </div>`).join("");
            const actionBtn = b.active
                ? `<button onclick="fwCancelGatewayBatch()" class="compact-btn py-1.5 px-3 bg-rose-950/50 hover:bg-rose-900/60 text-rose-200 text-xs font-semibold rounded-lg border border-rose-800/70 transition">Cancel remaining</button>`
                : `<button onclick="fwDismissGatewayBatch()" class="compact-btn py-1.5 px-3 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700 transition">Dismiss</button>`;
            const heading = b.active
                ? `🔄 Rolling gateway update (${done}/${total} done)`
                : failed
                    ? `⚠️ Rolling gateway update stopped (${done}/${total} done, ${failed} failed)`
                    : `✅ Rolling gateway update finished (${done}/${total})`;
            return `<div class="bg-slate-900 rounded-2xl border ${failed ? "border-rose-900/80" : "border-teal-900/80"} shadow-xl px-4 sm:px-5 py-3.5 mb-3">
                <div class="flex items-center justify-between gap-2 mb-2.5">
                    <div class="font-bold text-sm ${failed ? "text-rose-300" : "text-teal-300"}">${heading}</div>
                    ${actionBtn}
                </div>
                <div class="space-y-1.5">${rows}</div>
            </div>`;
        }

        // ===== Firmware job cards =====
        // Gateway progress is shown directly under each gateway in the Gateways section;
        // only fall back to a top card if the gateway is temporarily offline/rebooting
        // and not currently listed in donglesData.dongles.
        function fwJobCard() {
            const j = fwData.job;
            if (!j || j.id === fwDismissed || j.step === "cancelled") return "";
            if (dongleByMac(j.dongle)) return "";
            const pct = j.total ? Math.floor(j.done * 100 / j.total) : null;
            const bar = pct === null ? "" : `<div class="w-full bg-slate-800 rounded-full h-2 mt-2"><div class="bg-emerald-500 h-2 rounded-full transition-all" style="width:${pct}%"></div></div>`;
            const what = j.kind === "restore" ? "Restoring stock firmware"
                : j.kind === "relay" ? `Updating relay firmware to ${esc(j.target || fwData.release)}`
                : `Installing OpenWyzeSense ${esc(j.target || fwData.release)}`;
            let body = "", buttons = "";
            const dismiss = `<button onclick="fwDismissJob(${j.id})" class="py-1.5 px-4 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700">Dismiss</button>`;
            switch (j.step) {
                case "download": body = "Downloading and checking the firmware…"; break;
                case "backup": body = `Backing up the whole chip. The dongle is offline meanwhile.${pct !== null ? ` ${pct}%` : ""}`; break;
                case "review": {
                    const c = j.carried || {sensors: []};
                    const repair = j.dropped.filter(x => x.mac);
                    body = `Backed up (it was running <b>${esc(j.current)}</b>; saved as ${esc(j.backup)}).<br>
                        <span class="text-emerald-400">${c.sensors.length} sensor${c.sensors.length !== 1 ? "s" : ""} carry over</span>${c.sensors.length ? ": " + c.sensors.map(esc).join(", ") : ""}${c.network ? "" : " · <span class=\"text-amber-400\">no network identity found</span>"}.
                        ${j.dropped.length ? `<div class="mt-2 text-amber-400">Not carried over${repair.length ? ` (pair ${repair.map(x => esc(x.mac)).join(", ")} again afterwards)` : ""}:<ul class="list-disc ml-5">${j.dropped.map(x => `<li>${esc(x.what)}: ${esc(x.why)}</li>`).join("")}</ul></div>` : ""}`;
                    buttons = `<button onclick="fwConfirm()" class="py-1.5 px-4 bg-emerald-700 hover:bg-emerald-600 text-white text-xs font-semibold rounded-lg">Install now</button>
                        <button onclick="fwCancel()" class="py-1.5 px-4 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700">Cancel</button>`;
                    break;
                }
                case "flash": body = j.kind === "relay"
                    ? `Uploading to the relay (it was running ${esc(j.current)}).${pct !== null ? ` ${pct}%` : ""}`
                    : `Writing (${esc(j.phase || "starting")}). Don't unplug the dongle.${pct !== null ? ` ${pct}%` : ""}`; break;
                case "restart": body = "The relay is restarting into the new firmware and updating its radio; it reconnects in about a minute."; break;
                case "replug": body = '<span class="text-amber-400 font-semibold">Written and verified. Unplug the dongle and plug it back in.</span>'; break;
                case "done": body = `<span class="text-emerald-400">Done.</span> ${j.kind === "relay" ? `The relay runs ${esc(j.current)}.` : j.kind === "restore" ? "The dongle runs stock firmware again; sensors paired since the backup need pairing again." : "The dongle runs OpenWyzeSense; its features stay off until turned on in the openwyzesense config section."}
                        ${j.dropped.filter(x => x.mac).length ? `<span class="text-amber-400">Pair ${j.dropped.filter(x => x.mac).map(x => esc(x.mac)).join(", ")} again.</span>` : ""}`;
                    buttons = dismiss; break;
                case "failed": body = `<span class="text-rose-400">Failed: ${esc(j.message)}</span>`; buttons = dismiss; break;
            }
            return `<div class="bg-slate-900 rounded-2xl border border-emerald-900 shadow-xl px-5 py-4 mb-4">
                <div class="font-bold text-sm text-emerald-400 break-words">🔧 ${what} · dongle ${esc(dongleName(j.dongle))}</div>
                <div class="text-xs text-slate-400 mt-1 break-words">${body}</div>${bar}
                ${buttons ? `<div class="flex flex-wrap gap-2 mt-3">${buttons}</div>` : ""}
            </div>`;
        }

        // ===== Load / render =====
        function updateHeader() {
            const dot = document.getElementById("status-dot"), txt = document.getElementById("status-text");
            const badge = document.getElementById("header-badge");
            const n = (donglesData.dongles || []).filter(d => d.online !== false).length;
            if (n > 0) {
                dot.className = "w-2 h-2 rounded-full bg-teal-400";
                txt.innerHTML = `${n} <span class="hidden sm:inline">dongle${n > 1 ? "s" : ""} </span>online`;
                badge.className = "inline-flex items-center space-x-1.5 sm:space-x-2 h-8 bg-teal-900/20 border border-teal-800/30 px-2.5 sm:px-3 rounded-full text-xs font-semibold leading-none text-teal-400";
            } else {
                dot.className = "w-2 h-2 rounded-full bg-rose-500 animate-pulse";
                txt.innerText = "No dongles";
                badge.className = "inline-flex items-center space-x-1.5 sm:space-x-2 h-8 bg-slate-800 border border-transparent px-2.5 sm:px-3 rounded-full text-xs font-semibold leading-none text-slate-400";
            }
            const ub = document.getElementById("updates-btn"), ut = document.getElementById("updates-btn-text");
            const sum = fwData.summary || {};
            if (ub && ut) {
                if (sum.pending_sensors) {
                    ut.innerText = `${sum.pending_sensors}`;
                    ub.title = `OTA (${sum.pending_sensors} active)`;
                    ub.className = "inline-flex items-center gap-1 h-8 bg-sky-950/60 hover:bg-sky-900/60 border border-sky-700/60 px-2.5 sm:px-3 rounded-full text-xs font-semibold leading-none text-sky-300 transition";
                } else if (sum.total_updates) {
                    ut.innerText = `${sum.total_updates}`;
                    ub.title = `${sum.total_updates} firmware update${sum.total_updates === 1 ? "" : "s"} available`;
                    ub.className = "inline-flex items-center gap-1 h-8 bg-emerald-950/60 hover:bg-emerald-900/60 border border-emerald-700/60 px-2.5 sm:px-3 rounded-full text-xs font-semibold leading-none text-emerald-300 transition";
                } else {
                    ut.innerText = "OTA";
                    ub.title = "Firmware & OTA Manager";
                    ub.className = "inline-flex items-center gap-1.5 h-8 bg-slate-800 hover:bg-slate-700 border border-slate-700 px-2.5 sm:px-3 rounded-full text-xs font-semibold leading-none text-slate-300 transition";
                }
            }
        }

        // ===== Secured Link Banner & First-Run Setup Modal (#77, #93, #94) =====
        let seclinkPrompted = false;
        function securityBanner() {
            const sec = roamingData.status?.security;
            if (!sec) return "";
            if (sec.state === "invalid_config") {
                return `<div class="bg-rose-950/40 rounded-2xl border border-rose-800/80 shadow-xl px-5 py-4 mb-4">
                    <div class="font-bold text-sm text-rose-300">🚨 Invalid Secured Link Network Key (${esc(sec.source)})</div>
                    <div class="text-xs text-rose-200/90 mt-1 break-words">${esc(sec.error || "Invalid key format")}. No network key was pushed to gateways; fix <code>openwyzesense.network_key</code> / <code>OWS_NETWORK_KEY</code> and restart.</div>
                </div>`;
            }
            if (sec.state === "fingerprint_mismatch") {
                return `<div class="bg-rose-950/40 rounded-2xl border border-rose-800/80 shadow-xl px-5 py-4 mb-4">
                    <div class="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-3">
                        <div class="min-w-0">
                            <div class="font-bold text-sm text-rose-300">🚨 Secured Link Network Key Changed — Not Pushed</div>
                            <div class="text-xs text-rose-200/90 mt-1 break-words">${esc(sec.error || "Key fingerprint mismatch.")}</div>
                            <div class="text-[11px] font-mono text-rose-300/80 mt-1">Expected: ${esc(sec.expected_fingerprint || "none")} · Current: ${esc(sec.current_fingerprint || "none")}</div>
                        </div>
                        <button onclick="confirmSecLinkOverwrite()" class="shrink-0 py-2 px-4 bg-rose-700 hover:bg-rose-600 text-white text-xs font-semibold rounded-xl transition">Confirm &amp; Overwrite Key</button>
                    </div>
                </div>`;
            }
            if (sec.state === "unconfigured" && sec.needs_setup) {
                return `<div class="bg-teal-950/30 rounded-2xl border border-teal-800/70 shadow-xl px-5 py-3.5 mb-4 flex flex-wrap items-center justify-between gap-3">
                    <div class="text-xs text-teal-200">🔒 <strong>Secured Link</strong> is not configured yet. Set a network key to enable AES-CCM authentication for OpenWyzeSense sensors.</div>
                    <div class="flex items-center gap-2 shrink-0">
                        <button onclick="skipSecLinkSetup()" class="py-1.5 px-3 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700">Skip</button>
                        <button onclick="openSecLinkModal()" class="py-1.5 px-3.5 bg-teal-600 hover:bg-teal-500 text-white text-xs font-semibold rounded-lg">Set Up Network Key…</button>
                    </div>
                </div>`;
            }
            if (sec.state === "active") {
                const allSensors = [
                    ...(donglesData.dongles || []).flatMap(d => d.sensors || []),
                    ...(donglesData.unassociated_sensors || []),
                ];
                const enrolling = new Set(fwData.enrolling_secured || []);
                const unsecured = allSensors.filter(s => s.ows_info && !s.ows_info.secured && !enrolling.has(s.mac));
                if (unsecured.length > 0) {
                    return `<div class="bg-emerald-950/20 rounded-2xl border border-emerald-900/60 shadow-xl px-5 py-3 mb-4 flex flex-wrap items-center justify-between gap-3">
                        <div class="text-xs text-emerald-200">🔒 <strong>${unsecured.length}</strong> OpenWyzeSense sensor${unsecured.length > 1 ? "s are" : " is"} not yet enrolled in Secured Link. Enroll remotely over the air on next check-in (no button press needed).</div>
                        <button onclick="enrollSecured(null)" class="shrink-0 py-1.5 px-3.5 bg-emerald-700 hover:bg-emerald-600 text-white text-xs font-semibold rounded-lg">🔒 Enroll All Unsecured (${unsecured.length})</button>
                    </div>`;
                }
            }
            return "";
        }
        async function migrateRoamingSensors(gateway, mac) {
            const msg = mac
                ? `Remotely migrate ${sensorName(mac)} to the primary Roaming network on its next check-in?`
                : `Remotely migrate all OpenWyzeSense sensors on ${dongleName(gateway)} to the primary Roaming network on their next check-in? (Sensors automatically roll back if they cannot reach the primary network.)`;
            if (!confirm(msg)) return;
            const body = {};
            if (gateway) body.gateway = gateway;
            if (mac) body.mac = mac;
            const r = await fetch(`${API}/api/roaming/migrate-sensors`, {
                method: "POST",
                headers: {"Content-Type": "application/json"},
                body: JSON.stringify(body),
            });
            const data = await r.json().catch(() => ({}));
            if (!r.ok) { toast(data.error || "Failed to queue migration", "error"); return; }
            toast(`Queued Roaming migration for ${data.queued || 0} sensor(s) → ${data.target_network || "primary network"}`, "ok");
            await loadDongles();
        }
        async function enrollSecured(mac) {
            const msg = mac
                ? `Remotely enroll ${sensorName(mac)} into Secured Link on its next check-in?`
                : `Remotely enroll all unsecured OpenWyzeSense sensors into Secured Link on their next check-in?`;
            if (!confirm(msg)) return;
            const r = await fetch(`${API}/api/roaming/enroll-secured`, {
                method: "POST",
                headers: {"Content-Type": "application/json"},
                body: JSON.stringify(mac ? {mac} : {}),
            });
            const data = await r.json().catch(() => ({}));
            if (!r.ok) { toast(data.error || "Failed to queue enrollment", "error"); return; }
            toast(mac ? `Queued Secured Link enrollment for ${sensorName(mac)}` : `Queued Secured Link enrollment for ${data.queued || 0} sensor(s)`, "ok");
            await loadDongles();
        }
        async function confirmSecLinkOverwrite() {
            if (!confirm("Overwrite the stored Secured Link key fingerprint and push the new key? Existing secured sensors will be cut off until re-paired.")) return;
            const r = await fetch(`${API}/api/roaming/network-key`, {
                method: "POST",
                headers: {"Content-Type": "application/json"},
                body: JSON.stringify({confirm_overwrite: true}),
            });
            const data = await r.json().catch(() => ({}));
            if (!r.ok) { toast(data.error || "Failed to confirm key overwrite", "error"); return; }
            toast("Network key confirmed and pushed to gateways", "ok");
            await loadDongles();
        }
        async function skipSecLinkSetup() {
            seclinkPrompted = true;
            closeModal();
            await fetch(`${API}/api/roaming/network-key`, {
                method: "POST",
                headers: {"Content-Type": "application/json"},
                body: JSON.stringify({skip: true}),
            });
            await loadDongles();
        }
        function openModal(title, html) {
            const titleEl = document.getElementById("generic-modal-title");
            const bodyEl = document.getElementById("generic-modal-body");
            const modalEl = document.getElementById("generic-modal");
            if (titleEl) titleEl.textContent = title || "";
            if (bodyEl) bodyEl.innerHTML = html || "";
            if (modalEl) modalEl.classList.add("open");
        }
        function closeModal() {
            document.getElementById("generic-modal")?.classList.remove("open");
        }
        function openSecLinkModal() {
            seclinkPrompted = true;
            const html = `<div class="space-y-4 text-xs text-slate-300">
                <p>OpenWyzeSense gateways use a 16-byte network key (<code>K_net</code>) to authenticate sensors with AES-CCM. It is stored in <code>state/network_key</code> (mode <code>0600</code>) and hot-applied immediately.</p>
                <div class="rounded-xl border border-slate-800 bg-slate-950/60 p-3 space-y-2">
                    <div class="font-semibold text-teal-300">Option 1: Derive from Passphrase (Recommended)</div>
                    <div class="text-[11px] text-slate-400">Deterministic PBKDF2-HMAC-SHA256: entering the same passphrase after a reinstall recovers the exact same key without re-pairing sensors.</div>
                    <input id="seclink-pass" type="password" placeholder="Enter a memorable passphrase" class="w-full bg-slate-900 border border-slate-700 rounded-lg px-3 py-2 text-xs text-slate-100">
                    <button onclick="submitSecLinkPassphrase()" class="w-full py-2 px-4 bg-teal-600 hover:bg-teal-500 text-white text-xs font-semibold rounded-lg">Derive &amp; Apply Key</button>
                </div>
                <div class="rounded-xl border border-slate-800 bg-slate-950/60 p-3 space-y-2">
                    <div class="font-semibold text-slate-200">Option 2: Generate Random Key</div>
                    <div class="text-[11px] text-slate-400">Generates 16 cryptographically random bytes and displays the hex key once so you can back it up.</div>
                    <button onclick="submitSecLinkRandom()" class="w-full py-2 px-4 bg-slate-800 hover:bg-slate-700 text-slate-200 text-xs font-semibold rounded-lg border border-slate-700">Generate Random Key</button>
                </div>
                <div id="seclink-result"></div>
                <div class="flex justify-end gap-2 pt-2 border-t border-slate-800">
                    <button onclick="skipSecLinkSetup()" class="py-1.5 px-3 bg-slate-800 hover:bg-slate-700 text-slate-400 text-xs font-semibold rounded-lg">Skip for now</button>
                    <button onclick="closeModal()" class="py-1.5 px-3 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg">Close</button>
                </div>
            </div>`;
            openModal("🔒 Set Up Secured Link Network Key", html);
        }
        async function submitSecLinkPassphrase() {
            const pass = document.getElementById("seclink-pass")?.value || "";
            if (!pass) { toast("Please enter a passphrase", "error"); return; }
            const r = await fetch(`${API}/api/roaming/network-key`, {
                method: "POST",
                headers: {"Content-Type": "application/json"},
                body: JSON.stringify({passphrase: pass}),
            });
            const data = await r.json().catch(() => ({}));
            if (!r.ok) { toast(data.error || "Failed to set key", "error"); return; }
            toast(`Secured Link enabled (pushed to ${data.gateways_pushed || 0} gateway(s))`, "ok");
            closeModal();
            await loadDongles();
        }
        async function submitSecLinkRandom() {
            const r = await fetch(`${API}/api/roaming/network-key`, {
                method: "POST",
                headers: {"Content-Type": "application/json"},
                body: JSON.stringify({generate_random: true}),
            });
            const data = await r.json().catch(() => ({}));
            if (!r.ok) { toast(data.error || "Failed to generate key", "error"); return; }
            const box = document.getElementById("seclink-result");
            if (box && data.key_hex) {
                box.innerHTML = `<div class="rounded-xl border border-emerald-800 bg-emerald-950/40 p-3 space-y-2">
                    <div class="font-semibold text-emerald-300">✅ Key Generated &amp; Applied — Back Up Now (Shown Once)</div>
                    <div class="flex items-center gap-2">
                        <code id="seclink-hex" class="flex-1 bg-slate-950 border border-slate-800 rounded px-2.5 py-1.5 font-mono text-[11px] text-emerald-200 select-all break-all">${esc(data.key_hex)}</code>
                        <button onclick="navigator.clipboard?.writeText('${esc(data.key_hex)}');toast('Copied to clipboard','ok')" class="shrink-0 py-1.5 px-3 bg-emerald-700 hover:bg-emerald-600 text-white text-xs font-semibold rounded-lg">Copy</button>
                    </div>
                    <div class="text-[11px] text-slate-400">Fingerprint: <code>${esc(data.fingerprint || "")}</code> · Pushed to ${data.gateways_pushed || 0} gateway(s).</div>
                </div>`;
            }
            await loadDongles();
        }

        let downlinkQueueOpen = true;
        function toggleDownlinkQueue() {
            downlinkQueueOpen = !downlinkQueueOpen;
            render();
        }
        function sensorLabelByMac(mac) {
            for (const d of (donglesData.dongles || [])) {
                const hit = (d.sensors || []).find(s => s.mac === mac);
                if (hit && hit.name) return hit.name;
            }
            const orphan = (donglesData.unassociated_sensors || []).find(s => s.mac === mac);
            return orphan?.name || "";
        }
        function downlinkQueueCard() {
            const items = fwData.downlink_queue || [];
            if (!items.length) return "";
            const kindBadge = (k) => {
                if (k === "config") return `<span class="tag border border-teal-800 bg-teal-950/40 text-teal-300">⚙️ Config</span>`;
                if (k === "action") return `<span class="tag border border-amber-800 bg-amber-950/40 text-amber-300">⚡ Action</span>`;
                if (k === "enroll") return `<span class="tag border border-cyan-800 bg-cyan-950/40 text-cyan-300">🔒 Enroll</span>`;
                if (k === "migrate") return `<span class="tag border border-violet-800 bg-violet-950/40 text-violet-300">📡 Migrate</span>`;
                return `<span class="tag border border-slate-700 bg-slate-800 text-slate-300">${esc(k)}</span>`;
            };
            const rows = items.map(item => {
                const emac = esc(item.mac);
                const ekind = esc(item.kind);
                const opArg = item.op != null ? String(item.op) : "null";
                const sname = sensorLabelByMac(item.mac);
                const gw = item.gateway ? dongleName(item.gateway) : "waiting for gateway";
                const age = item.queued_at ? relSeen(item.queued_at) : "";
                const stageBadge = item.staged
                    ? `<span class="text-[11px] text-emerald-400">staged on ${esc(gw)}</span>`
                    : `<span class="text-[11px] text-amber-300">queued (${esc(gw)})</span>`;
                return `<div class="px-4 sm:px-5 py-2.5 flex flex-wrap items-center justify-between gap-2 border-t border-slate-800/60 text-xs">
                    <div class="flex flex-wrap items-center gap-2 min-w-0">
                        ${kindBadge(item.kind)}
                        <span class="font-semibold text-slate-100">${sname ? esc(sname) + " " : ""}<code class="font-mono text-[11px] text-slate-400">${emac}</code></span>
                        <span class="text-slate-300 break-all">${esc(item.summary || "")}</span>
                    </div>
                    <div class="flex items-center gap-2.5 shrink-0">
                        ${stageBadge}
                        ${age ? `<span class="text-[11px] text-slate-500">${esc(age)}</span>` : ""}
                        <button onclick="cancelDownlink('${ekind}', '${emac}', ${opArg})" class="py-1 px-2.5 bg-slate-800 hover:bg-rose-950/70 hover:text-rose-200 hover:border-rose-800 text-slate-300 text-[11px] font-semibold rounded-lg border border-slate-700 transition">✕ Cancel</button>
                    </div>
                </div>`;
            }).join("");
            return `<div id="downlink-queue-card" class="bg-slate-900 rounded-2xl border border-indigo-900/60 shadow-xl overflow-hidden">
                <div class="px-4 sm:px-5 py-3 flex items-center justify-between gap-2 cursor-pointer hover:bg-slate-800/40 transition" onclick="toggleDownlinkQueue()">
                    <div class="flex items-center gap-2">
                        <span class="chevron text-slate-400 text-xs${downlinkQueueOpen ? " open" : ""}">▶</span>
                        <span class="font-bold text-sm text-indigo-300">⏳ Pending Downlink Queue</span>
                        <span class="tag border border-indigo-800 bg-indigo-950/50 text-indigo-200">${items.length}</span>
                        <span class="hidden sm:inline text-[11px] text-slate-400">Delivered automatically on each sensor's next wake-up</span>
                    </div>
                </div>
                ${downlinkQueueOpen ? `<div>${rows}</div>` : ""}
            </div>`;
        }
        async function cancelDownlink(kind, mac, op) {
            try {
                const r = await fetch(`${API}/api/downlinks/cancel`, {
                    method: "POST",
                    headers: {"Content-Type": "application/json"},
                    body: JSON.stringify({kind, mac, op: op == null ? undefined : op}),
                });
                const data = await r.json().catch(() => ({}));
                if (!r.ok) { toast(data.error || "Cancel failed", "error"); return; }
                toast(`Cancelled pending ${kind} for ${mac}`, "ok");
                await loadDongles();
            } catch (e) { toast("Cancel failed", "error"); }
        }

        function render() {
            const c = document.getElementById("dongles-container");
            const dongles = donglesData.dongles || [];
            const orphans = donglesData.unassociated_sensors || [];
            if (!dongles.length && !orphans.length) {
                c.innerHTML = securityBanner() + fwJobCard() + downlinkQueueCard() + `<div class="text-center py-16"><div class="text-4xl mb-3">📡</div>
                    <div class="text-slate-400 text-sm">No dongles connected</div>
                    <div class="text-slate-600 text-xs mt-1">Connect a USB dongle or start a WebSocket bridge</div></div>`;
                return;
            }
            c.innerHTML = securityBanner()
                + fwJobCard()
                + downlinkQueueCard()
                + gatewaysCard(dongles)
                + sensorsCard(dongles, orphans);
            if (!seclinkPrompted && roamingData.status?.security?.needs_setup && !document.querySelector(".modal-backdrop.open")) {
                openSecLinkModal();
            }
        }

        function editingInline() {
            const el = document.activeElement;
            const c = document.getElementById("dongles-container");
            const m = document.getElementById("ota-manager-modal");
            const inMain = !!(el && c && c.contains(el) && (el.tagName === "INPUT" || el.tagName === "TEXTAREA" || el.tagName === "SELECT"));
            const inModal = !!(el && m && m.contains(el) && (el.tagName === "INPUT" || el.tagName === "TEXTAREA" || el.tagName === "SELECT"));
            return inMain || inModal;
        }

        let hasLoadedOnce = false;
        async function loadDongles() {
            try {
                const [r, fr, rr] = await Promise.all([
                    fetch(`${API}/api/dongles`),
                    fetch(`${API}/api/firmware`),
                    fetch(`${API}/api/roaming`),
                ]);
                if (!r.ok) throw new Error(`HTTP ${r.status}`);
                donglesData = await r.json();
                fwData = await fr.json().catch(() => fwData);
                roamingData = await rr.json().catch(() => roamingData);
                // Reflect a scan started or stopped; clean up timers and confirm new or re-paired sensors.
                (donglesData.dongles || []).forEach(d => {
                    const ss = scanState[d.mac];
                    if (d.scanning && !ss?.active) {
                        scanState[d.mac] = {
                            active: true,
                            secondsLeft: null,
                            beforeSensors: snapshotSensors(),
                            beforePairSeq: d.last_pair_event?.seq || 0,
                            manualStop: false,
                            timedOut: false,
                        };
                        gatewaysFolderOpen = true;
                        openDongles.add(d.mac);
                    }
                    if (!d.scanning && ss?.active) {
                        const ev = d.last_pair_event;
                        const hasNewEv = !!(ev && ev.seq > (ss.beforePairSeq || 0));
                        clearScanTimers(d.mac);
                        scanState[d.mac] = {active: false};
                        if (hasNewEv && ev.ok) {
                            const item = buildPairedItem(d, ev.mac, ss.beforeSensors);
                            showPairConfirm([item], d);
                        } else if (hasNewEv && !ev.ok) {
                            showPairFailed(d, "failed", ev);
                        } else {
                            const pairedItems = ss.beforeSensors ? findPairedSensors(d, ss.beforeSensors) : [];
                            if (pairedItems.length) {
                                showPairConfirm(pairedItems, d);
                            } else if (!ss.manualStop) {
                                showPairFailed(d, "timeout");
                            }
                        }
                    }
                });
                Object.keys(scanState).forEach(mac => {
                    if (scanState[mac]?.active && !dongleByMac(mac)) {
                        clearScanTimers(mac);
                        scanState[mac] = {active: false};
                    }
                });
                updateHeader();
                if (editingInline()) { pendingRender = true; return; }
                render();
                renderOtaManager();
                hasLoadedOnce = true;
                pendingRender = false;
            } catch (e) {
                console.error("loadDongles failed:", e);
                if (!hasLoadedOnce) {
                    document.getElementById("dongles-container").innerHTML = `<div class="text-center text-sm text-rose-500 py-12">Failed to load</div>`;
                }
            }
        }

        // ===== Pairing confirmation =====
        // Snapshot each sensor's gateway before a scan so we can distinguish
        // brand-new pairings from existing sensors re-paired from another gateway.
        function snapshotSensors() {
            const snap = new Map();
            (donglesData.dongles || []).forEach(d => {
                (d.sensors || []).forEach(s => {
                    snap.set(s.mac, { dongleMac: d.mac, dongleLabel: d.name || dongleName(d.mac) });
                });
            });
            (donglesData.unassociated_sensors || []).forEach(s => {
                const prevMac = s.dongle_mac || null;
                snap.set(s.mac, { dongleMac: prevMac, dongleLabel: prevMac ? dongleName(prevMac) : "Unassociated" });
            });
            return snap;
        }
        function buildPairedItem(dongle, mac, beforeSensors) {
            const s = (dongle.sensors || []).find(x => x.mac === mac) || { mac, name: mac, sensor_type: "unknown" };
            const prev = beforeSensors ? beforeSensors.get(mac) : null;
            if (!prev) {
                return { sensor: s, repaired: false, sameGateway: false, fromMac: null, fromLabel: null };
            }
            const sameGateway = prev.dongleMac === dongle.mac;
            return { sensor: s, repaired: true, sameGateway, fromMac: prev.dongleMac, fromLabel: prev.dongleLabel };
        }
        function findPairedSensors(dongle, beforeSensors) {
            return (dongle.sensors || []).reduce((acc, s) => {
                const prev = beforeSensors.get(s.mac);
                if (!prev) {
                    acc.push({ sensor: s, repaired: false, sameGateway: false, fromMac: null, fromLabel: null });
                } else if (prev.dongleMac !== dongle.mac) {
                    acc.push({ sensor: s, repaired: true, sameGateway: false, fromMac: prev.dongleMac, fromLabel: prev.dongleLabel });
                }
                return acc;
            }, []);
        }
        // Shown when a scan finishes and new or re-paired sensor(s) appeared.
        function showPairConfirm(pairedItems, dongle) {
            const list = document.getElementById("pair-confirm-list");
            if (!list) return;
            const allRepaired = pairedItems.every(item => item.repaired);
            const allSameGw = allRepaired && pairedItems.every(item => item.sameGateway);
            const titleEl = document.getElementById("pair-confirm-title");
            const subEl = document.getElementById("pair-confirm-subtitle");
            if (titleEl) {
                titleEl.textContent = allRepaired ? "🔁 Sensor re-paired" : "✅ Sensor paired";
                titleEl.className = "font-bold text-base text-teal-400";
            }
            if (subEl) subEl.textContent = allSameGw
                ? "The following sensor was already paired to this gateway and has been re-paired."
                : (allRepaired
                    ? "The following existing sensor was re-paired to this gateway."
                    : "The following sensor was just paired. Check the details before you put it to use.");
            const newGwLabel = dongle.name || dongleName(dongle.mac);
            list.innerHTML = pairedItems.map(item => {
                const s = item.sensor;
                const emac = esc(s.mac);
                const repairedTag = item.repaired
                    ? `<span class="tag border border-amber-900 bg-amber-950/20 text-amber-400">🔁 Re-paired</span>`
                    : "";
                const moveInfo = item.repaired
                    ? (item.sameGateway
                        ? `<div class="mt-1.5 text-[11px] text-amber-300/90">Already on <span class="font-semibold">${esc(newGwLabel)}</span> (re-paired in place)</div>`
                        : `<div class="mt-1.5 text-[11px] text-amber-300/90">From <span class="font-semibold">${esc(item.fromLabel || "Unassociated")}</span> → <span class="font-semibold">${esc(newGwLabel)}</span></div>`)
                    : "";
                return `<div class="rounded-xl border border-slate-800 bg-slate-950/70 p-3">
                    <div class="flex flex-col sm:flex-row sm:items-start sm:justify-between gap-2">
                        <div class="min-w-0">
                            <div class="font-semibold text-sm text-slate-200 break-words">${esc(s.name || s.mac)}</div>
                            <div class="font-mono text-[11px] text-teal-500/80">${emac}</div>
                        </div>
                        <div class="shrink-0 flex items-center gap-1.5">
                            <button onclick="renamePairedSensor('${emac}')" class="py-1.5 px-2.5 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700 transition">✏️ Rename</button>
                            <button onclick="viewPairedSensor('${emac}')" class="py-1.5 px-2.5 bg-slate-800 hover:bg-slate-700 text-slate-300 text-xs font-semibold rounded-lg border border-slate-700 transition">View</button>
                        </div>
                    </div>
                    <div class="mt-2 flex flex-wrap items-center gap-1.5">${repairedTag}${typeTag(s)}${gatewayTag(s, dongle)}</div>
                    ${moveInfo}
                    <div class="mt-1.5 text-[11px] text-slate-500">Seen ${relSeen(s.last_seen)}</div>
                </div>`;
            }).join("");
            document.getElementById("pair-confirm-modal").classList.add("open");
        }
        // Shown when pairing times out or fails during R1 / verification.
        function showPairFailed(dongle, reason, ev) {
            const list = document.getElementById("pair-confirm-list");
            if (!list) return;
            const titleEl = document.getElementById("pair-confirm-title");
            const subEl = document.getElementById("pair-confirm-subtitle");
            const gwLabel = dongle.name || dongleName(dongle.mac);
            const isTimeout = reason === "timeout";
            if (titleEl) {
                titleEl.textContent = isTimeout ? "⏱️ Pairing timed out" : "❌ Pairing failed";
                titleEl.className = isTimeout ? "font-bold text-base text-amber-400" : "font-bold text-base text-rose-400";
            }
            if (subEl) subEl.textContent = isTimeout
                ? `No sensor paired on ${gwLabel} before the scan window ended.`
                : `Pairing did not complete on ${gwLabel}.`;
            const detail = isTimeout
                ? `<div class="rounded-xl border border-amber-900/60 bg-amber-950/20 p-3 text-xs text-amber-200/90 space-y-1">
                    <div>Gateway <span class="font-semibold">${esc(gwLabel)}</span> (<span class="font-mono">${esc(dongle.mac)}</span>) finished scanning without detecting a sensor.</div>
                    <div class="text-[11px] text-amber-300/80">Make sure the sensor is in pairing mode (hold the pairing button for at least 3 s) and try again.</div>
                </div>`
                : `<div class="rounded-xl border border-rose-900/60 bg-rose-950/20 p-3 text-xs text-rose-200/90 space-y-1">
                    <div>Sensor <span class="font-mono font-semibold">${esc(ev?.mac || "unknown")}</span> failed to pair on <span class="font-semibold">${esc(gwLabel)}</span>.</div>
                    ${ev?.error ? `<div class="text-[11px] text-rose-300/80 font-mono break-all">${esc(ev.error)}</div>` : ""}
                </div>`;
            list.innerHTML = detail;
            document.getElementById("pair-confirm-modal").classList.add("open");
        }
        function closePairConfirm() {
            document.getElementById("pair-confirm-modal")?.classList.remove("open");
        }
        function renamePairedSensor(mac) {
            closePairConfirm();
            openRename(mac);
        }
        function viewPairedSensor(mac) {
            closePairConfirm();
            if (!sensorsFolderOpen) toggleSensorsFolder();
            render();
            if (!openSensors.has(mac)) toggleSensor(mac);
            document.querySelector(`[data-sensor-row="${CSS.escape(mac)}"]`)?.scrollIntoView({block: "nearest"});
        }

        async function forgetDongle(mac) {
            if (!confirm(`Forget offline gateway ${dongleName(mac)} (${mac})? This removes it from the dashboard and clears its history.`)) return;
            try {
                const r = await fetch(`${API}/api/dongles/${encodeURIComponent(mac)}`, { method: "DELETE" });
                const data = await r.json().catch(() => ({}));
                if (!r.ok) { toast(data.error || "Forget failed", "error"); return; }
                openDongles.delete(mac);
                toast(`Forgot gateway ${mac}`, "ok");
                await loadDongles();
            } catch (e) { toast("Forget failed", "error"); }
        }

        async function deleteSensor(mac) {
            if (!confirm(`Delete ${sensorName(mac)} (${mac})? This removes it from the dashboard and any connected dongle.`)) return;
            try {
                const r = await fetch(`${API}/api/sensors/${encodeURIComponent(mac)}`, { method: "DELETE" });
                const data = await r.json().catch(() => ({}));
                if (!r.ok) { toast(data.error || "Delete failed", "error"); return; }
                openSensors.delete(mac);
                toast(`Deleted ${mac}`, "ok");
                await loadDongles();
            } catch (e) { toast("Delete failed", "error"); }
        }

        async function setSensorBatteryChemistry(mac, chemistry) {
            try {
                const r = await fetch(`${API}/api/sensors/${encodeURIComponent(mac)}/battery-chemistry`, {
                    method: "POST",
                    headers: { "Content-Type": "application/json" },
                    body: JSON.stringify({ battery_chemistry: chemistry === "auto" ? null : chemistry }),
                });
                const data = await r.json().catch(() => ({}));
                if (!r.ok) { toast(data.error || "Failed to update battery type", "error"); await loadDongles(); return; }
                toast(`Updated battery type for ${sensorName(mac)}`, "ok");
                await loadDongles();
            } catch (e) { toast("Failed to update battery type", "error"); await loadDongles(); }
        }

        // ===== Toast =====
        function toast(message, tone) {
            const el = document.createElement("div");
            const error = tone === "error";
            el.className = `fixed top-4 left-1/2 -translate-x-1/2 z-[110] max-w-lg w-[calc(100%-2rem)] text-sm ${error ? "text-rose-200 bg-rose-950 border-rose-800" : "text-teal-200 bg-teal-950 border-teal-800"} border rounded-xl px-4 py-3 shadow-2xl`;
            el.textContent = message;
            el.onclick = () => el.remove();
            document.body.appendChild(el);
            setTimeout(() => el.remove(), error ? 8000 : 4000);
        }

        document.addEventListener("focusout", () => {
            if (!pendingRender) return;
            setTimeout(() => {
                if (!editingInline()) { pendingRender = false; render(); }
            }, 0);
        });

        // ===== Init =====
        loadDongles();
        const es = new EventSource(`${API}/api/events`);
        es.onmessage = (e) => { if (e.data === "update") loadDongles(); };
    </script>
</body>
</html>

"##);


#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::packet::{commands, PacketPayload};
    use crate::transport::AsyncTransport;
    use crate::transport::replay::ReplayTransport;
    use crate::transport::virtual_dongle::VirtualDongle;
    use futures_util::{SinkExt, StreamExt};
    use tokio::sync::mpsc;
    use tokio_tungstenite::tungstenite::Message as WsMessage;

    type Client = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

    async fn start_server(bridge: BridgeSettings) -> (Client, Arc<WebState>, mpsc::Receiver<DongleStatus>) {
        let (event_tx, _) = mpsc::channel(128);
        let (dongle_status_tx, dongle_status_rx) = mpsc::channel(8);
        let state = Arc::new(WebState {
            engines: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
            sensor_manager: Arc::new(std::sync::Mutex::new(SensorManager::new(
                "/nonexistent/sensors.yaml".to_string(),
                "/nonexistent/state.yaml".to_string(),
            ))),
            dongle_names: Arc::new(std::sync::Mutex::new(DonglesConfig::default())),
            dongle_config_path: "/nonexistent/dongles.yaml".to_string(),
            broadcast_tx: tokio::sync::broadcast::channel(16).0,
            event_tx,
            dongle_status_tx,
            bridge_auth_token: None,
            bridge,
            roaming: None,
            firmware: None,
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = router(Arc::clone(&state)).into_make_service_with_connect_info::<SocketAddr>();
        tokio::spawn(async move { axum::serve(listener, app).await });
        let (client, _) = tokio_tungstenite::connect_async(format!("ws://{}/ws/bridge", addr)).await.unwrap();
        (client, state, dongle_status_rx)
    }

    /// Relays frames between the bridge connection and a virtual dongle until `until` completes.
    async fn pump_until<F: std::future::Future>(client: &mut Client, dongle: &mut ReplayTransport, until: F) -> F::Output {
        tokio::pin!(until);
        let mut buf = [0u8; 1024];
        loop {
            tokio::select! {
                out = &mut until => return out,
                msg = client.next() => match msg {
                    Some(Ok(WsMessage::Binary(data))) => dongle.write(&data).await.unwrap(),
                    Some(Ok(_)) => {}
                    other => panic!("bridge connection ended: {:?}", other),
                },
                n = dongle.read(&mut buf) => {
                    client.send(WsMessage::Binary(buf[..n.unwrap()].to_vec())).await.unwrap();
                }
            }
        }
    }

    /// Reads until the server's close frame, returning it and how many Inquiries came before it.
    async fn read_until_close(client: &mut Client) -> (u16, String, usize) {
        let mut inquiries = 0;
        loop {
            match client.next().await {
                Some(Ok(WsMessage::Binary(data))) => {
                    if Packet::parse(&data).is_ok_and(|(p, _)| p.cmd() == commands::CMD_INQUIRY) {
                        inquiries += 1;
                    }
                }
                Some(Ok(WsMessage::Close(Some(frame)))) => {
                    return (frame.code.into(), frame.reason.to_string(), inquiries);
                }
                Some(Ok(_)) => {}
                other => panic!("connection ended without a close frame: {:?}", other),
            }
        }
    }

    fn fast_settings() -> BridgeSettings {
        BridgeSettings {
            handshake_timeout: Duration::from_secs(3),
            inquiry_timeout: Duration::from_millis(200),
            ping_interval: Duration::from_millis(100),
            max_missed_pongs: 3,
        }
    }

    #[tokio::test]
    async fn handshake_failure_closes_bridge_connection() {
        let (mut client, state, _status_rx) = start_server(fast_settings()).await;

        // Never answer the handshake.
        let (code, reason, inquiries) = tokio::time::timeout(Duration::from_secs(5), read_until_close(&mut client))
            .await
            .expect("server did not close the connection");

        assert_eq!(code, 1011);
        assert!(reason.starts_with("handshake failed"), "reason: {}", reason);
        assert_eq!(inquiries, 3, "Inquiry should be retried before giving up");
        assert!(state.engines.lock().await.is_empty());
    }

    #[tokio::test]
    async fn handshake_survives_one_lost_inquiry() {
        let (mut client, state, mut status_rx) = start_server(fast_settings()).await;
        let dongle = VirtualDongle::new("DONGLE01", "V1.0").with_sensors(vec![]);
        let mut transport = dongle.replay_transport().clone();

        // Drop the first Inquiry, then behave.
        loop {
            if let Some(Ok(WsMessage::Binary(data))) = client.next().await {
                if Packet::parse(&data).is_ok_and(|(p, _)| p.cmd() == commands::CMD_INQUIRY) {
                    break;
                }
            }
        }
        let status = tokio::time::timeout(Duration::from_secs(5), pump_until(&mut client, &mut transport, status_rx.recv()))
            .await
            .expect("dongle never registered")
            .unwrap();
        assert_eq!(status, DongleStatus { mac: "DONGLE01".into(), online: true, version: Some("V1.0".into()) });
        assert!(state.engines.lock().await.contains_key("DONGLE01"));
    }

    #[tokio::test]
    async fn unresponsive_bridge_client_is_dropped() {
        let (mut client, state, mut status_rx) = start_server(fast_settings()).await;
        let dongle = VirtualDongle::new("DONGLE01", "V1.0").with_sensors(vec![]);
        let mut transport = dongle.replay_transport().clone();

        let status = tokio::time::timeout(Duration::from_secs(5), pump_until(&mut client, &mut transport, status_rx.recv()))
            .await
            .expect("dongle never registered")
            .unwrap();
        assert!(status.online);

        // While the client keeps reading (and so answers pings), it stays connected.
        pump_until(&mut client, &mut transport, tokio::time::sleep(Duration::from_millis(600))).await;
        assert!(status_rx.try_recv().is_err());
        assert!(state.engines.lock().await.contains_key("DONGLE01"));

        // Stop reading: pings go unanswered, but the TCP connection stays up.
        let status = tokio::time::timeout(Duration::from_secs(3), status_rx.recv())
            .await
            .expect("dongle was not dropped")
            .unwrap();
        assert_eq!(status, DongleStatus { mac: "DONGLE01".into(), online: false, version: None });
        assert!(state.engines.lock().await.is_empty());

        let (code, reason, _) = tokio::time::timeout(Duration::from_secs(2), read_until_close(&mut client))
            .await
            .expect("no close frame");
        assert_eq!((code, reason.as_str()), (1011, "heartbeat timeout"));
    }

    #[tokio::test]
    async fn api_raw_handles_standard_ows_and_ack_only_commands() {
        use crate::protocol::ows::{self, NetworkIdentity};
        let net = NetworkIdentity { pan: 0x65FE, short: 0x0000, ext: 0x00124B00E2E0000A };
        let dongle = VirtualDongle::new("DONGLE01", "OWS").with_ows(net, vec![]);

        let (event_tx, _event_rx) = tokio::sync::mpsc::channel(64);
        let (dongle_status_tx, _dongle_status_rx) = tokio::sync::mpsc::channel(16);
        let mut engine = Engine::new(dongle.transport(), event_tx.clone());
        let _exit_tx = engine.start();
        engine.initialize_handshake().await.unwrap();

        let engines: EnginesMap = Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new()));
        engines.lock().await.insert("DONGLE01".to_string(), engine);

        let state = Arc::new(WebState {
            engines,
            sensor_manager: Arc::new(std::sync::Mutex::new(SensorManager::new(
                "/nonexistent/sensors.yaml".to_string(),
                "/nonexistent/state.yaml".to_string(),
            ))),
            dongle_names: Arc::new(std::sync::Mutex::new(DonglesConfig::default())),
            dongle_config_path: "/nonexistent/dongles.yaml".to_string(),
            broadcast_tx: tokio::sync::broadcast::channel(16).0,
            event_tx,
            dongle_status_tx,
            bridge_auth_token: None,
            bridge: fast_settings(),
            roaming: None,
            firmware: None,
        });

        // 1. Standard command: CMD_GET_MAC (0x4304 -> 0x4305)
        dongle.replay_transport().register_response(
            commands::CMD_GET_MAC,
            Packet::new_sync((commands::CMD_MAC_RESPONSE & 0xFF) as u8, b"DONGLE01".to_vec()).to_bytes(),
        );
        let get_mac = Packet::new_sync(0x04, vec![]).to_bytes();
        let resp = send_raw_packet(
            State(Arc::clone(&state)),
            Json(RawPacketRequest { bytes: get_mac, dongle_mac: "DONGLE01".to_string() }),
        )
        .await
        .into_response();
        assert_eq!(resp.status(), StatusCode::OK);

        // 2. OpenWyzeSense command: CMD_OWS (0x53F0 [0x01] -> 0x53F1 [0x01, ...])
        let ows_probe = Packet::new_async((ows::CMD_OWS & 0xFF) as u8, vec![ows::SUB_FLAGS]).to_bytes();
        let resp = tokio::time::timeout(
            Duration::from_millis(500),
            send_raw_packet(
                State(Arc::clone(&state)),
                Json(RawPacketRequest { bytes: ows_probe, dongle_mac: "DONGLE01".to_string() }),
            ),
        )
        .await
        .expect("0x53F0 via /api/raw must not time out waiting for 0x53F1")
        .into_response();
        assert_eq!(resp.status(), StatusCode::OK);

        // 3. ACK-only command: CMD_SEND_KEYPAD (0x5353 -> ACK(0x5353))
        dongle.replay_transport().register_response(
            commands::CMD_SEND_KEYPAD,
            Packet::new_ack(commands::CMD_SEND_KEYPAD).to_bytes(),
        );
        let keypad_pkt = Packet::new_async((commands::CMD_SEND_KEYPAD & 0xFF) as u8, b"77KEYPAD\x01".to_vec()).to_bytes();
        let resp = tokio::time::timeout(
            Duration::from_millis(500),
            send_raw_packet(
                State(Arc::clone(&state)),
                Json(RawPacketRequest { bytes: keypad_pkt, dongle_mac: "DONGLE01".to_string() }),
            ),
        )
        .await
        .expect("ACK-only command via /api/raw must not time out")
        .into_response();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    fn parse_written_commands(bytes: &[u8]) -> Vec<u16> {
        let mut cmds = Vec::new();
        let mut slice = bytes;
        while !slice.is_empty() {
            match Packet::parse(slice) {
                Ok((pkt, consumed)) => {
                    if !matches!(pkt.payload, PacketPayload::Ack(_)) {
                        cmds.push(pkt.cmd());
                    }
                    slice = &slice[consumed..];
                }
                Err(_) => break,
            }
        }
        cmds
    }

    #[tokio::test]
    async fn api_fix_targets_requested_dongle_only() {
        let (_client, state, _status_rx) = start_server(fast_settings()).await;

        let d1 = VirtualDongle::new("DONGLE01", "V1.0").with_sensors(vec!["00000000".into()]);
        let d2 = VirtualDongle::new("DONGLE02", "V1.0").with_sensors(vec!["00000000".into()]);

        let (tx1, _) = mpsc::channel(16);
        let mut e1 = Engine::new(d1.transport(), tx1);
        let _exit1 = e1.start();
        e1.initialize_handshake().await.unwrap();

        let (tx2, _) = mpsc::channel(16);
        let mut e2 = Engine::new(d2.transport(), tx2);
        let _exit2 = e2.start();
        e2.initialize_handshake().await.unwrap();

        d1.replay_transport().clear_written();
        d2.replay_transport().clear_written();

        {
            let mut engines = state.engines.lock().await;
            engines.insert("DONGLE01".into(), e1);
            engines.insert("DONGLE02".into(), e2);
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = router(Arc::clone(&state)).into_make_service_with_connect_info::<SocketAddr>();
        tokio::spawn(async move { axum::serve(listener, app).await });

        let http = reqwest::Client::new();
        let resp = http
            .post(format!("http://{}/api/fix", addr))
            .json(&serde_json::json!({ "dongle_mac": "DONGLE01" }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let cmds1 = parse_written_commands(&d1.replay_transport().get_written());
        let cmds2 = parse_written_commands(&d2.replay_transport().get_written());
        assert!(
            cmds1.contains(&commands::CMD_DELETE_SENSOR),
            "expected DONGLE01 to purge 00000000, got commands: {:04X?}",
            cmds1
        );
        assert!(
            cmds2.is_empty(),
            "expected DONGLE02 not to be touched when dongle_mac=DONGLE01, got commands: {:04X?}",
            cmds2
        );
    }

    #[tokio::test]
    async fn api_verify_exchanges_r1_stops_scan_and_emits_paired_event() {
        let (event_tx, mut event_rx) = mpsc::channel(128);
        let (dongle_status_tx, _) = mpsc::channel(8);
        let state = Arc::new(WebState {
            engines: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
            sensor_manager: Arc::new(std::sync::Mutex::new(SensorManager::new(
                "/nonexistent/sensors.yaml".to_string(),
                "/nonexistent/state.yaml".to_string(),
            ))),
            dongle_names: Arc::new(std::sync::Mutex::new(DonglesConfig::default())),
            dongle_config_path: "/nonexistent/dongles.yaml".to_string(),
            broadcast_tx: tokio::sync::broadcast::channel(16).0,
            event_tx: event_tx.clone(),
            dongle_status_tx,
            bridge_auth_token: None,
            bridge: fast_settings(),
            roaming: None,
            firmware: None,
        });

        let d1 = VirtualDongle::new("DONGLE01", "V1.0");
        d1.replay_transport().register_response(
            commands::CMD_GET_R1,
            Packet::new_async(0x22, vec![0x42; 16]).to_bytes(),
        );

        let mut e1 = Engine::new(d1.transport(), event_tx);
        let _exit1 = e1.start();
        e1.initialize_handshake().await.unwrap();
        e1.set_scan(true).await.unwrap();
        assert!(e1.is_scanning());
        d1.replay_transport().clear_written();

        state.engines.lock().await.insert("DONGLE01".into(), e1.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = router(Arc::clone(&state)).into_make_service_with_connect_info::<SocketAddr>();
        tokio::spawn(async move { axum::serve(listener, app).await });

        let http = reqwest::Client::new();
        let resp = http
            .post(format!("http://{}/api/verify", addr))
            .json(&serde_json::json!({
                "mac": "SENSOR01",
                "dongle_mac": "DONGLE01",
                "sensor_type": "contact_v2"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let cmds = parse_written_commands(&d1.replay_transport().get_written());
        assert_eq!(
            cmds,
            vec![
                commands::CMD_GET_R1,
                commands::CMD_SET_SCAN,
                commands::CMD_VERIFY_SENSOR,
            ],
            "verify endpoint should exchange R1, stop scan, and verify sensor in order"
        );
        assert!(!e1.is_scanning(), "scan mode should be disabled after manual verify");

        let evt = event_rx.try_recv().expect("expected Paired event to be emitted");
        assert_eq!(evt.mac, "SENSOR01");
        assert_eq!(evt.dongle_mac.as_deref(), Some("DONGLE01"));
        assert!(matches!(evt.data, crate::protocol::telemetry::TelemetryData::Paired { .. }));
    }

    #[tokio::test]
    async fn list_dongles_includes_offline_gateway_sensors_and_dongle_names() {
        let (event_tx, _) = mpsc::channel(128);
        let (dongle_status_tx, _) = mpsc::channel(8);
        let mut dongle_names = DonglesConfig::default();
        dongle_names.set_name("OFFLINE01", "Garage Relay");

        let mut manager = SensorManager::new(
            "/nonexistent/sensors.yaml".to_string(),
            "/nonexistent/state.yaml".to_string(),
        );
        manager.assign_dongle("OFFLINE01", &["77000001".to_string()]);

        let state = Arc::new(WebState {
            engines: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
            sensor_manager: Arc::new(std::sync::Mutex::new(manager)),
            dongle_names: Arc::new(std::sync::Mutex::new(dongle_names)),
            dongle_config_path: "/nonexistent/dongles.yaml".to_string(),
            broadcast_tx: tokio::sync::broadcast::channel(16).0,
            event_tx,
            dongle_status_tx,
            bridge_auth_token: None,
            bridge: fast_settings(),
            roaming: None,
            firmware: None,
        });

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = router(Arc::clone(&state)).into_make_service_with_connect_info::<SocketAddr>();
        tokio::spawn(async move { axum::serve(listener, app).await });

        let http = reqwest::Client::new();
        let body: serde_json::Value = http
            .get(format!("http://{}/api/dongles", addr))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();

        let orphans = body["unassociated_sensors"].as_array().unwrap();
        assert_eq!(orphans.len(), 1);
        assert_eq!(orphans[0]["mac"], "77000001");
        assert_eq!(orphans[0]["dongle_mac"], "OFFLINE01");
        assert_eq!(body["dongle_names"]["OFFLINE01"], "Garage Relay");
    }

    #[tokio::test]
    async fn dongles_api_exposes_online_status_and_dashboard_highlights_offline() {
        use crate::protocol::sensor::WyzeSensor;

        let (event_tx, _) = mpsc::channel(128);
        let (dongle_status_tx, _) = mpsc::channel(8);
        let d1 = VirtualDongle::new("DONGLE01", "V1.0");
        let mut e1 = Engine::new(d1.transport(), event_tx.clone());
        let _exit1 = e1.start();
        e1.initialize_handshake().await.unwrap();

        let mut manager = SensorManager::new(
            "/nonexistent/sensors.yaml".to_string(),
            "/nonexistent/state.yaml".to_string(),
        );
        let mut live = WyzeSensor::new(
            "77000001".to_string(),
            SensorType::ContactV2,
            "Live Sensor".to_string(),
        );
        live.is_online = true;
        live.dongle_mac = Some("DONGLE01".to_string());
        manager
            .get_sensors_mut()
            .insert("77000001".to_string(), live);
        let mut offline = WyzeSensor::new(
            "77000002".to_string(),
            SensorType::MotionV2,
            "Offline Sensor".to_string(),
        );
        offline.is_online = false;
        offline.last_seen = 1_000;
        manager
            .get_sensors_mut()
            .insert("77000002".to_string(), offline);

        let mut engines_map = std::collections::HashMap::new();
        engines_map.insert("DONGLE01".to_string(), e1);
        let state = Arc::new(WebState {
            engines: Arc::new(tokio::sync::Mutex::new(engines_map)),
            sensor_manager: Arc::new(std::sync::Mutex::new(manager)),
            dongle_names: Arc::new(std::sync::Mutex::new(DonglesConfig::default())),
            dongle_config_path: "/nonexistent/dongles.yaml".to_string(),
            broadcast_tx: tokio::sync::broadcast::channel(16).0,
            event_tx,
            dongle_status_tx,
            bridge_auth_token: None,
            bridge: fast_settings(),
            firmware: None,
            roaming: None,
        });

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = router(Arc::clone(&state)).into_make_service_with_connect_info::<SocketAddr>();
        tokio::spawn(async move { axum::serve(listener, app).await });

        let http = reqwest::Client::new();
        let body: serde_json::Value = http
            .get(format!("http://{}/api/dongles", addr))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let dongle_sensors = body["dongles"][0]["sensors"].as_array().unwrap();
        assert_eq!(dongle_sensors.len(), 1);
        assert_eq!(dongle_sensors[0]["mac"], "77000001");
        assert_eq!(dongle_sensors[0]["online"], true);
        assert!(
            dongle_sensors[0].get("is_online").is_none(),
            "/api/dongles should use `online` like the MQTT state payload"
        );

        let orphans = body["unassociated_sensors"].as_array().unwrap();
        assert_eq!(orphans.len(), 1);
        assert_eq!(orphans[0]["mac"], "77000002");
        assert_eq!(orphans[0]["online"], false);

        let html = http
            .get(format!("http://{}/", addr))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(
            html.contains("sensor-row.offline") && html.contains("sensor-card.offline"),
            "dashboard should style offline sensor rows and cards"
        );

        // Execute the served dashboard script against the real /api/dongles
        // payload when Node is available (always present on ubuntu-latest CI).
        let node_available = std::process::Command::new("node")
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success());
        if !node_available {
            assert!(
                std::env::var_os("CI").is_none(),
                "node must be available in CI to run dashboard behavioural assertions"
            );
            return;
        }

        let script_start = html
            .find("<script>\n")
            .expect("inline dashboard <script> should exist")
            + "<script>\n".len();
        let script_end = html[script_start..]
            .find("</script>")
            .expect("closing </script> should exist")
            + script_start;
        let dashboard_js = &html[script_start..script_end];

        let harness = r#"
const vm = require("vm");
const assert = require("assert");
const payload = JSON.parse(process.env.DONGLES_JSON);
const scriptCode = require("fs").readFileSync(process.env.DASHBOARD_JS_PATH, "utf8");
const els = new Map();
const mk = () => ({
  innerHTML: "", innerText: "", textContent: "", className: "", value: "",
  classList: { s: new Set(), add(...c){c.forEach(x=>this.s.add(x));}, remove(...c){c.forEach(x=>this.s.delete(x));}, toggle(c,f){if(f===undefined){this.s.has(c)?this.s.delete(c):this.s.add(c);}else if(f)this.s.add(c);else this.s.delete(c);}, contains(c){return this.s.has(c);} },
  contains: () => false,
});
const ctx = {
  console, Date, Math, Number, String, Object, Array, Set, Map, Promise,
  encodeURIComponent, parseInt, isNaN, isFinite,
  setTimeout: () => 1, clearTimeout: () => {}, setInterval: () => 1, clearInterval: () => {},
  CSS: { escape: s => s },
  EventSource: function() {},
  fetch: async () => ({ ok: true, status: 200, json: async () => payload }),
  document: {
    activeElement: null,
    body: { appendChild() {} },
    getElementById: id => { if (!els.has(id)) els.set(id, mk()); return els.get(id); },
    querySelector: () => null,
    querySelectorAll: () => [],
    addEventListener: () => {},
    createElement: () => mk(),
  },
};
vm.createContext(ctx);
vm.runInContext(scriptCode, ctx);
(async () => {
  await ctx.loadDongles();
  const out = els.get("dongles-container").innerHTML;
  assert(out.includes("1 offline"), "Sensors header should show '1 offline'");
  assert(out.includes(">Offline</span>"), "Offline sensor should render an Offline badge");
  assert(out.includes("check its battery or whether it&#39;s in range"), "Tooltip should suggest next steps");
  assert(!out.includes("Dead") && !out.includes("💀"), "Dashboard should use Offline wording rather than Dead");
  const offlineRow = out.match(/<tr data-sensor-row="77000002"[^>]*>/);
  const liveRow = out.match(/<tr data-sensor-row="77000001"[^>]*>/);
  assert(offlineRow && offlineRow[0].includes("offline"), "Offline sensor row should carry .offline class");
  assert(liveRow && !liveRow[0].includes("offline"), "Online sensor row must not carry .offline class");
})().catch(e => { console.error(e); process.exit(1); });
"#;
        let js_path = std::env::temp_dir().join(format!("w2m_dash_js_1_{}.js", std::process::id()));
        std::fs::write(&js_path, dashboard_js).unwrap();
        let out = std::process::Command::new("node")
            .arg("-e")
            .arg(harness)
            .env("DONGLES_JSON", serde_json::to_string(&body).unwrap())
            .env("DASHBOARD_JS_PATH", &js_path)
            .output()
            .expect("failed to execute node");
        let _ = std::fs::remove_file(&js_path);
        assert!(
            out.status.success(),
            "dashboard JS assertion failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    #[tokio::test]
    async fn dashboard_pairing_confirmation_names_the_paired_device() {
        use crate::protocol::sensor::WyzeSensor;

        let dir = std::env::temp_dir().join(format!("w2m_pair_confirm_{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let sensors_path = dir.join("sensors.yaml").to_string_lossy().to_string();
        let state_path = dir.join("state.yaml").to_string_lossy().to_string();
        let dongles_path = dir.join("dongles.yaml").to_string_lossy().to_string();

        let (event_tx, _) = mpsc::channel(128);
        let (dongle_status_tx, _) = mpsc::channel(8);

        let d_a = VirtualDongle::new("DONGLE0A", "V1.0");
        let mut e_a = Engine::new(d_a.transport(), event_tx.clone());
        let _exit_a = e_a.start();
        e_a.initialize_handshake().await.unwrap();

        let d_b = VirtualDongle::new("DONGLE0B", "V1.0");
        d_b.register_extra_scan_responses(2, 2);
        let mut e_b = Engine::new(d_b.transport(), event_tx.clone());
        let _exit_b = e_b.start();
        e_b.initialize_handshake().await.unwrap();

        let mut dongle_names = DonglesConfig::default();
        dongle_names.set_name("DONGLE0B", "Living Room");

        let mut manager = SensorManager::new(sensors_path, state_path);
        let mut existing = WyzeSensor::new(
            "77000001".to_string(),
            SensorType::ContactV2,
            "Front Door".to_string(),
        );
        existing.dongle_mac = Some("DONGLE0A".to_string());
        manager
            .get_sensors_mut()
            .insert("77000001".to_string(), existing);

        let mut engines = std::collections::HashMap::new();
        engines.insert("DONGLE0A".to_string(), e_a);
        engines.insert("DONGLE0B".to_string(), e_b.clone());

        let state = Arc::new(WebState {
            engines: Arc::new(tokio::sync::Mutex::new(engines)),
            sensor_manager: Arc::new(std::sync::Mutex::new(manager)),
            dongle_names: Arc::new(std::sync::Mutex::new(dongle_names)),
            dongle_config_path: dongles_path,
            broadcast_tx: tokio::sync::broadcast::channel(16).0,
            event_tx,
            dongle_status_tx,
            bridge_auth_token: None,
            bridge: fast_settings(),
            firmware: None,
            roaming: None,
        });

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = router(Arc::clone(&state)).into_make_service_with_connect_info::<SocketAddr>();
        tokio::spawn(async move { axum::serve(listener, app).await });

        let base_url = format!("http://{}", addr);
        let html = reqwest::Client::new()
            .get(format!("{}/", base_url))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(
            html.contains("id=\"pair-confirm-modal\""),
            "dashboard should render the pairing confirmation modal element"
        );

        let node_available = std::process::Command::new("node")
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success());
        if !node_available {
            let _ = std::fs::remove_dir_all(&dir);
            assert!(
                std::env::var_os("CI").is_none(),
                "node must be available in CI to run dashboard behavioural assertions"
            );
            return;
        }

        let script_start = html
            .find("<script>\n")
            .expect("inline dashboard <script> should exist")
            + "<script>\n".len();
        let script_end = html[script_start..]
            .find("</script>")
            .expect("closing </script> should exist")
            + script_start;
        let dashboard_js = html[script_start..script_end].to_string();

        // Spawn a Node runner that drives the real dashboard script against our
        // live Axum server in two phases:
        //   Phase 1: scan already running on DONGLE0B, existing sensor 77000001
        //            moves from DONGLE0A to DONGLE0B -> must NOT open dialog.
        //   Phase 2: scan started via toggleScan("DONGLE0B"), brand-new sensor
        //            77AB1234 pairs -> opens dialog with Rename + View actions.
        e_b.set_scan(true).await.unwrap();

        let state_for_node = Arc::clone(&state);
        let e_b_for_node = e_b.clone();
        let ctrl_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ctrl_addr = ctrl_listener.local_addr().unwrap();
        let ctrl_app = Router::new()
            .route(
                "/relink-existing",
                post({
                    let st = Arc::clone(&state_for_node);
                    let eb = e_b_for_node.clone();
                    move || {
                        let st = Arc::clone(&st);
                        let mut eb = eb.clone();
                        async move {
                            st.sensor_manager
                                .lock()
                                .unwrap()
                                .get_sensors_mut()
                                .get_mut("77000001")
                                .unwrap()
                                .dongle_mac = Some("DONGLE0B".to_string());
                            eb.set_scan(false).await.unwrap();
                            StatusCode::OK
                        }
                    }
                }),
            )
            .route(
                "/pair-new",
                post(move || {
                    let st = Arc::clone(&state_for_node);
                    let mut eb = e_b_for_node.clone();
                    async move {
                        let mut s = WyzeSensor::new(
                            "77AB1234".to_string(),
                            SensorType::ContactV2,
                            "Wyze SWITCHV2 1234".to_string(),
                        );
                        s.dongle_mac = Some("DONGLE0B".to_string());
                        s.last_seen = 1_700_000_000;
                        st.sensor_manager
                            .lock()
                            .unwrap()
                            .get_sensors_mut()
                            .insert("77AB1234".to_string(), s);
                        eb.set_scan(false).await.unwrap();
                        StatusCode::OK
                    }
                }),
            );
        tokio::spawn(async move { axum::serve(ctrl_listener, ctrl_app).await });

        let harness = r#"
const vm = require("vm");
const assert = require("assert");
const base = process.env.BASE_URL;
const ctrl = process.env.CTRL_URL;
const scriptCode = require("fs").readFileSync(process.env.DASHBOARD_JS_PATH, "utf8").replace('const API = "";', `const API = ${JSON.stringify(base)};`);

const els = new Map();
const toasts = [];
const mk = () => ({
  innerHTML: "", innerText: "", textContent: "", className: "", value: "",
  focus() {}, select() {}, remove() {}, scrollIntoView() {},
  classList: { s: new Set(), add(...c){c.forEach(x=>this.s.add(x));}, remove(...c){c.forEach(x=>this.s.delete(x));}, toggle(c,f){if(f===undefined){this.s.has(c)?this.s.delete(c):this.s.add(c);}else if(f)this.s.add(c);else this.s.delete(c);}, contains(c){return this.s.has(c);} },
  contains: () => false,
});
const ctx = {
  console, Date, Math, Number, String, Object, Array, Set, Map, Promise,
  encodeURIComponent, parseInt, isNaN, isFinite, fetch,
  confirm: () => true,
  setTimeout: (fn, ms) => { if (ms === 0) fn(); return 1; },
  clearTimeout: () => {},
  setInterval: () => 1,
  clearInterval: () => {},
  CSS: { escape: s => s },
  EventSource: function() {},
  document: {
    activeElement: null,
    body: { appendChild(el) { toasts.push(el.textContent); } },
    getElementById: id => { if (!els.has(id)) els.set(id, mk()); return els.get(id); },
    querySelector: () => null,
    querySelectorAll: () => [],
    addEventListener: () => {},
    createElement: () => mk(),
  },
};
vm.createContext(ctx);
vm.runInContext(scriptCode, ctx);

(async () => {
  // Initial load while DONGLE0B is already scanning (simulates another open tab).
  await ctx.loadDongles();
  assert(!els.get("pair-confirm-modal")?.classList.contains("open"));

  // Existing sensor 77000001 moves from DONGLE0A to DONGLE0B while scanning, then scan stops.
  await fetch(`${ctrl}/relink-existing`, { method: "POST" });
  await ctx.loadDongles();
  assert(
    els.get("pair-confirm-modal")?.classList.contains("open"),
    "re-pairing an existing sensor from another gateway should open the confirmation modal"
  );
  assert.strictEqual(els.get("pair-confirm-title").textContent, "🔁 Sensor re-paired");
  const repairedHtml = els.get("pair-confirm-list").innerHTML;
  assert(repairedHtml.includes("77000001"), "re-pair dialog should show sensor MAC");
  assert(repairedHtml.includes("Re-paired"), "re-pair dialog should show Re-paired badge");
  assert(repairedHtml.includes("DONGLE0A") && repairedHtml.includes("Living Room"), "re-pair dialog should show source and destination gateways");
  assert(!toasts.some(t => t.includes("Sensor paired")), "generic 'Sensor paired' toast must not appear");
  ctx.closePairConfirm();

  // Start a new scan on DONGLE0B from the dashboard, then pair a brand-new sensor.
  await ctx.toggleScan("DONGLE0B");
  await fetch(`${ctrl}/pair-new`, { method: "POST" });
  await ctx.loadDongles();

  assert(
    els.get("pair-confirm-modal").classList.contains("open"),
    "newly paired sensor should open the confirmation modal"
  );
  assert.strictEqual(els.get("pair-confirm-title").textContent, "✅ Sensor paired");
  const cardHtml = els.get("pair-confirm-list").innerHTML;
  assert(!cardHtml.includes("Re-paired"), "new sensor should not be labeled Re-paired");
  assert(cardHtml.includes("Wyze SWITCHV2 1234"), "dialog should show sensor default name");
  assert(cardHtml.includes("77AB1234"), "dialog should show sensor MAC");
  assert(cardHtml.includes("Contact"), "dialog should show sensor type tag");
  assert(cardHtml.includes("Living Room"), "dialog should show gateway name tag");
  assert(!cardHtml.includes("Gateway:"), "gateway must not be repeated on a second 'Gateway:' line");

  // View button expands the sensor in the list and closes the modal.
  ctx.viewPairedSensor("77AB1234");
  assert(!els.get("pair-confirm-modal").classList.contains("open"), "View should close confirmation modal");
  assert(els.get("dongles-container").innerHTML.includes("77AB1234"), "sensor should render in list");

  // Re-open and exercise the Rename shortcut end-to-end against POST /api/sensors/:mac/rename.
  els.get("pair-confirm-modal").classList.add("open");
  ctx.renamePairedSensor("77AB1234");
  assert(!els.get("pair-confirm-modal").classList.contains("open"), "Rename should close confirmation modal");
  assert(els.get("rename-modal").classList.contains("open"), "Rename should open rename modal");
  assert.strictEqual(els.get("rename-input").value, "Wyze SWITCHV2 1234");
  els.get("rename-input").value = "Back Patio";
  await ctx.saveRename();
  assert(!els.get("rename-modal").classList.contains("open"), "saveRename should close rename modal");
  assert(els.get("dongles-container").innerHTML.includes("Back Patio"), "renamed sensor should render with new name");

  // Delete button removes the sensor via DELETE /api/sensors/:mac.
  assert(els.get("dongles-container").innerHTML.includes("deleteSensor('77AB1234')"), "sensor detail should render Delete button");
  await ctx.deleteSensor("77AB1234");
  assert(!els.get("dongles-container").innerHTML.includes("77AB1234"), "deleted sensor should no longer render in list");
})().catch(e => { console.error(e); process.exit(1); });
"#;

        let js_path = dir.join("dashboard.js");
        std::fs::write(&js_path, &dashboard_js).unwrap();
        let out = tokio::task::spawn_blocking(move || {
            std::process::Command::new("node")
                .arg("-e")
                .arg(harness)
                .env("BASE_URL", &base_url)
                .env("CTRL_URL", format!("http://{}", ctrl_addr))
                .env("DASHBOARD_JS_PATH", &js_path)
                .output()
                .expect("failed to execute node")
        })
        .await
        .unwrap();

        let _ = std::fs::remove_dir_all(&dir);
        assert!(
            out.status.success(),
            "dashboard pairing confirmation JS test failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            !state.sensor_manager.lock().unwrap().get_sensors().contains_key("77AB1234"),
            "Delete button should remove the sensor from SensorManager"
        );
    }

    #[tokio::test]
    async fn delete_sensor_handles_unassociated_associated_and_multi_dongle_nvram() {
        let (_client, state, _status_rx) = start_server(fast_settings()).await;

        let d1 = VirtualDongle::new("DONGLE01", "V1.0")
            .with_sensors(vec!["77ASSOC1".into(), "77MULTI1".into()]);
        let d2 = VirtualDongle::new("DONGLE02", "V1.0")
            .with_sensors(vec!["77MULTI1".into()]);

        let (tx1, _) = mpsc::channel(16);
        let mut e1 = Engine::new(d1.transport(), tx1);
        let _exit1 = e1.start();
        e1.initialize_handshake().await.unwrap();
        assert_eq!(e1.get_sensor_list().await.unwrap(), vec!["77ASSOC1", "77MULTI1"]);

        let (tx2, _) = mpsc::channel(16);
        let mut e2 = Engine::new(d2.transport(), tx2);
        let _exit2 = e2.start();
        e2.initialize_handshake().await.unwrap();
        assert_eq!(e2.get_sensor_list().await.unwrap(), vec!["77MULTI1"]);

        // Queue a delete response for each of the 3 DELETE calls on both dongles.
        let del_ack = crate::protocol::packet::Packet::new_async(0x26, vec![0x01]).to_bytes();
        for _ in 0..2 {
            d1.replay_transport().register_response(crate::protocol::packet::commands::CMD_DELETE_SENSOR, del_ack.clone());
            d2.replay_transport().register_response(crate::protocol::packet::commands::CMD_DELETE_SENSOR, del_ack.clone());
        }

        {
            let mut mgr = state.sensor_manager.lock().unwrap();
            let _ = mgr.load_sensors(&["77UNASS1".into()]);
            mgr.assign_dongle("DONGLE01", &["77ASSOC1".into(), "77MULTI1".into()]);
        }
        {
            let mut engines = state.engines.lock().await;
            engines.insert("DONGLE01".into(), e1);
            engines.insert("DONGLE02".into(), e2);
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = router(Arc::clone(&state)).into_make_service_with_connect_info::<SocketAddr>();
        tokio::spawn(async move { axum::serve(listener, app).await });

        let http = reqwest::Client::new();

        // 1. Unassociated sensor: not in any dongle NVRAM, removed from SensorManager.
        let r1 = http.delete(format!("http://{}/api/sensors/77UNASS1", addr)).send().await.unwrap();
        assert_eq!(r1.status(), StatusCode::OK);
        assert!(!state.sensor_manager.lock().unwrap().get_sensors().contains_key("77UNASS1"));

        // 2. Associated sensor: removed from DONGLE01 paired_sensors (via CMD_DELETE_SENSOR) and SensorManager.
        d1.replay_transport().clear_written();
        let r2 = http.delete(format!("http://{}/api/sensors/77ASSOC1", addr)).send().await.unwrap();
        assert_eq!(r2.status(), StatusCode::OK);
        assert!(!state.sensor_manager.lock().unwrap().get_sensors().contains_key("77ASSOC1"));
        {
            let engines = state.engines.lock().await;
            assert!(!engines["DONGLE01"].has_paired_sensor("77ASSOC1"));
            assert!(engines["DONGLE01"].has_paired_sensor("77MULTI1"));
        }
        assert!(parse_written_commands(&d1.replay_transport().get_written())
            .contains(&crate::protocol::packet::commands::CMD_DELETE_SENSOR));

        // 3. Sensor present in multiple dongles' NVRAMs: CMD_DELETE_SENSOR sent to both dongles and removed from both + SensorManager.
        d1.replay_transport().clear_written();
        d2.replay_transport().clear_written();
        let r3 = http.delete(format!("http://{}/api/sensors/77MULTI1", addr)).send().await.unwrap();
        assert_eq!(r3.status(), StatusCode::OK);
        assert!(!state.sensor_manager.lock().unwrap().get_sensors().contains_key("77MULTI1"));
        {
            let engines = state.engines.lock().await;
            assert!(!engines["DONGLE01"].has_paired_sensor("77MULTI1"));
            assert!(!engines["DONGLE02"].has_paired_sensor("77MULTI1"));
        }
        assert!(parse_written_commands(&d1.replay_transport().get_written())
            .contains(&crate::protocol::packet::commands::CMD_DELETE_SENSOR));
        assert!(parse_written_commands(&d2.replay_transport().get_written())
            .contains(&crate::protocol::packet::commands::CMD_DELETE_SENSOR));
    }

    #[tokio::test]
    async fn sensor_lists_default_to_last_seen_newest_first() {
        use crate::protocol::sensor::WyzeSensor;

        let (event_tx, _) = mpsc::channel(128);
        let (dongle_status_tx, _) = mpsc::channel(8);
        let mut manager = SensorManager::new(
            "/nonexistent/sensors.yaml".to_string(),
            "/nonexistent/state.yaml".to_string(),
        );
        // Deliberately inserted out of order (and out of MAC order) so the
        // test only passes if the endpoints sort by last_seen, newest first.
        for (mac, last_seen) in [
            ("77000001", 1_000u64),
            ("77000003", 3_000u64),
            ("77000002", 2_000u64),
        ] {
            let mut sensor = WyzeSensor::new(
                mac.to_string(),
                SensorType::ContactV2,
                format!("Sensor {}", mac),
            );
            sensor.last_seen = last_seen;
            manager.get_sensors_mut().insert(mac.to_string(), sensor);
        }

        let state = Arc::new(WebState {
            engines: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
            sensor_manager: Arc::new(std::sync::Mutex::new(manager)),
            dongle_names: Arc::new(std::sync::Mutex::new(DonglesConfig::default())),
            dongle_config_path: "/nonexistent/dongles.yaml".to_string(),
            broadcast_tx: tokio::sync::broadcast::channel(16).0,
            event_tx,
            dongle_status_tx,
            bridge_auth_token: None,
            bridge: fast_settings(),
            firmware: None,
            roaming: None,
        });

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = router(Arc::clone(&state)).into_make_service_with_connect_info::<SocketAddr>();
        tokio::spawn(async move { axum::serve(listener, app).await });

        let http = reqwest::Client::new();
        for path in ["/api/sensors", "/api/sensors/cached"] {
            let body: serde_json::Value = http
                .get(format!("http://{}{}", addr, path))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let macs: Vec<&str> = body["sensors"]
                .as_array()
                .unwrap()
                .iter()
                .map(|s| s["mac"].as_str().unwrap())
                .collect();
            assert_eq!(
                macs,
                vec!["77000003", "77000002", "77000001"],
                "{} should list sensors newest-first by last_seen",
                path
            );
        }

        // The dashboard defaults to sorting by sensor name (A-Z).
        let html = http
            .get(format!("http://{}/", addr))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(
            html.contains("let sensorSort = { key: \"name\", dir: \"asc\" }"),
            "dashboard should default to sorting by name, ascending"
        );
    }

    #[test]
    fn dashboard_seclink_modal_opens_without_load_error() {
        let start = HTML_CONTENT.find("<script>").expect("dashboard script tag") + "<script>".len();
        let end = HTML_CONTENT.rfind("</script>").expect("dashboard closing script tag");
        let dashboard_js = &HTML_CONTENT[start..end];
        assert!(HTML_CONTENT.contains("id=\"generic-modal\""));

        let node_available = std::process::Command::new("node")
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success());
        if !node_available {
            return;
        }

        let harness = r#"
const vm = require("vm");
const assert = require("assert");
const scriptCode = require("fs").readFileSync(process.env.DASHBOARD_JS_PATH, "utf8");
const els = new Map();
const mk = () => ({
  innerHTML: "", innerText: "", textContent: "", className: "", value: "",
  classList: { s: new Set(), add(...c){c.forEach(x=>this.s.add(x));}, remove(...c){c.forEach(x=>this.s.delete(x));}, toggle(c,f){if(f===undefined){this.s.has(c)?this.s.delete(c):this.s.add(c);}else if(f)this.s.add(c);else this.s.delete(c);}, contains(c){return this.s.has(c);} },
  contains: () => false,
});
const ctx = {
  console, Date, Math, Number, String, Object, Array, Set, Map, Promise,
  encodeURIComponent, parseInt, isNaN, isFinite,
  setTimeout: () => 1, clearTimeout: () => {}, setInterval: () => 1, clearInterval: () => {},
  CSS: { escape: s => s },
  EventSource: function() {},
  fetch: async (url) => {
    if (url.endsWith("/api/dongles")) {
      return { ok: true, status: 200, json: async () => ({
        dongles: [{
          mac: "77A85A36",
          connected: true,
          sensors: [{
            mac: "77BD514D",
            name: "Test Contact",
            sensor_type: "switch",
            sw_version: "v0.2.23",
            ows_info: { slot: "B", confirmed: true, secured: true, board: "contact-v1" },
            last_seen: Math.floor(Date.now() / 1000) - 30,
            battery: 65,
            battery_raw: 85,
            battery_chemistry: null,
            bat_debug: { idle_mv: 2940, tx_min_mv: 2660, delta_mv: 280, reported_at: 1700000000 },
            signal: -55,
            die_temperature_c: 23,
            event_sequence: 42,
            state: { type: "contact", is_open: false },
            dongle_mac: "77A85A36",
            heard: [],
            online: true,
          }],
        }],
        unassociated_sensors: [],
      }) };
    }
    if (url.endsWith("/api/roaming")) {
      return { ok: true, status: 200, json: async () => ({ enabled: true, status: { security: { state: "unconfigured", needs_setup: true } } }) };
    }
    return { ok: true, status: 200, json: async () => ({}) };
  },
  document: {
    activeElement: null,
    body: { appendChild() {} },
    getElementById: id => { if (!els.has(id)) els.set(id, mk()); return els.get(id); },
    querySelector: () => null,
    querySelectorAll: () => [],
    addEventListener: () => {},
    createElement: () => mk(),
  },
};
vm.createContext(ctx);
vm.runInContext(scriptCode, ctx);
(async () => {
  await ctx.loadDongles();
  const container = els.get("dongles-container").innerHTML;
  assert(!container.includes("Failed to load"), "loadDongles must not fail when needs_setup is true");
  assert(container.includes("OWS🔒"), "OWS sensor should render OWS micro-badge");
  assert(container.includes("setSensorBatteryChemistry('77BD514D'"), "detailCard must render battery chemistry selector");
  assert(container.includes("idle 2.94 V · sag 280 mV"), "detailCard must render bat_debug idle/sag subtitle");
  assert(container.includes("Advanced &amp; Debug"), "dongleActions should include mobile Advanced & Debug details");
  assert(container.includes("openSecLinkModal()"), "security banner should render Set Up Network Key button");
  assert(els.get("generic-modal").classList.contains("open"), "generic modal should auto-open on needs_setup");
  assert(els.get("generic-modal-body").innerHTML.includes("seclink-pass"), "modal body should contain passphrase input");
  ctx.closeModal();
  assert(!els.get("generic-modal").classList.contains("open"), "closeModal should close generic modal");
  ctx.openSecLinkModal();
  assert(els.get("generic-modal").classList.contains("open"), "clicking Set Up Network Key should reopen modal");
})().catch(e => { console.error(e); process.exit(1); });
"#;
        let js_path = std::env::temp_dir().join(format!("w2m_dash_seclink_{}.js", std::process::id()));
        std::fs::write(&js_path, dashboard_js).unwrap();
        let out = std::process::Command::new("node")
            .arg("-e")
            .arg(harness)
            .env("DASHBOARD_JS_PATH", &js_path)
            .output()
            .expect("failed to execute node");
        let _ = std::fs::remove_file(&js_path);
        assert!(
            out.status.success(),
            "seclink modal JS assertion failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    #[test]
    fn dashboard_html_js_handlers_and_ids_are_consistent() {
        use std::collections::HashSet;

        let script_start = HTML_CONTENT.find("<script>").expect("script open") + "<script>".len();
        let script_end = HTML_CONTENT.rfind("</script>").expect("script close");
        let script = &HTML_CONTENT[script_start..script_end];

        // 1. Collect all declared top-level/helper functions in <script>.
        let mut defined_fns: HashSet<String> = HashSet::new();
        for (idx, _) in script.match_indices("function ") {
            let rest = &script[idx + "function ".len()..];
            let name: String = rest
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '$')
                .collect();
            if !name.is_empty() {
                defined_fns.insert(name);
            }
        }
        assert!(defined_fns.len() > 50, "expected >50 JS functions, got {}", defined_fns.len());

        // 2. Scan every inline on*="..." event handler in HTML_CONTENT (including template literals)
        //    and assert every bare function call resolves to a defined function or JS builtin.
        let builtins: HashSet<&str> = [
            "if", "else", "return", "event", "navigator", "document", "window", "console", "this",
            "alert", "confirm", "prompt", "parseInt", "parseFloat", "Boolean", "Number", "String",
            "Array", "Object", "Math", "Date", "JSON", "encodeURIComponent", "decodeURIComponent",
            "setTimeout", "clearTimeout", "setInterval", "clearInterval", "fetch",
        ]
        .into_iter()
        .collect();

        let attrs = [
            "onclick=\"",
            "onchange=\"",
            "oninput=\"",
            "onsubmit=\"",
            "onkeydown=\"",
            "onkeyup=\"",
            "onfocus=\"",
            "onblur=\"",
        ];
        let mut handler_count = 0usize;
        let mut missing_fns = Vec::new();
        for attr in attrs {
            let mut pos = 0;
            while let Some(rel) = HTML_CONTENT[pos..].find(attr) {
                let start = pos + rel + attr.len();
                let Some(end_rel) = HTML_CONTENT[start..].find('"') else { break };
                let handler = &HTML_CONTENT[start..start + end_rel];
                handler_count += 1;
                // Strip single-quoted string literals before scanning for bare `ident(`.
                let mut cleaned = String::with_capacity(handler.len());
                let mut in_sq = false;
                let mut esc = false;
                for ch in handler.chars() {
                    if esc {
                        esc = false;
                        continue;
                    }
                    if ch == '\\' && in_sq {
                        esc = true;
                        continue;
                    }
                    if ch == '\'' {
                        in_sq = !in_sq;
                        continue;
                    }
                    if !in_sq {
                        cleaned.push(ch);
                    }
                }
                let chars: Vec<char> = cleaned.chars().collect();
                let mut k = 0;
                while k < chars.len() {
                    if chars[k].is_ascii_alphabetic() || chars[k] == '_' || chars[k] == '$' {
                        let prev = if k > 0 { Some(chars[k - 1]) } else { None };
                        let start_id = k;
                        while k < chars.len()
                            && (chars[k].is_ascii_alphanumeric() || chars[k] == '_' || chars[k] == '$')
                        {
                            k += 1;
                        }
                        let mut look = k;
                        while look < chars.len() && chars[look].is_whitespace() {
                            look += 1;
                        }
                        if look < chars.len()
                            && chars[look] == '('
                            && prev != Some('.')
                        {
                            let ident: String = chars[start_id..k].iter().collect();
                            if !defined_fns.contains(&ident) && !builtins.contains(ident.as_str()) {
                                missing_fns.push(format!("{} in `{}`", ident, handler));
                            }
                        }
                    } else {
                        k += 1;
                    }
                }
                pos = start + end_rel + 1;
            }
        }
        assert!(handler_count > 50, "expected >50 inline handlers, got {}", handler_count);
        assert!(
            missing_fns.is_empty(),
            "inline HTML handlers call undefined JS functions:\n{}",
            missing_fns.join("\n")
        );

        // 3. Collect all static id="..." attributes in HTML_CONTENT and verify every static
        //    getElementById("...") in <script> targets an existing element ID.
        let mut defined_ids: HashSet<String> = HashSet::new();
        let mut pos = 0;
        while let Some(rel) = HTML_CONTENT[pos..].find("id=\"") {
            let start = pos + rel + 4;
            let Some(end_rel) = HTML_CONTENT[start..].find('"') else { break };
            let id = &HTML_CONTENT[start..start + end_rel];
            if !id.is_empty() && !id.contains("${") {
                defined_ids.insert(id.to_string());
            }
            pos = start + end_rel + 1;
        }
        let mut missing_ids = Vec::new();
        for needle in ["getElementById(\"", "getElementById('"] {
            let quote = needle.chars().last().unwrap();
            let mut p = 0;
            while let Some(rel) = script[p..].find(needle) {
                let start = p + rel + needle.len();
                let Some(end_rel) = script[start..].find(quote) else { break };
                let id = &script[start..start + end_rel];
                if !id.is_empty() && !defined_ids.contains(id) {
                    missing_ids.push(id.to_string());
                }
                p = start + end_rel + 1;
            }
        }
        assert!(
            missing_ids.is_empty(),
            "JS getElementById() references missing HTML IDs: {:?}",
            missing_ids
        );
    }
}
