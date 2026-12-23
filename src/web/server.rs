use crate::engine::{Engine, EnginesMap};
use crate::protocol::packet::Packet;

use crate::protocol::telemetry::SensorType;
use crate::transport::GatewayTransport;
use serde_json::json;

use axum::{
    Json, Router,
    extract::ws::WebSocketUpgrade,
    extract::{Path, State},
    http::StatusCode,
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

use axum::extract::ws::{CloseFrame, Message, WebSocket};
use futures_util::SinkExt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tower_http::cors::{Any, CorsLayer};
use tracing::{debug, error, info, warn};

use crate::config::dongles::DonglesConfig;
use crate::gateway::mqtt::DongleStatus;
use crate::protocol::sensor::SensorManager;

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
    ws.on_upgrade(move |socket| handle_bridge_connection(socket, state, remote_addr, device_path)).into_response()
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
        let sent =
            tokio::time::timeout(interval, async { writer.lock().await.send(Message::Ping(Vec::new())).await }).await;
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
                dongle_mac: None,
                overheard_short: None,
            };
            let _ = event_tx.try_send(dummy);
        }
    }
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

// --- GET /api/dongle ---
async fn get_dongle_state(State(state): State<Arc<WebState>>) -> impl IntoResponse {
    let engines = state.engines.lock().await;
    if let Some((_mac, engine)) = engines.iter().next() {
        Json(DongleStateResponse {
            connected: true,
            mac: engine.dongle_mac().map(|s| s.to_string()),
            version: engine.dongle_version().map(|s| s.to_string()),
        })
    } else {
        Json(DongleStateResponse { connected: false, mac: None, version: None })
    }
}

// --- GET /api/dongles ---
async fn list_dongles(State(state): State<Arc<WebState>>) -> impl IntoResponse {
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
    let ows: std::collections::HashMap<String, Option<serde_json::Value>> =
        engines.keys().map(|mac| (mac.clone(), state.roaming.as_ref().and_then(|r| r.gateway_json(mac)))).collect();
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs();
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
            ows_version: ows_entry.and_then(|o| o.get("version")).and_then(|v| v.as_str()).map(|s| s.to_string()),
            roaming: ows_entry.and_then(|o| o.get("roaming")).and_then(|v| v.as_bool()).unwrap_or(false),
        });
    }

    // Group sensors by dongle_mac from the single source of truth (SensorManager)
    let mut listed_macs: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut dongles: Vec<serde_json::Value> = engines
        .iter()
        .map(|(mac, engine)| {
            listed_macs.insert(mac.clone());
            let sensors: Vec<serde_json::Value> = manager
                .get_sensors()
                .values()
                .filter(|s| s.dongle_mac.as_deref() == Some(mac.as_str()))
                .map(|s| with_conflict(sensor_info_to_json(s)))
                .collect();
            let sensor_count = sensors.len();

            serde_json::json!({
                "mac": mac,
                "name": names.name_of(mac),
                "version": engine.dongle_version(),
                "scanning": engine.is_scanning(),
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
        })
        .collect();

    // Include persisted offline gateways (e.g. currently rebooting for OTA or disconnected).
    for (mac, gw) in manager.get_gateways().iter() {
        if engines.contains_key(mac) {
            continue;
        }
        listed_macs.insert(mac.clone());
        let sensors: Vec<serde_json::Value> = manager
            .get_sensors()
            .values()
            .filter(|s| s.dongle_mac.as_deref() == Some(mac.as_str()))
            .map(|s| with_conflict(sensor_info_to_json(s)))
            .collect();
        let sensor_count = sensors.len();
        let ows_offline = gw.ows_version.as_ref().map(|v| {
            serde_json::json!({
                "version": v,
                "roaming": gw.roaming,
            })
        });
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
    let unassociated: Vec<serde_json::Value> = manager
        .get_sensors()
        .values()
        .filter(|s| s.dongle_mac.as_deref().is_none_or(|m| !listed_macs.contains(m)))
        .map(|s| with_conflict(sensor_info_to_json(s)))
        .collect();

    let dongle_names: std::collections::HashMap<String, String> =
        names.dongles.iter().map(|(k, v)| (k.clone(), v.name.clone())).collect();

    Json(json!({
        "dongles": dongles,
        "unassociated_sensors": unassociated,
        "dongle_names": dongle_names,
    }))
}

fn sensor_info_to_json(s: &crate::protocol::sensor::WyzeSensor) -> serde_json::Value {
    let mut heard: Vec<serde_json::Value> =
        s.heard.iter().map(|(mac, (rssi, at))| serde_json::json!({ "mac": mac, "rssi": rssi, "at": at })).collect();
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
async fn list_sensors(State(state): State<Arc<WebState>>) -> impl IntoResponse {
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
async fn list_cached_sensors(State(state): State<Arc<WebState>>) -> impl IntoResponse {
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

// --- DELETE /api/sensors/:mac ---
async fn unpair_sensor(Path(mac): Path<String>, State(state): State<Arc<WebState>>) -> impl IntoResponse {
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
    (StatusCode::OK, Json(SuccessResponse { success: true, message: format!("Sensor {} successfully unlinked", mac) }))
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
async fn forget_dongle(Path(mac): Path<String>, State(state): State<Arc<WebState>>) -> impl IntoResponse {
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
        Ok(_) => (StatusCode::NOT_FOUND, Json(json!({ "error": format!("Offline gateway {} not found", mac_up) })))
            .into_response(),
        Err(e) => {
            (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": format!("Could not forget gateway: {}", e) })))
                .into_response()
        }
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
        Err(e) => {
            (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": format!("could not save dongle name: {}", e) })))
                .into_response()
        }
    }
}

// --- GET /api/scan ---
async fn get_scan_status(State(state): State<Arc<WebState>>) -> impl IntoResponse {
    let engines = state.engines.lock().await;
    let scanning = engines.values().any(|e| e.is_scanning());
    (StatusCode::OK, Json(ScanResponse { scan_active: scanning })).into_response()
}

// --- POST /api/scan ---
async fn toggle_scan(State(state): State<Arc<WebState>>, Json(payload): Json<ScanRequest>) -> impl IntoResponse {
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
                return (StatusCode::NOT_FOUND, Json(json!({ "error": format!("Dongle {} not found", dongle_mac) })))
                    .into_response();
            }
        }
    };
    if let (true, Some(r)) = (payload.enable, &state.roaming)
        && let Err(e) = r.prepare_pairing(&dongle_mac).await
    {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "error": format!("Cannot pair on dongle {}: {}", dongle_mac, e) })),
        )
            .into_response();
    }
    match engine.set_scan(payload.enable).await {
        Ok(_) => {
            let _ = state.broadcast_tx.send(());
            (StatusCode::OK, Json(ScanResponse { scan_active: payload.enable })).into_response()
        }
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
async fn roaming_join(State(state): State<Arc<WebState>>, Json(req): Json<RoamingJoinRequest>) -> impl IntoResponse {
    let Some(r) = &state.roaming else {
        return (StatusCode::NOT_FOUND, Json(json!({ "error": "roaming is not enabled" })));
    };
    match r.join_primary_network(&req.gateway, req.confirm_wipe).await {
        Ok(res) => (StatusCode::OK, Json(res)),
        Err(crate::roaming::JoinError::NeedsConfirmation { gateway, target_network, sensors }) => (
            StatusCode::CONFLICT,
            Json(json!({
                "needs_confirm": true,
                "gateway": gateway,
                "target_network": target_network,
                "affected_sensors": sensors,
                "error": format!("Gateway {} currently has {} paired sensor(s) that will be cleared and require re-pairing.", gateway, sensors.len()),
            })),
        ),
        Err(crate::roaming::JoinError::Error(msg)) => (StatusCode::BAD_REQUEST, Json(json!({ "error": msg }))),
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
        crate::roaming::NetworkKeyAction::GenerateRandom { confirm_overwrite: req.confirm_overwrite }
    } else if let Some(passphrase) = req.passphrase.filter(|s| !s.is_empty()) {
        crate::roaming::NetworkKeyAction::Passphrase { passphrase, confirm_overwrite: req.confirm_overwrite }
    } else if let Some(key_hex) = req.key_hex.filter(|s| !s.trim().is_empty()) {
        crate::roaming::NetworkKeyAction::HexKey { key_hex, confirm_overwrite: req.confirm_overwrite }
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
async fn roaming_enroll_secured(State(state): State<Arc<WebState>>, body: axum::body::Bytes) -> impl IntoResponse {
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
async fn roaming_migrate_sensors(State(state): State<Arc<WebState>>, body: axum::body::Bytes) -> impl IntoResponse {
    let req: MigrateSensorsRequest = if body.iter().all(|b| b.is_ascii_whitespace()) {
        MigrateSensorsRequest::default()
    } else {
        serde_json::from_slice(&body).unwrap_or_default()
    };
    let Some(f) = &state.firmware else {
        return firmware_unavailable();
    };
    match f.migrate_sensors_to_roaming(req.gateway.as_deref(), req.mac.as_deref()).await {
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
        None => {
            (StatusCode::OK, Json(json!({ "release": crate::firmware::RELEASE_VERSION, "job": null, "dongles": {} })))
        }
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
async fn firmware_plan(State(state): State<Arc<WebState>>, Json(req): Json<FirmwarePlanRequest>) -> impl IntoResponse {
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
            if let Some(m) = req.mac
                && !macs.contains(&m)
            {
                macs.push(m);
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
        Some(f) => {
            firmware_result(f.start_install_confirmed(&req.dongle.to_uppercase(), req.plan_hash.as_deref()).await)
        }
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
    let items = req.items.into_iter().map(|it| (it.kind, it.mac, it.plan_hash)).collect();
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
async fn firmware_sensors(
    State(state): State<Arc<WebState>>,
    Json(req): Json<SensorUpdateRequest>,
) -> impl IntoResponse {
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
async fn firmware_sensors_cancel(State(state): State<Arc<WebState>>, body: axum::body::Bytes) -> impl IntoResponse {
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
async fn firmware_dismiss(State(state): State<Arc<WebState>>, body: axum::body::Bytes) -> impl IntoResponse {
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
async fn firmware_sensors_dismiss(State(state): State<Arc<WebState>>, body: axum::body::Bytes) -> impl IntoResponse {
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
async fn firmware_sensor_config_get(Path(mac): Path<String>, State(state): State<Arc<WebState>>) -> impl IntoResponse {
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
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("unknown sensor action {:?}", other) })));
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
    match f.register_local_artifact(&req.id, &req.product, req.version.as_deref(), req.note, decoded).await {
        Ok(artifact) => (StatusCode::OK, Json(json!({ "artifact": artifact }))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
    }
}

// DELETE /api/firmware/local/:id
async fn firmware_local_delete(Path(id): Path<String>, State(state): State<Arc<WebState>>) -> impl IntoResponse {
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
                )
                    .into_response();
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
async fn trigger_chime(Path(mac): Path<String>, State(state): State<Arc<WebState>>) -> impl IntoResponse {
    // Clone engines to avoid holding lock across await
    let engine_clones: Vec<Engine> = {
        let engines = state.engines.lock().await;
        engines.values().cloned().collect()
    };
    for mut engine in engine_clones {
        let _ = engine.play_chime(&mac).await;
    }
    (StatusCode::OK, Json(SuccessResponse { success: true, message: format!("Chime triggered on {}", mac) }))
        .into_response()
}

// --- POST /api/fix ---
async fn fix_sensors(State(state): State<Arc<WebState>>, body: axum::body::Bytes) -> impl IntoResponse {
    let req: FixRequest = if body.iter().all(|b| b.is_ascii_whitespace()) {
        FixRequest::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(r) => r,
            Err(e) => {
                return (StatusCode::BAD_REQUEST, Json(json!({ "error": e.to_string() }))).into_response();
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
                    return (StatusCode::NOT_FOUND, Json(json!({ "error": format!("Dongle {} not found", mac) })))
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
                    let is_invalid =
                        mac.chars().any(|c| !c.is_alphanumeric()) || invalid_ghosts.contains(&mac.as_str());
                    if is_invalid && engine.delete_sensor(&mac).await.is_ok() {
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
                return (StatusCode::NOT_FOUND, format!("Dongle {} not found", payload.dongle_mac)).into_response();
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
                Ok(resp) => {
                    (StatusCode::OK, Json(RawPacketResponse { response_bytes: resp.to_bytes() })).into_response()
                }
                Err(e) => {
                    (StatusCode::INTERNAL_SERVER_ERROR, format!("Dongle failed raw execution: {}", e)).into_response()
                }
            }
        }
        Err(e) => {
            (StatusCode::BAD_REQUEST, format!("Failed to parse input bytes as Packet structure: {}", e)).into_response()
        }
    }
}

/// The dashboard: `static/index.html` with its style, its script and the version put in, so that it stays one answer and
/// one binary.
static HTML_CONTENT: LazyLock<String> = LazyLock::new(|| {
    include_str!("static/index.html")
        .replace("@@STYLE@@", include_str!("static/dashboard.css"))
        .replace("@@VERSION@@", env!("CARGO_PKG_VERSION"))
        .replace("@@SCRIPT@@", include_str!("static/dashboard.js"))
});

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::packet::{PacketPayload, commands};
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
    async fn pump_until<F: std::future::Future>(
        client: &mut Client,
        dongle: &mut ReplayTransport,
        until: F,
    ) -> F::Output {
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

    /// The three files make one whole page, with nothing left to fill in.
    #[test]
    fn dashboard_is_one_page() {
        assert!(!HTML_CONTENT.contains("@@"), "a placeholder was not filled in");
        assert!(HTML_CONTENT.contains(concat!("v", env!("CARGO_PKG_VERSION"), "</span>")));
        for (tag, inside) in [("style", "body {"), ("script", "function loadDongles(")] {
            let start = HTML_CONTENT.find(&format!("<{tag}>")).expect("opening tag");
            let end = HTML_CONTENT.rfind(&format!("</{tag}>")).expect("closing tag");
            assert!(HTML_CONTENT[start..end].contains(inside), "{tag} is not in its place");
        }
        // The page would end at the first of these inside the script.
        assert_eq!(HTML_CONTENT.matches("</script>").count(), HTML_CONTENT.matches("<script").count());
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
            if let Some(Ok(WsMessage::Binary(data))) = client.next().await
                && Packet::parse(&data).is_ok_and(|(p, _)| p.cmd() == commands::CMD_INQUIRY)
            {
                break;
            }
        }
        let status =
            tokio::time::timeout(Duration::from_secs(5), pump_until(&mut client, &mut transport, status_rx.recv()))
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

        let status =
            tokio::time::timeout(Duration::from_secs(5), pump_until(&mut client, &mut transport, status_rx.recv()))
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

        let (code, reason, _) =
            tokio::time::timeout(Duration::from_secs(2), read_until_close(&mut client)).await.expect("no close frame");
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
        dongle
            .replay_transport()
            .register_response(commands::CMD_SEND_KEYPAD, Packet::new_ack(commands::CMD_SEND_KEYPAD).to_bytes());
        let keypad_pkt =
            Packet::new_async((commands::CMD_SEND_KEYPAD & 0xFF) as u8, b"77KEYPAD\x01".to_vec()).to_bytes();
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
        d1.replay_transport()
            .register_response(commands::CMD_GET_R1, Packet::new_async(0x22, vec![0x42; 16]).to_bytes());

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
            vec![commands::CMD_GET_R1, commands::CMD_SET_SCAN, commands::CMD_VERIFY_SENSOR,],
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

        let mut manager =
            SensorManager::new("/nonexistent/sensors.yaml".to_string(), "/nonexistent/state.yaml".to_string());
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
        let body: serde_json::Value =
            http.get(format!("http://{}/api/dongles", addr)).send().await.unwrap().json().await.unwrap();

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

        let mut manager =
            SensorManager::new("/nonexistent/sensors.yaml".to_string(), "/nonexistent/state.yaml".to_string());
        let mut live = WyzeSensor::new("77000001".to_string(), SensorType::ContactV2, "Live Sensor".to_string());
        live.is_online = true;
        live.dongle_mac = Some("DONGLE01".to_string());
        manager.get_sensors_mut().insert("77000001".to_string(), live);
        let mut offline = WyzeSensor::new("77000002".to_string(), SensorType::MotionV2, "Offline Sensor".to_string());
        offline.is_online = false;
        offline.last_seen = 1_000;
        manager.get_sensors_mut().insert("77000002".to_string(), offline);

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
        let body: serde_json::Value =
            http.get(format!("http://{}/api/dongles", addr)).send().await.unwrap().json().await.unwrap();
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

        let html = http.get(format!("http://{}/", addr)).send().await.unwrap().text().await.unwrap();
        assert!(
            html.contains("sensor-row.offline") && html.contains("sensor-card.offline"),
            "dashboard should style offline sensor rows and cards"
        );

        // Execute the served dashboard script against the real /api/dongles
        // payload when Node is available (always present on ubuntu-latest CI).
        let node_available =
            std::process::Command::new("node").arg("--version").output().is_ok_and(|o| o.status.success());
        if !node_available {
            assert!(
                std::env::var_os("CI").is_none(),
                "node must be available in CI to run dashboard behavioural assertions"
            );
            return;
        }

        let script_start =
            html.find("<script>\n").expect("inline dashboard <script> should exist") + "<script>\n".len();
        let script_end = html[script_start..].find("</script>").expect("closing </script> should exist") + script_start;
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
        assert!(out.status.success(), "dashboard JS assertion failed: {}", String::from_utf8_lossy(&out.stderr));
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
        let mut existing = WyzeSensor::new("77000001".to_string(), SensorType::ContactV2, "Front Door".to_string());
        existing.dongle_mac = Some("DONGLE0A".to_string());
        manager.get_sensors_mut().insert("77000001".to_string(), existing);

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
        let html = reqwest::Client::new().get(format!("{}/", base_url)).send().await.unwrap().text().await.unwrap();
        assert!(
            html.contains("id=\"pair-confirm-modal\""),
            "dashboard should render the pairing confirmation modal element"
        );

        let node_available =
            std::process::Command::new("node").arg("--version").output().is_ok_and(|o| o.status.success());
        if !node_available {
            let _ = std::fs::remove_dir_all(&dir);
            assert!(
                std::env::var_os("CI").is_none(),
                "node must be available in CI to run dashboard behavioural assertions"
            );
            return;
        }

        let script_start =
            html.find("<script>\n").expect("inline dashboard <script> should exist") + "<script>\n".len();
        let script_end = html[script_start..].find("</script>").expect("closing </script> should exist") + script_start;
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
                        st.sensor_manager.lock().unwrap().get_sensors_mut().insert("77AB1234".to_string(), s);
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

        let d1 = VirtualDongle::new("DONGLE01", "V1.0").with_sensors(vec!["77ASSOC1".into(), "77MULTI1".into()]);
        let d2 = VirtualDongle::new("DONGLE02", "V1.0").with_sensors(vec!["77MULTI1".into()]);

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
            d1.replay_transport()
                .register_response(crate::protocol::packet::commands::CMD_DELETE_SENSOR, del_ack.clone());
            d2.replay_transport()
                .register_response(crate::protocol::packet::commands::CMD_DELETE_SENSOR, del_ack.clone());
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
        assert!(
            parse_written_commands(&d1.replay_transport().get_written())
                .contains(&crate::protocol::packet::commands::CMD_DELETE_SENSOR)
        );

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
        assert!(
            parse_written_commands(&d1.replay_transport().get_written())
                .contains(&crate::protocol::packet::commands::CMD_DELETE_SENSOR)
        );
        assert!(
            parse_written_commands(&d2.replay_transport().get_written())
                .contains(&crate::protocol::packet::commands::CMD_DELETE_SENSOR)
        );
    }

    #[tokio::test]
    async fn sensor_lists_default_to_last_seen_newest_first() {
        use crate::protocol::sensor::WyzeSensor;

        let (event_tx, _) = mpsc::channel(128);
        let (dongle_status_tx, _) = mpsc::channel(8);
        let mut manager =
            SensorManager::new("/nonexistent/sensors.yaml".to_string(), "/nonexistent/state.yaml".to_string());
        // Deliberately inserted out of order (and out of MAC order) so the
        // test only passes if the endpoints sort by last_seen, newest first.
        for (mac, last_seen) in [("77000001", 1_000u64), ("77000003", 3_000u64), ("77000002", 2_000u64)] {
            let mut sensor = WyzeSensor::new(mac.to_string(), SensorType::ContactV2, format!("Sensor {}", mac));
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
            let body: serde_json::Value =
                http.get(format!("http://{}{}", addr, path)).send().await.unwrap().json().await.unwrap();
            let macs: Vec<&str> =
                body["sensors"].as_array().unwrap().iter().map(|s| s["mac"].as_str().unwrap()).collect();
            assert_eq!(
                macs,
                vec!["77000003", "77000002", "77000001"],
                "{} should list sensors newest-first by last_seen",
                path
            );
        }

        // The dashboard defaults to sorting by sensor name (A-Z).
        let html = http.get(format!("http://{}/", addr)).send().await.unwrap().text().await.unwrap();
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

        let node_available =
            std::process::Command::new("node").arg("--version").output().is_ok_and(|o| o.status.success());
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
        assert!(out.status.success(), "seclink modal JS assertion failed: {}", String::from_utf8_lossy(&out.stderr));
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
            let name: String =
                rest.chars().take_while(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '$').collect();
            if !name.is_empty() {
                defined_fns.insert(name);
            }
        }
        assert!(defined_fns.len() > 50, "expected >50 JS functions, got {}", defined_fns.len());

        // 2. Scan every inline on*="..." event handler in HTML_CONTENT (including template literals)
        //    and assert every bare function call resolves to a defined function or JS builtin.
        let builtins: HashSet<&str> = [
            "if",
            "else",
            "return",
            "event",
            "navigator",
            "document",
            "window",
            "console",
            "this",
            "alert",
            "confirm",
            "prompt",
            "parseInt",
            "parseFloat",
            "Boolean",
            "Number",
            "String",
            "Array",
            "Object",
            "Math",
            "Date",
            "JSON",
            "encodeURIComponent",
            "decodeURIComponent",
            "setTimeout",
            "clearTimeout",
            "setInterval",
            "clearInterval",
            "fetch",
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
                        if look < chars.len() && chars[look] == '(' && prev != Some('.') {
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
        assert!(missing_ids.is_empty(), "JS getElementById() references missing HTML IDs: {:?}", missing_ids);
    }
}
