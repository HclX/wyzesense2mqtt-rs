//! `/ws/bridge`: a dongle or an ESP relay that connects over a WebSocket.

use super::server::WebState;
use crate::engine::Engine;
use crate::gateway::mqtt::DongleStatus;
use crate::transport::GatewayTransport;
use axum::extract::ws::{CloseFrame, Message, WebSocket};
use axum::{extract::State, extract::ws::WebSocketUpgrade, http::StatusCode, response::IntoResponse};
use futures_util::SinkExt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio_stream::StreamExt;
use tracing::{debug, error, info, warn};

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

pub(super) type BridgeReader = Arc<tokio::sync::Mutex<crate::transport::WsStream>>;

pub(super) type BridgeWriter = Arc<tokio::sync::Mutex<crate::transport::WsSink>>;

// --- GET /ws/bridge ---
pub(super) async fn ws_bridge_handler(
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

pub(super) async fn handle_bridge_connection(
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
pub(super) async fn heartbeat(writer: &BridgeWriter, pongs: &AtomicU64, interval: Duration, max_missed: u32) {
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
pub(super) async fn close_bridge(reader: &BridgeReader, writer: &BridgeWriter, code: u16, reason: &str) {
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
pub(super) fn inject_discovery_events(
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
