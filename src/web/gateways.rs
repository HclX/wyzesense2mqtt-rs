//! The gateways (dongles): their list and names, scanning, raw packets.

use super::sensors::*;
use super::server::{RenameRequest, WebState};
use crate::protocol::packet::Packet;
use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;
use tracing::debug;

#[derive(Serialize, Deserialize)]
pub struct DongleStateResponse {
    pub connected: bool,
    pub mac: Option<String>,
    pub version: Option<String>,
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
pub struct RawPacketRequest {
    pub bytes: Vec<u8>,
    pub dongle_mac: String,
}

#[derive(Serialize, Deserialize)]
pub struct RawPacketResponse {
    pub response_bytes: Vec<u8>,
}

// --- GET /api/dongle ---
pub(super) async fn get_dongle_state(State(state): State<Arc<WebState>>) -> impl IntoResponse {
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
pub(super) async fn list_dongles(State(state): State<Arc<WebState>>) -> impl IntoResponse {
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

// --- DELETE /api/dongles/:mac ---
pub(super) async fn forget_dongle(Path(mac): Path<String>, State(state): State<Arc<WebState>>) -> impl IntoResponse {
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
pub(super) async fn rename_dongle(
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
pub(super) async fn get_scan_status(State(state): State<Arc<WebState>>) -> impl IntoResponse {
    let engines = state.engines.lock().await;
    let scanning = engines.values().any(|e| e.is_scanning());
    (StatusCode::OK, Json(ScanResponse { scan_active: scanning })).into_response()
}

// --- POST /api/scan ---
pub(super) async fn toggle_scan(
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

// --- POST /api/raw ---
pub(super) async fn send_raw_packet(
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
