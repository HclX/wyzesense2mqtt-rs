//! The paired sensors: list, names, battery type, removal, pairing, repair, chime.

use super::server::{RenameRequest, SuccessResponse, WebState};
use crate::engine::Engine;
use crate::protocol::telemetry::SensorType;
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
pub struct SensorsListResponse {
    pub sensors: Vec<crate::config::state::PersistedSensorState>,
}

#[derive(Deserialize)]
pub struct BatteryChemistryRequest {
    /// `"auto"` / `null` / empty clears the override; otherwise `"coin_3v"`,
    /// `"alkaline_2x"`, `"alkaline_1x"`, or `"mains"`.
    #[serde(default)]
    pub battery_chemistry: Option<String>,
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

pub(super) fn sensor_info_to_json(s: &crate::protocol::sensor::WyzeSensor) -> serde_json::Value {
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
pub(super) async fn list_sensors(State(state): State<Arc<WebState>>) -> impl IntoResponse {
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
pub(super) async fn list_cached_sensors(State(state): State<Arc<WebState>>) -> impl IntoResponse {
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
pub(super) async fn unpair_sensor(Path(mac): Path<String>, State(state): State<Arc<WebState>>) -> impl IntoResponse {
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
pub(super) async fn rename_sensor(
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
pub(super) async fn set_sensor_battery_chemistry(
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

// --- POST /api/verify ---
pub(super) async fn verify_scanned_sensor(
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
pub(super) async fn trigger_chime(Path(mac): Path<String>, State(state): State<Arc<WebState>>) -> impl IntoResponse {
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
pub(super) async fn fix_sensors(State(state): State<Arc<WebState>>, body: axum::body::Bytes) -> impl IntoResponse {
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
