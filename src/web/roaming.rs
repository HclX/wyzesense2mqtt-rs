//! Roaming between OpenWyzeSense gateways and the network key.

use super::firmware::firmware_unavailable;
use super::server::WebState;
use axum::{Json, extract::State, http::StatusCode, response::IntoResponse};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;

// --- GET /api/roaming ---
pub(super) async fn roaming_status(State(state): State<Arc<WebState>>) -> impl IntoResponse {
    match &state.roaming {
        Some(r) => (StatusCode::OK, Json(json!({ "enabled": true, "status": r.status_json() }))),
        None => (StatusCode::OK, Json(json!({ "enabled": false }))),
    }
}

#[derive(Deserialize)]
pub(super) struct RoamingJoinRequest {
    gateway: String,
    #[serde(default)]
    confirm_wipe: bool,
}

#[derive(Deserialize)]
pub(super) struct RoamingSetPrimaryRequest {
    gateway: String,
}

// --- POST /api/roaming/join ---
pub(super) async fn roaming_join(
    State(state): State<Arc<WebState>>,
    Json(req): Json<RoamingJoinRequest>,
) -> impl IntoResponse {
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
pub(super) async fn roaming_set_primary(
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
pub(super) struct NetworkKeyRequest {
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
pub(super) async fn roaming_network_key(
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
pub(super) struct EnrollSecuredRequest {
    #[serde(default)]
    mac: Option<String>,
}

// --- POST /api/roaming/enroll-secured {mac?} ---
pub(super) async fn roaming_enroll_secured(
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
pub(super) struct MigrateSensorsRequest {
    #[serde(default)]
    gateway: Option<String>,
    #[serde(default)]
    mac: Option<String>,
}

// --- POST /api/roaming/migrate-sensors {gateway?, mac?} ---
pub(super) async fn roaming_migrate_sensors(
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
    match f.migrate_sensors_to_roaming(req.gateway.as_deref(), req.mac.as_deref()).await {
        Ok(res) => (StatusCode::OK, Json(res)),
        Err(msg) => (StatusCode::BAD_REQUEST, Json(json!({ "error": msg }))),
    }
}
