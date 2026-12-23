//! Firmware of gateways, relays and sensors, and the sensors' settings and pending messages.

use super::server::WebState;
use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;

// --- OpenWyzeSense firmware for local USB dongles ---

#[derive(Deserialize)]
pub(super) struct FirmwareRequest {
    dongle: String,
    /// A relay's admin password, when it has one (never stored).
    #[serde(default)]
    password: Option<String>,
    /// Plan hash returned by `POST /api/firmware/plan`, ensuring confirmed target matches.
    #[serde(default)]
    plan_hash: Option<String>,
}

#[derive(Deserialize)]
pub(super) struct GatewayBatchItemRequest {
    kind: crate::firmware::GatewayBatchKind,
    mac: String,
    #[serde(default)]
    plan_hash: Option<String>,
}

#[derive(Deserialize)]
pub(super) struct GatewayBatchRequest {
    items: Vec<GatewayBatchItemRequest>,
    #[serde(default)]
    password: Option<String>,
}

#[derive(Deserialize)]
pub(super) struct FirmwarePlanRequest {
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

pub(super) fn firmware_result(r: Result<crate::firmware::Job, String>) -> (StatusCode, Json<serde_json::Value>) {
    match r {
        Ok(job) => (StatusCode::OK, Json(json!({ "job": job }))),
        Err(e) => (StatusCode::CONFLICT, Json(json!({ "error": e }))),
    }
}

pub(super) fn firmware_unavailable() -> (StatusCode, Json<serde_json::Value>) {
    (StatusCode::NOT_FOUND, Json(json!({ "error": "firmware updates are not available here" })))
}

// GET /api/firmware
pub(super) async fn firmware_status(State(state): State<Arc<WebState>>) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => (StatusCode::OK, Json(f.status().await)),
        None => {
            (StatusCode::OK, Json(json!({ "release": crate::firmware::RELEASE_VERSION, "job": null, "dongles": {} })))
        }
    }
}

// POST /api/firmware/check: trigger an immediate catalog refresh & optional pre-cache
pub(super) async fn firmware_check(State(state): State<Arc<WebState>>) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => match f.sync_catalog().await {
            Ok(catalog) => (StatusCode::OK, Json(json!({ "catalog": catalog }))),
            Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": e }))),
        },
        None => firmware_unavailable(),
    }
}

// POST /api/firmware/plan: resolve fresh pre-flight plan(s) for explicit confirmation dialog
pub(super) async fn firmware_plan(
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
pub(super) async fn firmware_install(
    State(state): State<Arc<WebState>>,
    Json(req): Json<FirmwareRequest>,
) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => {
            firmware_result(f.start_install_confirmed(&req.dongle.to_uppercase(), req.plan_hash.as_deref()).await)
        }
        None => firmware_unavailable(),
    }
}

// POST /api/firmware/confirm: flash the job in review
pub(super) async fn firmware_confirm(State(state): State<Arc<WebState>>) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => firmware_result(f.confirm().await),
        None => firmware_unavailable(),
    }
}

// POST /api/firmware/cancel: drop the job in review
pub(super) async fn firmware_cancel(State(state): State<Arc<WebState>>) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => match f.cancel() {
            Ok(()) => (StatusCode::OK, Json(json!({ "job": f.job() }))),
            Err(e) => (StatusCode::CONFLICT, Json(json!({ "error": e }))),
        },
        None => firmware_unavailable(),
    }
}

// POST /api/firmware/restore {dongle}: stock firmware back from its backup
pub(super) async fn firmware_restore(
    State(state): State<Arc<WebState>>,
    Json(req): Json<FirmwareRequest>,
) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => firmware_result(f.start_restore(&req.dongle.to_uppercase()).await),
        None => firmware_unavailable(),
    }
}

// POST /api/firmware/relay {dongle, password?, plan_hash?}: a bridged relay's own firmware
pub(super) async fn firmware_relay(
    State(state): State<Arc<WebState>>,
    Json(req): Json<FirmwareRequest>,
) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => firmware_result(
            f.start_relay_update_confirmed(&req.dongle.to_uppercase(), req.password, req.plan_hash.as_deref()).await,
        ),
        None => firmware_unavailable(),
    }
}

// POST /api/firmware/gateways/batch {items: [{kind, mac, plan_hash?}], password?}: rolling gateway update
pub(super) async fn firmware_gateways_batch(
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
pub(super) async fn firmware_gateways_batch_cancel(State(state): State<Arc<WebState>>) -> impl IntoResponse {
    let Some(f) = &state.firmware else { return firmware_unavailable() };
    match f.cancel_gateway_batch() {
        Ok(batch) => (StatusCode::OK, Json(json!({ "gateway_batch": batch }))),
        Err(e) => (StatusCode::CONFLICT, Json(json!({ "error": e }))),
    }
}

// POST /api/firmware/gateways/batch/dismiss: dismiss a finished rolling gateway batch banner
pub(super) async fn firmware_gateways_batch_dismiss(State(state): State<Arc<WebState>>) -> impl IntoResponse {
    let Some(f) = &state.firmware else { return firmware_unavailable() };
    let dismissed = f.dismiss_gateway_batch();
    (StatusCode::OK, Json(json!({ "dismissed": dismissed })))
}

#[derive(Deserialize)]
pub(super) struct SensorUpdateRequest {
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
pub(super) async fn firmware_sensors(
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
pub(super) struct SensorCancelRequest {
    #[serde(default)]
    mac: Option<String>,
}

// POST /api/firmware/sensors/cancel {mac?}
pub(super) async fn firmware_sensors_cancel(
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
pub(super) struct DismissRequest {
    #[serde(default)]
    id: Option<u64>,
}

// POST /api/firmware/dismiss {id?}
pub(super) async fn firmware_dismiss(State(state): State<Arc<WebState>>, body: axum::body::Bytes) -> impl IntoResponse {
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
pub(super) async fn firmware_sensors_dismiss(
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
pub(super) async fn firmware_sensor_refresh_info(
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
pub(super) async fn firmware_sensor_config_get(
    Path(mac): Path<String>,
    State(state): State<Arc<WebState>>,
) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => (StatusCode::OK, Json(json!(f.sensor_config_view(&mac)))),
        None => firmware_unavailable(),
    }
}

#[derive(Deserialize)]
pub(super) struct SensorConfigSetRequest {
    #[serde(default)]
    params: std::collections::BTreeMap<u8, crate::protocol::ows::TlvValue>,
    #[serde(default)]
    reset_all: bool,
}

// POST /api/firmware/sensors/:mac/config: update desired config shadow and stage CFG_SET (0x06)
pub(super) async fn firmware_sensor_config_set(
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
pub(super) async fn firmware_sensor_config_refresh(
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
pub(super) struct SensorActionRequest {
    action: String,
    #[serde(default)]
    seconds: Option<u8>,
}

// POST /api/firmware/sensors/:mac/action: one-shot APP_OWS_CMD (identify, reboot, ping)
pub(super) async fn firmware_sensor_action(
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
pub(super) struct CancelDownlinkRequest {
    kind: String,
    mac: String,
    #[serde(default)]
    op: Option<u8>,
}

// POST /api/downlinks/cancel: cancel a pending downlink (config, action, enroll, migrate)
pub(super) async fn downlinks_cancel(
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
pub(super) async fn firmware_overrides_get(State(state): State<Arc<WebState>>) -> impl IntoResponse {
    match &state.firmware {
        Some(f) => (StatusCode::OK, Json(json!({ "overrides": f.overrides() }))),
        None => firmware_unavailable(),
    }
}

#[derive(Deserialize)]
pub(super) struct DeviceOverrideRequest {
    mac: String,
    #[serde(flatten)]
    override_cfg: crate::firmware::DeviceOverride,
}

// POST /api/firmware/overrides/device
pub(super) async fn firmware_overrides_set_device(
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
pub(super) async fn firmware_overrides_delete_device(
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
pub(super) async fn firmware_overrides_upsert_rule(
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
pub(super) async fn firmware_overrides_delete_rule(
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
pub(super) struct LocalArtifactUploadFile {
    filename: String,
    data_b64: String,
}

#[derive(Deserialize)]
pub(super) struct LocalArtifactUploadRequest {
    id: String,
    product: String,
    #[serde(default)]
    version: Option<String>,
    #[serde(default)]
    note: Option<String>,
    files: Vec<LocalArtifactUploadFile>,
}

// POST /api/firmware/local: upload & validate a custom/hotfix local firmware artifact
pub(super) async fn firmware_local_upload(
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
pub(super) async fn firmware_local_delete(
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
