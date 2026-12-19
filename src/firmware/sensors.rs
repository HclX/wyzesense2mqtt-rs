//! Persistent multi-gateway buttonless sensor OTA queue & executor.
//!
//! Confirmed sensor OTA requests are persisted to `state/ota_queue.yaml` and
//! dispatched independently per gateway in waves of up to 8 sensors sharing
//! the same `(board, artifact_source)`:
//!
//! - While waiting for a sensor's next heartbeat/wake-up (`PendingCheckIn`),
//!   roaming remains active; if the sensor hands over to another gateway, its
//!   offer automatically follows it.
//! - Once block transfer starts (`Updating`), roaming handovers for that
//!   sensor are paused until transfer finishes.
//! - After the sensor reboots (`OTA_DONE_OK`), an optional asynchronous
//!   `Verifying` step waits for `OWS_SUB_SENSOR_INFO` (`0x24`) — or actively
//!   polls via `OWS_SUB_REQ_SENSOR_INFO` (`0x25`, 8-byte MAC) — to confirm
//!   the new slot (`Verified`) or detect a probation rollback (`RolledBack`).

use super::{unix_now, ArtifactSource, DeviceKind, Firmware, OtaHistoryEntry, UpgradePlan};
use crate::protocol::packet::Packet;
use ows_host::host;
use ows_host::ota::{self, Event, Ota, Outcome, Targets};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{info, warn};

const OWS_TIMEOUT: Duration = Duration::from_secs(3);
/// Maximum sensors staged simultaneously on one gateway (matches `GW_MAX_OTA_TARGETS`).
const MAX_WAVE_TARGETS: usize = 8;
/// How long to wait after `OTA_DONE_OK` before actively requesting `0x25` sensor info.
const VERIFY_POLL_DELAY: Duration = Duration::from_secs(65);
/// Maximum time to wait for post-OTA verification before settling to `Done` (unverified).
const VERIFY_TIMEOUT: Duration = Duration::from_secs(180);
/// Maximum automatic cooldown retries before settling to terminal Failed (#87).
const MAX_AUTO_RETRIES: u8 = 4;
/// Maximum cooldown backoff cap (2 hours).
const MAX_COOLDOWN_SECS: u64 = 7200;
/// Battery threshold (mV) for retrying legacy `2 (refused)` outcomes before firmware splits status 5 (#87).
const LEGACY_LOW_BAT_RETRY_MV: f32 = 2150.0;
/// `OTA_DEFERRED_BATTERY` status code (openwyzesense#134).
const OTA_STATUS_DEFERRED_BATTERY: u8 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SensorState {
    /// Waiting for an offer slot or an earlier wave on this gateway.
    Queued,
    /// Offer staged on gateway: waiting for sensor's next check-in (or optional short press).
    PendingCheckIn,
    /// Receiving firmware blocks over the air.
    Updating,
    /// Recoverable abort (battery low / RF loss / stall / single bad CRC); waiting for cooldown before re-staging (#87).
    CoolingDown,
    /// Rebooted into new slot; waiting for probation confirmation (`OWS_SUB_SENSOR_INFO`).
    Verifying,
    /// Transfer finished (unverified or legacy sensor).
    Done,
    /// Confirmed running and persisted on target version via `OWS_SUB_SENSOR_INFO`.
    Verified,
    /// Sensor rebooted back onto its old version (probation rollback).
    RolledBack,
    /// Sensor turned the update down (different board, already on this version, or low battery).
    Refused,
    Failed,
    /// Pending window expired without check-in.
    TimedOut,
    /// Cancelled by user.
    Stopped,
}

impl SensorState {
    /// Ready for or actively participating in a gateway wave right now (excludes `CoolingDown` so other waves are never blocked).
    pub fn active(self) -> bool {
        matches!(self, SensorState::Queued | SensorState::PendingCheckIn | SensorState::Updating)
    }

    /// Non-terminal and persisted across restarts (includes `CoolingDown` and `Verifying`).
    pub fn in_progress(self) -> bool {
        matches!(
            self,
            SensorState::Queued
                | SensorState::PendingCheckIn
                | SensorState::Updating
                | SensorState::CoolingDown
                | SensorState::Verifying
        )
    }

    pub fn terminal(self) -> bool {
        matches!(
            self,
            SensorState::Done
                | SensorState::Verified
                | SensorState::RolledBack
                | SensorState::Refused
                | SensorState::Failed
                | SensorState::TimedOut
                | SensorState::Stopped
        )
    }
}

struct OtaPinGuard {
    roaming: Option<Arc<crate::roaming::Roaming>>,
    mac: String,
}

impl OtaPinGuard {
    fn new(roaming: &Option<Arc<crate::roaming::Roaming>>, mac: &str) -> Self {
        if let Some(r) = roaming {
            r.pin_for_ota(mac);
        }
        Self {
            roaming: roaming.clone(),
            mac: mac.to_string(),
        }
    }
}

impl Drop for OtaPinGuard {
    fn drop(&mut self) {
        if let Some(r) = &self.roaming {
            r.unpin_for_ota(&self.mac);
        }
    }
}

/// One persisted sensor OTA entry in `state/ota_queue.yaml`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PendingSensorOta {
    pub id: u64,
    pub mac: String,
    pub board: String,
    pub product: String,
    pub gateway: String,
    #[serde(default)]
    pub from_version: Option<String>,
    #[serde(default)]
    pub from_version_u32: Option<u32>,
    pub target_version: String,
    #[serde(default)]
    pub target_version_u32: Option<u32>,
    pub artifact_source: ArtifactSource,
    pub rule_source: String,
    #[serde(default)]
    pub legacy_button_hint: bool,
    pub state: SensorState,
    #[serde(default)]
    pub done: usize,
    #[serde(default)]
    pub total: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Number of automatic retries scheduled so far (persisted across restarts, capped at `MAX_AUTO_RETRIES`).
    #[serde(default)]
    pub retry_count: u8,
    /// Whether `1 (bad CRC)` has already been retried once for this queue item.
    #[serde(default)]
    pub bad_crc_retried: bool,
    /// Earliest Unix timestamp to re-stage when `state == CoolingDown`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after: Option<u64>,
    /// Last recoverable/terminal outcome label (e.g. `"deferred_battery"`, `"gave_up"`, `"stalled"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_outcome: Option<String>,
    /// Optional 16-bit detail from `OTA_DONE` (e.g. measured `battery_mv` for `OTA_DEFERRED_BATTERY`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_detail_mv: Option<u16>,
    /// First block offset requested by the sensor in the latest attempt (>0 indicates flash resume).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resumed_offset: Option<usize>,
    pub created_at: u64,
    pub updated_at: u64,
}

impl PendingSensorOta {
    pub fn active(&self) -> bool {
        self.state.active()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SensorRow {
    pub mac: String,
    pub state: SensorState,
    pub done: usize,
    pub total: usize,
    pub message: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SensorStep {
    Download,
    Running,
    Done,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SensorJob {
    pub id: u64,
    pub gateway: String,
    /// "contact-v1" or "motion-v1".
    pub board: String,
    pub target: String,
    pub step: SensorStep,
    pub message: Option<String>,
    pub sensors: Vec<SensorRow>,
}

impl SensorJob {
    pub fn active(&self) -> bool {
        matches!(self.step, SensorStep::Download | SensorStep::Running)
    }
}

/// Which sensor board (as the release manifest names it) a sensor type maps to.
pub fn board_of(t: crate::protocol::telemetry::SensorType) -> Option<&'static str> {
    match t {
        crate::protocol::telemetry::SensorType::ContactV1 => Some("contact-v1"),
        crate::protocol::telemetry::SensorType::MotionV1 => Some("motion-v1"),
        _ => None,
    }
}

/// How long a gateway's reading of a sensor counts.
const HEARD_FOR: Duration = Duration::from_secs(3600);
const BETTER_DB: i16 = 10;

/// How strongly `gateway` heard the sensor within the last hour.
pub fn recent(s: &crate::protocol::sensor::WyzeSensor, gateway: &str) -> Option<i8> {
    let (rssi, at) = s.heard.get(gateway)?;
    (unix_now().saturating_sub(*at) <= HEARD_FOR.as_secs()).then_some(*rssi)
}

/// The gateway that heard the sensor best within the last hour.
pub fn best_gateway(s: &crate::protocol::sensor::WyzeSensor) -> Option<(String, i8)> {
    s.heard
        .keys()
        .filter_map(|g| recent(s, g).map(|r| (g.clone(), r)))
        .max_by_key(|(_, r)| *r)
}

fn mac_bytes(mac: &str) -> Result<[u8; 8], String> {
    let up = mac.to_ascii_uppercase();
    up.as_bytes().try_into().map_err(|_| format!("{} is not a sensor MAC", mac))
}

impl Firmware {
    pub fn sensor_job(&self) -> Option<SensorJob> {
        self.sensor_job.lock().unwrap().clone()
    }

    pub fn pending_sensor_queue(&self) -> Vec<PendingSensorOta> {
        self.pending_queue.lock().unwrap().clone()
    }

    pub(super) fn has_active_sensor_ota_on(&self, gateway: &str) -> bool {
        self.pending_queue
            .lock()
            .unwrap()
            .iter()
            .any(|q| q.gateway == gateway && q.active())
    }

    fn has_updating_sensor_on(&self, gateway: &str) -> bool {
        self.pending_queue
            .lock()
            .unwrap()
            .iter()
            .any(|q| q.gateway == gateway && q.state == SensorState::Updating)
    }

    fn save_queue_locked(&self, queue: &[PendingSensorOta]) {
        // Persist active, cooling-down, and verifying items so they survive restarts.
        let active: Vec<&PendingSensorOta> = queue.iter().filter(|q| q.state.in_progress()).collect();
        if let Some(parent) = self.queue_path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let tmp = self.queue_path.with_extension("tmp");
        if let Ok(yaml) = serde_yaml::to_string(&active) {
            if std::fs::write(&tmp, yaml).is_ok() {
                let _ = std::fs::rename(&tmp, &self.queue_path);
            }
        }
    }

    fn sync_legacy_sensor_job_locked(&self, queue: &[PendingSensorOta]) {
        let mut slot = self.sensor_job.lock().unwrap();
        let Some(job) = slot.as_mut() else { return };
        let mut any_active = false;
        let mut any_failed = false;
        let mut all_stopped = true;
        for row in &mut job.sensors {
            if let Some(item) = queue.iter().rev().find(|q| q.mac == row.mac) {
                row.state = item.state;
                row.done = item.done;
                row.total = item.total;
                row.message = item.message.clone();
            }
            if row.state.active() || row.state == SensorState::CoolingDown {
                any_active = true;
            }
            if matches!(row.state, SensorState::Failed | SensorState::RolledBack) {
                any_failed = true;
            }
            if row.state != SensorState::Stopped {
                all_stopped = false;
            }
        }
        if !any_active && job.active() {
            job.step = if all_stopped {
                SensorStep::Cancelled
            } else if any_failed && job.message.is_some() {
                SensorStep::Failed
            } else {
                SensorStep::Done
            };
        }
    }

    fn mutate_queue(&self, f: impl FnOnce(&mut Vec<PendingSensorOta>)) {
        {
            let mut q = self.pending_queue.lock().unwrap();
            f(&mut q);
            self.save_queue_locked(&q);
            self.sync_legacy_sensor_job_locked(&q);
        }
        let _ = self.broadcast_tx.send(());
    }

    /// The gateway a sensor talks to, starting from the one the user picked.
    pub fn gateway_for(&self, picked: &str, sensor: &str) -> String {
        if let Some(owner) = self.roaming.as_ref().and_then(|r| r.roaming_owner(picked, sensor)) {
            return owner;
        }
        let manager = self.local.sensor_manager.lock().unwrap();
        if let Some(s) = manager.get_sensors().get(sensor) {
            if let Some((best, best_rssi)) = best_gateway(s) {
                let here = recent(s, picked);
                if best != picked && here.is_none_or(|h| best_rssi as i16 >= h as i16 + BETTER_DB) {
                    return best;
                }
            }
        }
        picked.to_string()
    }

    /// Enqueues one or more confirmed sensor updates (may span multiple gateways, boards,
    /// or per-sensor override versions) into the persistent Pending OTA queue.
    pub async fn enqueue_sensor_updates(
        self: &Arc<Self>,
        macs: Vec<String>,
        picked_gateway: Option<&str>,
        expected_plans: Option<&HashMap<String, String>>,
    ) -> Result<Vec<PendingSensorOta>, String> {
        if macs.is_empty() {
            return Err("choose at least one sensor".into());
        }
        let mut unique_macs = Vec::new();
        for m in macs {
            let up = m.to_ascii_uppercase();
            mac_bytes(&up)?;
            if !unique_macs.contains(&up) {
                unique_macs.push(up);
            }
        }

        // Resolve and validate every target sensor before mutating the queue.
        let mut resolved: Vec<(String, String, Option<u32>, UpgradePlan)> = Vec::new();
        for mac in &unique_macs {
            let plan = self.plan_for_sensor(mac, picked_gateway).await?;
            if let Some(expected) = expected_plans {
                match expected.get(mac) {
                    Some(want_hash) if plan.plan_hash == *want_hash => {}
                    _ => {
                        return Err(format!(
                            "plan for sensor {} changed since preview; review and confirm again",
                            mac
                        ));
                    }
                }
            }
            if !plan.blockers.is_empty() {
                return Err(format!("sensor {}: {}", mac, plan.blockers.join("; ")));
            }
            if plan.artifact_source.is_none() || plan.target_version.is_none() {
                return Err(format!("sensor {}: no firmware target resolved", mac));
            }
            let gw = self.resolve_sensor_gateway(mac, picked_gateway).await?;
            if let Some(j) = self.job().filter(|j| j.step.active() && j.dongle == gw) {
                return Err(format!("a firmware job is running on gateway {}", j.dongle));
            }
            let from_u32 = {
                let mgr = self.local.sensor_manager.lock().unwrap();
                mgr.get_sensors()
                    .get(mac)
                    .and_then(|s| s.ows_info.as_ref().map(|i| i.version_u32))
            }
            .or_else(|| {
                plan.current_version
                    .as_deref()
                    .and_then(crate::protocol::ows::OwsVersion::parse)
                    .map(|v| v.0)
            });
            resolved.push((mac.clone(), gw, from_u32, plan));
        }

        let now = unix_now();
        let mut created = Vec::new();
        let mut gateways_to_wake: HashSet<String> = HashSet::new();

        self.mutate_queue(|q| {
            // Remove finished entries for sensors being re-queued; reject if already in progress.
            for (mac, gw, from_u32, plan) in resolved {
                if q.iter().any(|existing| existing.mac == mac && existing.state.in_progress()) {
                    continue;
                }
                q.retain(|existing| existing.mac != mac);
                let board = plan
                    .product
                    .strip_prefix("sensor-")
                    .unwrap_or(&plan.product)
                    .to_string();
                let item = PendingSensorOta {
                    id: self.alloc_id(),
                    mac: mac.clone(),
                    board,
                    product: plan.product.clone(),
                    gateway: gw.clone(),
                    from_version: plan.current_version.clone(),
                    from_version_u32: from_u32,
                    target_version: plan.target_version.clone().unwrap_or_default(),
                    target_version_u32: plan.target_version_u32,
                    artifact_source: plan.artifact_source.clone().unwrap(),
                    rule_source: plan.rule_source.clone(),
                    legacy_button_hint: plan.legacy_button_hint,
                    state: SensorState::Queued,
                    done: 0,
                    total: 0,
                    message: None,
                    retry_count: 0,
                    bad_crc_retried: false,
                    retry_after: None,
                    last_outcome: None,
                    last_detail_mv: None,
                    resumed_offset: None,
                    created_at: now,
                    updated_at: now,
                };
                gateways_to_wake.insert(gw);
                created.push(item.clone());
                q.push(item);
            }
        });

        // Fill `from_version_u32` from SensorManager for rollback detection
        {
            let mgr = self.local.sensor_manager.lock().unwrap();
            let mut q = self.pending_queue.lock().unwrap();
            for item in q.iter_mut() {
                if item.from_version_u32.is_none() {
                    item.from_version_u32 = mgr
                        .get_sensors()
                        .get(&item.mac)
                        .and_then(|s| s.ows_info.as_ref().map(|i| i.version_u32));
                }
            }
            self.save_queue_locked(&q);
        }

        if let Some(first) = created.first() {
            let mut slot = self.sensor_job.lock().unwrap();
            *slot = Some(SensorJob {
                id: first.id,
                gateway: first.gateway.clone(),
                board: first.board.clone(),
                target: first.target_version.clone(),
                step: SensorStep::Download,
                message: None,
                sensors: created
                    .iter()
                    .map(|c| SensorRow {
                        mac: c.mac.clone(),
                        state: SensorState::Queued,
                        done: 0,
                        total: 0,
                        message: None,
                    })
                    .collect(),
            });
        }
        let _ = self.broadcast_tx.send(());

        for gw in gateways_to_wake {
            self.ensure_gateway_worker(gw);
        }
        Ok(created)
    }

    async fn resolve_sensor_gateway(&self, mac: &str, picked: Option<&str>) -> Result<String, String> {
        let base = match picked {
            Some(p) => p.to_ascii_uppercase(),
            None => {
                let mgr = self.local.sensor_manager.lock().unwrap();
                let s = mgr
                    .get_sensors()
                    .get(mac)
                    .ok_or_else(|| format!("sensor {} is unknown", mac))?;
                best_gateway(s)
                    .map(|(g, _)| g)
                    .or_else(|| s.dongle_mac.clone())
                    .ok_or_else(|| format!("sensor {} has no associated gateway", mac))?
            }
        };
        let gw = self.gateway_for(&base, mac);
        if !self.engines.lock().await.contains_key(&gw) {
            return Err(format!("gateway {} is not connected", gw));
        }
        let ours = self.roaming.as_ref().and_then(|r| r.gateway_json(&gw));
        let supported = ours
            .as_ref()
            .and_then(|g| g["flags_supported"].as_str().and_then(|h| u32::from_str_radix(h, 16).ok()))
            .ok_or("sensors update only through a gateway running OpenWyzeSense")?;
        if supported & host::FLAG_OTA == 0 {
            return Err("this gateway's firmware can't update sensors; update the gateway first".into());
        }
        Ok(gw)
    }

    /// Legacy/direct helper: starts a sensor update for `macs` of `board` routed from `picked`.
    pub async fn start_sensor_update(
        self: &Arc<Self>,
        picked: &str,
        macs: Vec<String>,
        board: &str,
    ) -> Result<SensorJob, String> {
        let macs: Vec<String> = macs.iter().map(|m| m.to_ascii_uppercase()).collect();
        let mut routes: Vec<(String, String)> = macs
            .iter()
            .map(|m| (m.clone(), self.gateway_for(picked, m)))
            .collect();
        routes.sort_by(|a, b| a.1.cmp(&b.1));
        let gateway_owned = routes
            .first()
            .map(|(_, g)| g.clone())
            .unwrap_or_else(|| picked.to_string());
        if routes.iter().any(|(_, g)| *g != gateway_owned) {
            let list: Vec<String> = routes.iter().map(|(m, g)| format!("{} via {}", m, g)).collect();
            return Err(format!(
                "these sensors talk to different gateways ({}): update them one gateway at a time",
                list.join(", ")
            ));
        }
        if !matches!(
            board,
            "contact-v1" | "motion-v1" | "leak-v2" | "climate-v2" | "launchpad"
        ) {
            return Err(format!("no sensor firmware for board {}", board));
        }
        if macs.is_empty() {
            return Err("choose at least one sensor".into());
        }
        for m in &macs {
            mac_bytes(m)?;
        }
        // Validate gateway connectivity & OWS OTA capability
        let _ = self.resolve_sensor_gateway(&macs[0], Some(picked)).await?;
        if let Some(j) = self.job().filter(|j| j.step.active()) {
            return Err(format!("a firmware job is running on dongle {}", j.dongle));
        }
        if self.has_active_sensor_ota_on(&gateway_owned) {
            return Err(format!("a sensor update is already running on gateway {}", gateway_owned));
        }

        // Resolve target from catalog for `sensor-{board}` even if sensor isn't in SensorManager yet.
        let product = format!("sensor-{}", board);
        let (target_ver, target_u32, source, rule_source) = {
            let cat = self.catalog.lock().await;
            let rel = cat
                .catalog()
                .releases
                .get(super::REPO_OWS)
                .and_then(|rels| rels.iter().find(|r| r.has_product(&product)))
                .cloned()
                .ok_or_else(|| format!("no {} release available in catalog", product))?;
            (
                rel.version.clone(),
                rel.effective_version_u32(),
                ArtifactSource::CatalogRelease { repo: super::REPO_OWS.into(), version: rel.version },
                format!("Auto (latest {})", cat.channel()),
            )
        };

        let now = unix_now();
        let job_id = self.alloc_id();
        self.mutate_queue(|q| {
            for m in &macs {
                q.retain(|e| e.mac != *m);
                q.push(PendingSensorOta {
                    id: self.alloc_id(),
                    mac: m.clone(),
                    board: board.to_string(),
                    product: product.clone(),
                    gateway: gateway_owned.clone(),
                    from_version: None,
                    from_version_u32: None,
                    target_version: target_ver.clone(),
                    target_version_u32: target_u32,
                    artifact_source: source.clone(),
                    rule_source: rule_source.clone(),
                    legacy_button_hint: false,
                    state: SensorState::Queued,
                    done: 0,
                    total: 0,
                    message: None,
                    retry_count: 0,
                    bad_crc_retried: false,
                    retry_after: None,
                    last_outcome: None,
                    last_detail_mv: None,
                    resumed_offset: None,
                    created_at: now,
                    updated_at: now,
                });
            }
        });

        let job = SensorJob {
            id: job_id,
            gateway: gateway_owned.clone(),
            board: board.to_string(),
            target: target_ver,
            step: SensorStep::Download,
            message: None,
            sensors: macs
                .iter()
                .map(|m| SensorRow {
                    mac: m.clone(),
                    state: SensorState::Queued,
                    done: 0,
                    total: 0,
                    message: None,
                })
                .collect(),
        };
        *self.sensor_job.lock().unwrap() = Some(job.clone());
        let _ = self.broadcast_tx.send(());

        self.ensure_gateway_worker(gateway_owned);
        Ok(job)
    }

    /// Cancels either one specific sensor MAC or all active sensor updates.
    pub fn cancel_sensor_update(&self) -> Result<(), String> {
        self.cancel_pending_sensor(None)
    }

    pub fn cancel_pending_sensor(&self, mac: Option<&str>) -> Result<(), String> {
        let target_mac = mac.map(|m| m.to_ascii_uppercase());
        let mut affected_gateways: HashSet<String> = HashSet::new();
        let mut cancelled_items: Vec<PendingSensorOta> = Vec::new();
        let mut found = false;
        let now = unix_now();

        self.mutate_queue(|q| {
            for item in q.iter_mut() {
                let matches = match &target_mac {
                    Some(m) => item.mac == *m,
                    None => true,
                };
                if matches && (item.active() || item.state == SensorState::CoolingDown) {
                    found = true;
                    affected_gateways.insert(item.gateway.clone());
                    item.state = SensorState::Stopped;
                    item.retry_after = None;
                    item.message = Some("Cancelled by user".into());
                    item.updated_at = now;
                    cancelled_items.push(item.clone());
                }
            }
        });

        for item in cancelled_items {
            self.record_history(OtaHistoryEntry {
                time: now,
                kind: DeviceKind::Sensor,
                mac: item.mac,
                product: item.product,
                from_version: item.from_version,
                target_version: Some(item.target_version),
                rule_source: item.rule_source,
                outcome: "cancelled".into(),
                message: item.message,
            });
        }

        if !found && !self.sensor_job().is_some_and(|j| j.active()) {
            return Err("no sensor update is running".into());
        }

        if let Some(r) = &self.roaming {
            if let Some(m) = &target_mac {
                r.unpin_for_ota(m);
            } else {
                let q = self.pending_queue.lock().unwrap();
                for item in q.iter() {
                    r.unpin_for_ota(&item.mac);
                }
            }
        }

        if target_mac.is_none() {
            self.sensor_cancel.notify_waiters();
        }
        let workers = self.gateway_workers.lock().unwrap();
        for gw in affected_gateways {
            if let Some(notify) = workers.get(&gw) {
                notify.notify_one();
            }
        }
        Ok(())
    }

    /// Remove terminal (finished) sensor OTA entries from the in-memory queue so dismissed
    /// completion banners stay dismissed across reloads and in the OTA Manager Queue tab.
    /// Terminal outcomes are already recorded in `history`.
    pub fn dismiss_sensor_queue(&self, id: Option<u64>) -> usize {
        let mut removed = 0usize;
        self.mutate_queue(|q| {
            let before = q.len();
            q.retain(|item| {
                let matches = id.is_none_or(|want| item.id == want);
                !(matches && item.state.terminal())
            });
            removed = before.saturating_sub(q.len());
        });
        removed
    }

    /// Sends `OWS_SUB_REQ_SENSOR_INFO` (`0x25`, 8-byte MAC) to a sensor's owning gateway.
    pub async fn request_sensor_info(&self, mac: &str) -> Result<bool, String> {
        let mac = mac.to_ascii_uppercase();
        let gw = self.resolve_sensor_gateway(&mac, None).await?;
        let mut engine = self
            .engines
            .lock()
            .await
            .get(&gw)
            .cloned()
            .ok_or_else(|| format!("gateway {} is not connected", gw))?;
        engine.ows_request_sensor_info(&mac).await.map_err(|e| e.to_string())
    }

    /// Spawns verification tasks for any `Verifying` items recovered from `ota_queue.yaml` on startup.
    pub(super) fn resume_verifying_items(self: &Arc<Self>) {
        if !self.verify_after_ota {
            return;
        }
        let items: Vec<PendingSensorOta> = self
            .pending_queue
            .lock()
            .unwrap()
            .iter()
            .filter(|q| q.state == SensorState::Verifying)
            .cloned()
            .collect();
        for item in items {
            let pin = OtaPinGuard::new(&self.roaming, &item.mac);
            let me = Arc::clone(self);
            tokio::spawn(async move {
                me.verify_sensor_after_ota(item, pin).await;
            });
        }
    }

    /// Background supervisor: recovers persisted pending OTA items across daemon/gateway restarts,
    /// expires timed-out pending items, and follows roaming owner changes while `PendingCheckIn`.
    pub(super) async fn run_pending_queue_supervisor(self: &Arc<Self>) {
        loop {
            tokio::time::sleep(self.supervisor_tick).await;
            let now = unix_now();
            let timeout_secs = self.pending_timeout.as_secs();
            let mut gateways_to_wake: HashSet<String> = HashSet::new();
            let mut gateways_to_notify: HashSet<String> = HashSet::new();

            // Check cooldown readiness, expiry, & roaming owner changes for waiting sensors
            let connected: HashSet<String> = self.engines.lock().await.keys().cloned().collect();
            let mut expired_entries = Vec::new();

            self.mutate_queue(|q| {
                for item in q.iter_mut() {
                    if !item.active() && item.state != SensorState::CoolingDown {
                        continue;
                    }
                    // Expire if waiting too long without completing
                    if item.state != SensorState::Updating && now.saturating_sub(item.created_at) > timeout_secs {
                        item.state = SensorState::TimedOut;
                        item.retry_after = None;
                        item.message = Some("Pending update expired without sensor check-in".into());
                        item.updated_at = now;
                        gateways_to_notify.insert(item.gateway.clone());
                        expired_entries.push(item.clone());
                        continue;
                    }
                    // Transition CoolingDown -> Queued once cooldown expires (keeps same image & retry_count)
                    if item.state == SensorState::CoolingDown {
                        let ready = item.retry_after.is_none_or(|t| now >= t);
                        if ready {
                            info!(
                                "Sensor OTA {}: cooldown elapsed (retry {}/{}); re-queuing {}",
                                item.mac, item.retry_count, MAX_AUTO_RETRIES, item.target_version
                            );
                            item.state = SensorState::Queued;
                            item.retry_after = None;
                            item.resumed_offset = None;
                            item.updated_at = now;
                        }
                    }
                    // While not actively transferring, follow roaming owner changes
                    if matches!(
                        item.state,
                        SensorState::PendingCheckIn | SensorState::Queued | SensorState::CoolingDown
                    ) {
                        if let Some(new_owner) = self
                            .roaming
                            .as_ref()
                            .and_then(|r| r.roaming_owner(&item.gateway, &item.mac))
                        {
                            if new_owner != item.gateway && connected.contains(&new_owner) {
                                info!(
                                    "Sensor OTA {}: roaming moved sensor from {} to {}; re-staging on new owner",
                                    item.mac, item.gateway, new_owner
                                );
                                gateways_to_notify.insert(item.gateway.clone());
                                item.gateway = new_owner.clone();
                                if item.state != SensorState::CoolingDown {
                                    item.state = SensorState::Queued;
                                    gateways_to_wake.insert(new_owner);
                                }
                                item.updated_at = now;
                                continue;
                            }
                        }
                    }
                    if item.active() && connected.contains(&item.gateway) {
                        gateways_to_wake.insert(item.gateway.clone());
                    }
                }
            });

            for exp in expired_entries {
                self.record_history(OtaHistoryEntry {
                    time: now,
                    kind: DeviceKind::Sensor,
                    mac: exp.mac,
                    product: exp.product,
                    from_version: exp.from_version,
                    target_version: Some(exp.target_version),
                    rule_source: exp.rule_source,
                    outcome: "timed_out".into(),
                    message: exp.message,
                });
            }

            {
                let workers = self.gateway_workers.lock().unwrap();
                for gw in gateways_to_notify {
                    if let Some(n) = workers.get(&gw) {
                        n.notify_one();
                    }
                }
            }
            for gw in gateways_to_wake {
                self.ensure_gateway_worker(gw);
            }
            self.reconcile_pending_configs().await;
            self.reconcile_pending_enrollments().await;
            self.reconcile_pending_migrations().await;

            // Self-heal leaked FLAG_OTA on idle connected gateways (e.g. after gateway disconnect mid-wave).
            if let Some(roaming) = &self.roaming {
                let busy_gws: HashSet<String> = {
                    let workers = self.gateway_workers.lock().unwrap();
                    let q = self.pending_queue.lock().unwrap();
                    workers
                        .keys()
                        .cloned()
                        .chain(q.iter().filter(|i| i.active()).map(|i| i.gateway.clone()))
                        .collect()
                };
                for gw in &connected {
                    if busy_gws.contains(gw) {
                        continue;
                    }
                    if let Some(enabled) = roaming.gateway_flags_enabled(gw) {
                        if enabled & host::FLAG_OTA != 0 {
                            let engine = { self.engines.lock().await.get(gw).cloned() };
                            if let Some(mut engine) = engine {
                                let _ = engine.write_raw(&Ota::cancel()).await;
                                let cleared = enabled & !host::FLAG_OTA;
                                match engine.ows_set_flags(cleared).await {
                                    Ok(f) => {
                                        info!("Cleared stale FLAG_OTA on idle gateway {} (flags now {:08X})", gw, f.enabled);
                                        roaming.update_gateway_flags(gw, f.enabled);
                                        let _ = self.broadcast_tx.send(());
                                    }
                                    Err(e) => warn!("Clearing stale FLAG_OTA on gateway {} failed: {}", gw, e),
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    fn ensure_gateway_worker(self: &Arc<Self>, gateway: String) {
        let mut workers = self.gateway_workers.lock().unwrap();
        if workers.contains_key(&gateway) {
            return;
        }
        let notify = Arc::new(tokio::sync::Notify::new());
        workers.insert(gateway.clone(), Arc::clone(&notify));
        drop(workers);

        let me = Arc::clone(self);
        tokio::spawn(async move {
            me.run_gateway_worker(&gateway, notify).await;
            me.gateway_workers.lock().unwrap().remove(&gateway);
        });
    }

    /// Runs waves sequentially on one gateway until no active items remain for `gateway`.
    async fn run_gateway_worker(self: &Arc<Self>, gateway: &str, wake: Arc<tokio::sync::Notify>) {
        loop {
            // Re-check latest ows_info before staging (#76): if a queued sensor was updated
            // meanwhile (by wire, another host, or a newer wave), mark it already up to date
            // instead of staging an offer that will be refused.
            let mut stale_done: Vec<PendingSensorOta> = Vec::new();
            let now = unix_now();
            self.mutate_queue(|q| {
                for item in q.iter_mut() {
                    if item.gateway != gateway || !item.active() {
                        continue;
                    }
                    if let Some(cur_ver) = self.stale_up_to_date_version(item) {
                        info!(
                            "Skipping stale sensor OTA queue item for {}: already running {} (target {})",
                            item.mac, cur_ver, item.target_version
                        );
                        item.state = SensorState::Done;
                        item.retry_after = None;
                        item.last_outcome = Some("up_to_date".into());
                        item.message = Some(format!("Already up to date ({})", cur_ver));
                        item.updated_at = now;
                        stale_done.push(item.clone());
                    }
                }
            });
            for item in stale_done {
                self.record_history(OtaHistoryEntry {
                    time: now,
                    kind: DeviceKind::Sensor,
                    mac: item.mac,
                    product: item.product,
                    from_version: item.from_version,
                    target_version: Some(item.target_version),
                    rule_source: item.rule_source,
                    outcome: "up_to_date".into(),
                    message: item.message,
                });
            }

            // Pick next wave: first active item on this gateway defines `(product, artifact_source)`
            let wave: Vec<PendingSensorOta> = {
                let q = self.pending_queue.lock().unwrap();
                let Some(first) = q.iter().find(|i| i.gateway == gateway && i.active()) else {
                    break;
                };
                let key = (first.product.clone(), first.artifact_source.clone());
                q.iter()
                    .filter(|i| i.gateway == gateway && i.active() && (i.product.clone(), i.artifact_source.clone()) == key)
                    .take(MAX_WAVE_TARGETS)
                    .cloned()
                    .collect()
            };
            if wave.is_empty() {
                break;
            }
            let engine = { self.engines.lock().await.get(gateway).cloned() };
            let Some(engine) = engine else {
                // Gateway offline right now; supervisor will wake us when it reconnects.
                break;
            };
            let res = self.run_wave(engine, gateway, &wave, Arc::clone(&wake)).await;
            if let Err(e) = res {
                warn!("Sensor OTA wave on gateway {} failed: {}", gateway, e);
                let wave_macs: HashSet<String> = wave.iter().map(|w| w.mac.clone()).collect();
                let now = unix_now();
                self.mutate_queue(|q| {
                    for item in q.iter_mut() {
                        if wave_macs.contains(&item.mac) && item.active() {
                            item.state = SensorState::Failed;
                            item.message = Some(e.clone());
                            item.updated_at = now;
                        }
                    }
                });
                if let Some(j) = self.sensor_job.lock().unwrap().as_mut() {
                    if j.gateway == gateway {
                        j.step = SensorStep::Failed;
                        j.message = Some(e);
                    }
                }
                let _ = self.broadcast_tx.send(());
                break;
            }
        }
    }

    async fn run_wave(
        self: &Arc<Self>,
        mut engine: crate::engine::Engine,
        gateway: &str,
        wave: &[PendingSensorOta],
        wake: Arc<tokio::sync::Notify>,
    ) -> Result<(), String> {
        let product = &wave[0].product;
        let source = &wave[0].artifact_source;
        let (version, builds) = self.fetch_sensor_slots_for_source(source, product).await?;
        let image_total = builds[0].len();
        let targets: Vec<[u8; 8]> = wave
            .iter()
            .map(|w| mac_bytes(&w.mac))
            .collect::<Result<_, _>>()?;
        let wave_macs: HashSet<String> = wave.iter().map(|w| w.mac.clone()).collect();

        // Best-effort prefetch any wave sensor's active catalog release if not yet cached locally,
        // so fresh installs can synthesize intra-page CAP_DELTA patches immediately.
        let mut to_prefetch: Vec<String> = Vec::new();
        {
            let cat = self.catalog.lock().await;
            for w in wave {
                for ver in cat.uncached_matching_release_versions(
                    product,
                    w.from_version.as_deref(),
                    w.from_version_u32,
                ) {
                    if !to_prefetch.contains(&ver) {
                        to_prefetch.push(ver);
                    }
                }
            }
        }
        let repo = super::catalog::repo_for_product(product).to_string();
        for ver in to_prefetch {
            let src = ArtifactSource::CatalogRelease { repo: repo.clone(), version: ver };
            let _ = self.fetch_sensor_slots_for_source(&src, product).await;
        }

        let mut ota = Ota::new(builds, Targets::Macs(targets), self.pending_timeout, Instant::now())
            .map_err(|e| e.to_string())?;
        let mut base_builds = 0usize;
        for pair in self.cached_sensor_slot_pairs(product).await {
            if ota.add_base_build(pair).is_ok() {
                base_builds += 1;
            }
        }
        let (board_id, build) = ota.build();
        info!(
            "Sensor OTA wave on {}: {} ({:08X}) build {} for {} sensor(s) (base_builds={})",
            gateway,
            version,
            board_id,
            build,
            wave.len(),
            base_builds
        );

        let before = engine
            .ows_probe(OWS_TIMEOUT)
            .await
            .map_err(|e| format!("reading the gateway's flags: {}", e))?
            .ok_or("the gateway doesn't answer as OpenWyzeSense")?;
        let mut rx = engine.subscribe_ota();
        let mut pinned_macs: HashSet<String> = HashSet::new();
        let mut last_progress: HashMap<String, Instant> = HashMap::new();
        let mut stalled_macs: HashSet<String> = HashSet::new();
        let mut wave_finished_normally = false;
        let mut wave_rotated = false;
        let mut last_wave_activity = Instant::now();
        let wave_board = wave[0].board.clone();
        let wave_len = wave.len();

        // Surface why other queued sensors on this gateway are waiting (#72).
        self.mutate_queue(|q| {
            let hint = format!(
                "Waiting behind {} wave ({} sensor{})",
                wave_board,
                wave_len,
                if wave_len == 1 { "" } else { "s" }
            );
            for item in q.iter_mut() {
                if item.gateway == gateway
                    && item.state == SensorState::Queued
                    && !wave_macs.contains(&item.mac)
                {
                    item.message = Some(hint.clone());
                }
            }
        });

        let res = async {
            let enabled_flags = engine
                .ows_set_flags(before.enabled | host::FLAG_OTA)
                .await
                .map_err(|e| format!("turning the gateway's update flag on: {}", e))?;
            if let Some(r) = &self.roaming {
                r.update_gateway_flags(gateway, enabled_flags.enabled);
            }
            if let Some(j) = self.sensor_job.lock().unwrap().as_mut() {
                if j.gateway == gateway {
                    j.target = version.clone();
                    j.step = SensorStep::Running;
                }
            }
            let _ = self.broadcast_tx.send(());

            for p in ota.start() {
                engine.write_raw(&p).await.map_err(|e| e.to_string())?;
            }

            loop {
                if ota.finished(Instant::now()) {
                    wave_finished_normally = true;
                    break;
                }
                // Detect mid-wave gateway restart wiping RAM-staged offers & FLAG_OTA (#90):
                // roaming restores flags without FLAG_OTA; break out so the worker re-enables FLAG_OTA & re-stages.
                if let Some(enabled) = self.roaming.as_ref().and_then(|r| r.gateway_flags_enabled(gateway)) {
                    if enabled & host::FLAG_OTA == 0 {
                        warn!(
                            "Gateway {} lost FLAG_OTA mid-wave (flags now {:08X}; restarted?); re-staging remaining sensors",
                            gateway, enabled
                        );
                        break;
                    }
                }
                // Detect mid-transfer stalls (#83): Updating with no block requests for transfer_stall_timeout
                let now_inst = Instant::now();
                let newly_stalled: Vec<String> = last_progress
                    .iter()
                    .filter(|(_, t)| now_inst.duration_since(**t) >= self.transfer_stall_timeout)
                    .map(|(m, _)| m.clone())
                    .collect();
                if !newly_stalled.is_empty() {
                    let now_unix = unix_now();
                    let mut stall_history = Vec::new();
                    for mac_s in &newly_stalled {
                        last_progress.remove(mac_s);
                        stalled_macs.insert(mac_s.clone());
                        if pinned_macs.remove(mac_s) {
                            if let Some(r) = &self.roaming {
                                r.unpin_for_ota(mac_s);
                            }
                        }
                    }
                    self.mutate_queue(|q| {
                        for mac_s in &newly_stalled {
                            if let Some(item) = q.iter_mut().find(|i| &i.mac == mac_s && i.state == SensorState::Updating) {
                                warn!(
                                    "Sensor OTA {} stalled mid-transfer at {}/{} bytes",
                                    mac_s, item.done, item.total
                                );
                                if let Some(entry) = self.apply_recoverable_outcome(
                                    item,
                                    "stalled",
                                    SensorState::Failed,
                                    None,
                                    "Transfer stalled (no block requests)".into(),
                                    Some(self.retry_cooldown_rf_secs),
                                    now_unix,
                                ) {
                                    stall_history.push(entry);
                                }
                            }
                        }
                    });
                    for (outcome, item) in stall_history {
                        self.record_history(OtaHistoryEntry {
                            time: now_unix,
                            kind: DeviceKind::Sensor,
                            mac: item.mac,
                            product: item.product,
                            from_version: item.from_version,
                            target_version: Some(item.target_version),
                            rule_source: item.rule_source,
                            outcome: outcome.into(),
                            message: item.message,
                        });
                    }
                }

                // Check if all wave sensors left (cancelled/roamed/stalled), or if a non-transferring wave
                // had one of its sensors leave so we should cleanly re-stage the remainder, or if other
                // products/sensors are queued behind an idle wave and it is time to rotate (#72).
                let (still_wanted, any_updating, any_left, has_other_waiting) = {
                    let q = self.pending_queue.lock().unwrap();
                    let still = q.iter().any(|i| wave_macs.contains(&i.mac) && i.gateway == gateway && i.active());
                    let updating = q.iter().any(|i| {
                        wave_macs.contains(&i.mac) && i.gateway == gateway && i.state == SensorState::Updating
                    });
                    let left = wave_macs.iter().any(|m| {
                        q.iter().find(|i| &i.mac == m).is_some_and(|i| {
                            i.gateway != gateway
                                || i.state == SensorState::Stopped
                                || stalled_macs.contains(&i.mac)
                        })
                    });
                    let other_waiting = q.iter().any(|i| {
                        i.gateway == gateway && i.active() && !wave_macs.contains(&i.mac)
                    });
                    (still, updating, left, other_waiting)
                };
                if !still_wanted || (any_left && !any_updating) {
                    break;
                }
                if !any_updating && has_other_waiting && last_wave_activity.elapsed() >= self.wave_rotation_window {
                    info!(
                        "Rotating idle {} wave on {} after {:?} so queued updates can run (#72)",
                        wave_board,
                        gateway,
                        self.wave_rotation_window
                    );
                    wave_rotated = true;
                    break;
                }

                let pkt = tokio::select! {
                    p = rx.recv() => p,
                    _ = tokio::time::sleep(Duration::from_millis(250)) => continue,
                    _ = wake.notified() => {
                        // A sensor in this wave may have been cancelled or roamed away; re-check loop condition
                        continue;
                    }
                    _ = self.sensor_cancel.notified() => {
                        break;
                    }
                };
                let Some(pkt) = pkt else {
                    // Gateway disconnected: keep items Queued so supervisor resumes on reconnect!
                    let now = unix_now();
                    self.mutate_queue(|q| {
                        for item in q.iter_mut() {
                            if wave_macs.contains(&item.mac) && item.active() {
                                item.state = SensorState::Queued;
                                item.message = Some("Gateway disconnected; will resume when reconnected".into());
                                item.updated_at = now;
                            }
                        }
                    });
                    return Ok(());
                };
                let Some(hp) = host::parse(&to_host_bytes(&pkt)) else { continue };
                // Extract optional 2-byte detail from 15-byte OWS_SUB_OTA_DONE (openwyzesense#134) and
                // normalize to 13 bytes so ows-host v0.2.4 processes it cleanly.
                let mut done_detail: Option<([u8; 8], u16)> = None;
                let need_offset: Option<([u8; 8], usize)> = hp
                    .ows(host::OWS_SUB_OTA_NEED)
                    .filter(|r| r.len() >= 13)
                    .map(|r| {
                        let mac: [u8; 8] = r[..8].try_into().unwrap();
                        let off = u32::from_be_bytes([r[9], r[10], r[11], r[12]]) as usize;
                        (mac, off)
                    });
                let normalized_hp = if let Some(r) = hp.ows(host::OWS_SUB_OTA_DONE).filter(|r| r.len() >= 15) {
                    let mac: [u8; 8] = r[..8].try_into().unwrap();
                    let detail = u16::from_be_bytes([r[13], r[14]]);
                    done_detail = Some((mac, detail));
                    let mut p13 = Vec::with_capacity(14);
                    p13.push(host::OWS_SUB_OTA_DONE);
                    p13.extend_from_slice(&r[..13]);
                    host::parse(&Packet::new_async((crate::protocol::ows::CMD_OWS_RESPONSE & 0xFF) as u8, p13).to_bytes())
                } else {
                    None
                };
                let step = ota.handle(normalized_hp.as_ref().unwrap_or(&hp), Instant::now());
                for p in &step.send {
                    engine.write_raw(p).await.map_err(|e| e.to_string())?;
                }
                if !step.events.is_empty() {
                    let now = unix_now();
                    let mut newly_verifying: Vec<(PendingSensorOta, OtaPinGuard)> = Vec::new();
                    let mut done_history: Vec<(&'static str, PendingSensorOta)> = Vec::new();
                    self.mutate_queue(|q| {
                        for ev in &step.events {
                            match ev {
                                Event::Staged(mac) => {
                                    let mac_s = String::from_utf8_lossy(mac).to_string();
                                    if let Some(item) = q.iter_mut().find(|i| i.mac == mac_s && i.active()) {
                                        item.state = SensorState::PendingCheckIn;
                                        item.message = None;
                                        item.updated_at = now;
                                    }
                                }
                                Event::Refused(mac) => {
                                    let mac_s = String::from_utf8_lossy(mac).to_string();
                                    if let Some(item) = q.iter_mut().find(|i| i.mac == mac_s && i.active()) {
                                        item.state = SensorState::Refused;
                                        item.message = Some("the gateway didn't stage the offer".into());
                                        item.updated_at = now;
                                    }
                                }
                                Event::Progress { mac, done, total, .. } => {
                                    last_wave_activity = Instant::now();
                                    let mac_s = String::from_utf8_lossy(mac).to_string();
                                    last_progress.insert(mac_s.clone(), Instant::now());
                                    if let Some(r) = &self.roaming {
                                        if pinned_macs.insert(mac_s.clone()) {
                                            r.pin_for_ota(&mac_s);
                                        }
                                        r.note_ota_activity(&mac_s, gateway);
                                    }
                                    if let Some(item) = q.iter_mut().find(|i| i.mac == mac_s && i.active()) {
                                        if item.state != SensorState::Updating {
                                            if let Some((_, off)) = need_offset.filter(|(m, _)| m == mac) {
                                                if off > 0 && off < 0x8000_0000 {
                                                    item.resumed_offset = Some(off);
                                                } else if off >= 0x8000_0000 && *done > 0 {
                                                    item.resumed_offset = Some(*done);
                                                }
                                            }
                                        }
                                        item.state = SensorState::Updating;
                                        item.done = item.done.max(*done);
                                        item.total = *total;
                                        item.message = None;
                                        item.updated_at = now;
                                    }
                                }
                                Event::Done { mac, status } => {
                                    last_wave_activity = Instant::now();
                                    let mac_s = String::from_utf8_lossy(mac).to_string();
                                    last_progress.remove(&mac_s);
                                    if let Some(r) = &self.roaming {
                                        r.note_ota_activity(&mac_s, gateway);
                                    }
                                    let detail_mv = done_detail.filter(|(m, _)| m == mac).map(|(_, d)| d);
                                    if let Some(item) = q.iter_mut().find(|i| i.mac == mac_s) {
                                        item.updated_at = now;
                                        if *status == 0 {
                                            if item.total == 0 {
                                                item.total = image_total;
                                            }
                                            item.done = item.total;
                                            item.retry_after = None;
                                            item.last_outcome = Some("ok".into());
                                            item.last_detail_mv = None;
                                            if self.verify_after_ota {
                                                // Acquire post-OTA confirmation pin BEFORE releasing the transfer pin
                                                // so roaming cannot hand over the sensor while it reboots into the new slot.
                                                let verify_pin = OtaPinGuard::new(&self.roaming, &mac_s);
                                                item.state = SensorState::Verifying;
                                                item.message = Some("Rebooting into new firmware; waiting for confirmation…".into());
                                                newly_verifying.push((item.clone(), verify_pin));
                                            } else {
                                                item.state = SensorState::Done;
                                                item.message = None;
                                                done_history.push(("done", item.clone()));
                                            }
                                        } else if *status == 2 {
                                            // Disambiguate generic refusal status 2 (#76) using latest ows_info & battery.
                                            let (term_state, outcome_label, msg, allow_low_bat_retry) =
                                                self.disambiguate_refusal(item, board_id, detail_mv);
                                            if term_state == SensorState::Done {
                                                item.state = SensorState::Done;
                                                item.retry_after = None;
                                                item.last_outcome = Some(outcome_label.into());
                                                item.last_detail_mv = None;
                                                item.message = Some(msg);
                                                done_history.push((outcome_label, item.clone()));
                                            } else {
                                                let cooldown = allow_low_bat_retry
                                                    .then_some(self.retry_cooldown_battery_secs);
                                                if let Some(entry) = self.apply_recoverable_outcome(
                                                    item,
                                                    outcome_label,
                                                    term_state,
                                                    detail_mv,
                                                    msg,
                                                    cooldown,
                                                    now,
                                                ) {
                                                    done_history.push(entry);
                                                }
                                            }
                                        } else {
                                            let cooldown = self.retry_cooldown_for_status(item, *status);
                                            if *status == 1 && cooldown.is_some() {
                                                item.bad_crc_retried = true;
                                            }
                                            let outcome_label = status_outcome_label(*status);
                                            let term_state = state_of(*status);
                                            let msg = status_message(*status, detail_mv);
                                            if let Some(entry) = self.apply_recoverable_outcome(
                                                item,
                                                outcome_label,
                                                term_state,
                                                detail_mv,
                                                msg,
                                                cooldown,
                                                now,
                                            ) {
                                                done_history.push(entry);
                                            }
                                        }
                                    }
                                    if pinned_macs.remove(&mac_s) {
                                        if let Some(r) = &self.roaming {
                                            r.unpin_for_ota(&mac_s);
                                        }
                                    }
                                }
                            }
                        }
                    });
                    for (outcome, item) in done_history {
                        self.record_history(OtaHistoryEntry {
                            time: now,
                            kind: DeviceKind::Sensor,
                            mac: item.mac,
                            product: item.product,
                            from_version: item.from_version,
                            target_version: Some(item.target_version),
                            rule_source: item.rule_source,
                            outcome: outcome.into(),
                            message: item.message,
                        });
                    }
                    // Spawn post-OTA verification immediately so other sensors in the wave don't delay it.
                    for (item, pin) in newly_verifying {
                        let me = Arc::clone(self);
                        tokio::spawn(async move {
                            me.verify_sensor_after_ota(item, pin).await;
                        });
                    }
                }
            }
            if ota.refused() {
                return Err("the gateway refused the offer".to_string());
            }
            Ok(())
        }
        .await;

        // Release any remaining roaming pins
        if let Some(r) = &self.roaming {
            for mac in pinned_macs {
                r.unpin_for_ota(&mac);
            }
        }

        // Withdraw offers & always clear FLAG_OTA when leaving a wave
        engine.unsubscribe_ota();
        let _ = engine.write_raw(&Ota::cancel()).await;
        if let Ok(Some(now_flags)) = engine.ows_probe(OWS_TIMEOUT).await {
            let restored = now_flags.enabled & !host::FLAG_OTA;
            if restored != now_flags.enabled {
                match engine.ows_set_flags(restored).await {
                    Ok(f) => {
                        if let Some(r) = &self.roaming {
                            r.update_gateway_flags(gateway, f.enabled);
                        }
                    }
                    Err(e) => warn!("Putting the gateway's flags back failed: {}", e),
                }
            } else if let Some(r) = &self.roaming {
                r.update_gateway_flags(gateway, now_flags.enabled);
            }
        }

        // Reconcile any final outcomes from ota.results() and record history
        let results = ota.results();
        let now = unix_now();
        let mut history_batch = Vec::new();
        self.mutate_queue(|q| {
            for (mac, outcome) in &results {
                let mac_s = String::from_utf8_lossy(mac).to_string();
                if let Some(item) = q.iter_mut().find(|i| i.mac == mac_s) {
                    if item.gateway != gateway || item.state == SensorState::CoolingDown || stalled_macs.contains(&mac_s) {
                        continue; // roamed, cooling down for retry, or already handled as stalled
                    }
                    match outcome {
                        Outcome::Done(_) => {
                            // Already handled and recorded on Event::Done above.
                        }
                        Outcome::Refused if item.active() => {
                            item.state = SensorState::Refused;
                            item.updated_at = now;
                            history_batch.push(("refused", item.clone()));
                        }
                        Outcome::Refused => {}
                        Outcome::TimedOut if item.active() && (wave_finished_normally || now.saturating_sub(item.created_at) >= self.pending_timeout.as_secs()) => {
                            item.state = SensorState::TimedOut;
                            item.message = Some("Timed out waiting for sensor check-in".into());
                            item.updated_at = now;
                            history_batch.push(("timed_out", item.clone()));
                        }
                        Outcome::TimedOut if item.active() => {
                            // Wave rotated or restarted early (cancelled/roamed/stalled); keep Queued
                            // so the gateway worker re-stages it on its next turn.
                            item.state = SensorState::Queued;
                            item.message = None;
                            item.updated_at = now;
                        }
                        Outcome::TimedOut => {}
                    }
                }
            }
            if wave_rotated {
                // Move rotated wave items to the back of the queue so waiting products/batches go next (#72).
                let mut rotated_items = Vec::new();
                q.retain(|i| {
                    if i.gateway == gateway && i.state == SensorState::Queued && wave_macs.contains(&i.mac) {
                        rotated_items.push(i.clone());
                        false
                    } else {
                        true
                    }
                });
                q.extend(rotated_items);
            }
        });

        for (outcome, item) in history_batch {
            self.record_history(OtaHistoryEntry {
                time: now,
                kind: DeviceKind::Sensor,
                mac: item.mac,
                product: item.product,
                from_version: item.from_version,
                target_version: Some(item.target_version),
                rule_source: item.rule_source,
                outcome: outcome.into(),
                message: item.message,
            });
        }

        // Post-wave idle verification recovery (#91):
        // During multi-sensor waves, an earlier sensor's 0x24/0x25 probation exchange can collide
        // with the next sensor's RF OTA transfer. Now that FLAG_OTA is cleared and the gateway is
        // idle, re-queue 0x25 (OWS_SUB_REQ_SENSOR_INFO) for any wave sensor still awaiting
        // verification, and re-arm verification if it timed out into `Done` while the wave was busy.
        if self.verify_after_ota {
            let mut to_requery: Vec<PendingSensorOta> = Vec::new();
            let mut to_reverify: Vec<PendingSensorOta> = Vec::new();
            self.mutate_queue(|q| {
                let mgr = self.local.sensor_manager.lock().unwrap();
                for item in q.iter_mut() {
                    if !wave_macs.contains(&item.mac) || item.gateway != gateway {
                        continue;
                    }
                    if !matches!(item.state, SensorState::Verifying | SensorState::Done) {
                        continue;
                    }
                    let already_confirmed = mgr
                        .get_sensors()
                        .get(&item.mac)
                        .and_then(|s| s.ows_info.as_ref())
                        .is_some_and(|info| {
                            info.reported_at >= item.updated_at
                                && info.confirmed
                                && item.target_version_u32.is_some_and(|t| info.version_u32 == t)
                        });
                    if already_confirmed {
                        continue;
                    }
                    if item.state == SensorState::Done {
                        item.state = SensorState::Verifying;
                        item.message = Some("Re-requesting sensor version report after wave completion…".into());
                        to_reverify.push(item.clone());
                    }
                    to_requery.push(item.clone());
                }
            });
            for item in &to_requery {
                info!(
                    "Wave on {} finished; re-requesting OWS sensor info (0x25) for unverified sensor {}",
                    gateway, item.mac
                );
                let _ = self.request_sensor_info(&item.mac).await;
            }
            for item in to_reverify {
                let pin = OtaPinGuard::new(&self.roaming, &item.mac);
                let this = Arc::clone(self);
                tokio::spawn(async move {
                    this.verify_sensor_after_ota(item, pin).await;
                });
            }
        }

        res
    }

    async fn verify_sensor_after_ota(self: &Arc<Self>, item: PendingSensorOta, _ota_pin: OtaPinGuard) {
        let started = Instant::now();
        let done_unix = if item.updated_at > 0 { item.updated_at } else { unix_now() };
        let mut requested_info = false;
        let deadline = started + VERIFY_TIMEOUT;

        while Instant::now() < deadline {
            tokio::time::sleep(Duration::from_secs(3)).await;
            let info = {
                let mgr = self.local.sensor_manager.lock().unwrap();
                mgr.get_sensors()
                    .get(&item.mac)
                    .and_then(|s| s.ows_info.clone())
            };
            if let Some(info) = info.filter(|i| i.reported_at >= done_unix) {
                if item.target_version_u32.is_some_and(|t| info.version_u32 == t) && info.confirmed {
                    let msg = format!("Confirmed {} (Slot {})", info.version_string(), info.slot_label());
                    info!("Sensor {} OTA verified: {}", item.mac, msg);
                    self.finish_verification(&item, SensorState::Verified, "verified", Some(msg));
                    return;
                }
                if item.from_version_u32.is_some_and(|old| info.version_u32 == old) && info.confirmed {
                    let msg = format!(
                        "Sensor rolled back to {} (Slot {}) after reboot",
                        info.version_string(),
                        info.slot_label()
                    );
                    warn!("Sensor {} OTA rollback detected: {}", item.mac, msg);
                    self.finish_verification(&item, SensorState::RolledBack, "rolled_back", Some(msg));
                    return;
                }
            }
            if !requested_info
                && started.elapsed() >= VERIFY_POLL_DELAY
                && !self.has_updating_sensor_on(&item.gateway)
            {
                requested_info = true;
                let _ = self.request_sensor_info(&item.mac).await;
            }
        }

        self.finish_verification(
            &item,
            SensorState::Done,
            "done",
            Some("Transfer completed (awaiting next sensor version report)".into()),
        );
    }

    fn finish_verification(
        &self,
        item: &PendingSensorOta,
        state: SensorState,
        outcome: &str,
        message: Option<String>,
    ) {
        let now = unix_now();
        self.mutate_queue(|q| {
            if let Some(row) = q.iter_mut().find(|i| i.id == item.id && i.state == SensorState::Verifying) {
                row.state = state;
                row.message = message.clone();
                row.updated_at = now;
            }
        });
        self.record_history(OtaHistoryEntry {
            time: now,
            kind: DeviceKind::Sensor,
            mac: item.mac.clone(),
            product: item.product.clone(),
            from_version: item.from_version.clone(),
            target_version: Some(item.target_version.clone()),
            rule_source: item.rule_source.clone(),
            outcome: outcome.into(),
            message,
        });
    }
    fn stale_up_to_date_version(&self, item: &PendingSensorOta) -> Option<String> {
        let target_u32 = item.target_version_u32?;
        let mgr = self.local.sensor_manager.lock().unwrap();
        let info = mgr.get_sensors().get(&item.mac)?.ows_info.as_ref()?;
        if info.confirmed && info.version_u32 >= target_u32 {
            Some(info.version_string())
        } else {
            None
        }
    }

    /// Disambiguate generic sensor refusal status `2` using known `ows_info` (version/board)
    /// and last battery reading (#76). Returns `(terminal_state, outcome_label, message, allow_low_bat_retry)`.
    fn disambiguate_refusal(
        &self,
        item: &PendingSensorOta,
        wave_board_id: u32,
        detail_mv: Option<u16>,
    ) -> (SensorState, &'static str, String, bool) {
        let mgr = self.local.sensor_manager.lock().unwrap();
        let sensor = mgr.get_sensors().get(&item.mac);
        if let Some(info) = sensor.and_then(|s| s.ows_info.as_ref()) {
            if item.target_version_u32.is_some_and(|t| info.version_u32 >= t) {
                return (
                    SensorState::Done,
                    "up_to_date",
                    format!("Already up to date ({})", info.version_string()),
                    false,
                );
            }
            if info.board_id != 0 && wave_board_id != 0 && info.board_id != wave_board_id {
                return (
                    SensorState::Refused,
                    "refused",
                    format!(
                        "Board mismatch: sensor is {} ({:08X}), image is {:08X}",
                        info.board_name().unwrap_or("unknown"),
                        info.board_id,
                        wave_board_id
                    ),
                    false,
                );
            }
        }
        if let Some(raw) = sensor.and_then(|s| s.battery_raw) {
            let mv = (raw as f32) * (1000.0 / 32.0);
            if mv < LEGACY_LOW_BAT_RETRY_MV {
                return (
                    SensorState::Refused,
                    "refused",
                    format!("Battery too low for OTA ({:.2} V)", mv / 1000.0),
                    true,
                );
            }
        }
        (SensorState::Refused, "refused", status_message(2, detail_mv), false)
    }

    fn sensor_battery_is_low(&self, mac: &str) -> bool {
        let mgr = self.local.sensor_manager.lock().unwrap();
        let Some(s) = mgr.get_sensors().get(mac) else {
            return false;
        };
        // AON_BATMON raw byte: voltage = raw / 32.0 V -> mV = raw * 1000 / 32
        s.battery_raw
            .is_some_and(|raw| (raw as f32) * (1000.0 / 32.0) < LEGACY_LOW_BAT_RETRY_MV)
    }

    fn retry_cooldown_for_status(&self, item: &PendingSensorOta, status: u8) -> Option<u64> {
        match status {
            OTA_STATUS_DEFERRED_BATTERY => Some(self.retry_cooldown_battery_secs),
            3 => Some(self.retry_cooldown_rf_secs),
            1 if !item.bad_crc_retried => Some(self.retry_cooldown_crc_secs),
            2 if self.sensor_battery_is_low(&item.mac) => Some(self.retry_cooldown_battery_secs),
            _ => None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_recoverable_outcome(
        &self,
        item: &mut PendingSensorOta,
        outcome_label: &str,
        terminal_state: SensorState,
        detail_mv: Option<u16>,
        msg: String,
        cooldown_base_secs: Option<u64>,
        now: u64,
    ) -> Option<(&'static str, PendingSensorOta)> {
        item.last_outcome = Some(outcome_label.into());
        item.last_detail_mv = detail_mv;
        item.updated_at = now;
        if let Some(base) = cooldown_base_secs {
            if item.retry_count < MAX_AUTO_RETRIES {
                let shift = (item.retry_count as u32).min(4);
                let wait = base.saturating_mul(1u64 << shift).min(MAX_COOLDOWN_SECS);
                item.retry_count += 1;
                item.state = SensorState::CoolingDown;
                item.retry_after = Some(now + wait);
                item.message = Some(format!(
                    "{} — retry {}/{} in {}s",
                    msg, item.retry_count, MAX_AUTO_RETRIES, wait
                ));
                return None;
            }
        }
        item.state = terminal_state;
        item.retry_after = None;
        item.message = Some(msg);
        let hist_label = if terminal_state == SensorState::Refused {
            "refused"
        } else {
            "failed"
        };
        Some((hist_label, item.clone()))
    }
}

/// w2m's parsed packet back to the bytes `ows-host` parses.
fn to_host_bytes(pkt: &Packet) -> Vec<u8> {
    pkt.to_bytes()
}

fn status_outcome_label(status: u8) -> &'static str {
    match status {
        0 => "ok",
        1 => "bad_crc",
        2 => "refused",
        3 => "gave_up",
        4 => "flash_failed",
        OTA_STATUS_DEFERRED_BATTERY => "deferred_battery",
        _ => "failed",
    }
}

/// A sensor's reported status in words.
fn status_message(status: u8, detail_mv: Option<u16>) -> String {
    match status {
        2 => "it already runs this version or newer, is another board, or its battery is low".into(),
        4 => "flash write failed".into(),
        OTA_STATUS_DEFERRED_BATTERY => match detail_mv {
            Some(mv) => format!("deferred: battery low ({:.2} V)", mv as f64 / 1000.0),
            None => "deferred: battery low".into(),
        },
        _ => ota::status_text(status).to_string(),
    }
}

/// A sensor's reported status: 0 ok, 2 it turned the update down, else it failed.
fn state_of(status: u8) -> SensorState {
    match status {
        0 => SensorState::Done,
        2 => SensorState::Refused,
        _ => SensorState::Failed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statuses() {
        assert_eq!(state_of(0), SensorState::Done);
        assert_eq!(state_of(2), SensorState::Refused);
        assert_eq!(state_of(1), SensorState::Failed);
        assert_eq!(mac_bytes("777b42df").unwrap(), *b"777B42DF");
        assert!(mac_bytes("777B42").is_err());
    }
}
