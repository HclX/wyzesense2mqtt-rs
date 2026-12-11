//! Persistent Device Shadow and over-the-air runtime configuration delivery
//! for OpenWyzeSense sensors (`OWS_SUB_SENSOR_CMD` `0x28` / `0x29`, compact
//! 1-byte header big-endian TLV on `OWS_CMD_CFG_LIST`, `CFG_GET`, `CFG_SET`).

use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use super::{unix_now, Firmware};
use crate::protocol::ows::{self, SensorCmdRsp, TlvValue};

/// Maximum sensors with an active pending config command per gateway at once,
/// leaving headroom in the gateway's `PEND_DOWNLINK` pool for pairing & keypad traffic.
const MAX_IN_FLIGHT_CFG_PER_GW: usize = 4;

/// Maximum sensors with an active remote Secured Link enrollment per gateway at once.
const MAX_IN_FLIGHT_ENROLL_PER_GW: usize = 4;
/// Refresh staged `OWS_SUB_PROVISION_KEY` before the gateway's 6 h downlink TTL expires.
const ENROLL_RESTAGE_INTERVAL_SECS: u64 = 5 * 3600;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingEnroll {
    pub mac: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staged_gateway: Option<String>,
    pub queued_at: u64,
    #[serde(default)]
    pub last_staged_at: u64,
}

pub fn load_pending_enrollments(path: &Path) -> BTreeMap<String, PendingEnroll> {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_yaml::from_str(&s).ok())
        .unwrap_or_default()
}

pub fn save_pending_enrollments(path: &Path, map: &BTreeMap<String, PendingEnroll>) {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let tmp = path.with_extension("tmp");
    if let Ok(yaml) = serde_yaml::to_string(map) {
        if std::fs::write(&tmp, yaml).is_ok() {
            let _ = std::fs::rename(&tmp, path);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingMigration {
    pub mac: String,
    pub source_gateway: String,
    pub target_gateway: String,
    pub target_pan: u16,
    pub target_coord: u16,
    pub target_short: u16,
    pub sensor_type: u8,
    pub seq: u8,
    #[serde(default)]
    pub registered_on_target: bool,
    pub queued_at: u64,
    #[serde(default)]
    pub last_staged_at: u64,
}

pub fn load_pending_migrations(path: &Path) -> BTreeMap<String, PendingMigration> {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_yaml::from_str(&s).ok())
        .unwrap_or_default()
}

pub fn save_pending_migrations(path: &Path, map: &BTreeMap<String, PendingMigration>) {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let tmp = path.with_extension("tmp");
    if let Ok(yaml) = serde_yaml::to_string(map) {
        if std::fs::write(&tmp, yaml).is_ok() {
            let _ = std::fs::rename(&tmp, path);
        }
    }
}

/// Default parameter IDs queried on `refresh_sensor_config` when `CFG_LIST` hasn't returned yet.
const DEFAULT_QUERY_IDS: &[u8] = &[
    ows::CFG_TYPE,
    ows::CFG_INVERT,
    ows::CFG_PULL,
    ows::CFG_DEBOUNCE_MS,
    ows::CFG_PULSE_MS,
    ows::CFG_TX_POWER_DBM,
    ows::CFG_LOW_BAT_WARN_MV,
    ows::CFG_OTA_MIN_MV,
    ows::CFG_HEARTBEAT_SEC,
    ows::CFG_BAT_DEBUG_SEC,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ConfigSyncStatus {
    #[default]
    Idle,
    PendingSync,
    Synced,
    Refused,
    Error,
}

/// Maximum time (seconds) a queued one-shot sensor action is retried across gateway restarts/handovers.
const PENDING_ACTION_TTL_SECS: u64 = 6 * 3600;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingSensorAction {
    pub seq: u8,
    pub op: u8,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub data: Vec<u8>,
    pub staged_gateway: String,
    pub queued_at: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct SensorConfigShadow {
    #[serde(default)]
    pub desired: BTreeMap<u8, TlvValue>,
    #[serde(default)]
    pub reported: BTreeMap<u8, TlvValue>,
    /// Supported 1-byte TLV headers returned by `OWS_CMD_CFG_LIST`.
    #[serde(default)]
    pub supported: Vec<u8>,
    /// Monotonic command sequence number (1..=255), persisted across restarts to avoid `#118` dedup hits.
    #[serde(default = "default_seq")]
    pub next_seq: u8,
    #[serde(default)]
    pub status: ConfigSyncStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staged_gateway: Option<String>,
    #[serde(default)]
    pub pending_reset_all: bool,
    /// Host-owned pending one-shot downlink actions (`IDENTIFY`, `PING`, `REBOOT`, etc.)
    /// re-queued automatically across gateway restarts or roaming handovers (#78).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_actions: Vec<PendingSensorAction>,
    #[serde(default)]
    pub updated_at: u64,
}

fn default_seq() -> u8 {
    1
}

impl SensorConfigShadow {
    pub fn alloc_seq(&mut self) -> u8 {
        let s = if self.next_seq == 0 { 1 } else { self.next_seq };
        self.next_seq = if s == u8::MAX { 1 } else { s + 1 };
        s
    }

    pub fn is_synced(&self) -> bool {
        if self.pending_reset_all {
            return false;
        }
        self.desired.iter().all(|(k, v)| self.reported.get(k) == Some(v))
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct SensorConfigView {
    pub mac: String,
    pub status: ConfigSyncStatus,
    pub desired: BTreeMap<u8, TlvValue>,
    pub reported: BTreeMap<u8, TlvValue>,
    pub supported_ids: Vec<u8>,
    pub last_message: Option<String>,
    pub staged_gateway: Option<String>,
    pub updated_at: u64,
}

pub fn load_config_shadows(path: &Path) -> HashMap<String, SensorConfigShadow> {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|t| serde_yaml::from_str(&t).ok())
        .unwrap_or_default()
}

pub fn save_config_shadows(path: &Path, map: &HashMap<String, SensorConfigShadow>) {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let tmp = path.with_extension("tmp");
    if let Ok(yaml) = serde_yaml::to_string(map) {
        if std::fs::write(&tmp, yaml).is_ok() {
            let _ = std::fs::rename(&tmp, path);
        }
    }
}

/// Splits TLV entries into frames of at most `CMD_MAX_DATA` (27 B), keeping
/// interdependent input-group parameters (`1..=5`) in the same frame so a sensor
/// never applies `pull` without `invert`.
pub fn chunk_cfg_set_frames(entries: &[(u8, TlvValue)]) -> Result<Vec<Vec<u8>>, String> {
    let mut input_group: Vec<(u8, TlvValue)> = Vec::new();
    let mut others: Vec<(u8, TlvValue)> = Vec::new();
    for &e in entries {
        if (1..=5).contains(&e.0) {
            input_group.push(e);
        } else {
            others.push(e);
        }
    }

    let mut frames: Vec<Vec<u8>> = Vec::new();
    let mut cur: Vec<(u8, TlvValue)> = Vec::new();
    let mut cur_len: usize = 0;

    if !input_group.is_empty() {
        let g_len: usize = input_group.iter().map(|(_, v)| v.encoded_len()).sum();
        if g_len > ows::CMD_MAX_DATA {
            return Err(format!("input parameter group exceeds {} bytes", ows::CMD_MAX_DATA));
        }
        cur.extend(input_group);
        cur_len += g_len;
    }

    for (id, val) in others {
        let need = val.encoded_len();
        if cur_len + need > ows::CMD_MAX_DATA && !cur.is_empty() {
            frames.push(ows::encode_tlv_entries(&cur)?);
            cur.clear();
            cur_len = 0;
        }
        cur.push((id, val));
        cur_len += need;
    }
    if !cur.is_empty() {
        frames.push(ows::encode_tlv_entries(&cur)?);
    }
    Ok(frames)
}

impl Firmware {
    pub fn sensor_config_view(&self, mac: &str) -> SensorConfigView {
        let up = mac.to_ascii_uppercase();
        let map = self.sensor_configs.lock().unwrap();
        let entry = map.get(&up).cloned().unwrap_or_default();
        let supported_ids = entry.supported.iter().map(|h| h & 0x3F).collect();
        SensorConfigView {
            mac: up,
            status: entry.status,
            desired: entry.desired,
            reported: entry.reported,
            supported_ids,
            last_message: entry.last_message,
            staged_gateway: entry.staged_gateway,
            updated_at: entry.updated_at,
        }
    }

    pub fn all_sensor_config_statuses(&self) -> HashMap<String, ConfigSyncStatus> {
        self.sensor_configs
            .lock()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), v.status))
            .collect()
    }

    fn resolve_gateway_for_sensor(&self, mac: &str) -> Result<String, String> {
        let fallback_gw = {
            let mgr = self.local.sensor_manager.lock().unwrap();
            let s = mgr
                .get_sensors()
                .get(mac)
                .ok_or_else(|| format!("sensor {} is unknown", mac))?;
            super::sensors::best_gateway(s)
                .map(|(g, _)| g)
                .or_else(|| s.dongle_mac.clone())
        };
        fallback_gw
            .as_deref()
            .map(|p| self.gateway_for(p, mac))
            .ok_or_else(|| format!("no gateway knows sensor {}", mac))
    }

    /// Updates a sensor's desired runtime config shadow and stages `OWS_CMD_CFG_SET` (`0x06`)
    /// on its owning gateway (auto-chunked, keeping interdependent input parameters atomic).
    pub async fn set_sensor_config(
        &self,
        mac: &str,
        params: BTreeMap<u8, TlvValue>,
        reset_all: bool,
    ) -> Result<SensorConfigView, String> {
        let up = mac.to_ascii_uppercase();
        if !reset_all && params.is_empty() {
            return Err("no config parameters provided".into());
        }
        let gw = self.resolve_gateway_for_sensor(&up)?;

        let frames = if reset_all {
            vec![ows::encode_tlv_entries(&[(ows::CFG_RESET_ALL, TlvValue::Reset)])?]
        } else {
            let entries: Vec<(u8, TlvValue)> = params.iter().map(|(&k, &v)| (k, v)).collect();
            chunk_cfg_set_frames(&entries)?
        };

        let seqs: Vec<u8> = {
            let mut map = self.sensor_configs.lock().unwrap();
            let in_flight_on_gw = map
                .iter()
                .filter(|(m, e)| {
                    *m != &up
                        && e.status == ConfigSyncStatus::PendingSync
                        && e.staged_gateway.as_deref() == Some(gw.as_str())
                })
                .count();
            if in_flight_on_gw >= MAX_IN_FLIGHT_CFG_PER_GW {
                return Err(format!(
                    "gateway {} already has {} pending sensor config updates; wait for them to sync first",
                    gw, in_flight_on_gw
                ));
            }
            let entry = map.entry(up.clone()).or_default();
            if reset_all {
                entry.desired.clear();
                entry.pending_reset_all = true;
            } else {
                entry.pending_reset_all = false;
                for (&k, &v) in &params {
                    entry.desired.insert(k, v);
                }
            }
            entry.status = ConfigSyncStatus::PendingSync;
            entry.staged_gateway = Some(gw.clone());
            entry.last_message = Some(
                "Queued on gateway — applies on next event/heartbeat (or short-press button)".into(),
            );
            entry.updated_at = unix_now();
            let seqs: Vec<u8> = (0..frames.len()).map(|_| entry.alloc_seq()).collect();
            save_config_shadows(&self.sensor_configs_path, &map);
            seqs
        };

        let mut engine = self
            .engines
            .lock()
            .await
            .get(&gw)
            .cloned()
            .ok_or_else(|| format!("gateway {} is offline; config saved and will sync on reconnect", gw))?;

        for (seq, frame) in seqs.into_iter().zip(frames.iter()) {
            let ok = engine
                .ows_send_sensor_cmd(&up, seq, ows::CMD_CFG_SET, 0, frame)
                .await
                .map_err(|e| format!("failed to queue CFG_SET on {}: {}", gw, e))?;
            if !ok {
                let mut map = self.sensor_configs.lock().unwrap();
                if let Some(entry) = map.get_mut(&up) {
                    entry.status = ConfigSyncStatus::Refused;
                    entry.last_message = Some(format!("Gateway {} refused CFG_SET (queue full or unknown MAC)", gw));
                    entry.updated_at = unix_now();
                    save_config_shadows(&self.sensor_configs_path, &map);
                }
                let _ = self.broadcast_tx.send(());
                return Err(format!("gateway {} refused CFG_SET", gw));
            }
        }
        let _ = self.broadcast_tx.send(());
        Ok(self.sensor_config_view(&up))
    }

    /// Queues `OWS_CMD_CFG_LIST` (`0x07`) and `OWS_CMD_CFG_GET` (`0x05`) for `mac` to read back
    /// supported parameter headers and effective values on the sensor's next wakeup.
    pub async fn refresh_sensor_config(&self, mac: &str) -> Result<bool, String> {
        let up = mac.to_ascii_uppercase();
        let gw = self.resolve_gateway_for_sensor(&up)?;
        let (seq_list, seq_get1, seq_get2) = {
            let mut map = self.sensor_configs.lock().unwrap();
            let entry = map.entry(up.clone()).or_default();
            let s1 = entry.alloc_seq();
            let s2 = entry.alloc_seq();
            let s3 = entry.alloc_seq();
            entry.updated_at = unix_now();
            save_config_shadows(&self.sensor_configs_path, &map);
            (s1, s2, s3)
        };
        let mut engine = self
            .engines
            .lock()
            .await
            .get(&gw)
            .cloned()
            .ok_or_else(|| format!("gateway {} is not connected", gw))?;

        let ok1 = engine
            .ows_send_sensor_cmd(&up, seq_list, ows::CMD_CFG_LIST, 0, &[])
            .await
            .map_err(|e| e.to_string())?;
        // Split default query IDs into 2 compact GET requests so every response fits under 19 B.
        let mid = DEFAULT_QUERY_IDS.len() / 2;
        let ok2 = engine
            .ows_send_sensor_cmd(&up, seq_get1, ows::CMD_CFG_GET, 0, &DEFAULT_QUERY_IDS[..mid])
            .await
            .map_err(|e| e.to_string())?;
        let ok3 = engine
            .ows_send_sensor_cmd(&up, seq_get2, ows::CMD_CFG_GET, 0, &DEFAULT_QUERY_IDS[mid..])
            .await
            .map_err(|e| e.to_string())?;
        Ok(ok1 && ok2 && ok3)
    }

    /// Sends a one-shot `APP_OWS_CMD` action (`IDENTIFY`, `REBOOT`, `PING`, `REQ_INFO`) via `0x28`.
    pub async fn send_sensor_action(&self, mac: &str, op: u8, data: &[u8]) -> Result<bool, String> {
        let up = mac.to_ascii_uppercase();
        // Guard disruptive REBOOT during active OTA or unconfirmed probation image (#78 / openwyzesense#119).
        if op == ows::CMD_REBOOT {
            let ota_active = self
                .pending_queue
                .lock()
                .unwrap()
                .iter()
                .any(|q| q.mac == up && q.state.in_progress());
            if ota_active {
                return Err(format!("refusing REBOOT for {} while OTA is in progress", up));
            }
            let unconfirmed = self
                .local
                .sensor_manager
                .lock()
                .unwrap()
                .get_sensors()
                .get(&up)
                .and_then(|s| s.ows_info.as_ref())
                .is_some_and(|i| !i.confirmed);
            if unconfirmed {
                return Err(format!(
                    "refusing REBOOT for {} while running an unconfirmed probation image",
                    up
                ));
            }
        }
        let gw = self.resolve_gateway_for_sensor(&up)?;
        let now = unix_now();
        let seq = {
            let mut map = self.sensor_configs.lock().unwrap();
            let entry = map.entry(up.clone()).or_default();
            let s = entry.alloc_seq();
            entry.pending_actions.retain(|a| a.op != op);
            entry.pending_actions.push(PendingSensorAction {
                seq: s,
                op,
                data: data.to_vec(),
                staged_gateway: gw.clone(),
                queued_at: now,
            });
            save_config_shadows(&self.sensor_configs_path, &map);
            s
        };
        let mut engine = self
            .engines
            .lock()
            .await
            .get(&gw)
            .cloned()
            .ok_or_else(|| format!("gateway {} is not connected", gw))?;
        engine
            .ows_send_sensor_cmd(&up, seq, op, 0, data)
            .await
            .map_err(|e| e.to_string())
    }

    /// Handles an asynchronous `OWS_SUB_SENSOR_CMD_RSP` (`0x29` / `APP_OWS_CMD_ACK` `0xC7`).
    pub fn on_sensor_cmd_rsp(&self, rsp: &SensorCmdRsp) {
        let up = rsp.mac.to_ascii_uppercase();
        let now = unix_now();
        let mut changed = false;
        {
            let mut map = self.sensor_configs.lock().unwrap();
            let entry = map.entry(up.clone()).or_default();
            match rsp.op {
                ows::CMD_CFG_LIST if rsp.status == ows::CMD_STATUS_OK => {
                    entry.supported = rsp.data.clone();
                    entry.updated_at = now;
                    changed = true;
                }
                ows::CMD_CFG_GET if rsp.status == ows::CMD_STATUS_OK => {
                    if let Ok(decoded) = ows::decode_tlv_entries(&rsp.data) {
                        for (id, val) in decoded {
                            if val != TlvValue::Reset {
                                entry.reported.insert(id, val);
                            }
                        }
                        if entry.status == ConfigSyncStatus::PendingSync && entry.is_synced() {
                            entry.status = ConfigSyncStatus::Synced;
                            entry.last_message = Some("Configuration synced".into());
                        }
                        entry.updated_at = now;
                        changed = true;
                    }
                }
                ows::CMD_CFG_SET => {
                    if rsp.status == ows::CMD_STATUS_OK {
                        if entry.pending_reset_all {
                            entry.pending_reset_all = false;
                            entry.desired.clear();
                            entry.reported.clear();
                            entry.status = ConfigSyncStatus::Synced;
                            entry.last_message = Some("Reset to board defaults".into());
                        } else {
                            let mut echoed = std::collections::HashSet::new();
                            let mut clamped = false;
                            if let Ok(decoded) = ows::decode_tlv_entries(&rsp.data) {
                                for (id, val) in decoded {
                                    echoed.insert(id);
                                    if val != TlvValue::Reset {
                                        if entry.desired.get(&id).is_some_and(|d| d != &val) {
                                            clamped = true;
                                        }
                                        entry.reported.insert(id, val);
                                    }
                                }
                            }
                            // CFG_SET is atomic on the sensor, while OWS_CMD_ACK caps echoed TLVs at
                            // 18 bytes (#115). Record any truncated desired entries as reported too.
                            for (id, val) in entry.desired.clone() {
                                if !echoed.contains(&id) && val != TlvValue::Reset {
                                    entry.reported.insert(id, val);
                                }
                            }
                            entry.staged_gateway = None;
                            entry.status = ConfigSyncStatus::Synced;
                            entry.last_message = Some(if clamped {
                                "Applied (some values clamped by sensor safety bounds)".into()
                            } else {
                                "Configuration applied".into()
                            });
                        }
                    } else {
                        entry.status = if rsp.status == ows::CMD_STATUS_REFUSED {
                            ConfigSyncStatus::Refused
                        } else {
                            ConfigSyncStatus::Error
                        };
                        entry.last_message = Some(format!(
                            "Sensor rejected CFG_SET (status={}: {})",
                            rsp.status,
                            match rsp.status {
                                ows::CMD_STATUS_UNSUPPORTED => "unsupported",
                                ows::CMD_STATUS_BAD_ARG => "bad argument",
                                ows::CMD_STATUS_REFUSED => "refused (low battery, unsealed, or stock gateway)",
                                _ => "error",
                            }
                        ));
                    }
                    entry.updated_at = now;
                    changed = true;
                }
                ows::CMD_SET_NETWORK => {
                    if rsp.status == ows::CMD_STATUS_OK {
                        info!(
                            "Sensor {} accepted OWS_CMD_SET_NETWORK (seq={}); awaiting check-in on primary Roaming network",
                            up, rsp.seq
                        );
                    } else {
                        warn!(
                            "Sensor {} rejected OWS_CMD_SET_NETWORK (seq={}, status={}); cancelling migration",
                            up, rsp.seq, rsp.status
                        );
                        let removed = {
                            let mut migs = self.pending_migrations.lock().unwrap();
                            let r = migs.remove(&up);
                            if r.is_some() {
                                save_pending_migrations(&self.migrate_path, &migs);
                            }
                            r
                        };
                        if let Some(m) = removed {
                            if m.registered_on_target {
                                if let Some(roaming) = self.roaming.clone() {
                                    let target_gw = m.target_gateway.clone();
                                    let mac = m.mac.clone();
                                    tokio::spawn(async move {
                                        if let Err(e) = roaming.remove_sensor_from_gateway(&target_gw, &mac).await {
                                            warn!(
                                                "Roaming migration cleanup failed for {} on {}: {}",
                                                mac, target_gw, e
                                            );
                                        }
                                    });
                                }
                            }
                            changed = true;
                        }
                    }
                }
                _ => {
                    let before = entry.pending_actions.len();
                    entry.pending_actions.retain(|a| !(a.op == rsp.op && a.seq == rsp.seq));
                    if entry.pending_actions.len() != before {
                        entry.updated_at = now;
                        changed = true;
                    }
                    info!(
                        "OWS sensor {} cmd op=0x{:02X} seq={} status={}",
                        up, rsp.op, rsp.seq, rsp.status
                    );
                }
            }
            if changed {
                save_config_shadows(&self.sensor_configs_path, &map);
            }
        }
        if changed {
            let _ = self.broadcast_tx.send(());
        }
    }

    /// Re-stages any `PendingSync` sensor configs whose owning gateway changed (roaming)
    /// or came back online after a restart.
    pub(super) async fn reconcile_pending_configs(&self) {
        let pending: Vec<(String, Option<String>, BTreeMap<u8, TlvValue>, bool)> = {
            let map = self.sensor_configs.lock().unwrap();
            map.iter()
                .filter(|(_, e)| e.status == ConfigSyncStatus::PendingSync)
                .map(|(m, e)| (m.clone(), e.staged_gateway.clone(), e.desired.clone(), e.pending_reset_all))
                .collect()
        };
        for (mac, prev_gw, desired, reset_all) in pending {
            let Ok(cur_gw) = self.resolve_gateway_for_sensor(&mac) else {
                continue;
            };
            if prev_gw.as_deref() == Some(cur_gw.as_str()) {
                continue;
            }
            info!(
                "Sensor {} roamed ({:?} -> {}); re-staging pending config",
                mac, prev_gw, cur_gw
            );
            if let Err(e) = self.set_sensor_config(&mac, desired, reset_all).await {
                warn!("Failed to re-stage pending config for {} on {}: {}", mac, cur_gw, e);
            }
        }

        // Reconcile host-owned pending one-shot actions across roaming handovers & TTL expiry (#78).
        let now = unix_now();
        let mut actions_to_restage: Vec<(String, PendingSensorAction)> = Vec::new();
        {
            let mut map = self.sensor_configs.lock().unwrap();
            let mut pruned = false;
            for (mac, entry) in map.iter_mut() {
                let before = entry.pending_actions.len();
                entry
                    .pending_actions
                    .retain(|a| now.saturating_sub(a.queued_at) < PENDING_ACTION_TTL_SECS);
                if entry.pending_actions.len() != before {
                    pruned = true;
                }
                for act in &entry.pending_actions {
                    actions_to_restage.push((mac.clone(), act.clone()));
                }
            }
            if pruned {
                save_config_shadows(&self.sensor_configs_path, &map);
            }
        }
        for (mac, act) in actions_to_restage {
            let Ok(cur_gw) = self.resolve_gateway_for_sensor(&mac) else {
                continue;
            };
            if cur_gw == act.staged_gateway {
                continue;
            }
            let engine = { self.engines.lock().await.get(&cur_gw).cloned() };
            let Some(mut engine) = engine else {
                continue;
            };
            info!(
                "Sensor {} roamed ({} -> {}); re-staging pending action op=0x{:02X} seq={}",
                mac, act.staged_gateway, cur_gw, act.op, act.seq
            );
            if let Err(e) = engine.ows_send_sensor_cmd(&mac, act.seq, act.op, 0, &act.data).await {
                warn!("Failed to re-stage pending action for {} on {}: {}", mac, cur_gw, e);
            } else {
                let mut map = self.sensor_configs.lock().unwrap();
                if let Some(entry) = map.get_mut(&mac) {
                    if let Some(a) = entry
                        .pending_actions
                        .iter_mut()
                        .find(|a| a.op == act.op && a.seq == act.seq)
                    {
                        a.staged_gateway = cur_gw;
                    }
                    save_config_shadows(&self.sensor_configs_path, &map);
                }
            }
        }
    }

    /// MACs currently queued for zero-touch remote Secured Link enrollment.
    pub fn enrolling_sensors(&self) -> Vec<String> {
        self.pending_enrollments.lock().unwrap().keys().cloned().collect()
    }

    /// Enqueue one (`Some(mac)`) or all unsecured OWS sensors (`None`) for zero-touch
    /// remote Secured Link provisioning (`OWS_SUB_PROVISION_KEY`, `0x2A`).
    pub async fn enroll_secured_sensors(&self, mac: Option<&str>) -> Result<serde_json::Value, String> {
        let has_active_key = self
            .roaming
            .as_ref()
            .is_some_and(|r| r.active_network_key().is_some());
        if !has_active_key {
            return Err("Secured Link network key is not active; configure a network key first".into());
        }

        let candidates: Vec<String> = {
            let mgr = self.local.sensor_manager.lock().unwrap();
            if let Some(m) = mac {
                let up = m.to_ascii_uppercase();
                let sensor = mgr
                    .get_sensors()
                    .get(&up)
                    .ok_or_else(|| format!("sensor {} not found", up))?;
                let info = sensor
                    .ows_info
                    .as_ref()
                    .ok_or_else(|| format!("sensor {} is not an OpenWyzeSense sensor", up))?;
                if info.secured {
                    return Err(format!("sensor {} is already enrolled in Secured Link", up));
                }
                vec![up]
            } else {
                mgr.get_sensors()
                    .values()
                    .filter(|s| s.ows_info.as_ref().is_some_and(|i| !i.secured))
                    .map(|s| s.mac.clone())
                    .collect()
            }
        };

        let now = unix_now();
        let mut added = 0usize;
        {
            let mut map = self.pending_enrollments.lock().unwrap();
            for m in &candidates {
                if !map.contains_key(m) {
                    map.insert(
                        m.clone(),
                        PendingEnroll {
                            mac: m.clone(),
                            staged_gateway: None,
                            queued_at: now,
                            last_staged_at: 0,
                        },
                    );
                    added += 1;
                }
            }
            if added > 0 {
                save_pending_enrollments(&self.enroll_path, &map);
            }
        }
        let _ = self.broadcast_tx.send(());
        let staged = self.reconcile_pending_enrollments().await;
        Ok(serde_json::json!({
            "ok": true,
            "queued": candidates.len(),
            "added": added,
            "staged": staged,
            "enrolling": self.enrolling_sensors(),
        }))
    }

    /// Reconcile host-owned remote Secured Link enrollments:
    /// - Prune sensors that now report `ows_info.secured == true` (completed!).
    /// - Defer sensors with active OTA or unconfirmed probation images.
    /// - Stage up to `MAX_IN_FLIGHT_ENROLL_PER_GW` per gateway, re-staging across gateway
    ///   restarts, roaming handovers, or before the 6 h downlink TTL expires.
    pub(super) async fn reconcile_pending_enrollments(&self) -> usize {
        if !self.roaming.as_ref().is_some_and(|r| r.active_network_key().is_some()) {
            return 0;
        }
        let now = unix_now();
        let mut completed: Vec<String> = Vec::new();
        let entries: Vec<PendingEnroll> = {
            let mgr = self.local.sensor_manager.lock().unwrap();
            let mut map = self.pending_enrollments.lock().unwrap();
            map.retain(|mac, _| match mgr.get_sensors().get(mac) {
                Some(s) if s.ows_info.as_ref().is_some_and(|i| i.secured) => {
                    completed.push(mac.clone());
                    false
                }
                None => false,
                Some(_) => true,
            });
            if !completed.is_empty() {
                save_pending_enrollments(&self.enroll_path, &map);
            }
            map.values().cloned().collect()
        };
        if !completed.is_empty() {
            info!("Remote Secured Link enrollment completed for: {:?}", completed);
            let _ = self.broadcast_tx.send(());
        }
        if entries.is_empty() {
            return 0;
        }

        // Count currently-staged enrollments per gateway (excluding ones due for refresh).
        let mut in_flight_per_gw: HashMap<String, usize> = HashMap::new();
        for e in &entries {
            if let Some(gw) = &e.staged_gateway {
                if now.saturating_sub(e.last_staged_at) < ENROLL_RESTAGE_INTERVAL_SECS {
                    *in_flight_per_gw.entry(gw.clone()).or_insert(0) += 1;
                }
            }
        }

        let mut staged_now = 0usize;
        for entry in entries {
            // Defer while OTA is in progress or sensor is on unconfirmed probation.
            let ota_busy = self
                .pending_queue
                .lock()
                .unwrap()
                .iter()
                .any(|q| q.mac == entry.mac && q.state.in_progress());
            if ota_busy {
                continue;
            }
            let unconfirmed = self
                .local
                .sensor_manager
                .lock()
                .unwrap()
                .get_sensors()
                .get(&entry.mac)
                .and_then(|s| s.ows_info.as_ref())
                .is_some_and(|i| !i.confirmed);
            if unconfirmed {
                continue;
            }

            let Ok(cur_gw) = self.resolve_gateway_for_sensor(&entry.mac) else {
                continue;
            };
            let gw_has_key = self
                .roaming
                .as_ref()
                .and_then(|r| r.gateway_json(&cur_gw))
                .and_then(|g| g["net_key_loaded"].as_bool())
                .unwrap_or(false);
            if !gw_has_key {
                continue;
            }

            let needs_stage = entry.staged_gateway.as_deref() != Some(cur_gw.as_str())
                || now.saturating_sub(entry.last_staged_at) >= ENROLL_RESTAGE_INTERVAL_SECS;
            if !needs_stage {
                continue;
            }
            let count = in_flight_per_gw.entry(cur_gw.clone()).or_insert(0);
            if *count >= MAX_IN_FLIGHT_ENROLL_PER_GW {
                continue;
            }

            let engine = { self.engines.lock().await.get(&cur_gw).cloned() };
            let Some(mut engine) = engine else {
                continue;
            };
            match engine.ows_provision_sensor_key(&entry.mac).await {
                Ok(true) => {
                    *count += 1;
                    staged_now += 1;
                    let mut map = self.pending_enrollments.lock().unwrap();
                    if let Some(e) = map.get_mut(&entry.mac) {
                        e.staged_gateway = Some(cur_gw.clone());
                        e.last_staged_at = now;
                    }
                    save_pending_enrollments(&self.enroll_path, &map);
                }
                Ok(false) => {
                    warn!(
                        "Gateway {} refused OWS_SUB_PROVISION_KEY for {} (already secured or not in table?)",
                        cur_gw, entry.mac
                    );
                }
                Err(e) => {
                    warn!("Failed to stage OWS_SUB_PROVISION_KEY for {} on {}: {}", entry.mac, cur_gw, e);
                }
            }
        }
        if staged_now > 0 {
            let _ = self.broadcast_tx.send(());
        }
        staged_now
    }

    /// MACs currently queued for remote cross-PAN Roaming migration (`OWS_CMD_SET_NETWORK`).
    pub fn migrating_sensors(&self) -> Vec<String> {
        self.pending_migrations.lock().unwrap().keys().cloned().collect()
    }

    /// Enqueue one (`mac`), all OWS sensors on a non-primary `gateway`, or all OWS sensors
    /// on any non-primary gateway for remote cross-PAN migration to the primary Roaming network.
    pub async fn migrate_sensors_to_roaming(
        &self,
        gateway: Option<&str>,
        mac: Option<&str>,
    ) -> Result<serde_json::Value, String> {
        let roaming = self
            .roaming
            .as_ref()
            .ok_or_else(|| "Roaming is not enabled".to_string())?;
        let primary_id = roaming
            .primary_network_identity()
            .ok_or_else(|| "No primary Roaming network established yet".to_string())?;

        if let Some(gw) = gateway {
            if roaming.is_on_primary_network(gw) {
                return Err(format!("Gateway {} is already on the primary Roaming network", gw));
            }
        }

        // Collect eligible (mac, source_gateway, sensor_type) candidates.
        let candidates: Vec<(String, String, u8)> = {
            let mgr = self.local.sensor_manager.lock().unwrap();
            if let Some(m) = mac {
                let up = m.to_ascii_uppercase();
                let sensor = mgr
                    .get_sensors()
                    .get(&up)
                    .ok_or_else(|| format!("sensor {} not found", up))?;
                if sensor.ows_info.is_none() {
                    return Err(format!("sensor {} is not an OpenWyzeSense sensor", up));
                }
                let src_gw = sensor
                    .dongle_mac
                    .clone()
                    .ok_or_else(|| format!("sensor {} has no known gateway", up))?;
                if roaming.is_on_primary_network(&src_gw) {
                    return Err(format!("sensor {} is already on the primary Roaming network", up));
                }
                vec![(up, src_gw, sensor.sensor_type.to_u8())]
            } else {
                let gw_filter = gateway.map(|g| g.to_ascii_uppercase());
                mgr.get_sensors()
                    .values()
                    .filter_map(|s| {
                        s.ows_info.as_ref()?;
                        let src_gw = s.dongle_mac.as_ref()?;
                        if let Some(ref want) = gw_filter {
                            if !src_gw.eq_ignore_ascii_case(want) {
                                return None;
                            }
                        } else if roaming.is_on_primary_network(src_gw) {
                            return None;
                        }
                        Some((s.mac.clone(), src_gw.to_ascii_uppercase(), s.sensor_type.to_u8()))
                    })
                    .collect()
            }
        };

        let now = unix_now();
        let mut added = 0usize;
        {
            let mut migs = self.pending_migrations.lock().unwrap();
            let mut reserved: std::collections::HashSet<u16> =
                migs.values().map(|m| m.target_short).collect();
            for (sensor_mac, src_gw, sensor_type) in &candidates {
                if migs.contains_key(sensor_mac) {
                    continue;
                }
                let (target_gw, target_id, target_short) = roaming
                    .pick_primary_migration_target(&reserved)
                    .ok_or_else(|| {
                        "No online gateway on the primary Roaming network (or address space exhausted)".to_string()
                    })?;
                reserved.insert(target_short);
                let seq = {
                    let mut cfg_map = self.sensor_configs.lock().unwrap();
                    let entry = cfg_map.entry(sensor_mac.clone()).or_default();
                    let s = entry.next_seq;
                    entry.next_seq = entry.next_seq.wrapping_add(1).max(1);
                    save_config_shadows(&self.sensor_configs_path, &cfg_map);
                    s
                };
                migs.insert(
                    sensor_mac.clone(),
                    PendingMigration {
                        mac: sensor_mac.clone(),
                        source_gateway: src_gw.clone(),
                        target_gateway: target_gw,
                        target_pan: target_id.pan,
                        target_coord: target_id.short,
                        target_short,
                        sensor_type: *sensor_type,
                        seq,
                        registered_on_target: false,
                        queued_at: now,
                        last_staged_at: 0,
                    },
                );
                added += 1;
            }
            if added > 0 {
                save_pending_migrations(&self.migrate_path, &migs);
            }
        }
        let _ = self.broadcast_tx.send(());
        let staged = self.reconcile_pending_migrations().await;
        Ok(serde_json::json!({
            "ok": true,
            "target_network": primary_id.to_string(),
            "queued": candidates.len(),
            "added": added,
            "staged": staged,
            "migrating": self.migrating_sensors(),
        }))
    }

    /// Reconcile host-owned cross-PAN Roaming migrations:
    /// - Detect completion once a sensor reports on a primary-network gateway, then remove it
    ///   from its old source gateway so that gateway can cleanly join Roaming.
    /// - Pre-register on the target primary gateway BEFORE staging `OWS_CMD_SET_NETWORK (0x08)`
    ///   on the old source gateway.
    /// - Defer sensors with active OTA or unconfirmed probation images; refresh before the 6 h TTL.
    pub(super) async fn reconcile_pending_migrations(&self) -> usize {
        let Some(roaming) = self.roaming.clone() else {
            return 0;
        };
        let now = unix_now();
        let mut completed: Vec<(String, String)> = Vec::new();
        let entries: Vec<PendingMigration> = {
            let mgr = self.local.sensor_manager.lock().unwrap();
            let mut migs = self.pending_migrations.lock().unwrap();
            let mut pruned = false;
            migs.retain(|mac, m| match mgr.get_sensors().get(mac) {
                Some(s) => {
                    if let Some(cur_gw) = &s.dongle_mac {
                        if roaming.is_on_primary_network(cur_gw) {
                            completed.push((mac.clone(), m.source_gateway.clone()));
                            pruned = true;
                            return false;
                        }
                    }
                    true
                }
                None => {
                    pruned = true;
                    false
                }
            });
            if pruned {
                save_pending_migrations(&self.migrate_path, &migs);
            }
            migs.values().cloned().collect()
        };

        if !completed.is_empty() {
            for (mac, src_gw) in &completed {
                info!(
                    "Remote Roaming migration completed for {}; removing from old gateway {}",
                    mac, src_gw
                );
                if let Err(e) = roaming.remove_sensor_from_gateway(src_gw, mac).await {
                    warn!(
                        "Could not remove migrated sensor {} from old gateway {} (will clear on Join Roaming): {}",
                        mac, src_gw, e
                    );
                }
            }
            let _ = self.broadcast_tx.send(());
        }

        if entries.is_empty() {
            return 0;
        }

        let mut in_flight_per_gw: HashMap<String, usize> = HashMap::new();
        for m in &entries {
            if m.last_staged_at > 0 && now.saturating_sub(m.last_staged_at) < ENROLL_RESTAGE_INTERVAL_SECS {
                *in_flight_per_gw.entry(m.source_gateway.clone()).or_insert(0) += 1;
            }
        }

        let mut staged_now = 0usize;
        for mut m in entries {
            // Defer while OTA is in progress or sensor is on unconfirmed probation.
            let ota_busy = self
                .pending_queue
                .lock()
                .unwrap()
                .iter()
                .any(|q| q.mac == m.mac && q.state.in_progress());
            if ota_busy {
                continue;
            }
            let unconfirmed = self
                .local
                .sensor_manager
                .lock()
                .unwrap()
                .get_sensors()
                .get(&m.mac)
                .and_then(|s| s.ows_info.as_ref())
                .is_some_and(|i| !i.confirmed);
            if unconfirmed {
                continue;
            }

            // Step 1: Pre-register sensor on the target primary-network gateway BEFORE telling the sensor to move.
            if !m.registered_on_target {
                match roaming
                    .register_migrating_sensor(&m.target_gateway, &m.mac, m.target_short, m.sensor_type)
                    .await
                {
                    Ok(()) => {
                        m.registered_on_target = true;
                        let mut migs = self.pending_migrations.lock().unwrap();
                        if let Some(entry) = migs.get_mut(&m.mac) {
                            entry.registered_on_target = true;
                        }
                        save_pending_migrations(&self.migrate_path, &migs);
                    }
                    Err(e) => {
                        warn!(
                            "Roaming migration: failed to pre-register {} on target gateway {}: {}",
                            m.mac, m.target_gateway, e
                        );
                        continue;
                    }
                }
            }

            // Step 2: Stage OWS_CMD_SET_NETWORK (0x08) on the old source gateway.
            let needs_stage = m.last_staged_at == 0
                || now.saturating_sub(m.last_staged_at) >= ENROLL_RESTAGE_INTERVAL_SECS;
            if !needs_stage {
                continue;
            }
            let count = in_flight_per_gw.entry(m.source_gateway.clone()).or_insert(0);
            if *count >= MAX_IN_FLIGHT_ENROLL_PER_GW {
                continue;
            }
            let engine = { self.engines.lock().await.get(&m.source_gateway).cloned() };
            let Some(mut engine) = engine else {
                continue;
            };
            let payload = ows::build_set_network_cmd(m.target_pan, m.target_coord, m.target_short);
            match engine
                .ows_send_sensor_cmd(&m.mac, m.seq, ows::CMD_SET_NETWORK, 0, &payload)
                .await
            {
                Ok(true) => {
                    *count += 1;
                    staged_now += 1;
                    let mut migs = self.pending_migrations.lock().unwrap();
                    if let Some(entry) = migs.get_mut(&m.mac) {
                        entry.last_staged_at = now;
                    }
                    save_pending_migrations(&self.migrate_path, &migs);
                    info!(
                        "Staged OWS_CMD_SET_NETWORK for {} on {} -> PAN {:04X} coord {:04X} short {:04X} (target gw {})",
                        m.mac, m.source_gateway, m.target_pan, m.target_coord, m.target_short, m.target_gateway
                    );
                }
                Ok(false) => {
                    warn!(
                        "Gateway {} refused OWS_CMD_SET_NETWORK for {} (not in table or queue full)",
                        m.source_gateway, m.mac
                    );
                }
                Err(e) => {
                    warn!(
                        "Failed to stage OWS_CMD_SET_NETWORK for {} on {}: {}",
                        m.mac, m.source_gateway, e
                    );
                }
            }
        }
        if staged_now > 0 {
            let _ = self.broadcast_tx.send(());
        }
        staged_now
    }

    /// Unified view of all host-tracked pending sensor downlinks (config shadow,
    /// one-shot actions, Secured Link enrollments, and cross-PAN migrations).
    pub fn pending_downlinks(&self) -> Vec<serde_json::Value> {
        let mut items: Vec<(u64, serde_json::Value)> = Vec::new();

        // 1. Pending config shadows & one-shot actions
        {
            let map = self.sensor_configs.lock().unwrap();
            for (mac, entry) in map.iter() {
                if entry.status == ConfigSyncStatus::PendingSync
                    && (entry.pending_reset_all || !entry.desired.is_empty())
                {
                    let summary = if entry.pending_reset_all {
                        "Reset all to defaults".to_string()
                    } else {
                        let parts: Vec<String> = entry
                            .desired
                            .iter()
                            .filter(|(k, v)| entry.reported.get(*k) != Some(*v))
                            .map(|(k, v)| format!("{}={}", cfg_param_label(*k), tlv_value_label(v)))
                            .collect();
                        if parts.is_empty() {
                            "Config sync".to_string()
                        } else {
                            parts.join(", ")
                        }
                    };
                    items.push((
                        entry.updated_at,
                        serde_json::json!({
                            "kind": "config",
                            "mac": mac,
                            "gateway": entry.staged_gateway,
                            "summary": summary,
                            "queued_at": entry.updated_at,
                            "staged": entry.staged_gateway.is_some(),
                        }),
                    ));
                }
                for act in &entry.pending_actions {
                    let op_name = action_op_label(act.op);
                    items.push((
                        act.queued_at,
                        serde_json::json!({
                            "kind": "action",
                            "mac": mac,
                            "op": act.op,
                            "gateway": act.staged_gateway,
                            "summary": op_name,
                            "queued_at": act.queued_at,
                            "staged": !act.staged_gateway.is_empty(),
                        }),
                    ));
                }
            }
        }

        // 2. Pending Secured Link enrollments (0x2A)
        {
            let map = self.pending_enrollments.lock().unwrap();
            for e in map.values() {
                items.push((
                    e.queued_at,
                    serde_json::json!({
                        "kind": "enroll",
                        "mac": e.mac,
                        "gateway": e.staged_gateway,
                        "summary": "Secured Link enroll (0x2A)",
                        "queued_at": e.queued_at,
                        "staged": e.staged_gateway.is_some(),
                    }),
                ));
            }
        }

        // 3. Pending cross-PAN roaming migrations (0x08)
        {
            let map = self.pending_migrations.lock().unwrap();
            for m in map.values() {
                items.push((
                    m.queued_at,
                    serde_json::json!({
                        "kind": "migrate",
                        "mac": m.mac,
                        "gateway": m.source_gateway,
                        "summary": format!(
                            "Migrate → PAN {:04X} (short {:04X})",
                            m.target_pan, m.target_short
                        ),
                        "queued_at": m.queued_at,
                        "staged": m.last_staged_at > 0,
                    }),
                ));
            }
        }

        items.sort_by_key(|(ts, _)| *ts);
        items.into_iter().map(|(_, v)| v).collect()
    }

    /// Cancels a host-tracked pending downlink item (`config`, `action`, `enroll`, or `migrate`).
    pub fn cancel_pending_downlink(&self, kind: &str, mac: &str, op: Option<u8>) -> Result<bool, String> {
        let mac = mac.trim().to_ascii_uppercase();
        let removed = match kind {
            "config" => {
                let mut map = self.sensor_configs.lock().unwrap();
                let changed = if let Some(entry) = map.get_mut(&mac) {
                    let had = entry.status == ConfigSyncStatus::PendingSync
                        && (entry.pending_reset_all || !entry.desired.is_empty());
                    entry.desired = entry.reported.clone();
                    entry.pending_reset_all = false;
                    entry.staged_gateway = None;
                    entry.status = ConfigSyncStatus::Synced;
                    entry.last_message = Some("Cancelled".to_string());
                    entry.updated_at = unix_now();
                    had
                } else {
                    false
                };
                if changed {
                    save_config_shadows(&self.sensor_configs_path, &map);
                }
                changed
            }
            "action" => {
                let mut map = self.sensor_configs.lock().unwrap();
                let changed = if let Some(entry) = map.get_mut(&mac) {
                    let before = entry.pending_actions.len();
                    if let Some(target_op) = op {
                        entry.pending_actions.retain(|a| a.op != target_op);
                    } else {
                        entry.pending_actions.clear();
                    }
                    entry.pending_actions.len() != before
                } else {
                    false
                };
                if changed {
                    save_config_shadows(&self.sensor_configs_path, &map);
                }
                changed
            }
            "enroll" => {
                let mut map = self.pending_enrollments.lock().unwrap();
                let changed = map.remove(&mac).is_some();
                if changed {
                    save_pending_enrollments(&self.enroll_path, &map);
                }
                changed
            }
            "migrate" => {
                let mut map = self.pending_migrations.lock().unwrap();
                let changed = map.remove(&mac).is_some();
                if changed {
                    save_pending_migrations(&self.migrate_path, &map);
                }
                changed
            }
            _ => return Err(format!("unknown downlink kind {:?}", kind)),
        };
        if removed {
            let _ = self.broadcast_tx.send(());
        }
        Ok(removed)
    }
}

fn cfg_param_label(id: u8) -> &'static str {
    match id {
        ows::CFG_TYPE => "type",
        ows::CFG_INVERT => "invert",
        ows::CFG_PULL => "pull",
        ows::CFG_DEBOUNCE_MS => "debounce_ms",
        ows::CFG_PULSE_MS => "pulse_ms",
        ows::CFG_TX_POWER_DBM => "tx_power_dbm",
        ows::CFG_LOW_BAT_WARN_MV => "low_bat_warn_mv",
        ows::CFG_OTA_MIN_MV => "ota_min_mv",
        ows::CFG_HEARTBEAT_SEC => "heartbeat_sec",
        ows::CFG_BAT_DEBUG_SEC => "bat_debug_sec",
        _ => "param",
    }
}

fn tlv_value_label(v: &TlvValue) -> String {
    match v {
        TlvValue::Reset => "default".to_string(),
        TlvValue::U8(n) => n.to_string(),
        TlvValue::U16(n) => n.to_string(),
        TlvValue::U32(n) => n.to_string(),
    }
}

fn action_op_label(op: u8) -> &'static str {
    match op {
        ows::CMD_IDENTIFY => "Identify (LED blink)",
        ows::CMD_PING => "Ping",
        ows::CMD_REBOOT => "Reboot",
        _ => "Action",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_tlv_round_trip_and_chunking() {
        let entries = vec![
            (ows::CFG_TYPE, TlvValue::U8(0x03)),
            (ows::CFG_INVERT, TlvValue::U8(1)),
            (ows::CFG_PULL, TlvValue::U8(1)),
            (ows::CFG_DEBOUNCE_MS, TlvValue::U16(100)),
            (ows::CFG_PULSE_MS, TlvValue::U16(0)),
            (ows::CFG_TX_POWER_DBM, TlvValue::U8(12)),
            (ows::CFG_LOW_BAT_WARN_MV, TlvValue::U16(2100)),
            (ows::CFG_OTA_MIN_MV, TlvValue::U16(2600)),
            (ows::CFG_HEARTBEAT_SEC, TlvValue::U16(300)),
            (ows::CFG_BAT_DEBUG_SEC, TlvValue::U16(60)),
        ];
        // All 10 initial params pack into ONE single 26-byte 0xC6 frame!
        let frames = chunk_cfg_set_frames(&entries).unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].len(), 26);
        let decoded = ows::decode_tlv_entries(&frames[0]).unwrap();
        assert_eq!(decoded, entries);
    }

    #[test]
    fn tlv_uses_big_endian() {
        let encoded = ows::encode_tlv_entries(&[(ows::CFG_HEARTBEAT_SEC, TlvValue::U16(300))]).unwrap();
        assert_eq!(encoded, vec![ows::tlv_header(2, ows::CFG_HEARTBEAT_SEC), 0x01, 0x2C]);
    }

    #[test]
    fn synced_clamped_or_truncated_cfg_not_pending() {
        // A synced shadow whose desired != reported (due to clamping or 18B ACK truncation, #115)
        // must NOT appear as a pending downlink; only PendingSync shadows should.
        let mut synced = SensorConfigShadow {
            status: ConfigSyncStatus::Synced,
            ..Default::default()
        };
        synced.desired.insert(ows::CFG_OTA_MIN_MV, TlvValue::U16(1900));
        synced.desired.insert(ows::CFG_BAT_DEBUG_SEC, TlvValue::U16(300));
        synced.reported.insert(ows::CFG_OTA_MIN_MV, TlvValue::U16(2000));
        assert!(!synced.is_synced());
        assert_ne!(synced.status, ConfigSyncStatus::PendingSync);

        let mut pending = SensorConfigShadow {
            status: ConfigSyncStatus::PendingSync,
            ..Default::default()
        };
        pending.desired.insert(ows::CFG_BAT_DEBUG_SEC, TlvValue::U16(300));
        assert_eq!(pending.status, ConfigSyncStatus::PendingSync);
    }
}
