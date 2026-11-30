//! Updating sensors that run OpenWyzeSense firmware, over the air, through
//! an OpenWyzeSense gateway (`ows-host`'s `ota`).
//!
//! The gateway's update flag goes on for the run (and back as it was after),
//! the release's slot A and slot B images for the sensors' board are offered
//! to the chosen sensors, and each sensor takes its update within 5 minutes
//! of a short press of its button (under a second: a long press pairs). The
//! gateway asks for blocks and w2m sends them; one sensor at a time receives,
//! up to 8 wait with an offer. Stock sensors never take an offer.

use super::{Firmware, RELEASE_VERSION};
use crate::protocol::packet::Packet;
use ows_host::host;
use ows_host::ota::{self, Event, Ota, Outcome, Targets};
use serde::Serialize;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{info, warn};

/// How long the update waits while nothing advances (the sensors' button window is 5 minutes).
const IDLE_TIMEOUT: Duration = Duration::from_secs(360);
const OWS_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SensorState {
    /// Waiting for an offer slot (more than 8 sensors).
    Queued,
    /// Offered: press the sensor's button briefly.
    PressButton,
    /// Receiving its update.
    Updating,
    Done,
    /// It turned the update down (a different board, already on this version, or a weak battery).
    Refused,
    Failed,
    /// Its button wasn't pressed in time, or it doesn't run OpenWyzeSense.
    TimedOut,
    /// The update was stopped before it finished.
    Stopped,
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

    fn row(&mut self, mac: &[u8; 8]) -> Option<&mut SensorRow> {
        let mac = String::from_utf8_lossy(mac).to_string();
        self.sensors.iter_mut().find(|r| r.mac == mac)
    }
}

/// Map OpenWyzeSense `boot_board()` CRC-32 IDs to OTA manifest board names.
pub fn board_for_id(board_id: u32) -> Option<&'static str> {
    match board_id {
        0x8489_2881 => Some("contact-v1"), // crc32("Wyze Sense v1 contact")
        0xc961_98da => Some("motion-v1"),  // crc32("Wyze Sense v1 motion")
        _ => None,
    }
}

/// Parse a release tag like `"v0.2.4"` or `"v0.2.5-3"` into the packed `u32`
/// format `(major << 24) | (minor << 16) | (patch << 8) | commits`.
pub fn parse_release_version_u32(v: &str) -> Option<u32> {
    let s = v.trim().trim_start_matches(['v', 'V']);
    let (main, commits) = match s.split_once('-') {
        Some((m, c)) => {
            let commits_str = c.split('-').next().unwrap_or("0");
            (m, commits_str.parse::<u32>().ok()?)
        }
        None => (s, 0),
    };
    let mut parts = main.split('.');
    let major = parts.next()?.parse::<u32>().ok()?;
    let minor = parts.next()?.parse::<u32>().ok()?;
    let patch = parts.next()?.parse::<u32>().ok()?;
    if parts.next().is_some() || major > 255 || minor > 255 || patch > 255 || commits > 255 {
        return None;
    }
    Some((major << 24) | (minor << 16) | (patch << 8) | commits)
}

/// Returns the OTA board name if and only if `s` has reported OpenWyzeSense
/// info (`s.ows`), is dual-slot (`slot >= 0`), maps to a supported OTA board,
/// and `target_release` is strictly newer than `s.ows.fw_version`.
pub fn sensor_ota_board(s: &crate::protocol::sensor::WyzeSensor, target_release: &str) -> Option<&'static str> {
    let info = s.ows.as_ref()?;
    if info.slot < 0 {
        return None;
    }
    let board = board_for_id(info.board_id)?;
    let target = parse_release_version_u32(target_release)?;
    if target <= info.fw_version {
        return None;
    }
    Some(board)
}

/// How long a gateway's reading of a sensor counts.
const HEARD_FOR: Duration = Duration::from_secs(3600);
/// How much better another gateway must hear a sensor before the update is
/// refused here (the sensor talks to the one that hears it best).
const BETTER_DB: i16 = 10;

fn now_secs() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

/// How strongly `gateway` heard the sensor within the last hour.
pub fn recent(s: &crate::protocol::sensor::WyzeSensor, gateway: &str) -> Option<i8> {
    let (rssi, at) = s.heard.get(gateway)?;
    (now_secs().saturating_sub(*at) <= HEARD_FOR.as_secs()).then_some(*rssi)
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

    fn update_sensors(&self, f: impl FnOnce(&mut SensorJob)) {
        if let Some(j) = self.sensor_job.lock().unwrap().as_mut() {
            f(j);
        }
        let _ = self.broadcast_tx.send(());
    }

    /// The gateway a sensor talks to, starting from the one the user picked:
    /// its owner on a roaming network, else the gateway that hears it clearly
    /// best (by [`BETTER_DB`], within the last hour), else the one picked.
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

    /// Updates these sensors (all of one board) through the gateway they talk
    /// to (see [`Firmware::gateway_for`]); `picked` is where the user started.
    pub async fn start_sensor_update(self: &Arc<Self>, picked: &str, macs: Vec<String>, board: &str) -> Result<SensorJob, String> {
        let macs: Vec<String> = macs.iter().map(|m| m.to_ascii_uppercase()).collect();
        let mut routes: Vec<(String, String)> = macs.iter().map(|m| (m.clone(), self.gateway_for(picked, m))).collect();
        routes.sort_by(|a, b| a.1.cmp(&b.1));
        let gateway_owned = routes.first().map(|(_, g)| g.clone()).unwrap_or_else(|| picked.to_string());
        if routes.iter().any(|(_, g)| *g != gateway_owned) {
            let list: Vec<String> = routes.iter().map(|(m, g)| format!("{} via {}", m, g)).collect();
            return Err(format!("these sensors talk to different gateways ({}): update them one gateway at a time", list.join(", ")));
        }
        if gateway_owned != picked {
            info!("Sensor update: {} talk(s) to gateway {}, not {}; going through it", macs.join(", "), gateway_owned, picked);
        }
        let gateway = gateway_owned.as_str();
        if !matches!(board, "contact-v1" | "motion-v1") {
            return Err(format!("no sensor firmware for board {}", board));
        }
        {
            let target_ver = parse_release_version_u32(RELEASE_VERSION)
                .ok_or_else(|| format!("invalid target release version {}", RELEASE_VERSION))?;
            let manager = self.local.sensor_manager.lock().unwrap();
            let sensors = manager.get_sensors();
            for m in &macs {
                let s = sensors
                    .get(m)
                    .ok_or_else(|| format!("sensor {} is not registered", m))?;
                let info = s.ows.as_ref().ok_or_else(|| {
                    format!("sensor {} has not reported OpenWyzeSense firmware info (stock or unknown)", m)
                })?;
                if info.slot < 0 {
                    return Err(format!("sensor {} is a single-slot build and cannot receive OTA", m));
                }
                let actual_board = board_for_id(info.board_id).ok_or_else(|| {
                    format!("sensor {} board ID 0x{:08x} is not supported for OTA", m, info.board_id)
                })?;
                if actual_board != board {
                    return Err(format!("sensor {} is a {} board, not {}", m, actual_board, board));
                }
                if target_ver <= info.fw_version {
                    return Err(format!(
                        "sensor {} is already running {} (target {})",
                        m,
                        crate::protocol::sensor::format_ows_version(info.fw_version),
                        RELEASE_VERSION
                    ));
                }
            }
        }
        let targets: Vec<[u8; 8]> = macs.iter().map(|m| mac_bytes(m)).collect::<Result<_, _>>()?;
        if targets.is_empty() {
            return Err("choose at least one sensor".into());
        }
        let engine = self
            .engines
            .lock()
            .await
            .get(gateway)
            .cloned()
            .ok_or_else(|| format!("gateway {} is not connected", gateway))?;
        let ours = self.roaming.as_ref().and_then(|r| r.gateway_json(gateway));
        let supported = ours
            .as_ref()
            .and_then(|g| g["flags_supported"].as_str().and_then(|h| u32::from_str_radix(h, 16).ok()))
            .ok_or("sensors update only through a gateway running OpenWyzeSense")?;
        if supported & host::FLAG_OTA == 0 {
            return Err("this gateway's firmware can't update sensors; update the gateway first".into());
        }
        if let Some(j) = self.job().filter(|j| j.step.active()) {
            return Err(format!("a firmware job is running on dongle {}", j.dongle));
        }
        let job = {
            let mut slot = self.sensor_job.lock().unwrap();
            if let Some(j) = slot.as_ref().filter(|j| j.active()) {
                return Err(format!("a sensor update is already running on gateway {}", j.gateway));
            }
            let id = {
                let mut n = self.next_id.lock().unwrap();
                *n += 1;
                *n
            };
            let job = SensorJob {
                id,
                gateway: gateway.to_string(),
                board: board.to_string(),
                target: RELEASE_VERSION.to_string(),
                step: SensorStep::Download,
                message: None,
                sensors: macs
                    .iter()
                    .map(|m| SensorRow { mac: m.to_ascii_uppercase(), state: SensorState::Queued, done: 0, total: 0, message: None })
                    .collect(),
            };
            *slot = Some(job.clone());
            job
        };
        let _ = self.broadcast_tx.send(());
        let me = Arc::clone(self);
        let board = board.to_string();
        tokio::spawn(async move {
            let res = me.run_sensor_update(engine, &board, targets).await;
            me.update_sensors(|j| match res {
                Ok(()) if j.step == SensorStep::Running => j.step = SensorStep::Done,
                Ok(()) => {}
                Err(e) => {
                    warn!("Sensor update failed: {}", e);
                    j.step = SensorStep::Failed;
                    j.message = Some(e);
                }
            });
        });
        Ok(job)
    }

    /// Stops the running sensor update (offers withdrawn, the gateway's flags put back).
    pub fn cancel_sensor_update(&self) -> Result<(), String> {
        if !self.sensor_job().is_some_and(|j| j.active()) {
            return Err("no sensor update is running".into());
        }
        self.sensor_cancel.notify_one();
        Ok(())
    }

    async fn run_sensor_update(&self, mut engine: crate::engine::Engine, board: &str, targets: Vec<[u8; 8]>) -> Result<(), String> {
        let product = format!("sensor-{}", board);
        let slot = |s: &'static str| {
            let product = product.clone();
            move |f: &ows_host::manifest::ManifestFile| f.product.as_deref() == Some(product.as_str()) && f.file.contains(s)
        };
        let (version, _, a) = self.fetch_matching(&format!("{} slot A", product), slot("-slot-a-")).await?;
        let (_, _, b) = self.fetch_matching(&format!("{} slot B", product), slot("-slot-b-")).await?;
        let mut ota = Ota::new([a, b], Targets::Macs(targets), IDLE_TIMEOUT, Instant::now()).map_err(|e| e.to_string())?;
        let (board_id, build) = ota.build();
        info!("Sensor update {} ({:08X}) build {} through {}", version, board_id, build, engine.dongle_mac().unwrap_or("?"));

        let before = engine
            .ows_probe(OWS_TIMEOUT)
            .await
            .map_err(|e| format!("reading the gateway's flags: {}", e))?
            .ok_or("the gateway doesn't answer as OpenWyzeSense")?;
        let mut rx = engine.subscribe_ota();
        let res = async {
            engine
                .ows_set_flags(before.enabled | host::FLAG_OTA)
                .await
                .map_err(|e| format!("turning the gateway's update flag on: {}", e))?;
            self.update_sensors(|j| {
                j.target = version.clone();
                j.step = SensorStep::Running;
            });
            for p in ota.start() {
                engine.write_raw(&p).await.map_err(|e| e.to_string())?;
            }
            loop {
                if ota.finished(Instant::now()) {
                    break;
                }
                let pkt = tokio::select! {
                    p = rx.recv() => p,
                    _ = tokio::time::sleep(Duration::from_millis(500)) => continue,
                    _ = self.sensor_cancel.notified() => {
                        self.update_sensors(|j| { j.step = SensorStep::Cancelled; });
                        break;
                    }
                };
                let Some(pkt) = pkt else { return Err("the gateway disconnected".to_string()) };
                let Some(hp) = host::parse(&to_host_bytes(&pkt)) else { continue };
                let step = ota.handle(&hp, Instant::now());
                for p in &step.send {
                    engine.write_raw(p).await.map_err(|e| e.to_string())?;
                }
                if !step.events.is_empty() {
                    self.update_sensors(|j| step.events.iter().for_each(|e| apply(j, e)));
                }
            }
            if ota.refused() {
                return Err("the gateway refused the offer".to_string());
            }
            Ok(())
        }
        .await;

        // Whatever happened: offers withdrawn, the update flag as it was.
        engine.unsubscribe_ota();
        let _ = engine.write_raw(&Ota::cancel()).await;
        if let Ok(Some(now)) = engine.ows_probe(OWS_TIMEOUT).await {
            let restored = (now.enabled & !host::FLAG_OTA) | (before.enabled & host::FLAG_OTA);
            if restored != now.enabled {
                if let Err(e) = engine.ows_set_flags(restored).await {
                    warn!("Putting the gateway's flags back failed: {}", e);
                }
            }
        }
        let results = ota.results();
        self.update_sensors(|j| {
            let stopped = j.step == SensorStep::Cancelled;
            for (mac, outcome) in &results {
                if let Some(r) = j.row(mac) {
                    match outcome {
                        Outcome::Done(0) => r.state = SensorState::Done,
                        Outcome::Done(st) => {
                            r.state = state_of(*st);
                            r.message = Some(status_message(*st));
                        }
                        Outcome::Refused => r.state = SensorState::Refused,
                        Outcome::TimedOut if !matches!(r.state, SensorState::Done | SensorState::Refused | SensorState::Failed) => {
                            r.state = if stopped { SensorState::Stopped } else { SensorState::TimedOut }
                        }
                        Outcome::TimedOut => {}
                    }
                }
            }
        });
        res
    }
}

/// w2m's parsed packet back to the bytes `ows-host` parses.
fn to_host_bytes(pkt: &Packet) -> Vec<u8> {
    pkt.to_bytes()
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

    #[test]
    fn ota_gating_by_ows_info() {
        use crate::config::state::OwsPersistedInfo;
        use crate::protocol::sensor::WyzeSensor;
        use crate::protocol::telemetry::SensorType;

        assert_eq!(board_for_id(0x8489_2881), Some("contact-v1"));
        assert_eq!(board_for_id(0xc961_98da), Some("motion-v1"));
        assert_eq!(board_for_id(0x8a28_da17), None); // LaunchPad not in manifest
        assert_eq!(parse_release_version_u32("v0.2.4"), Some(0x0002_0400));
        assert_eq!(parse_release_version_u32("v0.2.5-34-gb65af72"), Some(0x0002_0522));

        let mut s = WyzeSensor::new("77BD514D".into(), SensorType::ContactV1, "Test".into());
        // Stock sensor (ows: None) -> never updatable
        assert_eq!(sensor_ota_board(&s, "v0.2.4"), None);

        // Single-slot build (slot: -1) -> never updatable
        s.ows = Some(OwsPersistedInfo {
            board_id: 0x8489_2881,
            fw_version: 0x0002_0300,
            slot: -1,
            confirmed: true,
            cfg_type: 0x0E,
            last_seen: 100,
        });
        assert_eq!(sensor_ota_board(&s, "v0.2.4"), None);

        // Older dual-slot contact-v1 -> updatable
        s.ows.as_mut().unwrap().slot = 0;
        assert_eq!(sensor_ota_board(&s, "v0.2.4"), Some("contact-v1"));

        // Equal or newer version -> not updatable
        s.ows.as_mut().unwrap().fw_version = 0x0002_0400;
        assert_eq!(sensor_ota_board(&s, "v0.2.4"), None);
        s.ows.as_mut().unwrap().fw_version = 0x0002_0500;
        assert_eq!(sensor_ota_board(&s, "v0.2.4"), None);

        // Unsupported board -> not updatable
        s.ows.as_mut().unwrap().fw_version = 0x0002_0300;
        s.ows.as_mut().unwrap().board_id = 0x8a28_da17;
        assert_eq!(sensor_ota_board(&s, "v0.2.4"), None);
    }
}

/// A sensor's reported status in words.
fn status_message(status: u8) -> String {
    match status {
        2 => "it already runs this version or newer, is another board, or its battery is under 2.5 V".into(),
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

fn apply(j: &mut SensorJob, e: &Event) {
    match e {
        Event::Staged(mac) => {
            if let Some(r) = j.row(mac) {
                r.state = SensorState::PressButton;
            }
        }
        Event::Refused(mac) => {
            if let Some(r) = j.row(mac) {
                r.state = SensorState::Refused;
                r.message = Some("the gateway didn't stage the offer".into());
            }
        }
        Event::Progress { mac, done, total, .. } => {
            if let Some(r) = j.row(mac) {
                r.state = SensorState::Updating;
                r.done = *done;
                r.total = *total;
            }
        }
        Event::Done { mac, status } => {
            if let Some(r) = j.row(mac) {
                if *status == 0 {
                    r.state = SensorState::Done;
                    r.message = None;
                } else {
                    r.state = state_of(*status);
                    r.message = Some(status_message(*status));
                }
            }
        }
    }
}
