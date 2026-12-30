//! Roaming across OpenWyzeSense gateways that share one network identity
//! (OpenWyzeSense `docs/roaming.md`, host side: https://github.com/HclX/openwyzesense/issues/41).
//!
//! Several of our gateways can carry the same coordinator identity, so a
//! sensor is heard by every one of them in range. With `GW_FLAG_ROAM` on, only
//! the gateway whose table holds a sensor (its *owner*) ACKs it and reports it
//! as usual (`0x5319`); the others forward what they hear as *overheard*
//! reports (`0x53F1` sub `0x20`). This module:
//!
//! - finds our gateways (a stock dongle ignores `0x53F0`) and applies the
//!   feature flags configured for each, re-checking them periodically since a
//!   gateway restart clears them unannounced;
//! - merges every gateway's reports into one stream (dropping the copies of
//!   one report, and stale replays, by its counter; naming zero-MAC v1 reports
//!   by short address). While an owner's link to the host is down, its
//!   sensors' events still arrive through the others' overheard copies;
//! - decides who owns each sensor and hands sensors over: `0x5325` delete at
//!   the old owner first, then `ADD_SENSOR` (same short address and type) at
//!   the new one, so two gateways never own a sensor at once. A sensor moves
//!   only on evidence about the radio: the others hear it *resending* (nobody
//!   ACKs it), or one of them hears it much stronger over many reports. An
//!   owner merely disconnected from the host (a relay's WebSocket down) keeps
//!   ACKing its sensors over the air, so that alone never moves them;
//! - before a gateway pairs, sets its address range above every short address
//!   in use, and stops any other gateway of the network from pairing.

pub mod seclink;

use crate::engine::{Engine, EnginesMap};
use crate::protocol::ows::{self, NetworkIdentity, NvSensor};
use crate::protocol::sensor::SensorManager;
use crate::protocol::telemetry::{DongleEvent, TelemetryData};

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

/// Tuning for the ownership policy and the gateway checks.
#[derive(Debug, Clone)]
pub struct RoamingConfig {
    /// A non-owner must be this much stronger (dB, smoothed) to take a sensor.
    pub hysteresis_db: f32,
    /// Reports both gateways must have heard (since the last handover) before
    /// signal strengths are compared.
    pub min_samples: u32,
    /// No handover for signal strength within this long of the last one.
    pub cooldown: Duration,
    /// Owner connected to the host: reports in a row that other gateways
    /// overheard but the owner never delivered (its radio missed them),
    /// after which the sensor moves.
    pub missed_reports: u32,
    /// Owner cut off from the host (its radio may still be fine): bursts
    /// among the last `burst_window` reports after which the sensor moves.
    /// Not "in a row": a far-away listener misses some copies of a burst.
    pub burst_reports: u32,
    pub burst_window: u32,
    /// The fewest copies of one report that make a burst; raised per sensor
    /// to one more than it ever sent while its owner was answering. Healthy
    /// stock sensors send up to 3 copies (lost ACKs); one nobody answers
    /// sends 6 (measured on a stock v2 contact).
    pub burst_copies: u32,
    /// How long after its first copy a report is judged (all copies and the
    /// owner's delivery in).
    pub settle: Duration,
    /// The least time between two handovers of one sensor, whatever the reason.
    pub min_interval: Duration,
    /// A gateway that has not heard a sensor for this long is no candidate.
    pub stale: Duration,
    /// Copies of one report arriving within this window are dropped; so is an
    /// event whose counter is not newer than the last one delivered.
    pub dedup_window: Duration,
    /// How often each gateway with configured flags has them re-read.
    pub flag_check_interval: Duration,
    /// How often the periodic checks run.
    pub tick: Duration,
    /// How long the first 0x53F0 waits for an answer before calling the
    /// gateway stock.
    pub probe_timeout: Duration,
    /// Feature flags for gateways not named in `gateway_flags` (`ows::FLAG_*`).
    pub default_flags: u32,
    /// Feature flags per gateway MAC (upper case).
    pub gateway_flags: HashMap<String, u32>,
    /// `roam` as configured for all gateways: `None` means automatic (on
    /// once two of our gateways share a network identity).
    pub roam_default: Option<bool>,
    /// `roam` as configured per gateway MAC (upper case), where set.
    pub roam_gateways: HashMap<String, bool>,
    /// Where the owner each sensor was last given is kept across restarts
    /// (sensor MAC → gateway MAC), so that when two gateways both hold a
    /// sensor the rightful one keeps it. `None`: in memory only.
    pub owners_path: Option<std::path::PathBuf>,
    /// Optional 16-byte secured-link network key (`K_net`) pushed to every
    /// OpenWyzeSense gateway's RAM on connect (`OWS_SUB_NET_KEY`, `0x07`).
    pub network_key: Option<[u8; 16]>,
    /// Raw configured `network_key` string (from env or `config.yaml`) so invalid hex is surfaced
    /// cleanly as a dashboard error without pushing a bad key (#77).
    pub config_network_key_raw: Option<String>,
    /// True if `config_network_key_raw` came from the `OWS_NETWORK_KEY` environment variable.
    pub config_network_key_from_env: bool,
    /// Writable state directory for `network_key`, `network_key.fp`, and `network_key.skipped` (#77, #94).
    pub state_dir: Option<std::path::PathBuf>,
}

impl RoamingConfig {
    /// Roaming as configured for a gateway: on, off, or automatic (`None`).
    pub fn roam_setting(&self, gateway: &str) -> Option<bool> {
        self.roam_gateways.get(&gateway.to_ascii_uppercase()).copied().or(self.roam_default)
    }

    /// The flags configured for a gateway.
    pub fn configured_flags(&self, gateway: &str) -> u32 {
        self.gateway_flags.get(&gateway.to_ascii_uppercase()).copied().unwrap_or(self.default_flags)
    }

    /// The flags a gateway gets: what is configured for it, within what it
    /// supports and what this host manages. A roaming gateway never gets
    /// DEDUP: the host needs every copy of a report to tell a retry burst
    /// from a single send (and drops the copies itself).
    pub fn wanted_flags(&self, gateway: &str, supported: u32) -> u32 {
        let wanted = self.configured_flags(gateway) & supported & ows::MANAGED_FLAGS;
        if wanted & ows::FLAG_ROAM != 0 { wanted & !ows::FLAG_DEDUP } else { wanted }
    }
}

impl Default for RoamingConfig {
    fn default() -> Self {
        Self {
            hysteresis_db: 10.0,
            min_samples: 5,
            cooldown: Duration::from_secs(1800),
            missed_reports: 3,
            burst_reports: 3,
            burst_window: 5,
            burst_copies: 4,
            settle: Duration::from_secs(5),
            min_interval: Duration::from_secs(60),
            stale: Duration::from_secs(900),
            dedup_window: Duration::from_secs(30),
            flag_check_interval: Duration::from_secs(45),
            tick: Duration::from_secs(2),
            probe_timeout: Duration::from_millis(1500),
            default_flags: 0,
            gateway_flags: HashMap::new(),
            roam_default: None,
            roam_gateways: HashMap::new(),
            owners_path: None,
            network_key: None,
            config_network_key_raw: None,
            config_network_key_from_env: false,
            state_dir: None,
        }
    }
}

// ---------------------------------------------------------------------------
// Pure bookkeeping: what each gateway hears of each sensor
// ---------------------------------------------------------------------------

const EWMA_ALPHA: f32 = 0.3;

/// How a handover failure starts when the old owner could not be reached.
const OLD_OWNER_UNREACHABLE: &str = "delete at old owner";

/// How long the last delivered counter is trusted to tell a stale replay
/// (a relay's buffer sent on after an outage) from a new event.
const COUNTER_MEMORY: Duration = Duration::from_secs(24 * 3600);

/// How far the clocks of two gateways may be apart when the times of their
/// reports are compared.
const CLOCK_SKEW: Duration = Duration::from_secs(5);

/// What one gateway hears of one sensor.
#[derive(Debug, Clone)]
pub struct Link {
    /// Smoothed RSSI, dBm (higher is stronger).
    pub rssi: f32,
    /// Reports heard since the last handover of the sensor.
    pub samples: u32,
    pub last: Instant,
}

/// Identifies one report: sensor, event type, and the sensor's event counter
/// (or the contents, for a motion history, which has none).
pub type ReportKey = (String, u8, u64);

/// One report while its copies come in.
#[derive(Debug, Clone)]
struct Pending {
    first: Instant,
    owner: String,
    /// Whether the owner was connected to the host when the report came.
    owner_online: bool,
    owner_delivered: bool,
    copies: HashMap<String, u32>,
}

/// What a sensor's recent reports say about its owner's radio.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Evidence {
    /// Reports in a row others overheard and the connected owner never delivered.
    pub missed: u32,
    /// Bursts among the recent reports others heard while the owner was cut off.
    pub bursts: u32,
    /// Those recent reports, oldest first: burst or not.
    pub recent: Vec<bool>,
    /// The most copies of one report seen while the owner was answering.
    pub learned_copies: u32,
}

/// The last event delivered of one sensor and event type.
struct Delivered {
    counter: u16,
    /// The body part of `ReportKey` (includes state for alarms).
    body: u64,
    /// When it was delivered.
    when: Instant,
    /// When it happened, by the clock of `gateway`.
    at: SystemTime,
    gateway: String,
}

#[derive(Default)]
pub struct Tracker {
    links: HashMap<String, HashMap<String, Link>>,
    /// When each report was first seen.
    seen: HashMap<ReportKey, Instant>,
    /// The last event delivered per sensor and event type.
    counters: HashMap<(String, u8), Delivered>,
    pending: HashMap<ReportKey, Pending>,
    evidence: HashMap<String, Evidence>,
}

impl Tracker {
    /// Records that `gateway` heard `sensor` at `rssi`.
    pub fn record(&mut self, sensor: &str, gateway: &str, rssi: i8, now: Instant) {
        let link = self.links.entry(sensor.to_string()).or_default().entry(gateway.to_string()).or_insert(Link {
            rssi: rssi as f32,
            samples: 0,
            last: now,
        });
        if link.samples > 0 {
            link.rssi += EWMA_ALPHA * (rssi as f32 - link.rssi);
        } else {
            link.rssi = rssi as f32;
        }
        link.samples += 1;
        link.last = now;
    }

    /// Counts one copy of a report: from its owner (`own`, a `0x5319`) or
    /// overheard by another gateway.
    pub fn note_copy(
        &mut self,
        key: &ReportKey,
        gateway: &str,
        owner: &str,
        owner_online: bool,
        own: bool,
        now: Instant,
    ) {
        let p = self.pending.entry(key.clone()).or_insert_with(|| Pending {
            first: now,
            owner: owner.to_string(),
            owner_online,
            owner_delivered: false,
            copies: HashMap::new(),
        });
        *p.copies.entry(gateway.to_string()).or_insert(0) += 1;
        if own {
            p.owner_delivered = true;
        }
    }

    /// Removes all cached link/copy entries for a forgotten gateway.
    pub fn remove_gateway(&mut self, gateway: &str) {
        for map in self.links.values_mut() {
            map.remove(gateway);
        }
        for p in self.pending.values_mut() {
            p.copies.remove(gateway);
        }
    }

    /// Marks any in-flight `OverheardSealed` pending entries for `sensor` as
    /// delivered by `owner` (since the owner's decrypted report uses a different
    /// `event_type`/sequence namespace than the raw `SL_FRAME` session counter).
    pub fn mark_sealed_delivered(&mut self, sensor: &str, owner: &str) {
        for (k, p) in &mut self.pending {
            if k.0 == sensor && k.1 == ows::SUB_OVERHEARD_SEALED && p.owner == owner {
                p.owner_delivered = true;
            }
        }
    }

    /// Judges the reports whose copies are all in (`settle` after the first);
    /// returns the sensors whose evidence changed.
    pub fn settle(&mut self, now: Instant, settle: Duration, burst_copies: u32, burst_window: u32) -> Vec<String> {
        let mut due: Vec<(ReportKey, Pending)> = self
            .pending
            .iter()
            .filter(|(_, p)| now.duration_since(p.first) >= settle)
            .map(|(k, p)| (k.clone(), p.clone()))
            .collect();
        due.sort_by_key(|(_, p)| p.first);
        let mut changed = Vec::new();
        for (key, p) in due {
            self.pending.remove(&key);
            let ev = self.evidence.entry(key.0.clone()).or_default();
            let overheard = p.copies.iter().filter(|(g, _)| **g != p.owner).map(|(_, n)| *n).max().unwrap_or(0);
            if p.owner_delivered {
                // The owner's path works (copies counted while it answers
                // calibrate the burst bar). Do not calibrate from OverheardSealed
                // entries marked delivered via mark_sealed_delivered(): during a
                // session re-handshake, an old-session SL_FRAME retries MAX_TRIES
                // (8) times before the new session delivers within the settle
                // window, which would otherwise inflate learned_copies to 8 and
                // raise the burst bar above MAX_TRIES (disabling NotAcked).
                if p.owner_online && key.1 != ows::SUB_OVERHEARD_SEALED {
                    let most = p.copies.values().copied().max().unwrap_or(0);
                    ev.learned_copies = ev.learned_copies.max(most);
                }
                ev.missed = 0;
                ev.recent.clear();
                ev.bursts = 0;
            } else if overheard > 0 {
                // Missed reports count only while the owner is known to be
                // connected; bursts count either way, since "connected" can
                // be stale (a gateway that lost power leaves a half-open
                // connection until the heartbeat notices).
                if p.owner_online {
                    ev.missed += 1;
                } else {
                    ev.missed = 0;
                }
                let bar = burst_copies.max(ev.learned_copies + 1);
                ev.recent.push(overheard >= bar);
                let excess = ev.recent.len().saturating_sub(burst_window as usize);
                ev.recent.drain(..excess);
                ev.bursts = ev.recent.iter().filter(|b| **b).count() as u32;
            }
            changed.push(key.0.clone());
        }
        changed.dedup();
        changed
    }

    /// True if this report was already delivered: a copy within `window`, or
    /// an event whose counter is not newer than the last one delivered (a
    /// stale replay). `counter` is the event counter, for event types where
    /// it moves with every event (not heartbeats, which repeat it). `at` is
    /// when the event happened, by the clock of `gateway`, which heard it.
    pub fn is_duplicate(
        &mut self,
        key: ReportKey,
        counter: Option<u16>,
        gateway: &str,
        at: SystemTime,
        now: Instant,
        window: Duration,
    ) -> bool {
        let seen = matches!(self.seen.get(&key), Some(t) if now.duration_since(*t) <= window);
        let Some(c) = counter else {
            if !seen {
                self.seen.insert(key, now);
            }
            return seen;
        };
        let slot = (key.0.clone(), key.1);
        if let Some(last) = self.counters.get(&slot) {
            let age = now.duration_since(last.when);
            // Modular: newer means ahead by less than half the range.
            let newer = c.wrapping_sub(last.counter) as i16 > 0;
            // A sensor that restarts counts from 0 again. Its events are later than
            // the last one delivered; copies and replays are not. One gateway's clock
            // tells that exactly, as a sensor sends all copies of an event before the
            // next one; so there even a counter seen inside the window is a new event.
            let same_clock = last.gateway == gateway;
            let later = at > last.at + if same_clock { Duration::ZERO } else { CLOCK_SKEW };
            let new_event = if c == last.counter {
                // a copy, unless it says something else (different body/state, not seen)
                // or, for the first events after a restart, comes much later
                later && !seen && (key.2 != last.body || c <= 2)
            } else {
                later && (same_clock || !seen)
            };
            if !new_event && (seen || (!newer && age <= COUNTER_MEMORY)) {
                debug!("Roaming: dropped event {} of {}: {} was delivered before", c, key.0, last.counter);
                return true;
            }
        } else if seen {
            return true;
        }
        self.counters.insert(slot, Delivered { counter: c, body: key.2, when: now, at, gateway: gateway.to_string() });
        self.seen.insert(key, now);
        false
    }

    /// Forgets a sensor's counters (it was paired again and may start over).
    pub fn forget_counters(&mut self, sensor: &str) {
        self.counters.retain(|(mac, _), _| mac != sensor);
    }

    pub fn prune(&mut self, now: Instant, window: Duration) {
        self.seen.retain(|_, t| now.duration_since(*t) <= window);
        self.counters.retain(|_, d| now.duration_since(d.when) <= COUNTER_MEMORY);
    }

    /// After a handover, everything is measured afresh (what the sensor
    /// normally sends is kept).
    pub fn reset(&mut self, sensor: &str) {
        if let Some(links) = self.links.get_mut(sensor) {
            for l in links.values_mut() {
                l.samples = 0;
            }
        }
        self.clear_pending_evidence(sensor);
    }

    /// Clears pending report copies and accumulated missed/burst evidence for `sensor`
    /// without discarding smoothed RSSI link quality.
    pub fn clear_pending_evidence(&mut self, sensor: &str) {
        if let Some(ev) = self.evidence.get_mut(sensor) {
            ev.missed = 0;
            ev.bursts = 0;
            ev.recent.clear();
        }
        self.pending.retain(|k, _| k.0 != sensor);
    }

    /// Refreshes `last` on `gateway`'s link entry for `sensor` when non-telemetry traffic
    /// (such as `OWS_SUB_OTA_NEED` / `OWS_SUB_OTA_DONE`) proves the link is live.
    pub fn touch_link(&mut self, sensor: &str, gateway: &str, now: Instant) {
        if let Some(link) = self.links.get_mut(sensor).and_then(|m| m.get_mut(gateway)) {
            link.last = now;
        }
    }

    pub fn links(&self, sensor: &str) -> Option<&HashMap<String, Link>> {
        self.links.get(sensor)
    }

    pub fn evidence(&self, sensor: &str) -> Evidence {
        self.evidence.get(sensor).cloned().unwrap_or_default()
    }

    pub fn remove(&mut self, sensor: &str) {
        self.links.remove(sensor);
        self.seen.retain(|k, _| k.0 != sensor);
        self.counters.retain(|(mac, _), _| mac != sensor);
        self.pending.retain(|k, _| k.0 != sensor);
        self.evidence.remove(sensor);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    /// The connected owner keeps missing reports others hear.
    OwnerMissing,
    /// The owner is cut off and others keep hearing the sensor retry: nobody ACKs.
    NotAcked,
    StrongerSignal,
}

impl std::fmt::Display for Reason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Reason::OwnerMissing => "its owner keeps missing its reports",
            Reason::NotAcked => "its owner no longer ACKs it",
            Reason::StrongerSignal => "stronger signal",
        })
    }
}

/// Whether a sensor should move from `owner`, and to which gateway.
///
/// `eligible` says which other gateways may take it (online, same network,
/// roaming). Being cut off from the host does not by itself count against the
/// owner: its radio may well be working.
pub fn decide(
    owner: &str,
    links: &HashMap<String, Link>,
    evidence: &Evidence,
    eligible: impl Fn(&str) -> bool,
    last_handover: Option<Instant>,
    now: Instant,
    cfg: &RoamingConfig,
) -> Option<(String, Reason)> {
    let since_last = last_handover.map(|t| now.duration_since(t));
    if since_last.is_some_and(|d| d < cfg.min_interval) {
        return None;
    }
    let best = links
        .iter()
        .filter(|(g, l)| g.as_str() != owner && eligible(g) && now.duration_since(l.last) <= cfg.stale)
        .max_by(|a, b| a.1.rssi.total_cmp(&b.1.rssi));
    let (best, link) = best?;

    // Bursts first: they also say the old owner is not answering, which
    // lets the handover go on if the old owner cannot be reached.
    if evidence.bursts >= cfg.burst_reports {
        return Some((best.clone(), Reason::NotAcked));
    }
    if evidence.missed >= cfg.missed_reports {
        return Some((best.clone(), Reason::OwnerMissing));
    }
    if since_last.is_some_and(|d| d < cfg.cooldown) {
        return None;
    }
    let own = links.get(owner).filter(|o| now.duration_since(o.last) <= cfg.stale && o.samples >= cfg.min_samples)?;
    (link.samples >= cfg.min_samples && link.rssi >= own.rssi + cfg.hysteresis_db)
        .then(|| (best.clone(), Reason::StrongerSignal))
}

/// The signal strength a report carries, if any.
fn report_rssi(evt: &DongleEvent) -> Option<i8> {
    match &evt.data {
        TelemetryData::Heartbeat { rssi, .. }
        | TelemetryData::Alarm { rssi, .. }
        | TelemetryData::Climate { rssi, .. }
        | TelemetryData::AlarmData { rssi, .. }
        | TelemetryData::Leak { rssi, .. }
        | TelemetryData::Keypad { rssi, .. }
        | TelemetryData::OverheardSealed { rssi, .. } => Some(*rssi),
        TelemetryData::OwsInfo(info) => Some(info.rssi),
        TelemetryData::OwsDebug(dbg) => Some(dbg.rssi),
        TelemetryData::OwsCmdRsp(rsp) => Some(rsp.rssi),
        TelemetryData::UnknownEvent(_)
        | TelemetryData::Scanned { .. }
        | TelemetryData::Paired { .. }
        | TelemetryData::GwBoot { .. }
        | TelemetryData::Offline => None,
    }
}

/// Replaces the signal strength a report carries.
fn set_report_rssi(evt: &mut DongleEvent, to: i8) {
    match &mut evt.data {
        TelemetryData::Heartbeat { rssi, .. }
        | TelemetryData::Alarm { rssi, .. }
        | TelemetryData::Climate { rssi, .. }
        | TelemetryData::AlarmData { rssi, .. }
        | TelemetryData::Leak { rssi, .. }
        | TelemetryData::Keypad { rssi, .. }
        | TelemetryData::OverheardSealed { rssi, .. } => *rssi = to,
        TelemetryData::OwsInfo(info) => info.rssi = to,
        TelemetryData::OwsDebug(dbg) => dbg.rssi = to,
        TelemetryData::OwsCmdRsp(rsp) => rsp.rssi = to,
        TelemetryData::UnknownEvent(_)
        | TelemetryData::Scanned { .. }
        | TelemetryData::Paired { .. }
        | TelemetryData::GwBoot { .. }
        | TelemetryData::Offline => {}
    }
}

/// What tells one report from the next, and the event counter when it moves
/// with every report of this type (heartbeats repeat the last event's).
fn report_key(evt: &DongleEvent) -> Option<(ReportKey, Option<u16>)> {
    let (id, counter) = match &evt.data {
        TelemetryData::Heartbeat { event_sequence, .. } => (*event_sequence as u64, None),
        // The state too: the same counter with another state is another event (the sensor restarted).
        TelemetryData::Alarm { event_sequence, state, .. } => {
            (*event_sequence as u64 | (*state as u64) << 16, Some(*event_sequence))
        }
        TelemetryData::Climate { event_sequence, .. } => (*event_sequence as u64, Some(*event_sequence)),
        TelemetryData::AlarmData { ring_buffer, .. } => (
            ring_buffer.iter().fold(0xCBF2_9CE4_8422_2325u64, |h, b| (h ^ *b as u64).wrapping_mul(0x100_0000_01B3)),
            None,
        ),
        TelemetryData::Keypad { sequence, .. } => (*sequence as u64, None),
        TelemetryData::OverheardSealed { report_id: Some(id), .. } => (*id, None),
        _ => return None,
    };
    Some(((evt.mac.clone(), evt.event_type, id), counter))
}

// ---------------------------------------------------------------------------
// The coordinator
// ---------------------------------------------------------------------------

struct Gateway {
    identity: NetworkIdentity,
    build: Option<ows::BuildInfo>,
    supported: u32,
    enabled: u32,
    /// The flags configured for it (within what it supports).
    wanted: u32,
    table: Vec<NvSensor>,
    net_key_loaded: bool,
    is_local: bool,
    online: bool,
    offline_since: Option<Instant>,
    last_flag_check: Instant,
}

/// The canonical Roaming network identity persisted in `state/roaming.yaml`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PrimaryNetwork {
    pub identity: NetworkIdentity,
    pub origin_gateway: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct AffectedSensor {
    pub mac: String,
    pub name: String,
}

#[derive(Debug)]
pub enum JoinError {
    NeedsConfirmation { gateway: String, target_network: String, sensors: Vec<AffectedSensor> },
    Error(String),
}

impl Gateway {
    /// Roaming is configured for this gateway, and its firmware has it.
    fn can_roam(&self) -> bool {
        self.wanted & ows::FLAG_ROAM != 0
    }
}

#[derive(Default)]
struct State {
    gateways: HashMap<String, Gateway>,
    tracker: Tracker,
    last_handover: HashMap<String, Instant>,
    /// Sensors being handed over right now.
    busy: HashSet<String>,
    /// Reference-counted OTA lock per sensor: while pinned (block transfer + post-reboot
    /// confirmation), roaming handovers and overheard missed-report counting are paused.
    ota_pinned: HashMap<String, usize>,
    /// The owner each sensor was last given (see `RoamingConfig::owners_path`).
    owners: HashMap<String, String>,
    /// Sensors a gateway answers without holding them in its table: on a
    /// short address another sensor holds (sensor -> (short, the sensor
    /// holding it, if known; the gateway answering it), when).
    conflicts: HashMap<String, ((Option<u16>, Option<String>, String), Instant)>,
    /// Persisted primary network identity that other OWS gateways are guided to join.
    primary_network: Option<PrimaryNetwork>,
    /// True once primary_network was loaded from disk, explicitly chosen by the user,
    /// or established by a gateway that already holds paired sensors.
    primary_locked: bool,
    /// Already-saved coredump signatures per gateway: `(build_id, reason, pc, sp)`.
    coredump_seen_sigs: HashMap<String, HashSet<(String, u8, u32, u32)>>,
    /// Timestamps of auto-CLEARs sent per gateway within the rolling 24-hour window.
    coredump_clears_24h: HashMap<String, std::collections::VecDeque<Instant>>,
    /// Scheduled retry time when a gateway deferred coredump CLEAR with `COREDUMP_ST_THROTTLED`.
    coredump_clear_retry_at: HashMap<String, Instant>,
}

impl State {
    /// Automatic roaming: once two of our gateways that support it share a
    /// network identity, roaming goes on for each whose `roam` isn't set
    /// (they would otherwise all answer every sensor of the network, and all
    /// report every join). It stays on. Returns the gateways turned on now.
    fn auto_roam(&mut self, identity: NetworkIdentity, cfg: &RoamingConfig) -> Vec<String> {
        let group: Vec<String> = self
            .gateways
            .iter()
            .filter(|(m, g)| {
                g.identity == identity && g.supported & ows::FLAG_ROAM != 0 && cfg.roam_setting(m) != Some(false)
            })
            .map(|(m, _)| m.clone())
            .collect();
        if group.len() < 2 {
            return Vec::new();
        }
        let mut turned_on = Vec::new();
        for m in &group {
            let g = self.gateways.get_mut(m).unwrap();
            if cfg.roam_setting(m).is_none() && g.wanted & ows::FLAG_ROAM == 0 {
                g.wanted = (g.wanted | ows::FLAG_ROAM) & !ows::FLAG_DEDUP;
                turned_on.push(m.clone());
            }
        }
        if !turned_on.is_empty() {
            info!(
                "Roaming: gateways {} share network {}; roaming on for {}",
                group.join(", "),
                identity,
                turned_on.join(", ")
            );
        }
        turned_on
    }

    /// Gateways that can roam, sharing `identity`.
    fn members(&self, identity: NetworkIdentity) -> impl Iterator<Item = (&String, &Gateway)> {
        self.gateways.iter().filter(move |(_, g)| g.identity == identity && g.can_roam())
    }

    /// Roaming is active for any gateway whose `FLAG_ROAM` is enabled, even if
    /// it is the only gateway currently online after a restart (#140).
    fn roaming_identity(&self, gateway: &str) -> Option<NetworkIdentity> {
        let g = self.gateways.get(gateway)?;
        g.can_roam().then_some(g.identity)
    }

    /// The gateway whose table holds `mac`, preferring an online one.
    fn owner_of(&self, mac: &str, identity: NetworkIdentity) -> Option<String> {
        let mut owners: Vec<_> = self.members(identity).filter(|(_, g)| g.table.iter().any(|s| s.mac == mac)).collect();
        owners.sort_by_key(|(_, g)| !g.online);
        owners.first().map(|(m, _)| m.to_string())
    }

    fn entry(&self, mac: &str, identity: NetworkIdentity) -> Option<NvSensor> {
        self.members(identity).flat_map(|(_, g)| g.table.iter()).find(|s| s.mac == mac).cloned()
    }

    fn mac_of_short(&self, short: u16, identity: NetworkIdentity) -> Option<String> {
        self.members(identity).flat_map(|(_, g)| g.table.iter()).find(|s| s.short == short).map(|s| s.mac.clone())
    }

    fn eligible(&self, gateway: &str, identity: NetworkIdentity) -> bool {
        self.gateways.get(gateway).is_some_and(|g| g.online && g.identity == identity && g.can_roam())
    }

    /// Checks whether `sensor` should move; if so marks it busy and says where.
    fn consider(
        &mut self,
        sensor: &str,
        identity: NetworkIdentity,
        now: Instant,
        cfg: &RoamingConfig,
    ) -> Option<Handover> {
        if self.busy.contains(sensor) || self.ota_pinned.contains_key(sensor) {
            return None;
        }
        let owner = self.owner_of(sensor, identity)?;
        let links = self.tracker.links(sensor)?;
        let evidence = self.tracker.evidence(sensor);
        let (to, reason) = decide(
            &owner,
            links,
            &evidence,
            |g| self.eligible(g, identity),
            self.last_handover.get(sensor).copied(),
            now,
            cfg,
        )?;
        self.busy.insert(sensor.to_string());
        Some(Handover { sensor: sensor.to_string(), from: owner, to, reason, identity })
    }

    /// Judges the reports whose copies are all in, and checks the sensors
    /// whose evidence changed.
    fn settle(&mut self, now: Instant, cfg: &RoamingConfig) -> Vec<Handover> {
        let mut changed = self.tracker.settle(now, cfg.settle, cfg.burst_copies, cfg.burst_window);
        // Also those with evidence pending (e.g. judged while a handover
        // that then failed was under way).
        for (sensor, ev) in &self.tracker.evidence {
            if (ev.missed > 0 || ev.bursts > 0) && !changed.contains(sensor) {
                changed.push(sensor.clone());
            }
        }
        changed
            .into_iter()
            .filter_map(|sensor| {
                let identity =
                    self.gateways.values().find(|g| g.can_roam() && g.table.iter().any(|s| s.mac == sensor))?.identity;
                self.consider(&sensor, identity, now, cfg)
            })
            .collect()
    }
}

#[derive(Debug)]
struct Handover {
    sensor: String,
    from: String,
    to: String,
    reason: Reason,
    identity: NetworkIdentity,
}

#[derive(Debug)]
struct Adopt {
    sensor: String,
    short: u16,
    sensor_type: u8,
    to: String,
    identity: NetworkIdentity,
}

enum Action {
    Handover(Handover),
    Adopt(Adopt),
    RefreshTable(String),
}

pub enum NetworkKeyAction {
    Passphrase { passphrase: String, confirm_overwrite: bool },
    GenerateRandom { confirm_overwrite: bool },
    HexKey { key_hex: String, confirm_overwrite: bool },
    ConfirmOverwrite,
    Skip,
}

pub struct Roaming {
    cfg: RoamingConfig,
    engines: EnginesMap,
    sensors: Arc<Mutex<SensorManager>>,
    broadcast_tx: tokio::sync::broadcast::Sender<()>,
    state: Mutex<State>,
    security: Mutex<seclink::SecurityManager>,
}

impl Roaming {
    pub fn new(
        cfg: RoamingConfig,
        engines: EnginesMap,
        sensors: Arc<Mutex<SensorManager>>,
        broadcast_tx: tokio::sync::broadcast::Sender<()>,
    ) -> Arc<Self> {
        let owners: HashMap<String, String> = cfg
            .owners_path
            .as_ref()
            .and_then(|p| std::fs::read_to_string(p).ok())
            .and_then(|text| serde_yaml::from_str(&text).ok())
            .unwrap_or_default();
        let primary_network: Option<PrimaryNetwork> = cfg
            .owners_path
            .as_ref()
            .map(|p| p.with_file_name("roaming.yaml"))
            .and_then(|p| std::fs::read_to_string(p).ok())
            .and_then(|text| serde_yaml::from_str(&text).ok());
        let primary_locked = primary_network.is_some();
        let state_dir = cfg
            .state_dir
            .clone()
            .or_else(|| cfg.owners_path.as_ref().and_then(|p| p.parent().map(|d| d.to_path_buf())));
        let security = seclink::SecurityManager::new(
            state_dir,
            cfg.config_network_key_raw.as_deref(),
            cfg.config_network_key_from_env,
            cfg.network_key,
        );
        let state = State { owners, primary_network, primary_locked, ..State::default() };
        Arc::new(Self { cfg, engines, sensors, broadcast_tx, state: Mutex::new(state), security: Mutex::new(security) })
    }

    pub fn active_network_key(&self) -> Option<[u8; 16]> {
        self.security.lock().unwrap().active_key()
    }

    /// Push the active secured-link key to all connected online OWS gateways (hot apply, #94).
    async fn push_key_to_all_gateways(&self, key: [u8; 16]) -> usize {
        let gws: Vec<String> = {
            let st = self.state.lock().unwrap();
            st.gateways.iter().filter(|(_, g)| g.online).map(|(m, _)| m.clone()).collect()
        };
        let mut pushed = 0usize;
        for gw in gws {
            if let Some(mut engine) = self.engine(&gw).await {
                match engine.ows_net_key(Some(key)).await {
                    Ok(true) => {
                        if let Some(g) = self.state.lock().unwrap().gateways.get_mut(&gw) {
                            g.net_key_loaded = true;
                        }
                        pushed += 1;
                    }
                    Ok(false) => warn!("Gateway {} rejected OWS_SUB_NET_KEY hot-push", gw),
                    Err(e) => warn!("Hot-pushing secured-link key to {} failed: {}", gw, e),
                }
            }
        }
        let _ = self.broadcast_tx.send(());
        pushed
    }

    /// Configure, generate, skip, or confirm-overwrite the Secured Link network key (#77, #94).
    pub async fn configure_network_key(&self, action: NetworkKeyAction) -> Result<serde_json::Value, String> {
        match action {
            NetworkKeyAction::Skip => {
                self.security.lock().unwrap().mark_skipped()?;
                let _ = self.broadcast_tx.send(());
                Ok(serde_json::json!({ "ok": true, "skipped": true }))
            }
            NetworkKeyAction::ConfirmOverwrite => {
                let maybe_key = self.security.lock().unwrap().confirm_overwrite()?;
                let pushed = if let Some(key) = maybe_key {
                    self.push_key_to_all_gateways(key).await
                } else {
                    let _ = self.broadcast_tx.send(());
                    0
                };
                let fp = self.security.lock().unwrap().active_key().map(|k| seclink::key_fingerprint(&k));
                Ok(serde_json::json!({ "ok": true, "fingerprint": fp, "gateways_pushed": pushed }))
            }
            NetworkKeyAction::Passphrase { passphrase, confirm_overwrite } => {
                let key = seclink::derive_key_from_passphrase(&passphrase)?;
                let fp = self.security.lock().unwrap().set_state_key(key, confirm_overwrite)?;
                let pushed = self.push_key_to_all_gateways(key).await;
                Ok(serde_json::json!({ "ok": true, "fingerprint": fp, "gateways_pushed": pushed }))
            }
            NetworkKeyAction::GenerateRandom { confirm_overwrite } => {
                let key = seclink::generate_random_key()?;
                let fp = self.security.lock().unwrap().set_state_key(key, confirm_overwrite)?;
                let pushed = self.push_key_to_all_gateways(key).await;
                Ok(serde_json::json!({
                    "ok": true,
                    "key_hex": seclink::format_hex_key(&key),
                    "fingerprint": fp,
                    "gateways_pushed": pushed,
                }))
            }
            NetworkKeyAction::HexKey { key_hex, confirm_overwrite } => {
                let key = seclink::parse_hex_key(&key_hex)?;
                let fp = self.security.lock().unwrap().set_state_key(key, confirm_overwrite)?;
                let pushed = self.push_key_to_all_gateways(key).await;
                Ok(serde_json::json!({ "ok": true, "fingerprint": fp, "gateways_pushed": pushed }))
            }
        }
    }

    /// Immediate recovery on `OWS_SUB_GW_BOOT` (#77): re-apply flags and re-push `K_net` without
    /// waiting for the 45 s periodic poll.
    async fn handle_gw_boot(&self, gateway: &str) {
        let roams = {
            let mut st = self.state.lock().unwrap();
            let Some(g) = st.gateways.get_mut(gateway) else { return };
            g.net_key_loaded = false;
            g.enabled = 0;
            g.can_roam()
        };
        info!("Gateway {} reported GW_BOOT; immediately restoring flags and secured-link key", gateway);
        self.ensure_flags(gateway).await;
        if roams {
            self.refresh_table(gateway).await;
        }
        if let Some(key) = self.active_network_key()
            && let Some(mut engine) = self.engine(gateway).await
        {
            match engine.ows_net_key(Some(key)).await {
                Ok(true) => {
                    if let Some(g) = self.state.lock().unwrap().gateways.get_mut(gateway) {
                        g.net_key_loaded = true;
                    }
                    info!("Gateway {}: secured-link key re-pushed after GW_BOOT", gateway);
                }
                Ok(false) => warn!("Gateway {} rejected secured-link key after GW_BOOT", gateway),
                Err(e) => warn!("Re-pushing secured-link key to {} after GW_BOOT failed: {}", gateway, e),
            }
        }
        self.fetch_and_save_coredump(gateway).await;
        let _ = self.broadcast_tx.send(());
    }

    fn coredump_dir(&self) -> std::path::PathBuf {
        match self.cfg.owners_path.as_ref().and_then(|p| p.parent()) {
            Some(dir) if !dir.as_os_str().is_empty() => dir.join("coredumps"),
            _ => std::path::PathBuf::from("state/coredumps"),
        }
    }

    /// Attempts a rate-limited `OWS_SUB_COREDUMP CLEAR` (enforcing the rolling 24-hour cap).
    /// When the gateway replies `COREDUMP_ST_THROTTLED` (uptime < 60 s), schedules a retry from `tick()`.
    async fn try_clear_coredump(&self, gateway: &str, engine: &mut Engine, context: &str) {
        const DAILY_CLEAR_CAP: usize = 5;
        const CLEAR_WINDOW: Duration = Duration::from_secs(24 * 60 * 60);
        const RETRY_DELAY: Duration = Duration::from_secs(65);
        let now = Instant::now();
        let allow_clear = {
            let mut st = self.state.lock().unwrap();
            let q = st.coredump_clears_24h.entry(gateway.to_string()).or_default();
            while q.front().is_some_and(|t| now.duration_since(*t) >= CLEAR_WINDOW) {
                q.pop_front();
            }
            q.len() < DAILY_CLEAR_CAP
        };
        if !allow_clear {
            self.state.lock().unwrap().coredump_clear_retry_at.remove(gateway);
            warn!(
                "Gateway {} coredump {} skipped (reached rolling 24h auto-CLEAR cap of {})",
                gateway, context, DAILY_CLEAR_CAP
            );
            return;
        }
        match engine.ows_coredump_clear(false).await {
            Ok(ows::COREDUMP_ST_OK) => {
                let mut st = self.state.lock().unwrap();
                st.coredump_clears_24h.entry(gateway.to_string()).or_default().push_back(now);
                st.coredump_clear_retry_at.remove(gateway);
                info!("Gateway {} coredump {} completed", gateway, context);
            }
            Ok(ows::COREDUMP_ST_EMPTY) => {
                self.state.lock().unwrap().coredump_clear_retry_at.remove(gateway);
                info!("Gateway {} coredump {} found slot already empty", gateway, context);
            }
            Ok(ows::COREDUMP_ST_THROTTLED) => {
                let retry_at = Instant::now() + RETRY_DELAY;
                self.state.lock().unwrap().coredump_clear_retry_at.insert(gateway.to_string(), retry_at);
                info!(
                    "Gateway {} coredump {} deferred by device uptime throttle (<60s); retrying in {}s",
                    gateway,
                    context,
                    RETRY_DELAY.as_secs()
                );
            }
            Ok(st) => {
                self.state.lock().unwrap().coredump_clear_retry_at.remove(gateway);
                warn!("Gateway {} coredump {} returned status={}", gateway, context, ows::coredump_status_name(st));
            }
            Err(e) => {
                self.state.lock().unwrap().coredump_clear_retry_at.remove(gateway);
                warn!("Gateway {} coredump {} failed: {}", gateway, context, e);
            }
        }
    }

    /// Reads, verifies, archives, and (with deduplication on `(build_id, reason, pc, sp)` and a
    /// rolling 24-hour auto-CLEAR cap) clears a flash coredump.
    async fn fetch_and_save_coredump(&self, gateway: &str) {
        let Some(mut engine) = self.engine(gateway).await else { return };
        let info = match engine.ows_coredump_info().await {
            Ok(ows::CoredumpInfoReply::Present(info)) => info,
            Ok(ows::CoredumpInfoReply::Empty) => return,
            Ok(ows::CoredumpInfoReply::Dirty) => {
                warn!(
                    "Gateway {} coredump slot is dirty/unerased (no valid magic); requesting one-time CLEAR to initialize pages 24..29",
                    gateway
                );
                self.try_clear_coredump(gateway, &mut engine, "init CLEAR").await;
                return;
            }
            Err(_) => return, // older firmware without OWS_SUB_COREDUMP
        };
        let sig = (info.build_id.clone(), info.reason, info.pc, info.sp);
        if self.state.lock().unwrap().coredump_seen_sigs.get(gateway).is_some_and(|s| s.contains(&sig)) {
            info!(
                "Gateway {} coredump matches already-saved signature (build_id={}, reason={}, pc=0x{:08X}, sp=0x{:08X}); skipping download and CLEAR",
                gateway,
                info.build_id,
                ows::coredump_reason_name(info.reason),
                info.pc,
                info.sp
            );
            return;
        }
        warn!(
            "Gateway {} has flash coredump: reason={} ({}), reset_source={} ({}), uptime={}ms, build_id={}, sp=0x{:08X}, pc=0x{:08X}, lr=0x{:08X}, total={}B",
            gateway,
            info.reason,
            ows::coredump_reason_name(info.reason),
            info.reset_source,
            ows::reset_source_name(info.reset_source),
            info.uptime_ms,
            info.build_id,
            info.sp,
            info.pc,
            info.lr,
            info.total_len
        );
        if info.total_len as usize != ows::COREDUMP_TOTAL_LEN || info.sram_len as usize != ows::COREDUMP_SRAM_LEN {
            warn!(
                "Gateway {} coredump unexpected size (total={}, sram={}); skipping download",
                gateway, info.total_len, info.sram_len
            );
            return;
        }
        let mut buf = Vec::with_capacity(info.total_len as usize);
        let mut off = 0u32;
        while off < info.total_len {
            let want = (info.total_len - off).min(ows::COREDUMP_MAX_READ as u32) as u8;
            match engine.ows_coredump_read(off, want).await {
                Ok((ows::COREDUMP_ST_OK, got_off, data)) if got_off == off && !data.is_empty() => {
                    off += data.len() as u32;
                    buf.extend_from_slice(&data);
                }
                Ok((st, _, _)) => {
                    warn!(
                        "Gateway {} coredump read aborted at off={} (status={})",
                        gateway,
                        off,
                        ows::coredump_status_name(st)
                    );
                    return;
                }
                Err(e) => {
                    warn!("Gateway {} coredump read failed at off={}: {}", gateway, off, e);
                    return;
                }
            }
        }
        let sram_end = ows::COREDUMP_HDR_LEN + ows::COREDUMP_SRAM_LEN;
        let calc_crc = ows::crc32_ieee(&buf[ows::COREDUMP_HDR_LEN..sram_end]);
        if calc_crc != info.sram_crc32 {
            warn!(
                "Gateway {} coredump CRC mismatch (got 0x{:08X}, expected 0x{:08X}); NOT clearing slot",
                gateway, calc_crc, info.sram_crc32
            );
            return;
        }
        let ts = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
        let dir = self.coredump_dir();
        if let Err(e) = std::fs::create_dir_all(&dir) {
            warn!("Gateway {} coredump dir {:?} create failed: {}", gateway, dir, e);
            return;
        }
        let base = format!("{}-{}", gateway, ts);
        let bin_path = dir.join(format!("{}.bin", base));
        let meta_path = dir.join(format!("{}.json", base));
        if let Err(e) = std::fs::write(&bin_path, &buf) {
            warn!("Gateway {} coredump save to {:?} failed: {}", gateway, bin_path, e);
            return;
        }
        let meta = serde_json::json!({
            "gateway": gateway,
            "captured_unix": ts,
            "reason_name": ows::coredump_reason_name(info.reason),
            "reset_source_name": ows::reset_source_name(info.reset_source),
            "info": info,
            "bin_file": bin_path.file_name().and_then(|s| s.to_str()).unwrap_or(""),
        });
        let _ = std::fs::write(&meta_path, serde_json::to_string_pretty(&meta).unwrap_or_default());
        info!("Gateway {} coredump verified & saved to {:?}", gateway, bin_path);

        // Record signature so identical crashes are not repeatedly downloaded or cleared.
        self.state.lock().unwrap().coredump_seen_sigs.entry(gateway.to_string()).or_default().insert(sig);

        self.try_clear_coredump(gateway, &mut engine, "CLEAR").await;
    }

    fn primary_path(&self) -> Option<std::path::PathBuf> {
        self.cfg.owners_path.as_ref().map(|p| p.with_file_name("roaming.yaml"))
    }

    fn save_primary_network(&self, primary: &PrimaryNetwork) {
        let Some(path) = self.primary_path() else { return };
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let Ok(yaml) = serde_yaml::to_string(primary) else { return };
        let tmp = path.with_extension("yaml.tmp");
        if std::fs::write(&tmp, yaml).is_ok()
            && let Err(e) = std::fs::rename(&tmp, &path)
        {
            warn!("Roaming: saving primary network to {:?} failed: {}", path, e);
        }
    }

    /// Starts merging events from `raw_rx` into `event_tx`, and the periodic
    /// checks.
    pub fn spawn(self: &Arc<Self>, mut raw_rx: mpsc::Receiver<DongleEvent>, event_tx: mpsc::Sender<DongleEvent>) {
        let me = Arc::clone(self);
        tokio::spawn(async move {
            while let Some(evt) = raw_rx.recv().await {
                if matches!(evt.data, TelemetryData::GwBoot { .. }) {
                    if let Some(gw) = evt.dongle_mac.clone() {
                        let me = Arc::clone(&me);
                        tokio::spawn(async move { me.handle_gw_boot(&gw).await });
                    }
                    continue;
                }
                let (evt, actions) = me.process(evt, Instant::now());
                for action in actions {
                    let me = Arc::clone(&me);
                    tokio::spawn(async move { me.run(action).await });
                }
                if let Some(evt) = evt
                    && event_tx.send(evt).await.is_err()
                {
                    break;
                }
            }
        });
        let me = Arc::clone(self);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(me.cfg.tick);
            loop {
                interval.tick().await;
                me.tick().await;
            }
        });
    }

    async fn engine(&self, gateway: &str) -> Option<Engine> {
        self.engines.lock().await.get(gateway).cloned()
    }

    /// Call once a gateway is registered in the engines map (handshake done).
    pub async fn gateway_connected(&self, gateway: &str) {
        let Some(mut engine) = self.engine(gateway).await else { return };
        let flags = match engine.ows_probe(self.cfg.probe_timeout).await {
            Ok(Some(f)) => f,
            Ok(None) => {
                info!("Gateway {} does not answer 0x53F0: stock firmware", gateway);
                // It may have run our firmware before (stock restored).
                if self.state.lock().unwrap().gateways.remove(gateway).is_some() {
                    info!("Gateway {} no longer runs OpenWyzeSense; forgotten", gateway);
                    let _ = self.broadcast_tx.send(());
                }
                return;
            }
            Err(e) => {
                warn!("Roaming: probing gateway {} failed: {}", gateway, e);
                return;
            }
        };
        let build = match engine.ows_build_info().await {
            Ok(b) => Some(b),
            Err(e) => {
                warn!("Reading the build info of gateway {} failed: {}", gateway, e);
                None
            }
        };
        let identity = match engine.ows_network().await {
            Ok(id) => id,
            Err(e) => {
                warn!("Roaming: reading the network identity of gateway {} failed: {}", gateway, e);
                return;
            }
        };
        let table = match engine.ows_sensor_table().await {
            Ok(t) => t,
            Err(e) => {
                warn!("Roaming: reading the sensor table of gateway {} failed: {}", gateway, e);
                return;
            }
        };
        let mut net_key_loaded = false;
        if let Some(key) = self.active_network_key() {
            match engine.ows_net_key(Some(key)).await {
                Ok(true) => {
                    info!("Gateway {}: secured-link network key loaded (RAM)", gateway);
                    net_key_loaded = true;
                }
                Ok(false) => {
                    warn!("Gateway {}: OWS_SUB_NET_KEY returned has_key=false", gateway);
                }
                Err(e) => {
                    warn!("Gateway {}: pushing OWS_SUB_NET_KEY failed (older firmware?): {}", gateway, e);
                }
            }
        }
        let wanted = self.cfg.wanted_flags(gateway, flags.supported);
        info!(
            "Gateway {}: OpenWyzeSense {} on {} (flags supported {:08X}, enabled {:08X}, configured {:08X}; {} sensors)",
            gateway,
            build.as_ref().map_or("(unknown version)", |b| b.version.as_str()),
            identity,
            flags.supported,
            flags.enabled,
            wanted,
            table.len()
        );
        let configured =
            self.cfg.gateway_flags.get(&gateway.to_ascii_uppercase()).copied().unwrap_or(self.cfg.default_flags);
        if configured & ows::MANAGED_FLAGS & !flags.supported != 0 {
            warn!(
                "Gateway {} firmware lacks configured flags {:08X}; update it to use them",
                gateway,
                configured & ows::MANAGED_FLAGS & !flags.supported
            );
        }

        // Sensors another online gateway of the network already owns stay
        // there: the newcomer (back from an outage, typically, after its
        // sensors were handed over) forgets them.
        // (sensor, gateway that keeps it, gateway that forgets it)
        let is_local = engine.remote_addr.is_none();
        let auto_roam;
        let primary_to_save: Option<PrimaryNetwork>;
        let duplicates: Vec<(String, String, String)> = {
            let mut st = self.state.lock().unwrap();
            st.gateways.insert(
                gateway.to_string(),
                Gateway {
                    identity,
                    build,
                    supported: flags.supported,
                    enabled: flags.enabled,
                    wanted,
                    table: table.clone(),
                    net_key_loaded,
                    is_local,
                    online: true,
                    offline_since: None,
                    last_flag_check: Instant::now(),
                },
            );
            // Select or refine the canonical primary network identity:
            // prefer the OWS gateway with the most paired sensors (tie-break: local USB).
            let mut updated_primary = None;
            if st.primary_network.is_none() {
                let chosen = PrimaryNetwork { identity, origin_gateway: gateway.to_string() };
                st.primary_network = Some(chosen.clone());
                st.primary_locked = !table.is_empty();
                updated_primary = Some(chosen);
            } else if !st.primary_locked {
                let current_origin = st.primary_network.as_ref().unwrap().origin_gateway.clone();
                let current_score =
                    st.gateways.get(&current_origin).map(|g| (g.table.len(), g.is_local)).unwrap_or((0, false));
                let candidate_score = (table.len(), is_local);
                if candidate_score > current_score {
                    let chosen = PrimaryNetwork { identity, origin_gateway: gateway.to_string() };
                    st.primary_network = Some(chosen.clone());
                    st.primary_locked = !table.is_empty();
                    updated_primary = Some(chosen);
                }
            }
            primary_to_save = updated_primary;
            auto_roam = st.auto_roam(identity, &self.cfg);
            let mut dups = Vec::new();
            for s in &table {
                for (other, g) in st.members(identity) {
                    if other == gateway || !g.online {
                        continue;
                    }
                    if g.table.iter().any(|o| o.mac == s.mac) {
                        // The owner last decided keeps it; failing that, the
                        // gateway that stayed up (the newcomer is typically
                        // back from an outage during which it was handed over).
                        if st.owners.get(&s.mac).map(String::as_str) == Some(gateway) {
                            dups.push((s.mac.clone(), gateway.to_string(), other.clone()));
                        } else {
                            dups.push((s.mac.clone(), other.clone(), gateway.to_string()));
                        }
                    } else if let Some(o) = g.table.iter().find(|o| o.short == s.short) {
                        error!(
                            "Roaming: {} on gateway {} and {} on gateway {} share short address {:04X}; re-pair one of them",
                            s.mac, gateway, o.mac, other, s.short
                        );
                    }
                }
            }
            dups
        };
        for (mac, keep, drop_at) in duplicates {
            info!(
                "Roaming: {} is on gateways {} and {}; {} keeps it, removing it from {}",
                mac, keep, drop_at, keep, drop_at
            );
            let Some(mut e) = self.engine(&drop_at).await else { continue };
            match e.delete_sensor(&mac).await {
                Ok(()) => {
                    if let Some(g) = self.state.lock().unwrap().gateways.get_mut(&drop_at) {
                        g.table.retain(|s| s.mac != mac);
                    }
                    self.set_owner(&mac, &keep);
                }
                Err(e) => warn!("Roaming: removing {} from gateway {} failed: {}", mac, drop_at, e),
            }
        }

        if let Some(ref primary) = primary_to_save {
            info!("Roaming: primary network set to {} (from gateway {})", primary.identity, primary.origin_gateway);
            self.save_primary_network(primary);
        }
        // Gateways already connected that roaming just turned on for.
        for other in auto_roam.iter().filter(|g| g.as_str() != gateway) {
            self.ensure_flags(other).await;
        }
        self.ensure_flags(gateway).await;
        let _ = self.broadcast_tx.send(());
    }

    /// Re-initializes an online OWS gateway onto the persisted primary network
    /// identity (`CLEAR` old sensor table -> `OWS_SUB_NETWORK` -> `OWS_SUB_NET_KEY`
    /// -> `GW_FLAG_ROAM`). Applies live without reboot/replug.
    pub async fn join_primary_network(
        &self,
        gateway: &str,
        confirm_wipe: bool,
    ) -> Result<serde_json::Value, JoinError> {
        let gateway = gateway.to_ascii_uppercase();
        let (primary, old_table, already_joined) = {
            let st = self.state.lock().unwrap();
            let primary = st
                .primary_network
                .clone()
                .ok_or_else(|| JoinError::Error("no primary Roaming network established yet".into()))?;
            let gw = st
                .gateways
                .get(&gateway)
                .ok_or_else(|| JoinError::Error(format!("gateway {} is not an OpenWyzeSense gateway", gateway)))?;
            if !gw.online {
                return Err(JoinError::Error(format!("gateway {} is offline", gateway)));
            }
            (primary.clone(), gw.table.clone(), gw.identity == primary.identity)
        };

        if already_joined {
            return Ok(serde_json::json!({
                "ok": true,
                "gateway": gateway,
                "network": primary.identity.to_string(),
                "already_joined": true,
            }));
        }

        if !old_table.is_empty() && !confirm_wipe {
            let sensors = {
                let mgr = self.sensors.lock().unwrap();
                let map = mgr.get_sensors();
                old_table
                    .iter()
                    .map(|s| AffectedSensor {
                        mac: s.mac.clone(),
                        name: map.get(&s.mac).map(|x| x.friendly_name.clone()).unwrap_or_else(|| s.mac.clone()),
                    })
                    .collect()
            };
            return Err(JoinError::NeedsConfirmation {
                gateway,
                target_network: primary.identity.to_string(),
                sensors,
            });
        }

        let mut engine = self
            .engine(&gateway)
            .await
            .ok_or_else(|| JoinError::Error(format!("gateway {} is not connected", gateway)))?;

        // 1. Clear old sensor table first so old short addresses cannot collide with primary.short.
        if !old_table.is_empty() {
            info!(
                "Roaming: clearing {} sensor(s) from gateway {} before joining {}",
                old_table.len(),
                gateway,
                primary.identity
            );
            engine
                .ows_clear_sensors()
                .await
                .map_err(|e| JoinError::Error(format!("clearing sensor table on {}: {}", gateway, e)))?;
            {
                let mut mgr = self.sensors.lock().unwrap();
                for s in &old_table {
                    if let Some(sensor) = mgr.get_sensors_mut().get_mut(&s.mac)
                        && sensor.dongle_mac.as_deref() == Some(gateway.as_str())
                    {
                        sensor.dongle_mac = None;
                    }
                }
                let _ = mgr.save_state_to_disk();
            }
        }

        // 2. Apply primary NetworkIdentity (PAN / Short / Ext) live.
        engine
            .ows_set_network(primary.identity)
            .await
            .map_err(|e| JoinError::Error(format!("setting network identity on {}: {}", gateway, e)))?;

        // 3. Re-push secured-link network key if configured.
        let mut net_key_loaded = false;
        if let Some(key) = self.active_network_key() {
            match engine.ows_net_key(Some(key)).await {
                Ok(true) => {
                    info!("Gateway {}: secured-link network key loaded after network join", gateway);
                    net_key_loaded = true;
                }
                Ok(false) => {
                    warn!("Gateway {}: OWS_SUB_NET_KEY returned has_key=false after join", gateway);
                }
                Err(e) => {
                    warn!("Gateway {}: pushing OWS_SUB_NET_KEY after join failed: {}", gateway, e);
                }
            }
        }

        // 4. Update in-memory gateway state and enable GW_FLAG_ROAM across the group.
        let auto_roam = {
            let mut st = self.state.lock().unwrap();
            for s in &old_table {
                if st.owners.get(&s.mac).map(String::as_str) == Some(gateway.as_str()) {
                    st.owners.remove(&s.mac);
                }
                st.tracker.links.remove(&s.mac);
                st.tracker.evidence.remove(&s.mac);
                st.conflicts.remove(&s.mac);
            }
            if let Some(g) = st.gateways.get_mut(&gateway) {
                g.identity = primary.identity;
                g.table.clear();
                g.net_key_loaded = net_key_loaded;
            }
            st.primary_locked = true;
            st.auto_roam(primary.identity, &self.cfg)
        };
        self.save_primary_network(&primary);

        for other in auto_roam.iter().filter(|g| g.as_str() != gateway.as_str()) {
            self.ensure_flags(other).await;
        }
        self.ensure_flags(&gateway).await;
        let _ = self.broadcast_tx.send(());

        info!(
            "Roaming: gateway {} joined primary network {} (cleared {} old sensors)",
            gateway,
            primary.identity,
            old_table.len()
        );
        Ok(serde_json::json!({
            "ok": true,
            "gateway": gateway,
            "network": primary.identity.to_string(),
            "cleared_sensors": old_table.len(),
            "roaming": true,
        }))
    }

    /// Switches the persisted primary Roaming network to the identity currently
    /// carried by `gateway`.
    /// Returns the persisted primary Roaming network identity, if established.
    pub fn primary_network_identity(&self) -> Option<ows::NetworkIdentity> {
        self.state.lock().unwrap().primary_network.as_ref().map(|p| p.identity)
    }

    /// Returns true if `gateway` is known and currently running on the primary Roaming network.
    pub fn is_on_primary_network(&self, gateway: &str) -> bool {
        let up = gateway.to_ascii_uppercase();
        let st = self.state.lock().unwrap();
        let Some(p) = st.primary_network.as_ref() else {
            return false;
        };
        st.gateways.get(&up).is_some_and(|g| g.identity == p.identity)
    }

    /// Pick an online gateway on the primary Roaming network and an unused short address
    /// for a sensor migrating from another PAN.
    pub fn pick_primary_migration_target(
        &self,
        reserved_shorts: &std::collections::HashSet<u16>,
    ) -> Option<(String, ows::NetworkIdentity, u16)> {
        let st = self.state.lock().unwrap();
        let primary = st.primary_network.as_ref()?;
        let id = primary.identity;

        let mut used: std::collections::HashSet<u16> = reserved_shorts.clone();
        used.insert(0x0000);
        used.insert(0xFFFF);
        used.insert(id.short);

        let mut target_gw: Option<(String, usize)> = None;
        for (mac, g) in &st.gateways {
            if g.identity != id {
                continue;
            }
            for s in &g.table {
                used.insert(s.short);
            }
            if g.online {
                let count = g.table.len();
                let replace = match &target_gw {
                    None => true,
                    Some((cur_mac, cur_count)) => {
                        count < *cur_count
                            || (count == *cur_count
                                && *mac == primary.origin_gateway
                                && *cur_mac != primary.origin_gateway)
                    }
                };
                if replace {
                    target_gw = Some((mac.clone(), count));
                }
            }
        }
        let (gw_mac, _) = target_gw?;
        let chosen = (ows::ADDR_FIRST..=ows::ADDR_LAST).find(|a| !used.contains(a))?;
        Some((gw_mac, id, chosen))
    }

    /// Pre-register a migrating sensor on a primary-network gateway's table before
    /// sending `OWS_CMD_SET_NETWORK` on the old gateway.
    pub async fn register_migrating_sensor(
        &self,
        target_gw: &str,
        mac: &str,
        short: u16,
        sensor_type: u8,
    ) -> Result<(), String> {
        let target_gw = target_gw.to_ascii_uppercase();
        let mac = mac.to_ascii_uppercase();
        let mut engine =
            self.engine(&target_gw).await.ok_or_else(|| format!("target gateway {} is not connected", target_gw))?;
        engine
            .ows_add_sensor(&mac, short, sensor_type)
            .await
            .map_err(|e| format!("registering {} on {}: {}", mac, target_gw, e))?;
        {
            let mut st = self.state.lock().unwrap();
            if let Some(g) = st.gateways.get_mut(&target_gw) {
                g.table.retain(|e| e.mac != mac);
                g.table.push(ows::NvSensor { mac: mac.clone(), short, sensor_type });
            }
        }
        let _ = self.broadcast_tx.send(());
        Ok(())
    }

    /// Remove a sensor from a gateway's table (e.g. from the old gateway after migration completes,
    /// or from the target gateway if the sensor refused `OWS_CMD_SET_NETWORK`).
    pub async fn remove_sensor_from_gateway(&self, gateway: &str, mac: &str) -> Result<(), String> {
        let gateway = gateway.to_ascii_uppercase();
        let mac = mac.to_ascii_uppercase();
        let mut engine = self.engine(&gateway).await.ok_or_else(|| format!("gateway {} is not connected", gateway))?;
        engine.delete_sensor(&mac).await.map_err(|e| format!("deleting {} from {}: {}", mac, gateway, e))?;
        {
            let mut st = self.state.lock().unwrap();
            if let Some(g) = st.gateways.get_mut(&gateway) {
                g.table.retain(|e| e.mac != mac);
            }
        }
        let _ = self.broadcast_tx.send(());
        Ok(())
    }

    pub async fn set_primary_network(&self, gateway: &str) -> Result<serde_json::Value, String> {
        let gateway = gateway.to_ascii_uppercase();
        let chosen = {
            let mut st = self.state.lock().unwrap();
            let gw = st
                .gateways
                .get(&gateway)
                .ok_or_else(|| format!("gateway {} is not an OpenWyzeSense gateway", gateway))?;
            let chosen = PrimaryNetwork { identity: gw.identity, origin_gateway: gateway.clone() };
            st.primary_network = Some(chosen.clone());
            st.primary_locked = true;
            chosen
        };
        self.save_primary_network(&chosen);
        let _ = self.broadcast_tx.send(());
        info!("Roaming: primary network switched to {} (origin gateway {})", chosen.identity, chosen.origin_gateway);
        Ok(serde_json::json!({
            "ok": true,
            "origin_gateway": chosen.origin_gateway,
            "network": chosen.identity.to_string(),
        }))
    }

    /// On a roaming network: the gateway that owns `sensor` (the one that
    /// answers it), found from any gateway of that network. `None` without
    /// roaming, or when no online gateway holds it.
    pub fn roaming_owner(&self, any_gateway: &str, sensor: &str) -> Option<String> {
        let st = self.state.lock().unwrap();
        let identity = st.roaming_identity(any_gateway)?;
        let owner = st.owner_of(sensor, identity)?;
        st.gateways.get(&owner).is_some_and(|g| g.online).then_some(owner)
    }

    /// Call when a gateway's connection is gone.
    pub fn gateway_disconnected(&self, gateway: &str) {
        let mut st = self.state.lock().unwrap();
        st.coredump_clear_retry_at.remove(gateway);
        if let Some(g) = st.gateways.get_mut(gateway) {
            g.online = false;
            g.offline_since = Some(Instant::now());
            // Its sensors stay: its radio may still be ACKing them (a relay
            // buffers their reports), and the other gateways' overheard copies
            // keep their events coming meanwhile.
            info!("Gateway {} offline", gateway);
        }
    }

    /// Removes a forgotten offline gateway from roaming's in-memory gateway table,
    /// owner map, and signal tracker.
    pub fn forget_gateway(&self, gateway: &str) {
        let mut st = self.state.lock().unwrap();
        st.gateways.remove(gateway);
        st.coredump_clear_retry_at.remove(gateway);
        st.owners.retain(|_, owner| owner != gateway);
        st.tracker.remove_gateway(gateway);
        info!("Forgot offline gateway {} from roaming state", gateway);
    }

    /// Removes a deleted sensor from every gateway's cached table, the owner
    /// map, the signal/report tracker, and any address conflicts.
    pub fn remove_sensor(&self, sensor: &str) {
        let owners = {
            let mut st = self.state.lock().unwrap();
            for g in st.gateways.values_mut() {
                g.table.retain(|s| s.mac != sensor);
            }
            st.tracker.remove(sensor);
            st.last_handover.remove(sensor);
            st.busy.remove(sensor);
            st.ota_pinned.remove(&sensor.to_ascii_uppercase());
            st.conflicts.retain(|mac, ((_, held_by, _), _)| mac != sensor && held_by.as_deref() != Some(sensor));
            st.owners.remove(sensor).map(|_| st.owners.clone())
        };
        if let (Some(owners), Some(path)) = (owners, &self.cfg.owners_path) {
            let tmp = path.with_extension("yaml.tmp");
            let saved = serde_yaml::to_string(&owners)
                .map_err(|e| e.to_string())
                .and_then(|text| std::fs::write(&tmp, text).map_err(|e| e.to_string()))
                .and_then(|_| std::fs::rename(&tmp, path).map_err(|e| e.to_string()));
            if let Err(e) = saved {
                warn!("Roaming: saving sensor owners to {:?} failed: {}", path, e);
            }
        }
        self.sensors.lock().unwrap().clear_roaming_owner(sensor);
    }

    /// Pauses roaming handovers for `sensor` while an OTA transfer or post-reboot
    /// confirmation is active (reference-counted), clearing any stale missed-report debt.
    pub fn pin_for_ota(&self, sensor: &str) {
        let mac = sensor.to_ascii_uppercase();
        let mut st = self.state.lock().unwrap();
        *st.ota_pinned.entry(mac.clone()).or_insert(0) += 1;
        st.tracker.clear_pending_evidence(&mac);
    }

    /// Releases one OTA handover lock for `sensor` and clears any overheard frames
    /// accumulated during the OTA exchange so they never trigger a bogus OwnerMissing handover.
    pub fn unpin_for_ota(&self, sensor: &str) {
        let mac = sensor.to_ascii_uppercase();
        let mut st = self.state.lock().unwrap();
        if let Some(cnt) = st.ota_pinned.get_mut(&mac) {
            if *cnt > 1 {
                *cnt -= 1;
            } else {
                st.ota_pinned.remove(&mac);
            }
        }
        st.tracker.clear_pending_evidence(&mac);
    }

    /// Records live non-telemetry OTA traffic (`OWS_SUB_OTA_NEED` / `OWS_SUB_OTA_DONE`) on `gateway`
    /// so the owner's link timestamp stays fresh and overheard `OTA_POLL` frames are cleared.
    pub fn note_ota_activity(&self, sensor: &str, gateway: &str) {
        let mac = sensor.to_ascii_uppercase();
        let gw = gateway.to_ascii_uppercase();
        let mut st = self.state.lock().unwrap();
        st.tracker.touch_link(&mac, &gw, Instant::now());
        st.tracker.clear_pending_evidence(&mac);
    }

    /// Updates the cached enabled-flags bitmask for `gateway` after an external caller
    /// (such as the sensor OTA supervisor) toggles unmanaged flags like `FLAG_OTA`.
    pub fn update_gateway_flags(&self, gateway: &str, enabled: u32) {
        if let Some(g) = self.state.lock().unwrap().gateways.get_mut(&gateway.to_ascii_uppercase()) {
            g.enabled = enabled;
        }
    }

    /// Returns the cached enabled-flags bitmask for `gateway`, if known.
    pub fn gateway_flags_enabled(&self, gateway: &str) -> Option<u32> {
        self.state.lock().unwrap().gateways.get(&gateway.to_ascii_uppercase()).map(|g| g.enabled)
    }

    /// Sets the configured flags on a gateway if it does not have them (the
    /// flags this host does not manage are left as they are).
    async fn ensure_flags(&self, gateway: &str) {
        let flags = {
            let st = self.state.lock().unwrap();
            let Some(g) = st.gateways.get(gateway) else { return };
            if g.enabled & ows::MANAGED_FLAGS == g.wanted {
                return;
            }
            (g.enabled & !ows::MANAGED_FLAGS) | g.wanted
        };
        let Some(mut engine) = self.engine(gateway).await else { return };
        match engine.ows_set_flags(flags).await {
            Ok(f) => {
                info!("Gateway {}: flags set to {:08X}", gateway, f.enabled);
                if let Some(g) = self.state.lock().unwrap().gateways.get_mut(gateway) {
                    g.enabled = f.enabled;
                    g.last_flag_check = Instant::now();
                }
            }
            Err(e) => warn!("Setting flags on gateway {} failed: {}", gateway, e),
        }
    }

    /// Call right before turning pairing on at `gateway`. On a roaming network
    /// it stops any other gateway pairing and gives this one an address range
    /// above every short address in use.
    pub async fn prepare_pairing(&self, gateway: &str) -> Result<(), String> {
        let (others, range) = {
            let st = self.state.lock().unwrap();
            let Some(identity) = st.roaming_identity(gateway) else { return Ok(()) };
            let others: Vec<String> =
                st.members(identity).filter(|(m, g)| *m != gateway && g.online).map(|(m, _)| m.clone()).collect();
            let shorts: Vec<u16> = st.members(identity).flat_map(|(_, g)| g.table.iter().map(|s| s.short)).collect();
            (others, ows::pairing_range(&shorts).ok_or("no short addresses left on this network")?)
        };
        for other in others {
            if let Some(mut e) = self.engine(&other).await
                && e.is_scanning()
            {
                info!("Roaming: gateway {} stops pairing, gateway {} pairs now", other, gateway);
                e.set_scan(false).await.map_err(|e| format!("stopping pairing on {}: {}", other, e))?;
            }
        }
        let mut engine = self.engine(gateway).await.ok_or_else(|| format!("gateway {} is not connected", gateway))?;
        engine.ows_set_addr_range(range.0, range.1).await.map_err(|e| e.to_string())?;
        info!("Roaming: gateway {} pairs new sensors at {:04X}-{:04X}", gateway, range.0, range.1);
        Ok(())
    }

    /// Merges one event into the stream: `None` drops it (a copy, or a sensor
    /// of no gateway of ours). May also ask for a handover or a table reload.
    fn process(&self, mut evt: DongleEvent, now: Instant) -> (Option<DongleEvent>, Vec<Action>) {
        let Some(gateway) = evt.dongle_mac.clone() else { return (Some(evt), vec![]) };
        // The sensors this host knows, taken before the roaming state: never
        // hold both locks (the dashboard takes the sensors, then asks roaming).
        let known: HashSet<String> = if evt.overheard_short.is_some() {
            self.sensors.lock().unwrap().get_sensors().keys().cloned().collect()
        } else {
            HashSet::new()
        };
        let mut st = self.state.lock().unwrap();
        let Some(identity) = st.roaming_identity(&gateway) else {
            // Not a roaming gateway (stock, or alone on its network).
            let mut actions = vec![];
            if matches!(evt.data, TelemetryData::Paired { .. }) && st.gateways.contains_key(&gateway) {
                actions.push(Action::RefreshTable(gateway.clone()));
            }
            drop(st);
            self.sensors.lock().unwrap().clear_roaming_owner(&evt.mac);
            return (evt.overheard_short.is_none().then_some(evt), actions);
        };
        if matches!(evt.data, TelemetryData::Paired { .. }) {
            st.tracker.forget_counters(&evt.mac);
            drop(st);
            self.sensors.lock().unwrap().set_roaming_owner(&evt.mac, &gateway);
            return (Some(evt), vec![Action::RefreshTable(gateway)]);
        }

        let owner = match evt.overheard_short {
            None => {
                // The gateway answered and reported it, so it takes the sensor
                // for one of its own; if its table doesn't hold this MAC, the
                // sensor shares a short address with one that it does.
                let unlisted = st.gateways.get(&gateway).is_some_and(|g| !g.table.iter().any(|s| s.mac == evt.mac));
                if unlisted && !ows::is_zero_mac(&evt.mac) {
                    let fresh = st
                        .conflicts
                        .get(&evt.mac)
                        .is_none_or(|(_, t)| now.duration_since(*t) > Duration::from_secs(3600));
                    if fresh {
                        warn!(
                            "Roaming: gateway {} answers {} without holding it in its table: it shares a short address with \
                             one of that gateway's sensors and can't roam. Pair {} again.",
                            gateway, evt.mac, evt.mac
                        );
                    }
                    let known =
                        st.conflicts.get(&evt.mac).map(|((s, o, _), _)| (*s, o.clone())).unwrap_or((None, None));
                    st.conflicts.insert(evt.mac.clone(), ((known.0, known.1, gateway.clone()), now));
                } else if !unlisted {
                    // In its table now (paired again): no longer a conflict.
                    st.conflicts.remove(&evt.mac);
                }
                gateway.clone()
            }
            Some(short) => {
                if ows::is_zero_mac(&evt.mac) {
                    match st.mac_of_short(short, identity) {
                        Some(mac) => evt.mac = mac,
                        None => {
                            debug!("Roaming: gateway {} overheard unknown short address {:04X}", gateway, short);
                            return (None, vec![]);
                        }
                    }
                }
                let owner = st.owner_of(&evt.mac, identity);
                match owner {
                    Some(o) if known.contains(&evt.mac) => o,
                    _ => {
                        // A sensor no table holds, on a short address another
                        // sensor holds: the two share an address (a migration
                        // dropped one, say), so the gateway holding the address
                        // answers this sensor as the other one, and roaming can't
                        // move it (by address it would move the other).
                        let holder = st.mac_of_short(short, identity).filter(|m| *m != evt.mac);
                        match holder {
                            Some(other) => {
                                let at = st.owner_of(&other, identity).unwrap_or_default();
                                let fresh = st
                                    .conflicts
                                    .get(&evt.mac)
                                    .is_none_or(|(_, t)| now.duration_since(*t) > Duration::from_secs(3600));
                                if fresh {
                                    warn!(
                                        "Roaming: {} uses short address {:04X}, which {} holds on gateway {}: they share an address, \
                                         so {} answers it as {} and it can't roam. Pair {} again.",
                                        evt.mac, short, other, at, at, other, evt.mac
                                    );
                                }
                                st.conflicts.insert(evt.mac.clone(), ((Some(short), Some(other), at), now));
                            }
                            None if known.contains(&evt.mac) && !ows::is_zero_mac(&evt.mac) => {
                                // Known sensor in state.yaml whose previous gateway was retired
                                // across a restart: adopt it onto this online roaming gateway
                                // (#119) and deliver the report once (deduped across gateways).
                                // Also handles overheard SL_HELLO (0x21) from orphaned OWS sensors
                                // (#138), which carry a plaintext 8-byte MAC; SL_FRAME carries a
                                // zero MAC so it is still excluded above.
                                let raw_rssi = report_rssi(&evt);
                                let at = evt
                                    .timestamp
                                    .duration_since(std::time::SystemTime::UNIX_EPOCH)
                                    .unwrap_or_default()
                                    .as_secs();
                                let mut duplicate = false;
                                if let Some(rssi) = raw_rssi {
                                    st.tracker.record(&evt.mac, &gateway, rssi, now);
                                    if let Some((key, counter)) = report_key(&evt) {
                                        duplicate = st.tracker.is_duplicate(
                                            key,
                                            counter,
                                            &gateway,
                                            evt.timestamp,
                                            now,
                                            self.cfg.dedup_window,
                                        );
                                    }
                                }
                                let cooling = st
                                    .last_handover
                                    .get(&evt.mac)
                                    .is_some_and(|t| now.duration_since(*t) < self.cfg.cooldown);
                                let mut actions = Vec::new();
                                if !st.busy.contains(&evt.mac) && !cooling {
                                    st.busy.insert(evt.mac.clone());
                                    actions.push(Action::Adopt(Adopt {
                                        sensor: evt.mac.clone(),
                                        short,
                                        sensor_type: evt.sensor_type.to_u8(),
                                        to: gateway.clone(),
                                        identity,
                                    }));
                                }
                                drop(st);
                                self.sensors
                                    .lock()
                                    .unwrap()
                                    .record_roaming_heard(&evt.mac, &gateway, raw_rssi, at, &gateway);
                                if duplicate || matches!(evt.data, TelemetryData::OverheardSealed { .. }) {
                                    return (None, actions);
                                }
                                evt.dongle_mac = Some(gateway);
                                return (Some(evt), actions);
                            }
                            None => debug!(
                                "Roaming: gateway {} overheard {}, which no gateway of ours owns",
                                gateway, evt.mac
                            ),
                        }
                        return (None, vec![]);
                    }
                }
            }
        };

        let raw_rssi = report_rssi(&evt);
        let at = evt.timestamp.duration_since(std::time::SystemTime::UNIX_EPOCH).unwrap_or_default().as_secs();
        let mut actions: Vec<Action> = st.settle(now, &self.cfg).into_iter().map(Action::Handover).collect();
        let mut duplicate = false;
        let own = evt.overheard_short.is_none();
        if own {
            st.tracker.mark_sealed_delivered(&evt.mac, &owner);
        }
        if let Some(rssi) = raw_rssi {
            st.tracker.record(&evt.mac, &gateway, rssi, now);
            if let Some((key, counter)) = report_key(&evt) {
                let is_overheard_sealed = matches!(evt.data, TelemetryData::OverheardSealed { .. });
                let pinned = st.ota_pinned.contains_key(&evt.mac);
                if !(pinned && is_overheard_sealed) {
                    let owner_online = st.gateways.get(&owner).is_some_and(|g| g.online);
                    st.tracker.note_copy(&key, &gateway, &owner, owner_online, own, now);
                }
                if is_overheard_sealed {
                    let owner_recent = st
                        .tracker
                        .links(&evt.mac)
                        .and_then(|l| l.get(&owner))
                        .is_some_and(|l| now.duration_since(l.last) <= self.cfg.settle);
                    if owner_recent {
                        st.tracker.mark_sealed_delivered(&evt.mac, &owner);
                    }
                } else {
                    duplicate =
                        st.tracker.is_duplicate(key, counter, &gateway, evt.timestamp, now, self.cfg.dedup_window);
                }
            }
            // Signal strength can be judged at once.
            actions.extend(st.consider(&evt.mac, identity, now, &self.cfg).map(Action::Handover));
        }
        // The first copy may come from another gateway (an overheard copy
        // over a faster link): the event speaks for the owner, so it carries
        // the owner's signal, not the far gateway's.
        if !duplicate
            && gateway != owner
            && let Some(link) = st.tracker.links(&evt.mac).and_then(|l| l.get(&owner))
            && now.duration_since(link.last) <= self.cfg.stale
        {
            set_report_rssi(&mut evt, link.rssi.round() as i8);
        }
        drop(st);

        let sensor_mac = evt.mac.clone();
        self.sensors.lock().unwrap().record_roaming_heard(&sensor_mac, &gateway, raw_rssi, at, &owner);

        // OverheardSealed (0x21) is an explicit short-address-only exception on the
        // wire (the sensor's MAC is inside the owner-encrypted SL_FRAME); it is
        // resolved to a MAC above for RSSI/handover tracking and never emitted downstream.
        if duplicate || matches!(evt.data, TelemetryData::OverheardSealed { .. }) {
            return (None, actions);
        }
        evt.dongle_mac = Some(owner);
        (Some(evt), actions)
    }

    async fn run(&self, action: Action) {
        match action {
            Action::Handover(h) => self.handover(h).await,
            Action::Adopt(a) => self.adopt(a).await,
            Action::RefreshTable(gateway) => self.refresh_table(&gateway).await,
        }
    }

    async fn adopt(&self, a: Adopt) {
        let already_owned = {
            let st = self.state.lock().unwrap();
            st.owner_of(&a.sensor, a.identity).is_some()
                || st.mac_of_short(a.short, a.identity).is_some_and(|m| m != a.sensor)
        };
        if already_owned {
            self.state.lock().unwrap().busy.remove(&a.sensor);
            return;
        }
        let sensor_type = match a.sensor_type {
            0 => self.sensors.lock().unwrap().get_sensors().get(&a.sensor).map_or(0, |s| s.sensor_type.to_u8()),
            t => t,
        };
        let result = match self.engine(&a.to).await {
            Some(mut to) => to.ows_add_sensor(&a.sensor, a.short, sensor_type).await.map_err(|e| e.to_string()),
            None => Err("target gateway not connected".into()),
        };
        let mut st = self.state.lock().unwrap();
        st.busy.remove(&a.sensor);
        match result {
            Ok(()) => {
                if let Some(g) = st.gateways.get_mut(&a.to) {
                    g.table.retain(|s| s.mac != a.sensor);
                    g.table.push(NvSensor { mac: a.sensor.clone(), short: a.short, sensor_type });
                }
                st.last_handover.insert(a.sensor.clone(), Instant::now());
                st.tracker.reset(&a.sensor);
                drop(st);
                info!("Roaming: adopted orphaned sensor {} (short {:04X}) onto gateway {}", a.sensor, a.short, a.to);
                self.set_owner(&a.sensor, &a.to);
            }
            Err(e) => {
                st.last_handover.insert(a.sensor.clone(), Instant::now());
                warn!("Roaming: adopting orphaned sensor {} onto gateway {} failed: {}", a.sensor, a.to, e);
            }
        }
    }

    async fn refresh_table(&self, gateway: &str) {
        let Some(mut engine) = self.engine(gateway).await else { return };
        match engine.ows_sensor_table().await {
            Ok(table) => {
                debug!("Roaming: gateway {} table reloaded ({} sensors)", gateway, table.len());
                if let Some(g) = self.state.lock().unwrap().gateways.get_mut(gateway) {
                    g.table = table;
                }
            }
            Err(e) => warn!("Roaming: reloading the sensor table of gateway {} failed: {}", gateway, e),
        }
    }

    /// Moves a sensor: delete at the old owner first (if it is reachable),
    /// then add at the new one with the same short address and type.
    async fn handover(&self, h: Handover) {
        let result = self.do_handover(&h).await;
        let mut st = self.state.lock().unwrap();
        st.busy.remove(&h.sensor);
        match result {
            Ok(()) => {
                let entry = st.gateways.get(&h.from).and_then(|g| g.table.iter().find(|s| s.mac == h.sensor).cloned());
                if let Some(g) = st.gateways.get_mut(&h.from) {
                    g.table.retain(|s| s.mac != h.sensor);
                }
                if let (Some(g), Some(e)) = (st.gateways.get_mut(&h.to), entry) {
                    g.table.retain(|s| s.mac != h.sensor);
                    g.table.push(e);
                }
                st.last_handover.insert(h.sensor.clone(), Instant::now());
                st.tracker.reset(&h.sensor);
                drop(st);
                info!("Roaming: {} handed over from gateway {} to gateway {} ({})", h.sensor, h.from, h.to, h.reason);
                self.set_owner(&h.sensor, &h.to);
            }
            Err(e) => {
                // Do not retry at once: wait for the cooldown. Except when the
                // old owner could not be reached: the next report may show
                // the sensor unanswered, which lets the handover go on without
                // it (see `do_handover`).
                if !e.starts_with(OLD_OWNER_UNREACHABLE) {
                    st.last_handover.insert(h.sensor.clone(), Instant::now());
                }
                warn!("Roaming: handing {} over from gateway {} to gateway {} failed: {}", h.sensor, h.from, h.to, e);
            }
        }
    }

    async fn do_handover(&self, h: &Handover) -> Result<(), String> {
        let (entry, from_online) = {
            let st = self.state.lock().unwrap();
            let entry = st.entry(&h.sensor, h.identity).ok_or("not in any sensor table")?;
            (entry, st.gateways.get(&h.from).is_some_and(|g| g.online))
        };
        let sensor_type = match entry.sensor_type {
            0 => self.sensors.lock().unwrap().get_sensors().get(&h.sensor).map_or(0, |s| s.sensor_type.to_u8()),
            t => t,
        };
        let mut to = self.engine(&h.to).await.ok_or("new owner not connected")?;
        let mut from = if from_online { self.engine(&h.from).await } else { None };
        if let Some(mut f) = from.clone()
            && let Err(e) = f.delete_sensor(&h.sensor).await
        {
            if h.reason != Reason::NotAcked {
                return Err(format!("{}: {}", OLD_OWNER_UNREACHABLE, e));
            }
            // Nobody answers the sensor, so the old owner is not acting as
            // its owner, whatever its connection looks like (typically a
            // gateway that lost power, its connection not yet timed out).
            // Go on; when it comes back, the recorded owner wins.
            warn!("Roaming: old owner {} of {} unreachable ({}); handing over anyway", h.from, h.sensor, e);
            from = None;
        }
        if let Err(e) = to.ows_add_sensor(&h.sensor, entry.short, sensor_type).await {
            if let Some(mut from) = from {
                // Put it back where it was rather than leave it ownerless.
                if let Err(e2) = from.ows_add_sensor(&h.sensor, entry.short, sensor_type).await {
                    error!("Roaming: {} is now on no gateway (restoring it failed: {})", h.sensor, e2);
                }
            }
            return Err(format!("add at new owner: {}", e));
        }
        Ok(())
    }

    fn set_owner(&self, sensor: &str, gateway: &str) {
        let owners = {
            let mut st = self.state.lock().unwrap();
            st.owners.insert(sensor.to_string(), gateway.to_string());
            st.owners.clone()
        };
        if let Some(path) = &self.cfg.owners_path {
            let tmp = path.with_extension("yaml.tmp");
            let saved = serde_yaml::to_string(&owners)
                .map_err(|e| e.to_string())
                .and_then(|text| std::fs::write(&tmp, text).map_err(|e| e.to_string()))
                .and_then(|_| std::fs::rename(&tmp, path).map_err(|e| e.to_string()));
            if let Err(e) = saved {
                warn!("Roaming: saving sensor owners to {:?} failed: {}", path, e);
            }
        }
        let mut mgr = self.sensors.lock().unwrap();
        mgr.set_roaming_owner(sensor, gateway);
        if let Some(s) = mgr.get_sensors_mut().get_mut(sensor) {
            s.dongle_mac = Some(gateway.to_string());
        }
        if let Err(e) = mgr.save_state_to_disk() {
            warn!("Roaming: saving state failed: {}", e);
        }
        drop(mgr);
        let _ = self.broadcast_tx.send(());
    }

    /// Periodic: re-apply flags a gateway lost (it restarted unannounced), and
    /// judge reports whose copies are all in.
    async fn tick(&self) {
        let now = Instant::now();
        let has_active_key = self.active_network_key().is_some();
        let to_check: Vec<String> = {
            let mut st = self.state.lock().unwrap();
            st.tracker.prune(now, self.cfg.dedup_window);
            // Check gateways with managed flags OR whenever a secured-link key is active (#77).
            st.gateways
                .iter()
                .filter(|(_, g)| {
                    g.online
                        && (g.wanted != 0 || has_active_key)
                        && now.duration_since(g.last_flag_check) >= self.cfg.flag_check_interval
                })
                .map(|(m, _)| m.clone())
                .collect()
        };
        for gateway in to_check {
            self.check_flags(&gateway).await;
        }
        let to_retry_clear: Vec<String> = {
            let st = self.state.lock().unwrap();
            st.coredump_clear_retry_at
                .iter()
                .filter(|(m, retry_at)| now >= **retry_at && st.gateways.get(*m).is_some_and(|g| g.online))
                .map(|(m, _)| m.clone())
                .collect()
        };
        for gateway in to_retry_clear {
            if let Some(mut engine) = self.engine(&gateway).await {
                self.try_clear_coredump(&gateway, &mut engine, "deferred CLEAR").await;
            }
        }
        let handovers = self.state.lock().unwrap().settle(Instant::now(), &self.cfg);
        for h in handovers {
            self.handover(h).await;
        }
    }

    async fn check_flags(&self, gateway: &str) {
        let Some(mut engine) = self.engine(gateway).await else { return };
        let flags = match engine.ows_probe(self.cfg.probe_timeout).await {
            Ok(Some(f)) => f,
            Ok(None) => {
                warn!("Gateway {} did not answer the flag check", gateway);
                return;
            }
            Err(e) => {
                warn!("Flag check on gateway {} failed: {}", gateway, e);
                return;
            }
        };
        let (lost, roams) = {
            let mut st = self.state.lock().unwrap();
            let Some(g) = st.gateways.get_mut(gateway) else { return };
            g.enabled = flags.enabled;
            g.last_flag_check = Instant::now();
            (flags.enabled & ows::MANAGED_FLAGS != g.wanted, g.can_roam())
        };
        if lost {
            warn!("Gateway {} lost its flags (it restarted?); setting them again", gateway);
            self.ensure_flags(gateway).await;
            if roams {
                self.refresh_table(gateway).await;
            }
        }
        if let Some(key) = self.active_network_key() {
            match engine.ows_net_key(None).await {
                Ok(true) => {
                    if let Some(g) = self.state.lock().unwrap().gateways.get_mut(gateway)
                        && !g.net_key_loaded
                    {
                        g.net_key_loaded = true;
                        let _ = self.broadcast_tx.send(());
                    }
                }
                Ok(false) => {
                    warn!("Gateway {} lost its secured-link network key (restarted?); pushing again", gateway);
                    if let Ok(true) = engine.ows_net_key(Some(key)).await {
                        if let Some(g) = self.state.lock().unwrap().gateways.get_mut(gateway) {
                            g.net_key_loaded = true;
                        }
                        let _ = self.broadcast_tx.send(());
                    }
                }
                Err(e) => warn!("Checking secured-link key on gateway {} failed: {}", gateway, e),
            }
        }
    }

    /// What is known about one gateway's OpenWyzeSense firmware, for the
    /// dongle list; `None` for a stock dongle (or one not probed yet).
    pub fn gateway_json(&self, gateway: &str) -> Option<serde_json::Value> {
        let st = self.state.lock().unwrap();
        let g = st.gateways.get(gateway)?;
        let roaming_status = match &st.primary_network {
            Some(p) if p.identity != g.identity => "needs_join",
            _ => "joined",
        };
        Some(serde_json::json!({
            "version": g.build.as_ref().map(|b| b.version.clone()),
            "build": g.build,
            "flags_supported": format!("{:08X}", g.supported),
            "flags_enabled": format!("{:08X}", g.enabled),
            "flags_configured": format!("{:08X}", g.wanted),
            "net_key_loaded": g.net_key_loaded,
            "roaming": g.can_roam(),
            "roaming_status": roaming_status,
            "is_primary": st.primary_network.as_ref().is_some_and(|p| p.origin_gateway == gateway),
            "primary_network": st.primary_network.as_ref().map(|p| p.identity.to_string()),
            "network": g.identity.to_string(),
        }))
    }

    /// For the dashboard / API.
    pub fn status_json(&self) -> serde_json::Value {
        let st = self.state.lock().unwrap();
        let now = Instant::now();
        let primary_network = st.primary_network.as_ref().map(|p| {
            serde_json::json!({
                "network": p.identity.to_string(),
                "pan": format!("{:04X}", p.identity.pan),
                "short": format!("{:04X}", p.identity.short),
                "ext": format!("{:016X}", p.identity.ext),
                "origin_gateway": p.origin_gateway,
            })
        });
        let gateways: Vec<_> = st
            .gateways
            .iter()
            .map(|(mac, g)| {
                let roaming_status = match &st.primary_network {
                    Some(p) if p.identity != g.identity => "needs_join",
                    _ => "joined",
                };
                serde_json::json!({
                    "mac": mac,
                    "online": g.online,
                    "is_local": g.is_local,
                    "network": g.identity.to_string(),
                    "roaming": g.can_roam(),
                    "roaming_status": roaming_status,
                    "is_primary": st.primary_network.as_ref().is_some_and(|p| p.origin_gateway == *mac),
                    "build": g.build,
                    "flags": format!("{:08X}", g.enabled),
                    "configured": format!("{:08X}", g.wanted),
                    "supported": format!("{:08X}", g.supported),
                    "net_key_loaded": g.net_key_loaded,
                    "sensors": g.table.iter().map(|s| serde_json::json!({
                        "mac": s.mac, "short": format!("{:04X}", s.short), "type": s.sensor_type,
                    })).collect::<Vec<_>>(),
                })
            })
            .collect();
        let links: serde_json::Map<String, serde_json::Value> = st
            .tracker
            .links
            .iter()
            .map(|(sensor, links)| {
                let heard: serde_json::Map<String, serde_json::Value> = links
                    .iter()
                    .map(|(gw, l)| {
                        (
                            gw.clone(),
                            serde_json::json!({
                                "rssi": (l.rssi * 10.0).round() / 10.0,
                                "samples": l.samples,
                                "age_s": now.duration_since(l.last).as_secs(),
                            }),
                        )
                    })
                    .collect();
                (sensor.clone(), serde_json::Value::Object(heard))
            })
            .collect();
        let evidence: serde_json::Map<String, serde_json::Value> = st
            .tracker
            .evidence
            .iter()
            .map(|(sensor, e)| {
                (
                    sensor.clone(),
                    serde_json::json!({
                        "missed_in_a_row": e.missed,
                        "bursts_recently": format!("{} of last {}", e.bursts, e.recent.len()),
                        "most_copies_when_answered": e.learned_copies,
                    }),
                )
            })
            .collect();
        let conflicts: serde_json::Map<String, serde_json::Value> = st
            .conflicts
            .iter()
            .filter(|(_, (_, t))| now.duration_since(*t) < Duration::from_secs(24 * 3600))
            .map(|(sensor, ((short, other, gw), _))| {
                (
                    sensor.clone(),
                    serde_json::json!({ "short": short.map(|s| format!("{:04X}", s)), "held_by": other, "gateway": gw }),
                )
            })
            .collect();
        let has_ows_gateway = st.gateways.values().any(|g| g.online);
        let security = self.security.lock().unwrap().status_json(has_ows_gateway);
        serde_json::json!({
            "primary_network": primary_network,
            "security": security,
            "gateways": gateways,
            "heard": links,
            "evidence": evidence,
            "address_conflicts": conflicts,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> RoamingConfig {
        RoamingConfig::default()
    }

    fn link(rssi: f32, samples: u32, age: Duration, now: Instant) -> Link {
        Link { rssi, samples, last: now - age }
    }

    fn links(entries: &[(&str, Link)]) -> HashMap<String, Link> {
        entries.iter().map(|(g, l)| (g.to_string(), l.clone())).collect()
    }

    fn ev(missed: u32, bursts: u32) -> Evidence {
        Evidence { missed, bursts, learned_copies: 0, recent: vec![] }
    }

    // `Instant` cannot go below its origin; leave room to subtract ages.
    fn later() -> Instant {
        Instant::now() + Duration::from_secs(100_000)
    }

    const S: Duration = Duration::from_secs(5);

    #[test]
    fn stronger_gateway_takes_the_sensor_only_past_the_hysteresis() {
        let now = later();
        let l = links(&[("A", link(-80.0, 5, S, now)), ("B", link(-65.0, 5, S, now))]);
        assert_eq!(decide("A", &l, &ev(0, 0), |_| true, None, now, &cfg()), Some(("B".into(), Reason::StrongerSignal)));
        let l = links(&[("A", link(-80.0, 5, S, now)), ("B", link(-72.0, 5, S, now))]);
        assert_eq!(decide("A", &l, &ev(0, 0), |_| true, None, now, &cfg()), None);
    }

    #[test]
    fn signal_needs_sustained_reports_and_rests_after_a_handover() {
        let now = later();
        let l = links(&[("A", link(-80.0, 5, S, now)), ("B", link(-50.0, 4, S, now))]);
        assert_eq!(decide("A", &l, &ev(0, 0), |_| true, None, now, &cfg()), None, "too few reports at B");
        let l = links(&[("A", link(-80.0, 4, S, now)), ("B", link(-50.0, 5, S, now))]);
        assert_eq!(decide("A", &l, &ev(0, 0), |_| true, None, now, &cfg()), None, "too few at the owner");
        let l = links(&[("A", link(-80.0, 5, S, now)), ("B", link(-50.0, 5, S, now))]);
        let recent = Some(now - Duration::from_secs(600));
        assert_eq!(decide("A", &l, &ev(0, 0), |_| true, recent, now, &cfg()), None, "within the cooldown");
        assert_eq!(decide("A", &l, &ev(0, 0), |g| g != "B", None, now, &cfg()), None, "B not eligible");
    }

    #[test]
    fn evidence_moves_the_sensor_to_the_best_candidate() {
        let now = later();
        let l = links(&[("A", link(-60.0, 5, S, now)), ("B", link(-85.0, 3, S, now)), ("C", link(-70.0, 3, S, now))]);
        assert_eq!(decide("A", &l, &ev(3, 0), |_| true, None, now, &cfg()), Some(("C".into(), Reason::OwnerMissing)));
        assert_eq!(decide("A", &l, &ev(2, 0), |_| true, None, now, &cfg()), None);
        assert_eq!(decide("A", &l, &ev(0, 3), |_| true, None, now, &cfg()), Some(("C".into(), Reason::NotAcked)));
        assert_eq!(decide("A", &l, &ev(0, 2), |_| true, None, now, &cfg()), None);
        // not right after another handover, but well within the signal cooldown
        assert_eq!(decide("A", &l, &ev(3, 0), |_| true, Some(now - Duration::from_secs(10)), now, &cfg()), None);
        assert!(decide("A", &l, &ev(3, 0), |_| true, Some(now - Duration::from_secs(120)), now, &cfg()).is_some());
    }

    fn key(seq: u64) -> ReportKey {
        ("S".to_string(), 0xA2, seq)
    }

    /// One report: `owner_copies` from the owner, `other_copies` overheard by B.
    fn report(
        t: &mut Tracker,
        seq: u64,
        owner_online: bool,
        owner_copies: u32,
        other_copies: u32,
        now: Instant,
    ) -> Evidence {
        for _ in 0..owner_copies {
            t.note_copy(&key(seq), "A", "A", owner_online, true, now);
        }
        for _ in 0..other_copies {
            t.note_copy(&key(seq), "B", "A", owner_online, false, now);
        }
        t.settle(now + Duration::from_secs(10), Duration::from_secs(5), 4, 5);
        t.evidence("S")
    }

    #[test]
    fn a_connected_owner_missing_reports_others_hear() {
        let now = later();
        let mut t = Tracker::default();
        assert_eq!(report(&mut t, 1, true, 0, 1, now).missed, 1);
        assert_eq!(report(&mut t, 2, true, 0, 3, now).missed, 2);
        assert_eq!(report(&mut t, 3, true, 1, 1, now).missed, 0, "delivered: the streak ends");
        assert_eq!(report(&mut t, 4, true, 0, 1, now).missed, 1);
        // the owner's copy may come after the overheard one: still delivered
        t.note_copy(&key(5), "B", "A", true, false, now);
        t.note_copy(&key(5), "A", "A", true, true, now);
        t.settle(now + Duration::from_secs(10), Duration::from_secs(5), 4, 5);
        assert_eq!(t.evidence("S").missed, 0);
    }

    #[test]
    fn reports_are_judged_only_once_their_copies_are_in() {
        let now = later();
        let mut t = Tracker::default();
        t.note_copy(&key(1), "B", "A", true, false, now);
        assert!(t.settle(now + Duration::from_secs(1), Duration::from_secs(5), 4, 5).is_empty());
        t.note_copy(&key(1), "A", "A", true, true, now + Duration::from_secs(1));
        assert_eq!(t.settle(now + Duration::from_secs(6), Duration::from_secs(5), 4, 5), vec!["S".to_string()]);
        assert_eq!(t.evidence("S").missed, 0);
    }

    #[test]
    fn a_cut_off_owner_loses_the_sensor_only_to_repeated_bursts() {
        let now = later();
        let mut t = Tracker::default();
        // While A answered, the sensor sometimes sent 3 copies (lost ACKs).
        report(&mut t, 1, true, 3, 3, now);
        assert_eq!(t.evidence("S").learned_copies, 3);
        // A cut off from the host: single copies (A's radio ACKs) are no bursts,
        // nor are 3 copies, which this sensor sends when answered
        for seq in 2..=10 {
            assert_eq!(report(&mut t, seq, false, 0, 1 + seq as u32 % 3, now).bursts, 0);
        }
        // Nobody answers: what B heard of a stock v2 contact's bursts on
        // hardware, B far away and missing some copies (6, 6, 4, 3, 2, 5)
        let heard = [6, 6, 4, 3, 2, 5];
        let bursts: Vec<u32> =
            heard.iter().enumerate().map(|(i, n)| report(&mut t, 11 + i as u64, false, 0, *n, now).bursts).collect();
        assert_eq!(bursts, vec![1, 2, 3, 3, 3, 3]);
        assert_eq!(t.evidence("S").recent.len(), 5, "a window of the last 5");
    }

    #[test]
    fn the_burst_bar_rises_above_what_the_sensor_sends_when_answered() {
        let now = later();
        let mut t = Tracker::default();
        assert_eq!(report(&mut t, 1, false, 0, 4, now).bursts, 1, "4 copies with nothing learned yet");
        let mut t = Tracker::default();
        report(&mut t, 1, true, 5, 5, now);
        assert_eq!(report(&mut t, 2, false, 0, 5, now).bursts, 0, "5 copies are normal for this sensor");
        assert_eq!(report(&mut t, 3, false, 0, 6, now).bursts, 1);
    }

    #[test]
    fn bursts_count_even_while_the_owner_looks_connected() {
        let now = later();
        let mut t = Tracker::default();
        let ev = report(&mut t, 1, true, 0, 6, now);
        assert_eq!((ev.missed, ev.bursts), (1, 1));
        report(&mut t, 2, true, 0, 4, now);
        let ev = report(&mut t, 3, true, 0, 5, now);
        assert_eq!((ev.missed, ev.bursts), (3, 3));
        // both rules hold: bursts win, so an unreachable old owner is no obstacle
        let l = links(&[("A", link(-60.0, 5, S, now)), ("B", link(-40.0, 3, S, now))]);
        assert_eq!(decide("A", &l, &ev, |_| true, None, now, &cfg()), Some(("B".into(), Reason::NotAcked)));
        // the owner delivering a report clears both
        let ev = report(&mut t, 4, true, 1, 1, now);
        assert_eq!((ev.missed, ev.bursts), (0, 0));
    }

    #[test]
    fn tracker_smooths_rssi() {
        let now = later();
        let mut t = Tracker::default();
        t.record("S", "A", -60, now);
        assert_eq!(t.links("S").unwrap()["A"].rssi, -60.0);
        t.record("S", "A", -70, now);
        assert!((t.links("S").unwrap()["A"].rssi - -63.0).abs() < 0.01);
        t.reset("S");
        assert_eq!(t.links("S").unwrap()["A"].samples, 0);
    }

    #[test]
    fn copies_inside_the_window_are_duplicates() {
        let now = later();
        let at = SystemTime::now();
        let w = Duration::from_secs(30);
        let mut t = Tracker::default();
        let key = ("S".to_string(), 0xA1, 7);
        assert!(!t.is_duplicate(key.clone(), None, "A", at, now, w));
        assert!(t.is_duplicate(key.clone(), None, "A", at, now + Duration::from_secs(1), w));
        // a heartbeat repeats the counter: a later one is a new report
        assert!(!t.is_duplicate(key, None, "A", at, now + Duration::from_secs(60), w));
    }

    /// Feeds events of one sensor: the counter, when it happened and when it came in (seconds).
    struct Events(Tracker, Instant, SystemTime);

    impl Events {
        fn new() -> Self {
            Events(Tracker::default(), later(), SystemTime::now())
        }

        fn delivered(&mut self, c: u16, happened: u64, came: u64) -> bool {
            self.heard_by("A", c, 1, happened * 1000, came * 1000)
        }

        /// The same with the gateway that heard it and its state (0 or 1), in milliseconds.
        fn heard_by(&mut self, gateway: &str, c: u16, state: u8, happened: u64, came: u64) -> bool {
            let key = ("S".to_string(), 0xA2u8, c as u64 | (state as u64) << 16);
            let (at, now) = (self.2 + Duration::from_millis(happened), self.1 + Duration::from_millis(came));
            !self.0.is_duplicate(key, Some(c), gateway, at, now, Duration::from_secs(30))
        }
    }

    #[test]
    fn stale_replays_are_dropped_by_counter() {
        let mut e = Events::new();
        assert!(e.delivered(1, 0, 0));
        assert!(e.delivered(5, 100, 100));
        assert!(e.delivered(6, 200, 200));
        // an hour later the old owner's relay sends on its buffer
        assert!(!e.delivered(1, 0, 3600), "a low counter is no restart either");
        assert!(!e.delivered(5, 100, 3600));
        assert!(!e.delivered(6, 202, 3600), "its gateway's clock 2 s ahead");
        assert!(e.delivered(7, 3600, 3600));
        // the counter wraps
        let mut e = Events::new();
        assert!(e.delivered(0xFFFF, 0, 0));
        assert!(e.delivered(0, 1, 1));
        // re-paired: counters start over
        e.0.forget_counters("S");
        assert!(e.delivered(1, 1, 40));
    }

    #[test]
    fn events_after_a_restart_are_delivered() {
        let mut e = Events::new();
        assert!(e.delivered(50, 0, 0));
        assert!(!e.delivered(49, 0, 4), "out of order, not a restart");
        // restarted; a retry of the event is a copy
        assert!(e.delivered(1, 20, 20));
        assert!(!e.delivered(1, 21, 21));
        assert!(e.delivered(2, 22, 22));
        // another restart, and the first event has the counter of the last one
        assert!(e.delivered(3, 23, 23));
        assert!(e.delivered(1, 60, 60));
        assert!(e.delivered(1, 120, 120));
    }

    #[test]
    fn events_just_after_a_restart_are_delivered() {
        // opened, closed, opened, restarted, all inside the window
        let mut e = Events::new();
        assert!(e.heard_by("A", 1, 1, 0, 0));
        assert!(e.heard_by("A", 2, 0, 1000, 1000));
        assert!(!e.heard_by("A", 2, 0, 1030, 1030), "a resend");
        assert!(e.heard_by("A", 3, 1, 2000, 2000));
        assert!(e.heard_by("A", 1, 0, 3000, 3000), "closed after the restart");
        assert!(!e.heard_by("A", 1, 0, 3030, 3030), "a resend of it");
        assert!(!e.heard_by("B", 1, 0, 3000, 3040), "overheard by another gateway");
        assert!(e.heard_by("A", 2, 0, 9000, 9000), "both counter and state as event 2 before the restart");
        assert!(!e.heard_by("A", 2, 0, 9030, 9030), "a resend of it");
        assert!(!e.heard_by("B", 3, 1, 2000, 9100), "event 3 from before the restart, late");

        // the first event has a counter and state seen before, but not last
        let mut e = Events::new();
        assert!(e.heard_by("A", 1, 1, 0, 0));
        assert!(e.heard_by("A", 2, 0, 1000, 1000));
        assert!(e.heard_by("A", 1, 1, 2000, 2000), "opened after the restart");

        // the counter of the last event with another state
        let mut e = Events::new();
        assert!(e.heard_by("A", 1, 1, 0, 0));
        assert!(e.heard_by("A", 1, 0, 1000, 1000));

        // the same counter > 2 with another state arriving after the 30 s window
        let mut e = Events::new();
        assert!(e.heard_by("A", 5, 1, 0, 0));
        assert!(e.heard_by("A", 5, 0, 60_000, 60_000), "different state with counter > 2 after window");
        assert!(!e.heard_by("A", 5, 0, 60_030, 60_030), "a resend of it");
        // same counter > 2 with the same state after the window is still dropped
        assert!(!e.heard_by("A", 5, 0, 120_000, 120_000), "same state replay with counter > 2");
    }

    #[test]
    fn another_gateways_late_copy_is_no_restart() {
        let mut e = Events::new();
        assert!(e.heard_by("A", 1, 1, 0, 0));
        assert!(e.heard_by("A", 2, 0, 1000, 1000));
        // B heard event 1 too: its clock is 3 s ahead and its link slow
        assert!(!e.heard_by("B", 1, 1, 3000, 1500));
        // A's relay sends its buffer on after an outage
        assert!(!e.heard_by("A", 1, 1, 0, 20_000));
        // an event only B heard, before the last one: 3 s may be its clock, 9 s are a restart
        let mut e = Events::new();
        assert!(e.heard_by("A", 5, 1, 0, 0));
        assert!(!e.heard_by("B", 4, 0, 3000, 100));
        assert!(e.heard_by("B", 1, 0, 9000, 9000));
    }

    #[test]
    fn the_state_tells_events_with_one_counter_apart() {
        let key = |state| {
            let evt = DongleEvent {
                mac: "77AAAAAA".into(),
                timestamp: SystemTime::now(),
                sensor_type: crate::protocol::telemetry::SensorType::ContactV2,
                event_type: 0xA2,
                data: TelemetryData::Alarm { battery: 100, rssi: -60, state, die_temperature_c: 20, event_sequence: 1 },
                dongle_mac: None,
                overheard_short: None,
            };
            report_key(&evt).unwrap()
        };
        assert_eq!(key(1), key(1));
        assert_ne!(key(1).0, key(0).0);
        assert_eq!(key(1).1, Some(1));
    }

    #[test]
    fn a_restart_whose_first_events_were_lost_is_recognised() {
        let mut e = Events::new();
        assert!(e.delivered(50, 0, 0));
        assert!(e.delivered(3, 600, 600));
        assert!(e.delivered(4, 700, 700));
        assert!(e.delivered(40, 36_000, 36_000));
    }

    #[test]
    fn orphaned_known_sensor_is_adopted_and_deduped() {
        use crate::protocol::telemetry::SensorType;
        let now = later();
        let dir = std::env::temp_dir().join(format!("ows-adopt-test-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let mgr = Arc::new(Mutex::new(SensorManager::new(
            dir.join("sensors.yaml").to_string_lossy().into_owned(),
            dir.join("state.yaml").to_string_lossy().into_owned(),
        )));
        // Register a known climate sensor whose old gateway was retired across a restart.
        mgr.lock().unwrap().register_and_persist_sensor("77C681D0".into(), SensorType::ClimateV2, None).unwrap();

        let (btx, _) = tokio::sync::broadcast::channel(8);
        let engines: EnginesMap = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let roaming = Roaming::new(RoamingConfig::default(), engines, Arc::clone(&mgr), btx);

        let id = NetworkIdentity { pan: 0x845B, short: 0x3366, ext: 0x00124B001E9FF933 };
        {
            let mut st = roaming.state.lock().unwrap();
            for (mac, table) in [
                ("778B5F63", vec![NvSensor { mac: "77C681B2".into(), short: 0x0002, sensor_type: 0x07 }]),
                ("7779749A", vec![]),
            ] {
                st.gateways.insert(
                    mac.into(),
                    Gateway {
                        identity: id,
                        build: None,
                        supported: ows::FLAG_ROAM,
                        enabled: ows::FLAG_ROAM,
                        wanted: ows::FLAG_ROAM,
                        table,
                        net_key_loaded: true,
                        is_local: mac == "778B5F63",
                        online: true,
                        offline_since: None,
                        last_flag_check: now,
                    },
                );
            }
        }

        let mk_evt = |mac: &str, gw: &str, short: u16| DongleEvent {
            mac: mac.into(),
            timestamp: std::time::SystemTime::now(),
            sensor_type: SensorType::ClimateV2,
            event_type: DongleEvent::EVENT_TYPE_CLIMATE,
            data: TelemetryData::Climate {
                temperature: 19.5,
                humidity: 53,
                battery: 83,
                rssi: -80,
                die_temperature_c: 17,
                event_sequence: 7280,
            },
            dongle_mac: Some(gw.into()),
            overheard_short: Some(short),
        };

        // 1. First gateway overhears orphaned known sensor -> delivered + Action::Adopt queued.
        let (out1, act1) = roaming.process(mk_evt("77C681D0", "7779749A", 0x0009), now);
        assert!(out1.is_some());
        assert_eq!(out1.unwrap().dongle_mac.as_deref(), Some("7779749A"));
        assert_eq!(act1.len(), 1);
        assert!(
            matches!(&act1[0], Action::Adopt(a) if a.sensor == "77C681D0" && a.short == 0x0009 && a.to == "7779749A")
        );

        // 2. Second gateway overhears the same packet 10 ms later -> deduped and no second Adopt.
        let (out2, act2) = roaming.process(mk_evt("77C681D0", "778B5F63", 0x0009), now + Duration::from_millis(10));
        assert!(out2.is_none());
        assert!(act2.is_empty());

        // 3. Unknown sensor (not in SensorManager) is still ignored.
        let (out3, act3) = roaming.process(mk_evt("77FFFFFF", "7779749A", 0x000A), now);
        assert!(out3.is_none());
        assert!(act3.is_empty());

        // 4. Known sensor on a conflicting short address (0x0002 held by 77C681B2) is NOT adopted.
        mgr.lock().unwrap().register_and_persist_sensor("77C681FF".into(), SensorType::ClimateV2, None).unwrap();
        let (out4, act4) = roaming.process(mk_evt("77C681FF", "7779749A", 0x0002), now);
        assert!(out4.is_none());
        assert!(act4.is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn orphaned_known_ows_sensor_is_adopted_from_overheard_sl_hello() {
        use crate::protocol::telemetry::SensorType;
        let dir = std::env::temp_dir().join(format!("w2m-roam-adopt-hello-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mgr = Arc::new(Mutex::new(SensorManager::new(
            dir.join("sensors.yaml").to_string_lossy().into_owned(),
            dir.join("state.yaml").to_string_lossy().into_owned(),
        )));
        mgr.lock().unwrap().register_and_persist_sensor("77C681B2".into(), SensorType::ClimateV2, None).unwrap();

        let (btx, _) = tokio::sync::broadcast::channel(8);
        let engines: EnginesMap = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let roaming = Roaming::new(RoamingConfig::default(), engines, Arc::clone(&mgr), btx);
        let id = NetworkIdentity { pan: 0x845B, short: 0x3366, ext: 0x00124B001E9FF933 };
        let now = Instant::now();
        {
            let mut st = roaming.state.lock().unwrap();
            for (mac, table) in [
                ("778B5F7E", vec![NvSensor { mac: "77C685AE".into(), short: 0x000A, sensor_type: 0x03 }]),
                ("7779749A", vec![]),
            ] {
                st.gateways.insert(
                    mac.into(),
                    Gateway {
                        identity: id,
                        build: None,
                        supported: ows::FLAG_ROAM,
                        enabled: ows::FLAG_ROAM,
                        wanted: ows::FLAG_ROAM,
                        table,
                        net_key_loaded: true,
                        is_local: mac == "778B5F7E",
                        online: true,
                        offline_since: None,
                        last_flag_check: now,
                    },
                );
            }
        }

        let mk_sealed = |mac: &str, gw: &str, short: u16, report_id: Option<u64>| DongleEvent {
            mac: mac.into(),
            timestamp: std::time::SystemTime::now(),
            sensor_type: SensorType::Unknown(0),
            event_type: ows::SUB_OVERHEARD_SEALED,
            data: TelemetryData::OverheardSealed { rssi: -74, report_id },
            dongle_mac: Some(gw.into()),
            overheard_short: Some(short),
        };

        // 1. Overheard SL_HELLO for a known orphaned sensor -> NOT emitted downstream, Action::Adopt queued.
        let (out1, act1) = roaming.process(mk_sealed("77C681B2", "778B5F7E", 0x0002, Some(0x1122334455667788)), now);
        assert!(out1.is_none(), "OverheardSealed SL_HELLO must never be emitted downstream");
        assert_eq!(act1.len(), 1, "expected Action::Adopt for orphaned known OWS sensor SL_HELLO");
        assert!(
            matches!(&act1[0], Action::Adopt(a) if a.sensor == "77C681B2" && a.short == 0x0002 && a.to == "778B5F7E" && a.sensor_type == 0)
        );

        // 2. Same SL_HELLO overheard by a second gateway -> no duplicate Adopt.
        let (out2, act2) = roaming.process(
            mk_sealed("77C681B2", "7779749A", 0x0002, Some(0x1122334455667788)),
            now + Duration::from_millis(10),
        );
        assert!(out2.is_none());
        assert!(act2.is_empty());

        // 3. Overheard SL_FRAME (zero MAC) -> still ignored.
        let (out3, act3) = roaming.process(mk_sealed("00000000", "778B5F7E", 0x0009, Some(42)), now);
        assert!(out3.is_none());
        assert!(act3.is_empty());

        // 4. Unknown sensor SL_HELLO -> still ignored.
        let (out4, act4) = roaming.process(mk_sealed("77FFFFFF", "778B5F7E", 0x000B, Some(0xAABB)), now);
        assert!(out4.is_none());
        assert!(act4.is_empty());

        // 5. Known orphaned sensor SL_HELLO on a conflicting short address (0x000A held by 77C685AE) -> NOT adopted.
        mgr.lock().unwrap().register_and_persist_sensor("77C681FF".into(), SensorType::ClimateV2, None).unwrap();
        let (out5, act5) = roaming.process(mk_sealed("77C681FF", "778B5F7E", 0x000A, Some(0xCCDD)), now);
        assert!(out5.is_none());
        assert!(act5.is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sealed_ows_debug_and_info_do_not_trigger_false_owner_missing() {
        use crate::protocol::telemetry::SensorType;
        let dir = std::env::temp_dir().join(format!("w2m-roam-ows-debug-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mgr = Arc::new(Mutex::new(SensorManager::new(
            dir.join("sensors.yaml").to_string_lossy().into_owned(),
            dir.join("state.yaml").to_string_lossy().into_owned(),
        )));
        mgr.lock().unwrap().register_and_persist_sensor("77C685E4".into(), SensorType::LeakV2, None).unwrap();

        let (btx, _) = tokio::sync::broadcast::channel(8);
        let engines: EnginesMap = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let roaming = Roaming::new(RoamingConfig::default(), engines, Arc::clone(&mgr), btx);
        let id = NetworkIdentity { pan: 0x845B, short: 0x3366, ext: 0x00124B001E9FF933 };
        let t0 = Instant::now();
        {
            let mut st = roaming.state.lock().unwrap();
            for (mac, table) in [
                ("778B5F63", vec![NvSensor { mac: "77C685E4".into(), short: 0x0003, sensor_type: 0x03 }]),
                ("777B42DF", vec![]),
            ] {
                st.gateways.insert(
                    mac.into(),
                    Gateway {
                        identity: id,
                        build: None,
                        supported: ows::FLAG_ROAM,
                        enabled: ows::FLAG_ROAM,
                        wanted: ows::FLAG_ROAM,
                        table,
                        net_key_loaded: true,
                        is_local: mac == "778B5F63",
                        online: true,
                        offline_since: None,
                        last_flag_check: t0,
                    },
                );
            }
        }

        let mk_overheard = |ctr: u64| DongleEvent {
            mac: "00000000".into(),
            timestamp: std::time::SystemTime::now(),
            sensor_type: SensorType::Unknown(0),
            event_type: ows::SUB_OVERHEARD_SEALED,
            data: TelemetryData::OverheardSealed { rssi: -75, report_id: Some(ctr) },
            dongle_mac: Some("777B42DF".into()),
            overheard_short: Some(0x0003),
        };

        let mk_owner_debug = || DongleEvent {
            mac: "77C685E4".into(),
            timestamp: std::time::SystemTime::now(),
            sensor_type: SensorType::LeakV2,
            event_type: ows::SUB_SENSOR_DEBUG,
            data: TelemetryData::OwsDebug(ows::SensorDebug {
                timestamp_ms: 0,
                mac: "77C685E4".into(),
                data: vec![1, 2, 3],
                rssi: -76,
            }),
            dongle_mac: Some("778B5F63".into()),
            overheard_short: None,
        };

        let mk_owner_info = || DongleEvent {
            mac: "77C685E4".into(),
            timestamp: std::time::SystemTime::now(),
            sensor_type: SensorType::LeakV2,
            event_type: ows::SUB_SENSOR_INFO,
            data: TelemetryData::OwsInfo(ows::SensorInfo {
                mac: "77C685E4".into(),
                schema: 1,
                slot: Some(0),
                confirmed: true,
                gw_ours: true,
                ota_window: false,
                secured: true,
                sensor_type: 3,
                version_u32: 136704,
                board_id: 0,
                rssi: -76,
                reported_at: 0,
            }),
            dongle_mac: Some("778B5F63".into()),
            overheard_short: None,
        };

        let mk_owner_cmd_rsp = || DongleEvent {
            mac: "77C685E4".into(),
            timestamp: std::time::SystemTime::now(),
            sensor_type: SensorType::LeakV2,
            event_type: ows::SUB_SENSOR_CMD_RSP,
            data: TelemetryData::OwsCmdRsp(ows::SensorCmdRsp {
                timestamp_ms: 0,
                mac: "77C685E4".into(),
                seq: 1,
                op: 1,
                status: 0,
                data: vec![],
                rssi: -76,
            }),
            dongle_mac: Some("778B5F63".into()),
            overheard_short: None,
        };

        // 5 rounds (> missed_reports = 3), alternating owner-first and overheard-first
        // across OwsDebug, OwsInfo, and OwsCmdRsp. None should trigger OwnerMissing.
        let mut now = t0;
        for round in 0..5u64 {
            now += Duration::from_secs(300);
            let owner_evt = match round % 3 {
                0 => mk_owner_debug(),
                1 => mk_owner_info(),
                _ => mk_owner_cmd_rsp(),
            };
            let overheard_evt = mk_overheard(100 + round);

            let (a1, a2) = if round % 2 == 0 {
                // Local USB owner arrives first, Wi-Fi relay OverheardSealed 20 ms later
                let (_, a1) = roaming.process(owner_evt, now);
                let (_, a2) = roaming.process(overheard_evt, now + Duration::from_millis(20));
                (a1, a2)
            } else {
                // Relay OverheardSealed arrives first, owner arrives 20 ms later
                let (_, a1) = roaming.process(overheard_evt, now);
                let (_, a2) = roaming.process(owner_evt, now + Duration::from_millis(20));
                (a1, a2)
            };
            assert!(a1.is_empty(), "round {}: unexpected action on first frame (len={})", round, a1.len());
            assert!(a2.is_empty(), "round {}: unexpected action on second frame (len={})", round, a2.len());

            // Settle 6 s later (> settle = 5 s): must NOT count as missed or trigger handover.
            let settled = roaming.state.lock().unwrap().settle(now + Duration::from_secs(6), &roaming.cfg);
            assert!(settled.is_empty(), "round {}: false OwnerMissing handover triggered: {:?}", round, settled);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn ota_pinned_overheard_polls_do_not_trigger_post_ota_handover() {
        use crate::protocol::telemetry::SensorType;
        let dir = std::env::temp_dir().join(format!("w2m-roam-ota-pin-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mgr = Arc::new(Mutex::new(SensorManager::new(
            dir.join("sensors.yaml").to_string_lossy().into_owned(),
            dir.join("state.yaml").to_string_lossy().into_owned(),
        )));
        mgr.lock().unwrap().register_and_persist_sensor("778B8C64".into(), SensorType::LeakV2, None).unwrap();

        let (btx, _) = tokio::sync::broadcast::channel(8);
        let engines: EnginesMap = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let roaming = Roaming::new(RoamingConfig::default(), engines, Arc::clone(&mgr), btx);
        let id = NetworkIdentity { pan: 0x65FE, short: 0xD425, ext: 0x00124B001E9FF933 };
        let t0 = Instant::now();
        {
            let mut st = roaming.state.lock().unwrap();
            for (mac, table) in [
                ("77A855AB", vec![NvSensor { mac: "778B8C64".into(), short: 0x000C, sensor_type: 0x03 }]),
                ("77A85A36", vec![]),
            ] {
                st.gateways.insert(
                    mac.into(),
                    Gateway {
                        identity: id,
                        build: None,
                        supported: ows::FLAG_ROAM,
                        enabled: ows::FLAG_ROAM,
                        wanted: ows::FLAG_ROAM,
                        table,
                        net_key_loaded: true,
                        is_local: true,
                        online: true,
                        offline_since: None,
                        last_flag_check: t0,
                    },
                );
            }
        }

        // Initial pre-OTA check-in on owner at -48 dBm.
        let owner_dbg = DongleEvent {
            mac: "778B8C64".into(),
            timestamp: std::time::SystemTime::now(),
            sensor_type: SensorType::LeakV2,
            event_type: ows::SUB_SENSOR_DEBUG,
            data: TelemetryData::OwsDebug(ows::SensorDebug {
                timestamp_ms: 0,
                mac: "778B8C64".into(),
                data: vec![1, 2, 3],
                rssi: -48,
            }),
            dongle_mac: Some("77A855AB".into()),
            overheard_short: None,
        };
        let (_, a0) = roaming.process(owner_dbg, t0);
        assert!(a0.is_empty());

        // First OTA_POLL may even arrive as OverheardSealed right before Event::Progress pins it:
        let mk_overheard = |ctr: u64| DongleEvent {
            mac: "00000000".into(),
            timestamp: std::time::SystemTime::now(),
            sensor_type: SensorType::Unknown(0),
            event_type: ows::SUB_OVERHEARD_SEALED,
            data: TelemetryData::OverheardSealed { rssi: -76, report_id: Some(ctr) },
            dongle_mac: Some("77A85A36".into()),
            overheard_short: Some(0x000C),
        };
        let (_, _) = roaming.process(mk_overheard(1), t0 + Duration::from_secs(30));

        // Pin for OTA transfer + nested pin for post-OTA verification, then simulate 20 overheard OTA polls
        // over 6 minutes while owner only handles OWS_SUB_OTA_NEED (non-telemetry).
        roaming.pin_for_ota("778B8C64");
        let mut now = t0 + Duration::from_secs(30);
        for seq in 2..22u64 {
            now += Duration::from_secs(18);
            roaming.note_ota_activity("778B8C64", "77A855AB");
            let (_, acts) = roaming.process(mk_overheard(seq), now);
            assert!(acts.is_empty(), "must not roam during OTA at seq {seq}");
        }

        // Acquire post-OTA verification pin before transfer pin releases, then release both.
        roaming.pin_for_ota("778B8C64");
        roaming.unpin_for_ota("778B8C64");
        let (_, acts_verifying) = roaming.process(mk_overheard(99), now + Duration::from_secs(10));
        assert!(acts_verifying.is_empty(), "must stay pinned during post-OTA confirmation");

        roaming.unpin_for_ota("778B8C64");
        let settled = roaming.state.lock().unwrap().settle(now + Duration::from_secs(30), &roaming.cfg);
        assert!(settled.is_empty(), "must not trigger bogus OwnerMissing handover after OTA unpin: {:?}", settled);
        assert_eq!(roaming.state.lock().unwrap().tracker.evidence("778B8C64").missed, 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn single_roaming_gateway_dedups_adopts_and_reports_roaming_true() {
        use crate::protocol::telemetry::SensorType;
        let dir = std::env::temp_dir().join(format!("w2m-roam-single-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mgr = Arc::new(Mutex::new(SensorManager::new(
            dir.join("sensors.yaml").to_string_lossy().into_owned(),
            dir.join("state.yaml").to_string_lossy().into_owned(),
        )));
        mgr.lock().unwrap().register_and_persist_sensor("77C681D0".into(), SensorType::ClimateV2, None).unwrap();

        let (btx, _) = tokio::sync::broadcast::channel(8);
        let engines: EnginesMap = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let roaming = Roaming::new(RoamingConfig::default(), engines, Arc::clone(&mgr), btx);
        let id = NetworkIdentity { pan: 0x65FE, short: 0xD425, ext: 0x00124B00204F48FD };
        let now = Instant::now();
        roaming.state.lock().unwrap().gateways.insert(
            "77A85A36".into(),
            Gateway {
                identity: id,
                build: None,
                supported: ows::FLAG_ROAM | ows::FLAG_DEDUP,
                enabled: ows::FLAG_ROAM,
                wanted: ows::FLAG_ROAM,
                table: vec![],
                net_key_loaded: true,
                is_local: true,
                online: true,
                offline_since: None,
                last_flag_check: now,
            },
        );

        assert_eq!(roaming.gateway_json("77A85A36").unwrap()["roaming"], true);

        let mk = |seq: u16| DongleEvent {
            mac: "77C681D0".into(),
            timestamp: std::time::SystemTime::now(),
            sensor_type: SensorType::ClimateV2,
            event_type: DongleEvent::EVENT_TYPE_CLIMATE,
            data: TelemetryData::Climate {
                temperature: 21.0,
                humidity: 45,
                battery: 80,
                rssi: -65,
                die_temperature_c: 20,
                event_sequence: seq,
            },
            dongle_mac: Some("77A85A36".into()),
            overheard_short: Some(0x0007),
        };

        // First overheard packet from orphaned known sensor adopts it and delivers once.
        let (out1, act1) = roaming.process(mk(10), now);
        assert!(out1.is_some());
        assert_eq!(act1.len(), 1);
        assert!(matches!(&act1[0], Action::Adopt(a) if a.sensor == "77C681D0" && a.to == "77A85A36"));

        // Duplicate retry inside window is dropped by host dedup (firmware FLAG_DEDUP is off).
        let (out2, act2) = roaming.process(mk(10), now + Duration::from_millis(50));
        assert!(out2.is_none());
        assert!(act2.is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn primary_network_and_owners_use_separate_files() {
        let dir = std::env::temp_dir().join(format!("w2m-roam-files-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let owners_path = dir.join("roaming_owners.yaml");
        let mgr = Arc::new(Mutex::new(SensorManager::new(
            dir.join("sensors.yaml").to_string_lossy().into_owned(),
            dir.join("state.yaml").to_string_lossy().into_owned(),
        )));
        let (btx, _) = tokio::sync::broadcast::channel(8);
        let engines: EnginesMap = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let cfg = RoamingConfig { owners_path: Some(owners_path.clone()), ..Default::default() };
        let roaming = Roaming::new(cfg.clone(), engines.clone(), Arc::clone(&mgr), btx.clone());

        let primary = PrimaryNetwork {
            identity: NetworkIdentity { pan: 0x65FE, short: 0xD425, ext: 0x00124B00204F48FD },
            origin_gateway: "77A85A36".into(),
        };
        roaming.save_primary_network(&primary);
        roaming.set_owner("77C681D0", "77A85A36");

        // Reload both files from disk and confirm neither overwrote the other.
        let reloaded = Roaming::new(cfg, engines, mgr, btx);
        let st = reloaded.state.lock().unwrap();
        assert_eq!(st.primary_network.as_ref(), Some(&primary));
        assert_eq!(st.owners.get("77C681D0").map(String::as_str), Some("77A85A36"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn ows_features_defaults_roam_on_and_respects_opt_out() {
        use crate::config::app_config::OwsFeatures;
        let default_on = OwsFeatures::default();
        assert_eq!(default_on.flags() & ows::FLAG_ROAM, ows::FLAG_ROAM);
        assert_eq!(default_on.flags() & ows::FLAG_ANNOUNCE, ows::FLAG_ANNOUNCE);

        let opt_out = OwsFeatures { roam: Some(false), ..Default::default() };
        assert_eq!(opt_out.flags() & ows::FLAG_ROAM, 0);

        let with_dedup = OwsFeatures { dedup: Some(true), ..Default::default() };
        let cfg = RoamingConfig { default_flags: with_dedup.flags(), ..Default::default() };
        let wanted = cfg.wanted_flags("77A85A36", ows::FLAG_ROAM | ows::FLAG_DEDUP | ows::FLAG_ANNOUNCE);
        assert_eq!(wanted, ows::FLAG_ROAM | ows::FLAG_ANNOUNCE, "FLAG_ROAM must clear FLAG_DEDUP");
    }
}
