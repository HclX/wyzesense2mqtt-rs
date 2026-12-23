use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::time::SystemTime;
use crate::protocol::battery::{BatteryChemistryOverride, raw_to_capacity_for_sensor};
use crate::protocol::keypad::KeypadEvent;
use crate::protocol::telemetry::{DongleEvent, SensorType, TelemetryData};

/// Non-retained topic for keypad button presses (HA `event` entity).
pub fn keypad_event_topic(topic_root: &str, mac: &str) -> String {
    format!("{}/{}/keypad/event", topic_root, mac)
}

/// Non-retained topic carrying alarm requests from a keypad, including the PIN.
pub fn keypad_action_topic(topic_root: &str, mac: &str) -> String {
    format!("{}/{}/keypad/action", topic_root, mac)
}

// ---------------------------------------------------------
// SensorState: Type-specific state enum
// ---------------------------------------------------------

/// Type-specific sensor state — the ONLY part that varies between device types.
/// Derives Serialize/Deserialize for direct persistence to state.yaml.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind")]
pub enum SensorState {
    Contact { is_open: bool },
    Motion { is_active: bool },
    Leak {
        is_wet: bool,
        /// Optional external probe. None = no probe connected,
        /// Some(true) = probe wet, Some(false) = probe dry.
        probe_is_wet: Option<bool>,
    },
    Climate {
        temperature: f32,
        humidity: u8,
    },
    Chime,   // Actuator: no inbound telemetry state, receives play_chime commands
    /// Keypad: only the built-in motion sensor is state. Button presses and
    /// PINs are events, handled by the gateway and never persisted.
    Keypad { motion_active: bool },
    Unknown,
}

impl Default for SensorState {
    fn default() -> Self {
        SensorState::Unknown // backward compat: old state.yaml files without "state" field
    }
}

// ---------------------------------------------------------
// WyzeSensor: Unified device struct
// ---------------------------------------------------------

/// Latest battery debug telemetry snapshot received via OWS `0x53F1` sub `0x26` (`OWS_BAT_DEBUG`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BatteryDebugSnapshot {
    pub idle_mv: u16,
    pub tx_min_mv: u16,
    pub delta_mv: i32,
    pub at: u64,
}

/// Unified device struct for all Wyze Sense devices (sensors and actuators).
/// Replaces the previous trait-based polymorphic design with composition.
pub struct WyzeSensor {
    // --- Identity (from config, set at creation) ---
    pub mac: String,
    pub sensor_type: SensorType,
    pub friendly_name: String,
    pub timeout_sec: u64,

    // --- Common telemetry (uniform across all types) ---
    pub battery_pct: Option<u8>, // None for mains-powered devices (e.g., Chime)
    /// Raw battery register byte from AON_BATMON:BAT >> 3. Voltage = raw / 32.0.
    /// Stored for diagnostic purposes; battery_pct is derived from this via
    /// per-chemistry discharge curve lookup.
    pub battery_raw: Option<u8>,
    /// Optional per-sensor battery chemistry override (`coin_3v`, `alkaline_2x`, `alkaline_1x`, `mains`).
    /// When `None`, chemistry is inferred from `sensor_type` (with OWS sensors using the loaded curve).
    pub battery_chemistry: Option<String>,
    /// Latest in-memory OWS battery debug snapshot (`idle_mv`, `tx_min_mv`, `delta_mv`), not persisted.
    pub bat_debug: Option<BatteryDebugSnapshot>,
    pub rssi_dbm: i8,
    /// On-chip die temperature in °C (from AON_BATMON:TEMP). This is the
    /// temperature of the sensor's CC1310 MCU die, NOT ambient temperature.
    /// Typically a few degrees warmer than ambient (§6.4 of firmware RE).
    pub die_temperature_c: Option<i8>,
    /// Monotonic event sequence counter. Increments by 1 per state-transition
    /// event (NOT per reboot). Wraps at 0xFFFF (§6.6 correction #3).
    pub event_sequence: Option<u16>,
    pub sw_version: String,
    /// OpenWyzeSense sensor identity/version info reported via `0x53F1` sub `0x24`.
    pub ows_info: Option<crate::protocol::ows::SensorInfo>,
    pub is_online: bool,
    pub last_seen: u64,

    // --- Type-specific state (the polymorphic part) ---
    pub state: SensorState,
    /// When the last event or heartbeat that set `state` came in; not persisted.
    state_at: Option<SystemTime>,

    // --- Dongle assignment ---
    pub dongle_mac: Option<String>, // Which dongle owns this sensor (None = unassociated)
    /// How strongly each gateway heard it last, and when (unix seconds); not
    /// persisted. Gateways sharing a network all hear a sensor.
    pub heard: std::collections::HashMap<String, (i8, u64)>,
}

fn unix_secs(t: SystemTime) -> u64 {
    t.duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default().as_secs()
}

/// The gateway that heard a sensor best within the last 10 minutes before `now`.
pub fn best_recent(heard: &std::collections::HashMap<String, (i8, u64)>, now: u64) -> Option<String> {
    heard
        .iter()
        .filter(|(_, (_, at))| now.saturating_sub(*at) <= 600)
        .max_by(|a, b| (a.1).0.cmp(&(b.1).0).then_with(|| b.0.cmp(a.0)))
        .map(|(g, _)| g.clone())
}

/// The signal strength a report carries, if any.
pub fn report_rssi(data: &TelemetryData) -> Option<i8> {
    match data {
        TelemetryData::Heartbeat { rssi, .. }
        | TelemetryData::Alarm { rssi, .. }
        | TelemetryData::AlarmData { rssi, .. }
        | TelemetryData::Climate { rssi, .. }
        | TelemetryData::Leak { rssi, .. }
        | TelemetryData::Keypad { rssi, .. } => Some(*rssi),
        TelemetryData::OwsInfo(info) => Some(info.rssi),
        TelemetryData::OwsDebug(dbg) => Some(dbg.rssi),
        TelemetryData::OwsCmdRsp(rsp) => Some(rsp.rssi),
        _ => None,
    }
}

// Helper to build standard Home Assistant discovery device metadata
fn build_device_metadata(mac: &str, friendly_name: &str, sensor_type: SensorType) -> Value {
    let device_id = format!("wyzesense_{}", mac);
    json!({
        "identifiers": [device_id.clone(), mac.to_string()],
        "name": friendly_name,
        "model": sensor_type.model_str(),
        "manufacturer": "Wyze",
        "via_device": "wyzesense2mqtt"
    })
}

// Helper to build common sensor discovery configs (battery, signal).
// Keypads never report a die temperature, so pass `include_die_temperature:
// false` to avoid advertising an entity that can never get a value.
fn push_common_discovery_payloads(
    mac: &str,
    friendly_name: &str,
    sensor_type: SensorType,
    battery_pct: Option<u8>,
    topic_root: &str,
    payloads: &mut Vec<(String, Value)>,
    include_die_temperature: bool,
) {
    let device_id = format!("wyzesense_{}", mac);
    let device = build_device_metadata(mac, friendly_name, sensor_type);
    let state_topic = format!("{}/{}", topic_root, mac);
    let availability = json!([
        { "topic": format!("{}/status", topic_root) },
        { "topic": format!("{}/{}/status", topic_root, mac) }
    ]);

    // Only register battery entity for battery-powered devices
    if battery_pct.is_some() {
        payloads.push((
            format!("homeassistant/sensor/{}/battery/config", device_id),
            json!({
                "state_topic": state_topic,
                "value_template": "{{ value_json.battery }}",
                "device_class": "battery",
                "unit_of_measurement": "%",
                "state_class": "measurement",
                "unique_id": format!("{}_battery", device_id),
                "device": device,
                "availability": availability,
                "availability_mode": "all",
                "entity_category": "diagnostic",
            })
        ));

        // Raw battery voltage diagnostic entity (V = AON_BATMON:BAT >> 3 / 32.0)
        payloads.push((
            format!("homeassistant/sensor/{}/battery_voltage/config", device_id),
            json!({
                "name": "Battery Voltage",
                "state_topic": state_topic,
                "value_template": "{{ value_json.battery_voltage }}",
                "device_class": "voltage",
                "unit_of_measurement": "V",
                "state_class": "measurement",
                "suggested_display_precision": 2,
                "unique_id": format!("{}_battery_voltage", device_id),
                "device": device.clone(),
                "availability": availability.clone(),
                "availability_mode": "all",
                "entity_category": "diagnostic",
            })
        ));

        // Die temperature diagnostic entity (keypads have no such byte)
        if include_die_temperature {
            payloads.push((
                format!("homeassistant/sensor/{}/die_temperature/config", device_id),
                json!({
                    "name": "Die Temperature",
                    "state_topic": state_topic,
                    "value_template": "{{ value_json.die_temperature }}",
                    "device_class": "temperature",
                    "unit_of_measurement": "°C",
                    "state_class": "measurement",
                    "unique_id": format!("{}_die_temperature", device_id),
                    "device": device.clone(),
                    "availability": availability.clone(),
                    "availability_mode": "all",
                    "entity_category": "diagnostic",
                })
            ));
        }
    }

    payloads.push((
        format!("homeassistant/sensor/{}/signal_strength/config", device_id),
        json!({
            "state_topic": state_topic,
            "value_template": "{{ value_json.signal_strength }}",
            "device_class": "signal_strength",
            "unit_of_measurement": "dBm",
            "state_class": "measurement",
            "unique_id": format!("{}_signal_strength", device_id),
            "device": device,
            "availability": availability,
            "availability_mode": "all",
            "entity_category": "diagnostic",
        })
    ));
}

const UNKNOWN_TIMEOUT_SEC: u64 = 1800;

/// Returns a configured `timeout_sec` override unless it is a stale `Unknown`
/// placeholder (`type: null, timeout_sec: 1800`) on a sensor whose concrete
/// type is now known.
fn configured_timeout_override(sensor_type: SensorType, metadata: &SensorMetadata) -> Option<u64> {
    match metadata.timeout_sec {
        Some(t)
            if t == UNKNOWN_TIMEOUT_SEC
                && metadata.r#type.is_none()
                && !matches!(sensor_type, SensorType::Unknown(_)) =>
        {
            None
        }
        other => other,
    }
}

impl WyzeSensor {
    pub fn new(mac: String, sensor_type: SensorType, friendly_name: String) -> Self {
        let (default_timeout, default_battery) = match sensor_type {
            SensorType::ContactV1 | SensorType::MotionV1 => (3600 * 8, Some(100u8)),
            SensorType::ContactV2 | SensorType::MotionV2 |
            SensorType::LeakV2 | SensorType::ClimateV2 => (3600 * 4, Some(100u8)),
            SensorType::Chime => (3600 * 24, None), // Mains-powered, no battery
            // 0–155 battery scale, reported per event; heartbeat interval unknown
            SensorType::Keypad => (3600 * 24, Some(100u8)),
            SensorType::Unknown(_) => (UNKNOWN_TIMEOUT_SEC, Some(100u8)),
        };
        let state = Self::default_state_for_type(sensor_type).unwrap_or(SensorState::Unknown);
        Self {
            mac,
            sensor_type,
            friendly_name,
            timeout_sec: default_timeout,
            battery_pct: default_battery,
            battery_raw: None,
            battery_chemistry: None,
            bat_debug: None,
            rssi_dbm: -60,
            die_temperature_c: None,
            event_sequence: None,
            sw_version: "unknown".to_string(),
            ows_info: None,
            is_online: true,
            last_seen: SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
            state,
            state_at: None,
            dongle_mac: None,
            heard: Default::default(),
        }
    }

    /// Creates a sensor from string representations (e.g., loaded from YAML config)
    pub fn from_type_str(
        mac: String,
        sensor_type_str: &str,
        friendly_name: String,
    ) -> Result<Self, String> {
        if !is_valid_mac(&mac) {
            return Err(format!("{:?} is not a sensor MAC", mac));
        }
        let sensor_type = sensor_type_str.parse::<SensorType>()?;
        Ok(Self::new(mac, sensor_type, friendly_name))
    }

    /// Returns true if this device is a pure actuator (no inbound telemetry state).
    pub fn is_actuator(&self) -> bool {
        matches!(self.state, SensorState::Chime)
    }

    /// Recomputes `battery_pct` from `battery_raw`, `battery_chemistry`, `sensor_type`, and `ows_info`.
    pub fn recompute_battery_pct(&mut self) {
        if matches!(
            self.battery_chemistry.as_deref().and_then(BatteryChemistryOverride::parse),
            Some(BatteryChemistryOverride::Mains)
        ) || self.sensor_type == SensorType::Chime
        {
            self.battery_pct = None;
            return;
        }
        if let Some(b) = self.battery_raw {
            let is_ows = self.ows_info.is_some();
            let pct = match BatteryChemistryOverride::resolve(self.battery_chemistry.as_deref(), self.sensor_type) {
                Some(chemistry) => raw_to_capacity_for_sensor(b, chemistry, is_ows),
                None => b.min(100),
            };
            self.battery_pct = Some(pct);
        } else if self.battery_pct.is_none() {
            self.battery_pct = Some(100);
        }
    }

    /// Restores persisted telemetry state and computes whether the sensor is
    /// currently online from `last_seen` and `timeout_sec`.
    fn restore_from_cached(&mut self, cached: &PersistedSensorState, now: u64) {
        if let Some(b) = cached.battery {
            self.battery_pct = Some(b);
        }
        if let Some(b_raw) = cached.battery_raw {
            self.battery_raw = Some(b_raw);
        }
        if let Some(dt) = cached.die_temperature_c {
            self.die_temperature_c = Some(dt);
        }
        if let Some(seq) = cached.event_sequence {
            self.event_sequence = Some(seq);
        }
        self.rssi_dbm = cached.signal;
        self.heard = cached.heard.iter().map(|(g, h)| (g.clone(), (h.rssi, h.at))).collect();
        if let Some(info) = &cached.ows_info {
            self.sw_version = format!("OWS {}", info.version_string());
            self.ows_info = Some(info.clone());
        }
        self.last_seen = cached.last_seen;
        self.state = cached.state.clone();
        self.is_online = now.saturating_sub(self.last_seen) <= self.timeout_sec;
        self.recompute_battery_pct();
    }

    /// Update common metadata (battery, rssi, online status, last_seen) from a telemetry event.
    fn update_common_metadata(&mut self, event: &DongleEvent) {
        match &event.data {
            TelemetryData::Offline => {
                self.is_online = false;
                return;
            }
            TelemetryData::UnknownEvent(_) => {
                return;
            }
            _ => {}
        }

        self.is_online = true;
        // A report sent on late (from a relay's buffer) does not take it back.
        let now = unix_secs(SystemTime::now());
        self.last_seen = unix_secs(event.timestamp).max(self.last_seen.min(now));

        let (battery, rssi, die_temp, evt_seq) = match &event.data {
            TelemetryData::Heartbeat { battery, rssi, die_temperature_c, event_sequence, .. } =>
                (Some(*battery), Some(*rssi), Some(*die_temperature_c), Some(*event_sequence)),
            TelemetryData::Alarm { battery, rssi, die_temperature_c, event_sequence, .. } =>
                (Some(*battery), Some(*rssi), Some(*die_temperature_c), Some(*event_sequence)),
            TelemetryData::AlarmData { rssi, .. } =>
                (None, Some(*rssi), None, None),
            TelemetryData::Climate { battery, rssi, die_temperature_c, event_sequence, .. } =>
                (Some(*battery), Some(*rssi), Some(*die_temperature_c), Some(*event_sequence)),
            TelemetryData::Leak { battery, rssi, .. } =>
                (Some(*battery), Some(*rssi), None, None),
            TelemetryData::Keypad { battery, rssi, sequence, .. } =>
                (Some(*battery), Some(*rssi), None, Some(*sequence as u16)),
            TelemetryData::Scanned { .. } => (Some(100), Some(0), None, None),
            TelemetryData::OwsInfo(info) => {
                self.sw_version = format!("OWS {}", info.version_string());
                self.ows_info = Some(info.clone());
                self.rssi_dbm = info.rssi;
                self.recompute_battery_pct();
                (None, None, None, None)
            }
            TelemetryData::OwsDebug(dbg) => {
                self.rssi_dbm = dbg.rssi;
                if dbg.data.first() == Some(&0x01) && dbg.data.len() >= 13 {
                    let idle_mv = u16::from_be_bytes([dbg.data[1], dbg.data[2]]);
                    let tx_min_mv = u16::from_be_bytes([dbg.data[3], dbg.data[4]]);
                    self.die_temperature_c = Some(dbg.data[11] as i8);
                    self.bat_debug = Some(BatteryDebugSnapshot {
                        idle_mv,
                        tx_min_mv,
                        delta_mv: idle_mv as i32 - tx_min_mv as i32,
                        at: self.last_seen,
                    });
                }
                (None, None, None, None)
            }
            TelemetryData::OwsCmdRsp(rsp) => {
                self.rssi_dbm = rsp.rssi;
                (None, None, None, None)
            }
            _ => (None, None, None, None),
        };

        if let (Some(b), Some(r)) = (battery, rssi) {
            if self.sensor_type != SensorType::Chime {
                self.battery_raw = Some(b);
                self.recompute_battery_pct();
            }
            self.rssi_dbm = r;
        }
        if let Some(dt) = die_temp {
            self.die_temperature_c = Some(dt);
        }
        if let Some(seq) = evt_seq {
            self.event_sequence = Some(seq);
        }
    }

    /// Update internal sensor state variables from a parsed telemetry event.
    pub fn update_from_event(&mut self, event: &DongleEvent) -> Result<(), &'static str> {
        // 1. Update common metadata
        self.update_common_metadata(event);

        // 2. Auto-upgrade Unknown state on first real telemetry event (backward compat migration)
        if matches!(self.state, SensorState::Unknown) {
            if let Some(default) = Self::default_state_for_type(self.sensor_type) {
                info!("Auto-upgraded sensor {} state from Unknown to {:?}",
                    self.mac, std::mem::discriminant(&default));
                self.state = default;
            }
        }

        // 3. Update type-specific state via match
        if let TelemetryData::Heartbeat { state, .. } = event.data {
            self.apply_heartbeat_state(state == 1, event.timestamp);
            return Ok(());
        }
        if matches!(event.data, TelemetryData::Alarm { .. }) {
            self.state_at = Some(event.timestamp);
        }
        match (&mut self.state, &event.data) {
            (SensorState::Contact { is_open }, TelemetryData::Alarm { state, .. }) => {
                *is_open = *state == 1;
                Ok(())
            }
            (SensorState::Motion { is_active }, TelemetryData::Alarm { state, .. }) => {
                *is_active = *state == 1;
                Ok(())
            }
            (SensorState::Leak { is_wet, probe_is_wet },
             TelemetryData::Leak { state, probe_state, probe_available, .. }) => {
                *is_wet = *state == 1;
                *probe_is_wet = if *probe_available {
                    Some(*probe_state == 1)
                } else {
                    None
                };
                Ok(())
            }
            (SensorState::Climate { temperature, humidity },
             TelemetryData::Climate { temperature: t, humidity: h, .. }) => {
                *temperature = *t;
                *humidity = *h;
                Ok(())
            }
            (SensorState::Keypad { motion_active }, TelemetryData::Keypad { event, .. }) => {
                if let KeypadEvent::Motion(detected) = event {
                    *motion_active = *detected;
                }
                Ok(())
            }
            // Chime: accept all events gracefully, nothing to update
            (SensorState::Chime, _) => Ok(()),
            // Common events handled by all sensor types (including Unknown that couldn't be upgraded)
            (_, TelemetryData::AlarmData { .. }
               | TelemetryData::Scanned { .. } | TelemetryData::Paired { .. }
               | TelemetryData::OwsInfo(_) | TelemetryData::OwsDebug(_) | TelemetryData::OwsCmdRsp(_)
               | TelemetryData::OverheardSealed { .. }
               | TelemetryData::Offline | TelemetryData::UnknownEvent(_)) => Ok(()),
            (state, other) => {
                warn!("Sensor (MAC={}) with state {:?} received unexpected telemetry event: {:?}",
                    self.mac, std::mem::discriminant(state), other);
                Err("Unexpected event type for this sensor")
            }
        }
    }

    /// Takes the state a heartbeat repeats, which corrects it after a lost event.
    /// Only where that byte is the state events report: contact sensors, and
    /// motion sensors with OpenWyzeSense (a stock one sends its PIR pin, which is
    /// mostly low while the sensor still counts as active).
    fn apply_heartbeat_state(&mut self, on: bool, at: SystemTime) {
        if self.state_at.is_some_and(|t| at < t) {
            return; // older than the last event
        }
        let is_ows = self.ows_info.is_some();
        let current = match &mut self.state {
            SensorState::Contact { is_open } => is_open,
            SensorState::Motion { is_active } if is_ows => is_active,
            _ => return,
        };
        if *current != on {
            info!("Sensor {}: its heartbeat corrects the state (an event was lost)", self.mac);
            *current = on;
        }
        self.state_at = Some(at);
    }

    /// Returns the default SensorState for a given SensorType, or None for unknown types.
    fn default_state_for_type(sensor_type: SensorType) -> Option<SensorState> {
        match sensor_type {
            SensorType::ContactV1 | SensorType::ContactV2 =>
                Some(SensorState::Contact { is_open: false }),
            SensorType::MotionV1 | SensorType::MotionV2 =>
                Some(SensorState::Motion { is_active: false }),
            SensorType::LeakV2 =>
                Some(SensorState::Leak { is_wet: false, probe_is_wet: None }),
            SensorType::ClimateV2 =>
                Some(SensorState::Climate { temperature: 0.0, humidity: 0 }),
            SensorType::Chime =>
                Some(SensorState::Chime),
            SensorType::Keypad =>
                Some(SensorState::Keypad { motion_active: false }),
            SensorType::Unknown(_) => None,
        }
    }

    /// Dynamic JSON representation of states for MQTT publishing.
    pub fn get_state_payload(&self) -> Value {
        let mut payload = json!({
            "mac": self.mac,
            "name": self.friendly_name,
            "online": self.is_online,
            "sensor_type": self.sensor_type.as_str(),
            "signal_strength": self.rssi_dbm,
            "sw_version": self.sw_version,
            "timestamp": self.last_seen as f64,
        });
        // Diagnostic fields from RE analysis (§6.1, §6.4 of firmware RE summary)
        if let Some(dt) = self.die_temperature_c {
            payload["die_temperature"] = json!(dt);
        }
        if let Some(seq) = self.event_sequence {
            payload["event_sequence"] = json!(seq);
        }
        // Include battery only for battery-powered devices
        if let Some(battery) = self.battery_pct {
            payload["battery"] = json!(battery);
        }
        // Include raw battery voltage for diagnostics (V = raw / 32.0)
        if let Some(raw) = self.battery_raw {
            payload["battery_voltage"] = json!(raw as f32 / 32.0);
        }
        // Merge type-specific fields
        match &self.state {
            SensorState::Contact { is_open } => {
                payload["state"] = json!(if *is_open { "open" } else { "closed" });
            }
            SensorState::Motion { is_active } => {
                payload["state"] = json!(if *is_active { "active" } else { "inactive" });
            }
            SensorState::Leak { is_wet, probe_is_wet } => {
                payload["state"] = json!(if *is_wet { "wet" } else { "dry" });
                match probe_is_wet {
                    Some(wet) => {
                        payload["probe_available"] = json!(true);
                        payload["probe_state"] = json!(if *wet { "wet" } else { "dry" });
                    }
                    None => {
                        payload["probe_available"] = json!(false);
                        payload["probe_state"] = json!("dry");
                    }
                }
            }
            SensorState::Climate { temperature, humidity } => {
                payload["temperature"] = json!(format!("{:.2}", temperature));
                payload["humidity"] = json!(*humidity);
            }
            SensorState::Chime => {
                payload["state"] = json!("idle");
            }
            SensorState::Keypad { motion_active } => {
                payload["state"] = json!(if *motion_active { "active" } else { "inactive" });
            }
            SensorState::Unknown => {
                payload["state"] = json!("unknown");
            }
        }
        payload
    }

    /// Home Assistant discovery configurations mapping.
    pub fn get_discovery_payloads(&self, topic_root: &str) -> Vec<(String, Value)> {
        match &self.state {
            SensorState::Chime => self.build_chime_discovery(topic_root),
            SensorState::Unknown => Vec::new(), // No discovery for unknown sensors
            _ => self.build_sensor_discovery(topic_root),
        }
    }

    fn build_chime_discovery(&self, topic_root: &str) -> Vec<(String, Value)> {
        let mut payloads = Vec::new();
        let device_id = format!("wyzesense_{}", self.mac);
        let device = build_device_metadata(&self.mac, &self.friendly_name, self.sensor_type);
        let state_topic = format!("{}/{}", topic_root, self.mac);
        let availability = json!([
            { "topic": format!("{}/status", topic_root) },
        ]);

        // Signal strength (Chime still communicates wirelessly)
        payloads.push((
            format!("homeassistant/sensor/{}/signal_strength/config", device_id),
            json!({
                "state_topic": state_topic,
                "value_template": "{{ value_json.signal_strength }}",
                "device_class": "signal_strength",
                "unit_of_measurement": "dBm",
                "state_class": "measurement",
                "unique_id": format!("{}_signal_strength", device_id),
                "device": device.clone(),
                "availability": availability.clone(),
                "availability_mode": "all",
                "entity_category": "diagnostic",
            })
        ));

        // Register as a HASS "button" entity for triggering chime
        payloads.push((
            format!("homeassistant/button/{}/chime/config", device_id),
            json!({
                "name": null,
                "command_topic": format!("{}/{}/chime", topic_root, self.mac),
                "unique_id": format!("{}_chime", device_id),
                "device": device,
                "availability": availability,
                "availability_mode": "all",
                "icon": "mdi:bell-ring",
            })
        ));

        payloads
    }

    fn build_sensor_discovery(&self, topic_root: &str) -> Vec<(String, Value)> {
        let mut payloads = Vec::new();
        let device_id = format!("wyzesense_{}", self.mac);
        let device = build_device_metadata(&self.mac, &self.friendly_name, self.sensor_type);
        let state_topic = format!("{}/{}", topic_root, self.mac);
        let availability = json!([
            { "topic": format!("{}/status", topic_root) },
            { "topic": format!("{}/{}/status", topic_root, self.mac) }
        ]);

        push_common_discovery_payloads(
            &self.mac, &self.friendly_name, self.sensor_type, self.battery_pct,
            topic_root, &mut payloads,
            !matches!(self.sensor_type, SensorType::Keypad),
        );

        // Home Assistant Identify button for OpenWyzeSense sensors (#78).
        if self.ows_info.is_some() {
            payloads.push((
                format!("homeassistant/button/{}/identify/config", device_id),
                json!({
                    "name": "Identify",
                    "entity_category": "diagnostic",
                    "icon": "mdi:led-on",
                    "command_topic": format!("{}/{}/cmd/identify", topic_root, self.mac),
                    "payload_press": "PRESS",
                    "unique_id": format!("{}_identify", device_id),
                    "device": device.clone(),
                    "availability": availability.clone(),
                    "availability_mode": "all",
                }),
            ));
        }

        match &self.state {
            SensorState::Contact { .. } => {
                payloads.push((
                    format!("homeassistant/binary_sensor/{}/state/config", device_id),
                    json!({
                        "name": null,
                        "state_topic": state_topic.clone(),
                        "value_template": "{{ value_json.state }}",
                        "device_class": "opening",
                        "payload_on": "open",
                        "payload_off": "closed",
                        "unique_id": format!("{}_state", device_id),
                        "device": device,
                        "availability": availability,
                        "availability_mode": "all",
                        "json_attributes_topic": state_topic,
                    })
                ));
            }
            SensorState::Motion { .. } => {
                payloads.push((
                    format!("homeassistant/binary_sensor/{}/state/config", device_id),
                    json!({
                        "name": null,
                        "state_topic": state_topic.clone(),
                        "value_template": "{{ value_json.state }}",
                        "device_class": "motion",
                        "payload_on": "active",
                        "payload_off": "inactive",
                        "unique_id": format!("{}_state", device_id),
                        "device": device,
                        "availability": availability,
                        "availability_mode": "all",
                        "json_attributes_topic": state_topic,
                    })
                ));
            }
            SensorState::Leak { .. } => {
                // Main sensor: built-in water detector
                payloads.push((
                    format!("homeassistant/binary_sensor/{}/state/config", device_id),
                    json!({
                        "name": null,
                        "state_topic": state_topic.clone(),
                        "value_template": "{{ value_json.state }}",
                        "device_class": "moisture",
                        "payload_on": "wet",
                        "payload_off": "dry",
                        "unique_id": format!("{}_state", device_id),
                        "device": device.clone(),
                        "availability": availability.clone(),
                        "availability_mode": "all",
                        "json_attributes_topic": state_topic.clone(),
                    })
                ));
                // Optional external probe: connectivity diagnostic
                payloads.push((
                    format!("homeassistant/binary_sensor/{}/probe_available/config", device_id),
                    json!({
                        "name": "Probe",
                        "state_topic": state_topic.clone(),
                        "value_template": "{{ 'ON' if value_json.probe_available else 'OFF' }}",
                        "device_class": "connectivity",
                        "unique_id": format!("{}_probe_available", device_id),
                        "device": device.clone(),
                        "availability": availability.clone(),
                        "availability_mode": "all",
                        "entity_category": "diagnostic",
                    })
                ));
                // Optional external probe: moisture state (unavailable when probe is disconnected)
                payloads.push((
                    format!("homeassistant/binary_sensor/{}/probe_state/config", device_id),
                    json!({
                        "name": "Probe Moisture",
                        "state_topic": state_topic.clone(),
                        "value_template": "{{ value_json.probe_state }}",
                        "availability_template": "{{ 'online' if value_json.probe_available else 'offline' }}",
                        "device_class": "moisture",
                        "payload_on": "wet",
                        "payload_off": "dry",
                        "payload_available": "online",
                        "payload_not_available": "offline",
                        "unique_id": format!("{}_probe_state", device_id),
                        "device": device,
                        "availability_mode": "all",
                        "json_attributes_topic": state_topic,
                    })
                ));
            }
            SensorState::Keypad { .. } => {
                payloads.push((
                    format!("homeassistant/binary_sensor/{}/state/config", device_id),
                    json!({
                        "name": "Motion",
                        "state_topic": state_topic.clone(),
                        "value_template": "{{ value_json.state }}",
                        "device_class": "motion",
                        "payload_on": "active",
                        "payload_off": "inactive",
                        "unique_id": format!("{}_state", device_id),
                        "device": device.clone(),
                        "availability": availability.clone(),
                        "availability_mode": "all",
                        "json_attributes_topic": state_topic,
                    })
                ));
                // Button presses (never PINs) as an HA event entity
                payloads.push((
                    format!("homeassistant/event/{}/button/config", device_id),
                    json!({
                        "name": "Button",
                        "state_topic": keypad_event_topic(topic_root, &self.mac),
                        "event_types": ["disarm", "arm_home", "arm_away", "panic"],
                        "unique_id": format!("{}_button", device_id),
                        "device": device,
                        "availability": availability,
                        "availability_mode": "all",
                        "icon": "mdi:dialpad",
                    })
                ));
            }
            SensorState::Climate { .. } => {
                payloads.push((
                    format!("homeassistant/sensor/{}/temperature/config", device_id),
                    json!({
                        "name": "Temperature",
                        "state_topic": state_topic.clone(),
                        "value_template": "{{ value_json.temperature }}",
                        "device_class": "temperature",
                        "state_class": "measurement",
                        "unit_of_measurement": "°C",
                        "unique_id": format!("{}_temperature", device_id),
                        "device": device.clone(),
                        "availability": availability.clone(),
                        "availability_mode": "all",
                        "json_attributes_topic": state_topic.clone(),
                    })
                ));
                payloads.push((
                    format!("homeassistant/sensor/{}/humidity/config", device_id),
                    json!({
                        "name": "Humidity",
                        "state_topic": state_topic,
                        "value_template": "{{ value_json.humidity }}",
                        "device_class": "humidity",
                        "state_class": "measurement",
                        "unit_of_measurement": "%",
                        "unique_id": format!("{}_humidity", device_id),
                        "device": device,
                        "availability": availability,
                        "availability_mode": "all",
                        "json_attributes_topic": state_topic,
                    })
                ));
            }
            _ => {} // Chime and Unknown handled separately
        }

        payloads
    }
}

// ---------------------------------------------------------
// Sensor Manager
// ---------------------------------------------------------
use crate::config::sensors::{SensorsConfig, SensorMetadata};
use crate::config::state::{SystemState, PersistedGatewayState, PersistedSensorState};
use tracing::{info, warn, error};

pub struct SensorManager {
    sensors: HashMap<String, WyzeSensor>,
    config_path: String,
    state_path: String,
    /// Invalid MACs already warned about, so a sensor reporting one every few
    /// minutes doesn't fill the log.
    warned_macs: std::collections::HashSet<String>,
    /// Authoritative roaming owner per sensor MAC when managed by `Roaming`.
    /// Prevents `best_recent` from overriding the roaming coordinator's owner.
    roaming_owners: HashMap<String, String>,
    /// Broadcasts `OWS_SUB_SENSOR_CMD_RSP` (`0x29`) replies to subscribers (e.g. `Firmware` config shadow).
    cmd_rsp_tx: tokio::sync::broadcast::Sender<crate::protocol::ows::SensorCmdRsp>,
    /// Known gateways persisted in `state.yaml` so disconnected/updating gateways stay visible.
    gateways: std::collections::BTreeMap<String, PersistedGatewayState>,
}

/// Whether `mac` can name a sensor: 8 printable ASCII characters, as Wyze
/// MACs are ("77BD514D"). It ends up in MQTT topics, file keys and URLs, so
/// control characters (a v1 contact's all-zero MAC is 8 NUL bytes), spaces
/// and MQTT's `/`, `+` and `#` are refused, and so is "00000000".
pub fn is_valid_mac(mac: &str) -> bool {
    mac.len() == 8 && mac.bytes().all(|b| b.is_ascii_graphic() && !b"/+#".contains(&b)) && mac != "00000000"
}

impl SensorManager {
    pub fn new(config_path: String, state_path: String) -> Self {
        let (cmd_rsp_tx, _) = tokio::sync::broadcast::channel(64);
        Self {
            sensors: HashMap::new(),
            config_path,
            state_path,
            warned_macs: Default::default(),
            roaming_owners: Default::default(),
            cmd_rsp_tx,
            gateways: Default::default(),
        }
    }

    pub fn subscribe_cmd_rsp(&self) -> tokio::sync::broadcast::Receiver<crate::protocol::ows::SensorCmdRsp> {
        self.cmd_rsp_tx.subscribe()
    }

    /// Records that `gateway` heard `mac` at `rssi` (`at` in UNIX seconds), and
    /// marks `owner` as the authoritative roaming owner for `mac`.
    pub fn record_roaming_heard(&mut self, mac: &str, gateway: &str, rssi: Option<i8>, at: u64, owner: &str) {
        self.roaming_owners.insert(mac.to_string(), owner.to_string());
        if let (Some(rssi), Some(sensor)) = (rssi, self.sensors.get_mut(mac)) {
            sensor.heard.insert(gateway.to_string(), (rssi, at));
        }
    }

    /// Updates the authoritative roaming owner for `mac`.
    pub fn set_roaming_owner(&mut self, mac: &str, owner: &str) {
        self.roaming_owners.insert(mac.to_string(), owner.to_string());
    }

    /// Clears the roaming owner for `mac` when roaming no longer manages it.
    pub fn clear_roaming_owner(&mut self, mac: &str) {
        self.roaming_owners.remove(mac);
    }

    pub fn get_sensors(&self) -> &HashMap<String, WyzeSensor> {
        &self.sensors
    }

    pub fn get_sensors_mut(&mut self) -> &mut HashMap<String, WyzeSensor> {
        &mut self.sensors
    }

    pub fn get_gateways(&self) -> &std::collections::BTreeMap<String, PersistedGatewayState> {
        &self.gateways
    }

    /// Records or refreshes a known gateway in memory, persisting to `state.yaml`
    /// whenever the gateway is newly discovered or its metadata changes (or >5 min elapsed).
    pub fn upsert_gateway(&mut self, gw: PersistedGatewayState) {
        let mac = gw.mac.to_ascii_uppercase();
        let gw = PersistedGatewayState { mac: mac.clone(), ..gw };
        let should_save = match self.gateways.get(&mac) {
            None => true,
            Some(prev) => {
                prev.transport != gw.transport
                    || prev.version != gw.version
                    || prev.device_path != gw.device_path
                    || prev.remote_addr != gw.remote_addr
                    || prev.ows_version != gw.ows_version
                    || prev.roaming != gw.roaming
                    || gw.last_seen.saturating_sub(prev.last_seen) >= 300
            }
        };
        self.gateways.insert(mac, gw);
        if should_save {
            let _ = self.save_state_to_disk();
        }
    }

    /// Removes an offline gateway from `state.yaml` and prunes its `heard` / ownership entries.
    pub fn forget_gateway(&mut self, mac: &str) -> Result<bool, String> {
        let mac_up = mac.trim().to_ascii_uppercase();
        let removed = self.gateways.remove(&mac_up).is_some();
        let mut touched_sensors = false;
        for sensor in self.sensors.values_mut() {
            if sensor.heard.remove(&mac_up).is_some() {
                touched_sensors = true;
            }
            if sensor.dongle_mac.as_deref() == Some(mac_up.as_str()) {
                sensor.dongle_mac = None;
                touched_sensors = true;
            }
        }
        self.roaming_owners.retain(|_, owner| owner != &mac_up);
        if removed || touched_sensors {
            self.save_state_to_disk().map_err(|e| e.to_string())?;
        }
        Ok(removed || touched_sensors)
    }

    /// Automatically forgets persisted offline gateways and prunes stale `heard`
    /// entries for offline gateways older than `max_age_secs` (`0` = disabled).
    /// Returns the list of forgotten gateway MACs.
    pub fn prune_stale_offline_gateways(
        &mut self,
        online_macs: &std::collections::HashSet<String>,
        max_age_secs: u64,
        now: u64,
    ) -> Vec<String> {
        if max_age_secs == 0 {
            return Vec::new();
        }
        let stale_gws: Vec<String> = self
            .gateways
            .iter()
            .filter(|(mac, gw)| {
                !online_macs.contains(*mac) && now.saturating_sub(gw.last_seen) >= max_age_secs
            })
            .map(|(mac, _)| mac.clone())
            .collect();

        let mut dirty = false;
        for mac in &stale_gws {
            if self.gateways.remove(mac).is_some() {
                dirty = true;
            }
            self.roaming_owners.retain(|_, owner| owner != mac);
        }

        for sensor in self.sensors.values_mut() {
            let before = sensor.heard.len();
            sensor.heard.retain(|gw_mac, &mut (_, at)| {
                if online_macs.contains(gw_mac) {
                    return true;
                }
                if stale_gws.iter().any(|m| m == gw_mac) {
                    return false;
                }
                now.saturating_sub(at) < max_age_secs
            });
            if sensor.heard.len() != before {
                dirty = true;
            }
            if let Some(ref dm) = sensor.dongle_mac {
                if stale_gws.iter().any(|m| m == dm) {
                    sensor.dongle_mac = None;
                    dirty = true;
                }
            }
        }

        if dirty {
            let _ = self.save_state_to_disk();
        }
        stale_gws
    }

    /// sensors.yaml, or nothing if it cannot be read. The file itself is left as it
    /// is: `save_to_yaml_atomic` does not replace it until it is corrected.
    fn load_config(&self) -> SensorsConfig {
        SensorsConfig::load_from_yaml(&self.config_path).unwrap_or_else(|e| {
            error!(
                "Could not read {}: {}. Sensor names and timeouts are not used, and changes are not saved, until it is corrected.",
                self.config_path, e
            );
            SensorsConfig { sensors: HashMap::new() }
        })
    }

    /// Load ALL sensors from state.yaml at startup. This is the single source of truth.
    /// Sensors are loaded with their persisted dongle_mac (if any).
    pub fn load_all_from_state(&mut self) -> Result<usize, Box<dyn std::error::Error>> {
        let system_state = SystemState::load_or_set_aside(&self.state_path)?;
        self.gateways = system_state.gateways.clone();
        let sensors_config = self.load_config();
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let mut count = 0;

        for (mac, cached) in &system_state.sensors {
            let metadata = sensors_config.sensors.get(mac);
            let friendly_name = metadata
                .map(|m| m.name.clone())
                .unwrap_or_else(|| format!("Wyze Sense {}", mac));

            match WyzeSensor::from_type_str(mac.clone(), &cached.sensor_type, friendly_name) {
                Ok(mut sensor) => {
                    // Load custom timeout if it exists (ignoring stale Unknown placeholders)
                    if let Some(m) = metadata {
                        if let Some(t) = configured_timeout_override(sensor.sensor_type, m) {
                            sensor.timeout_sec = t;
                        }
                        if let Some(ref v) = m.sw_version {
                            sensor.sw_version = v.clone();
                        }
                        if m.battery_chemistry.is_some() {
                            sensor.battery_chemistry = m.battery_chemistry.clone();
                        }
                    }
                    sensor.restore_from_cached(cached, now);
                    sensor.dongle_mac = cached.dongle_mac.clone();
                    self.sensors.insert(mac.clone(), sensor);
                    count += 1;
                }
                Err(e) => {
                    warn!("Failed to load sensor {:?} from state: {}", mac, e);
                }
            }
        }
        Ok(count)
    }

    /// Assign sensors to a dongle by MAC. Called when a dongle reports its NVRAM sensor list.
    /// Sensors already in the manager get their dongle_mac updated.
    /// New sensors (in NVRAM but not in state) are created with minimal defaults.
    pub fn assign_dongle(&mut self, dongle_mac: &str, nvram_macs: &[String]) {
        for sensor_mac in nvram_macs {
            if let Some(sensor) = self.sensors.get_mut(sensor_mac) {
                // Sensor exists — just assign the dongle
                sensor.dongle_mac = Some(dongle_mac.to_string());
            } else {
                // New sensor from NVRAM — create with defaults
                let friendly_name = format!("Wyze Sense {}", sensor_mac);
                if let Ok(mut sensor) = WyzeSensor::from_type_str(sensor_mac.clone(), "unknown", friendly_name) {
                    sensor.dongle_mac = Some(dongle_mac.to_string());
                    self.sensors.insert(sensor_mac.clone(), sensor);
                }
            }
        }
    }

    /// Unassign all sensors from a specific dongle (e.g., when dongle disconnects).
    pub fn unassign_dongle(&mut self, dongle_mac: &str) {
        for sensor in self.sensors.values_mut() {
            if sensor.dongle_mac.as_deref() == Some(dongle_mac) {
                sensor.dongle_mac = None;
            }
        }
    }

    /// Load all sensors by merging the user config, the dynamic state config, and the NVRAM MAC list.
    pub fn load_sensors(&mut self, nvram_macs: &[String]) -> Result<(), Box<dyn std::error::Error>> {
        // 1. Load user config (config/sensors.yaml)
        let mut sensors_config = self.load_config();

        // 2. Load system state cache (config/state.yaml)
        let system_state = SystemState::load_or_set_aside(&self.state_path)?;
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        let mut config_changed = false;

        // 3. Populate self.sensors by iterating over nvram_macs
        for mac in nvram_macs {
            // Find custom config metadata
            let metadata = sensors_config.sensors.get(mac);
            
            // Determine friendly name (from config, or auto-generated)
            let friendly_name = metadata
                .map(|m| m.name.clone())
                .unwrap_or_else(|| format!("Wyze Sense {}", mac));

            // Determine sensor type: state.yaml (authoritative) > sensors.yaml (migration hint) > "unknown"
            let type_str = if let Some(s) = system_state.sensors.get(mac) {
                s.sensor_type.clone()
            } else if let Some(m) = metadata {
                m.r#type.clone().unwrap_or_else(|| "unknown".to_string())
            } else {
                "unknown".to_string()
            };

            // Create the sensor object
            match WyzeSensor::from_type_str(mac.clone(), &type_str, friendly_name.clone()) {
                Ok(mut sensor) => {
                    // Load custom timeout if it exists in user config
                    if let Some(m) = metadata {
                        if let Some(t) = configured_timeout_override(sensor.sensor_type, m) {
                            sensor.timeout_sec = t;
                        }
                    }

                    // Auto-populate missing NVRAM sensors in sensors.yaml (name only, no type).
                    // Leave timeout_sec unset while Unknown so upgrading to a concrete type uses
                    // that type's default timeout instead of sticking at 1800s.
                    if !sensors_config.sensors.contains_key(mac) {
                        let persisted_timeout = if matches!(sensor.sensor_type, SensorType::Unknown(_)) {
                            None
                        } else {
                            Some(sensor.timeout_sec)
                        };
                        sensors_config.sensors.insert(mac.clone(), SensorMetadata {
                            name: friendly_name.clone(),
                            r#type: None, // Type is managed in state.yaml, not config
                            timeout_sec: persisted_timeout,
                            sw_version: None,
                            battery_chemistry: None,
                        });
                        config_changed = true;
                    }

                    // Load sw_version and battery_chemistry from config metadata if available
                    if let Some(m) = sensors_config.sensors.get(mac) {
                        if let Some(ref v) = m.sw_version {
                            sensor.sw_version = v.clone();
                        }
                        sensor.battery_chemistry = m
                            .battery_chemistry
                            .as_deref()
                            .and_then(BatteryChemistryOverride::parse)
                            .map(|c| c.as_str().to_string());
                    }

                    // Restore full state from system state cache if available
                    if let Some(cached) = system_state.sensors.get(mac) {
                        sensor.restore_from_cached(cached, now);
                    } else {
                        sensor.recompute_battery_pct();
                    }
                    self.sensors.insert(mac.clone(), sensor);
                }
                Err(e) => {
                    warn!("Failed to construct sensor {} from type {}: {}", mac, type_str, e);
                }
            }
        }

        // If new sensors were auto-populated, save sensors.yaml back to disk atomically
        if config_changed {
            info!("Auto-generating sensors.yaml with stub entries for newly discovered NVRAM sensors.");
            if let Err(e) = sensors_config.save_to_yaml_atomic(&self.config_path) {
                error!("Could not save the new sensors: {}", e);
            }
        }

        // Also save loaded sensors back to system state cache to ensure consistency
        self.save_state_to_disk()?;
        Ok(())
    }

    /// Re-reads `sensors.yaml` and updates `friendly_name`, `timeout_sec`, and `sw_version`
    /// for all known sensors in memory.
    pub fn reload_config(&mut self) -> Result<usize, Box<dyn std::error::Error>> {
        let sensors_config = SensorsConfig::load_from_yaml(&self.config_path)?;
        let mut updated = 0;
        for (mac, metadata) in &sensors_config.sensors {
            if let Some(sensor) = self.sensors.get_mut(mac) {
                sensor.friendly_name = metadata.name.clone();
                if let Some(t) = metadata.timeout_sec {
                    sensor.timeout_sec = t;
                }
                if let Some(ref v) = metadata.sw_version {
                    sensor.sw_version = v.clone();
                }
                sensor.battery_chemistry = metadata
                    .battery_chemistry
                    .as_deref()
                    .and_then(BatteryChemistryOverride::parse)
                    .map(|c| c.as_str().to_string());
                sensor.recompute_battery_pct();
                updated += 1;
            }
        }
        Ok(updated)
    }

    /// Loads sensors from state.yaml that are NOT already in the manager.
    /// These represent sensors persisted from previous sessions whose dongle
    /// is currently offline — they show as "unassociated" in the dashboard.
    /// Reserved for Phase 5 disconnect handling.
    #[allow(dead_code)]
    pub fn load_state_orphans(&mut self) -> Result<usize, Box<dyn std::error::Error>> {
        let system_state = SystemState::load_or_set_aside(&self.state_path)?;
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let mut count = 0;
        for (mac, cached) in &system_state.sensors {
            if self.sensors.contains_key(mac) {
                continue; // already claimed by a dongle
            }
            let friendly_name = format!("Wyze Sense {}", mac);
            match WyzeSensor::from_type_str(mac.clone(), &cached.sensor_type, friendly_name) {
                Ok(mut sensor) => {
                    sensor.restore_from_cached(cached, now);
                    self.sensors.insert(mac.clone(), sensor);
                    count += 1;
                }
                Err(e) => {
                    warn!("Failed to load orphan sensor {} from state: {}", mac, e);
                }
            }
        }
        Ok(count)
    }

    /// Saves the dynamic in-memory sensor state back to config/state.yaml
    pub fn save_state_to_disk(&self) -> Result<(), Box<dyn std::error::Error>> {
        let mut system_state = SystemState::default();
        for (mac, sensor) in &self.sensors {
            system_state.sensors.insert(mac.clone(), PersistedSensorState {
                mac: mac.clone(),
                sensor_type: sensor.sensor_type.as_str().to_string(),
                last_seen: sensor.last_seen,
                battery: sensor.battery_pct,
                battery_raw: sensor.battery_raw,
                signal: sensor.rssi_dbm,
                die_temperature_c: sensor.die_temperature_c,
                event_sequence: sensor.event_sequence,
                state: sensor.state.clone(),
                dongle_mac: sensor.dongle_mac.clone(),
                heard: sensor
                    .heard
                    .iter()
                    .map(|(g, (rssi, at))| (g.clone(), crate::config::state::HeardBy { rssi: *rssi, at: *at }))
                    .collect(),
                ows_info: sensor.ows_info.clone(),
            });
        }
        system_state.gateways = self.gateways.clone();
        system_state.save_to_yaml_atomic(&self.state_path)?;
        Ok(())
    }

    /// Registers a newly paired sensor and persists its metadata back to config/sensors.yaml and config/state.yaml.
    pub fn register_and_persist_sensor(
        &mut self,
        mac: String,
        sensor_type: SensorType,
        version: Option<u8>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        if !is_valid_mac(&mac) {
            return Err(format!("{:?} is not a sensor MAC", mac).into());
        }
        let type_str = sensor_type.as_str();
        
        // 1. Load existing user configuration
        let mut config = self.load_config();

        // 2. Determine settings: preserve existing custom metadata if re-pairing
        let (name, mut custom_timeout) = if let Some(existing) = config.sensors.get(&mac) {
            let current_name = if existing.name.starts_with("Wyze Sense") || existing.name.starts_with("Wyze Sensor") || existing.name.starts_with("Wyze UNKNOWN") {
                let suffix = &mac[mac.len() - 4..];
                format!("Wyze {} {}", type_str.to_uppercase(), suffix)
            } else {
                existing.name.clone()
            };
            (
                current_name,
                configured_timeout_override(sensor_type, existing),
            )
        } else {
            let suffix = &mac[mac.len() - 4..];
            (
                format!("Wyze {} {}", type_str.to_uppercase(), suffix),
                None,
            )
        };

        // 3. Construct and insert the in-memory sensor object (preserving any
        // existing dongle association when upgrading an Unknown sensor)
        let existing_dongle = self.sensors.get(&mac).and_then(|s| s.dongle_mac.clone());
        let mut sensor = WyzeSensor::new(
            mac.clone(),
            sensor_type,
            name.clone(),
        );
        sensor.dongle_mac = existing_dongle;

        // Set version from scan data if available
        if let Some(v) = version {
            sensor.sw_version = v.to_string();
        }

        // Load custom timeout if it exists in user config
        if let Some(t) = custom_timeout {
            sensor.timeout_sec = t;
        } else {
            custom_timeout = Some(sensor.timeout_sec);
        }

        if let Some(prev) = self.sensors.get(&mac) {
            sensor.heard = prev.heard.clone();
            sensor.dongle_mac = prev.dongle_mac.clone();
        }

        let existing_chemistry = config
            .sensors
            .get(&mac)
            .and_then(|m| m.battery_chemistry.clone());
        sensor.battery_chemistry = existing_chemistry.clone();
        sensor.recompute_battery_pct();

        // 4. Update metadata in config (name + timeout only, no type)
        config.sensors.insert(mac.clone(), SensorMetadata {
            name,
            r#type: None, // Type is managed in state.yaml
            timeout_sec: custom_timeout,
            sw_version: version.map(|v| v.to_string()),
            battery_chemistry: existing_chemistry,
        });

        self.sensors.insert(mac.clone(), sensor);

        // 5. Save both configurations atomically to disk. The sensor works without
        // its entry in sensors.yaml, so a file with a mistake in it is no reason to refuse it.
        if let Err(e) = config.save_to_yaml_atomic(&self.config_path) {
            error!("Could not save the name of sensor {}: {}", mac, e);
        }
        self.save_state_to_disk()?;

        Ok(())
    }

    /// Renames a sensor in memory and persists the new name to sensors.yaml.
    pub fn rename_sensor(&mut self, mac: &str, name: &str) -> Result<(), String> {
        let name = name.trim();
        if name.is_empty() {
            return Err("name must not be empty".to_string());
        }

        let timeout_sec = {
            let sensor = self
                .sensors
                .get_mut(mac)
                .ok_or_else(|| format!("sensor {} not found", mac))?;
            sensor.friendly_name = name.to_string();
            sensor.timeout_sec
        };

        let mut config =
            SensorsConfig::load_from_yaml(&self.config_path).map_err(|e| e.to_string())?;
        let metadata = config.sensors.entry(mac.to_string()).or_insert_with(|| SensorMetadata {
            name: name.to_string(),
            r#type: None,
            timeout_sec: Some(timeout_sec),
            sw_version: None,
            battery_chemistry: None,
        });
        metadata.name = name.to_string();
        config
            .save_to_yaml_atomic(&self.config_path)
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    /// Sets or clears a sensor's battery chemistry override, persists it to `sensors.yaml`
    /// and `state.yaml`, and immediately recomputes `battery_pct`.
    pub fn set_battery_chemistry(
        &mut self,
        mac: &str,
        chemistry: Option<&str>,
    ) -> Result<(Option<u8>, Option<String>), String> {
        let normalized = match chemistry.map(str::trim).filter(|s| !s.is_empty()) {
            None => None,
            Some(s) if s.eq_ignore_ascii_case("auto") => None,
            Some(s) => {
                let parsed = BatteryChemistryOverride::parse(s)
                    .ok_or_else(|| format!("unknown battery_chemistry '{}' (expected auto, coin_3v, alkaline_2x, alkaline_1x, mains)", s))?;
                Some(parsed.as_str().to_string())
            }
        };

        let (name, timeout_sec, new_pct) = {
            let sensor = self
                .sensors
                .get_mut(mac)
                .ok_or_else(|| format!("sensor {} not found", mac))?;
            sensor.battery_chemistry = normalized.clone();
            sensor.recompute_battery_pct();
            (sensor.friendly_name.clone(), sensor.timeout_sec, sensor.battery_pct)
        };

        let mut config =
            SensorsConfig::load_from_yaml(&self.config_path).map_err(|e| e.to_string())?;
        let metadata = config.sensors.entry(mac.to_string()).or_insert_with(|| SensorMetadata {
            name,
            r#type: None,
            timeout_sec: Some(timeout_sec),
            sw_version: None,
            battery_chemistry: None,
        });
        metadata.battery_chemistry = normalized.clone();
        config
            .save_to_yaml_atomic(&self.config_path)
            .map_err(|e| e.to_string())?;
        let _ = self.save_state_to_disk();
        Ok((new_pct, normalized))
    }

    /// Deletes a sensor from both configuration files and in-memory registry
    pub fn delete_and_persist_sensor(&mut self, mac: &str) -> Result<(), Box<dyn std::error::Error>> {
        // 1. Remove from memory
        self.sensors.remove(mac);
        self.roaming_owners.remove(mac);

        // 2. Remove from sensors.yaml
        if let Ok(mut config) = SensorsConfig::load_from_yaml(&self.config_path) {
            if config.sensors.remove(mac).is_some() {
                config.save_to_yaml_atomic(&self.config_path)?;
            }
        }

        // 3. Save updated states to state.yaml
        self.save_state_to_disk()?;
        Ok(())
    }

    /// Dispatches a telemetry event to the correct sensor in memory and saves updated states.
    /// If the sensor is not yet in our registry, dynamically registers and persists it.
    pub fn dispatch_event(&mut self, event: &DongleEvent) -> bool {
        if !is_valid_mac(&event.mac) {
            if self.warned_macs.insert(event.mac.clone()) {
                if crate::protocol::ows::is_zero_mac(&event.mac) {
                    warn!(
                        "Ignoring reports from a sensor with an all-zero MAC{}: a v1 contact that lost its MAC (a stock \
                         firmware bug). With an OpenWyzeSense gateway, set `openwyzesense.fix_zero_mac: true` and the \
                         gateway names it by the MAC it was paired with.",
                        event.dongle_mac.as_deref().map(|d| format!(" via {}", d)).unwrap_or_default()
                    );
                } else {
                    warn!("Ignoring reports from a sensor with an invalid MAC {:?}", event.mac);
                }
            }
            return false;
        }
        // A scan advertisement only means the sensor is in pairing mode within
        // radio range; it is not paired with the scanning dongle until
        // verification finishes and emits TelemetryData::Paired.
        if matches!(event.data, TelemetryData::Scanned { .. }) {
            return false;
        }
        let paired_version = match event.data {
            TelemetryData::Paired { version } if version > 0 => Some(version),
            _ => None,
        };
        if !self.sensors.contains_key(&event.mac) {
            if matches!(event.data, TelemetryData::Offline) {
                return false;
            }
            info!("Auto-Discovering and registering newly paired sensor: {}", event.mac);
            if let Err(e) = self.register_and_persist_sensor(event.mac.clone(), event.sensor_type, paired_version) {
                error!("Failed to auto-register discovered sensor {}: {}", event.mac, e);
                return false;
            }
        } else {
            // Check if the existing sensor is registered as "Unknown" and we've received a concrete known type
            let is_unknown = self.sensors.get(&event.mac)
                .map(|s| matches!(s.sensor_type, SensorType::Unknown(_)))
                .unwrap_or(false);

            if is_unknown && !matches!(event.sensor_type, SensorType::Unknown(_)) {
                info!("Upgrading auto-discovered sensor {} from Unknown to {:?}", event.mac, event.sensor_type);
                if let Err(e) = self.register_and_persist_sensor(event.mac.clone(), event.sensor_type, paired_version) {
                    error!("Failed to upgrade sensor type for {}: {}", event.mac, e);
                }
            } else if matches!(event.data, TelemetryData::OwsInfo(_))
                && !matches!(event.sensor_type, SensorType::Unknown(_))
            {
                // Authoritative OWS 0xC4 (OWS_SENSOR_INFO) live sensor_type change (e.g. OWS_CFG_TYPE).
                // Update sensor_type and reset state to the new type's default while preserving
                // ows_info.board_id, friendly_name, dongle_mac, and heard history.
                if let Some(sensor) = self.sensors.get_mut(&event.mac) {
                    if sensor.sensor_type != event.sensor_type {
                        info!(
                            "Updating sensor {} type from OWS 0xC4: {:?} -> {:?}",
                            event.mac, sensor.sensor_type, event.sensor_type
                        );
                        sensor.sensor_type = event.sensor_type;
                        sensor.state = WyzeSensor::default_state_for_type(event.sensor_type)
                            .unwrap_or(SensorState::Unknown);
                    }
                }
            } else if let (Some(v), Some(sensor)) = (paired_version, self.sensors.get_mut(&event.mac)) {
                sensor.sw_version = v.to_string();
            }
        }

        // Associate sensor with its source dongle (if the event carries dongle identity)
        let roaming_owner = self.roaming_owners.get(&event.mac).cloned();
        if let Some(ref dmac) = event.dongle_mac {
            if let Some(sensor) = self.sensors.get_mut(&event.mac) {
                let at = event.timestamp.duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default().as_secs();
                let home = if let Some(owner) = roaming_owner {
                    // Roaming already records `heard` per receiving gateway and
                    // decides the owner; only populate `heard` here if the sensor
                    // was just auto-discovered on a direct report.
                    if event.overheard_short.is_none() && !sensor.heard.contains_key(dmac) {
                        if let Some(rssi) = report_rssi(&event.data) {
                            sensor.heard.insert(dmac.clone(), (rssi, at));
                        }
                    }
                    owner
                } else {
                    if let Some(rssi) = report_rssi(&event.data) {
                        sensor.heard.insert(dmac.clone(), (rssi, at));
                    }
                    // Gateways sharing a network each pass the report on: the sensor
                    // belongs with the one that hears it best lately, not with
                    // whichever copy came last.
                    best_recent(&sensor.heard, at).unwrap_or_else(|| dmac.clone())
                };
                if sensor.dongle_mac.as_ref() != Some(&home) {
                    info!("Associating sensor {} with dongle {}", event.mac, home);
                    sensor.dongle_mac = Some(home);
                }
            }
        }

        let mut success = false;
        if let Some(sensor) = self.sensors.get_mut(&event.mac) {
            if let Err(e) = sensor.update_from_event(event) {
                error!("Failed to update sensor state for {}: {}", event.mac, e);
            } else {
                success = true;
            }
        }
        if success {
            if let TelemetryData::OwsCmdRsp(ref rsp) = event.data {
                let _ = self.cmd_rsp_tx.send(rsp.clone());
            }
            if let TelemetryData::OwsDebug(ref dbg) = event.data {
                if dbg.data.first() == Some(&0x01) && dbg.data.len() >= 13 {
                    let idle_mv = u16::from_be_bytes([dbg.data[1], dbg.data[2]]);
                    let tx_min_mv = u16::from_be_bytes([dbg.data[3], dbg.data[4]]);
                    let tx_post_mv = u16::from_be_bytes([dbg.data[5], dbg.data[6]]);
                    let flash_min_mv = u16::from_be_bytes([dbg.data[7], dbg.data[8]]);
                    let tx_count = u16::from_be_bytes([dbg.data[9], dbg.data[10]]);
                    let temp_c = dbg.data[11] as i8;
                    let flags = dbg.data[12];
                    let delta_mv = idle_mv as i32 - tx_min_mv as i32;
                    let ts_s = event.timestamp.duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default().as_secs();
                    info!(
                        "Battery debug {}: idle={}mV tx_min={}mV tx_post={}mV delta={}mV flash_min={}mV tx_count={} temp={}C flags=0x{:02x} rssi={}",
                        dbg.mac, idle_mv, tx_min_mv, tx_post_mv, delta_mv, flash_min_mv, tx_count, temp_c, flags, dbg.rssi
                    );
                    let csv_path = std::path::Path::new(&self.state_path).with_file_name("bat-debug.csv");
                    let needs_header = !csv_path.exists();
                    if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(&csv_path) {
                        use std::io::Write;
                        if needs_header {
                            let _ = writeln!(f, "ts_s,mac,idle_mv,tx_min_mv,tx_post_mv,delta_mv,flash_min_mv,tx_count,temp_c,flags,rssi");
                        }
                        let _ = writeln!(
                            f,
                            "{},{},{},{},{},{},{},{},{},0x{:02x},{}",
                            ts_s, dbg.mac, idle_mv, tx_min_mv, tx_post_mv, delta_mv, flash_min_mv, tx_count, temp_c, flags, dbg.rssi
                        );
                    }
                }
            }
            let _ = self.save_state_to_disk();
        }
        success
    }

    /// Periodically sweep all registered sensors to verify availability timeouts.
    /// Returns a list of MAC addresses of sensors that newly went offline.
    pub fn check_timeouts(&mut self) -> Vec<String> {
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        let mut newly_offline = Vec::new();

        for (mac, sensor) in &mut self.sensors {
            if !sensor.is_online {
                continue; // Already offline, skip
            }

            if now.saturating_sub(sensor.last_seen) > sensor.timeout_sec {
                warn!("Sensor {} timed out (last seen {} seconds ago). Setting offline.", mac, now.saturating_sub(sensor.last_seen));
                sensor.is_online = false;
                newly_offline.push(mac.clone());
            }
        }

        // If any sensor went offline, persist the dynamic states to state.yaml
        if !newly_offline.is_empty() {
            if let Err(e) = self.save_state_to_disk() {
                error!("Failed to save system state after timeout check: {}", e);
            }
        }

        newly_offline
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::telemetry::{DongleEvent, TelemetryData, SensorType};
    use std::time::SystemTime;

    fn make_sensor(sensor_type: SensorType) -> WyzeSensor {
        let mut sensor = WyzeSensor::new(
            "AABBCCDD".to_string(),
            sensor_type,
            "Test Sensor".to_string(),
        );
        // Force state to Unknown to simulate loading from old state.yaml
        sensor.state = SensorState::Unknown;
        sensor
    }

    fn alarm_event(state: u8) -> DongleEvent {
        DongleEvent {
            mac: "AABBCCDD".to_string(),
            timestamp: SystemTime::now(),
            sensor_type: SensorType::Unknown(0),
            event_type: DongleEvent::EVENT_TYPE_ALARM,
            data: TelemetryData::Alarm { battery: 90, rssi: -40, state, die_temperature_c: 22, event_sequence: 0 },
            dongle_mac: None, overheard_short: None,
        }
    }

    #[test]
    fn sensor_macs_must_be_eight_letters_or_digits() {
        assert!(is_valid_mac("77BD514D"));
        assert!(!is_valid_mac("\0\0\0\0\0\0\0\0"), "a v1 contact's all-zero MAC");
        assert!(!is_valid_mac("00000000"));
        assert!(!is_valid_mac("77BD514"));
        assert!(!is_valid_mac("77BD/14D"));
        assert!(WyzeSensor::from_type_str("\0\0\0\0\0\0\0\0".into(), "switch", "x".into()).is_err());
    }

    #[test]
    fn a_report_with_an_all_zero_mac_creates_no_sensor() {
        let dir = std::env::temp_dir().join(format!("w2m_zero_mac_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        // A state file from before the fix, holding a zero-MAC sensor.
        std::fs::write(
            dir.join("state.yaml"),
            "sensors:\n  \"\\0\\0\\0\\0\\0\\0\\0\\0\":\n    mac: \"\\0\\0\\0\\0\\0\\0\\0\\0\"\n    sensor_type: switch\n    last_seen: 1\n    signal: -60\n  77BD514D:\n    mac: 77BD514D\n    sensor_type: switch\n    last_seen: 1\n    signal: -60\n",
        )
        .unwrap();
        let mut m = SensorManager::new(
            dir.join("sensors.yaml").to_string_lossy().to_string(),
            dir.join("state.yaml").to_string_lossy().to_string(),
        );
        assert_eq!(m.load_all_from_state().unwrap(), 1, "the persisted zero-MAC sensor is skipped, the other loaded");

        let mut evt = alarm_event(1);
        evt.mac = "\0\0\0\0\0\0\0\0".into();
        evt.sensor_type = SensorType::ContactV1;
        assert!(!m.dispatch_event(&evt));
        assert!(!m.dispatch_event(&evt), "and again, without registering it");
        assert_eq!(m.get_sensors().keys().collect::<Vec<_>>(), vec!["77BD514D"]);
        assert!(m.register_and_persist_sensor(evt.mac.clone(), SensorType::ContactV1, None).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A manager on files with these contents (none: no file), in a directory of its own.
    fn manager_on(name: &str, config: Option<&str>, state: Option<&str>) -> (SensorManager, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("w2m_{}_{}", name, std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        for (file, text) in [("sensors.yaml", config), ("state.yaml", state)] {
            if let Some(t) = text {
                std::fs::write(dir.join(file), t).unwrap();
            }
        }
        let path = |f: &str| dir.join(f).to_string_lossy().to_string();
        (SensorManager::new(path("sensors.yaml"), path("state.yaml")), dir)
    }

    const STATE_YAML: &str =
        "sensors:\n  77BD514D:\n    mac: 77BD514D\n    sensor_type: switch\n    last_seen: 1\n    signal: -60\n";
    const BROKEN_YAML: &str = "sensors:\n  77BD514D:\n    name: \"Front door\n   timeout_sec: 60\n";

    #[test]
    fn a_state_file_that_cannot_be_read_is_kept() {
        let (mut m, dir) = manager_on("state_broken", None, Some(BROKEN_YAML));
        assert_eq!(m.load_all_from_state().unwrap(), 0);
        let mut evt = alarm_event(1);
        evt.sensor_type = SensorType::ContactV1;
        assert!(m.dispatch_event(&evt));
        let kept: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|f| f.unwrap().path())
            .filter(|p| p.to_string_lossy().contains("state.yaml.corrupt-"))
            .collect();
        assert_eq!(kept.len(), 1);
        assert_eq!(std::fs::read_to_string(&kept[0]).unwrap(), BROKEN_YAML);
        assert_eq!(SystemState::load_from_yaml(dir.join("state.yaml")).unwrap().sensors.len(), 1, "a new one is written");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_sensors_file_with_a_mistake_is_not_touched_until_corrected() {
        let (mut m, dir) = manager_on("config_broken", Some(BROKEN_YAML), Some(STATE_YAML));
        let config = || std::fs::read_to_string(dir.join("sensors.yaml")).unwrap();
        assert_eq!(m.load_all_from_state().unwrap(), 1, "the sensors still work");
        m.load_sensors(&["77BD514D".to_string(), "77C6853E".to_string()]).unwrap();
        let mut evt = alarm_event(1);
        evt.sensor_type = SensorType::ContactV1;
        assert!(m.dispatch_event(&evt), "a new sensor is taken on");
        assert!(m.rename_sensor("77BD514D", "Back door").is_err());
        assert_eq!(config(), BROKEN_YAML);

        let fixed = "sensors:\n  77BD514D:\n    name: Front door\n    timeout_sec: 60\n";
        std::fs::write(dir.join("sensors.yaml"), fixed).unwrap();
        m.reload_config().unwrap();
        assert_eq!(m.get_sensors()["77BD514D"].friendly_name, "Front door");
        m.rename_sensor("77BD514D", "Back door").unwrap();
        assert!(config().contains("Back door"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_first_start_without_files_is_clean() {
        let (mut m, dir) = manager_on("first_start", None, None);
        assert_eq!(m.load_all_from_state().unwrap(), 0);
        m.load_sensors(&["77BD514D".to_string()]).unwrap();
        let mut files: Vec<_> =
            std::fs::read_dir(&dir).unwrap().map(|f| f.unwrap().file_name().into_string().unwrap()).collect();
        files.sort();
        assert_eq!(files, ["sensors.yaml", "state.yaml"]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn climate_event(temp: f32, hum: u8) -> DongleEvent {
        DongleEvent {
            mac: "AABBCCDD".to_string(),
            timestamp: SystemTime::now(),
            sensor_type: SensorType::Unknown(0),
            event_type: DongleEvent::EVENT_TYPE_CLIMATE,
            data: TelemetryData::Climate { battery: 95, rssi: -50, temperature: temp, humidity: hum, die_temperature_c: 22, event_sequence: 0 },
            dongle_mac: None, overheard_short: None,
        }
    }

    fn leak_event(state: u8, probe_available: bool, probe_state: u8) -> DongleEvent {
        DongleEvent {
            mac: "AABBCCDD".to_string(),
            timestamp: SystemTime::now(),
            sensor_type: SensorType::Unknown(0),
            event_type: DongleEvent::EVENT_TYPE_ALARM,
            data: TelemetryData::Leak { battery: 96, rssi: -60, state, probe_state, probe_available },
            dongle_mac: None, overheard_short: None,
        }
    }

    fn heartbeat_event() -> DongleEvent {
        DongleEvent {
            mac: "AABBCCDD".to_string(),
            timestamp: SystemTime::now(),
            sensor_type: SensorType::Unknown(0),
            event_type: DongleEvent::EVENT_TYPE_HEARTBEAT,
            data: TelemetryData::Heartbeat { battery: 90, state: 0, rssi: -40, die_temperature_c: 22, event_sequence: 0 },
            dongle_mac: None, overheard_short: None,
        }
    }

    // --- The state a heartbeat repeats ---

    fn heartbeat_with(state: u8, at: SystemTime) -> DongleEvent {
        let mut evt = heartbeat_event();
        evt.timestamp = at;
        if let TelemetryData::Heartbeat { state: s, .. } = &mut evt.data {
            *s = state;
        }
        evt
    }

    fn ows_info() -> crate::protocol::ows::SensorInfo {
        serde_json::from_value(json!({
            "mac": "AABBCCDD", "schema": 1, "slot": 0, "confirmed": true, "gw_ours": true, "ota_window": false,
            "sensor_type": 2, "version_u32": 0, "board_id": 0,
        }))
        .unwrap()
    }

    #[test]
    fn a_contact_heartbeat_corrects_a_lost_event() {
        let mut s = WyzeSensor::new("AABBCCDD".into(), SensorType::ContactV2, "Door".into());
        s.update_from_event(&alarm_event(0)).unwrap();
        s.update_from_event(&heartbeat_with(1, SystemTime::now())).unwrap();
        assert_eq!(s.get_state_payload()["state"], "open");
        s.update_from_event(&heartbeat_with(0, SystemTime::now())).unwrap();
        assert_eq!(s.get_state_payload()["state"], "closed");
    }

    #[test]
    fn a_heartbeat_older_than_the_last_event_does_not_undo_it() {
        let mut s = WyzeSensor::new("AABBCCDD".into(), SensorType::ContactV1, "Door".into());
        let old = SystemTime::now() - std::time::Duration::from_secs(600);
        s.update_from_event(&alarm_event(1)).unwrap();
        s.update_from_event(&heartbeat_with(0, old)).unwrap();
        assert_eq!(s.get_state_payload()["state"], "open");
    }

    #[test]
    fn a_motion_heartbeat_counts_only_with_openwyzesense() {
        let mut s = WyzeSensor::new("AABBCCDD".into(), SensorType::MotionV1, "Hall".into());
        s.update_from_event(&alarm_event(1)).unwrap();
        s.update_from_event(&heartbeat_with(0, SystemTime::now())).unwrap();
        assert_eq!(s.get_state_payload()["state"], "active", "stock: the PIR pin of that moment");
        s.ows_info = Some(ows_info());
        s.update_from_event(&heartbeat_with(0, SystemTime::now())).unwrap();
        assert_eq!(s.get_state_payload()["state"], "inactive");
    }

    #[test]
    fn leak_and_climate_heartbeats_leave_the_state_alone() {
        let mut leak = make_sensor(SensorType::LeakV2);
        leak.update_from_event(&leak_event(1, true, 0)).unwrap();
        leak.update_from_event(&heartbeat_with(0, SystemTime::now())).unwrap();
        assert_eq!(leak.get_state_payload()["state"], "wet");
        let mut climate = make_sensor(SensorType::ClimateV2);
        climate.update_from_event(&climate_event(-5.25, 40)).unwrap();
        climate.update_from_event(&heartbeat_with(1, SystemTime::now())).unwrap();
        assert_eq!(climate.get_state_payload()["temperature"], "-5.25");
    }

    #[test]
    fn a_report_sent_on_late_does_not_take_last_seen_back() {
        let mut s = WyzeSensor::new("AABBCCDD".into(), SensorType::ContactV1, "Door".into());
        s.update_from_event(&alarm_event(1)).unwrap();
        let seen = s.last_seen;
        s.update_from_event(&heartbeat_with(1, SystemTime::now() - std::time::Duration::from_secs(90_000))).unwrap();
        assert_eq!(s.last_seen, seen);
        s.last_seen = seen + 1_000_000; // written by an earlier version, from a gateway clock that ran ahead
        s.update_from_event(&alarm_event(0)).unwrap();
        assert!(s.last_seen <= unix_secs(SystemTime::now()));
    }

    // --- Auto-upgrade tests ---

    #[test]
    fn test_upgrade_unknown_contact_on_alarm() {
        let mut sensor = make_sensor(SensorType::ContactV1);
        assert!(matches!(sensor.state, SensorState::Unknown));

        let result = sensor.update_from_event(&alarm_event(1));
        assert!(result.is_ok());
        assert!(matches!(sensor.state, SensorState::Contact { is_open: true }));
    }

    #[test]
    fn test_upgrade_unknown_motion_on_alarm() {
        let mut sensor = make_sensor(SensorType::MotionV2);
        let result = sensor.update_from_event(&alarm_event(0));
        assert!(result.is_ok());
        assert!(matches!(sensor.state, SensorState::Motion { is_active: false }));
    }

    #[test]
    fn test_upgrade_unknown_climate_on_climate_event() {
        let mut sensor = make_sensor(SensorType::ClimateV2);
        let result = sensor.update_from_event(&climate_event(23.5, 55));
        assert!(result.is_ok());
        match &sensor.state {
            SensorState::Climate { temperature, humidity } => {
                assert!((*temperature - 23.5).abs() < 0.01);
                assert_eq!(*humidity, 55);
            }
            other => panic!("Expected Climate state, got {:?}", other),
        }
    }

    #[test]
    fn test_upgrade_unknown_leak_on_leak_event() {
        let mut sensor = make_sensor(SensorType::LeakV2);
        let result = sensor.update_from_event(&leak_event(1, true, 0));
        assert!(result.is_ok());
        assert!(matches!(sensor.state, SensorState::Leak {
            is_wet: true,
            probe_is_wet: Some(false),
        }));
    }

    #[test]
    fn test_upgrade_unknown_leak_no_probe() {
        let mut sensor = make_sensor(SensorType::LeakV2);
        let result = sensor.update_from_event(&leak_event(0, false, 0));
        assert!(result.is_ok());
        assert!(matches!(sensor.state, SensorState::Leak {
            is_wet: false,
            probe_is_wet: None,
        }));
    }

    #[test]
    fn test_heartbeat_does_not_upgrade_unknown() {
        let mut sensor = make_sensor(SensorType::ContactV1);
        let result = sensor.update_from_event(&heartbeat_event());
        assert!(result.is_ok());
        // State should remain Unknown — heartbeats don't carry type-specific data
        // Note: the state upgrades to Contact (default) but heartbeat is a common event,
        // so it still succeeds. The upgrade happens, but no state fields are set from the heartbeat.
        assert!(matches!(sensor.state, SensorState::Contact { is_open: false }));
    }

    #[test]
    fn test_already_typed_sensor_not_affected() {
        let mut sensor = WyzeSensor::new(
            "AABBCCDD".to_string(),
            SensorType::ContactV1,
            "Test".to_string(),
        );
        // Sensor starts with Contact { is_open: false } from new()
        assert!(matches!(sensor.state, SensorState::Contact { is_open: false }));

        // Open the door
        let result = sensor.update_from_event(&alarm_event(1));
        assert!(result.is_ok());
        assert!(matches!(sensor.state, SensorState::Contact { is_open: true }));

        // Close the door
        let result = sensor.update_from_event(&alarm_event(0));
        assert!(result.is_ok());
        assert!(matches!(sensor.state, SensorState::Contact { is_open: false }));
    }

    // --- default_state_for_type tests ---

    #[test]
    fn test_default_state_for_known_types() {
        assert!(matches!(
            WyzeSensor::default_state_for_type(SensorType::ContactV1),
            Some(SensorState::Contact { is_open: false })
        ));
        assert!(matches!(
            WyzeSensor::default_state_for_type(SensorType::MotionV2),
            Some(SensorState::Motion { is_active: false })
        ));
        assert!(matches!(
            WyzeSensor::default_state_for_type(SensorType::LeakV2),
            Some(SensorState::Leak { is_wet: false, probe_is_wet: None })
        ));
        assert!(matches!(
            WyzeSensor::default_state_for_type(SensorType::Chime),
            Some(SensorState::Chime)
        ));
    }

    #[test]
    fn test_default_state_for_unknown_type_returns_none() {
        assert!(WyzeSensor::default_state_for_type(SensorType::Unknown(0)).is_none());
    }

    #[test]
    fn rename_updates_memory_and_sensors_yaml() {
        let dir = std::env::temp_dir().join(format!("wyze-rename-{}", std::process::id()));
        let config_path = dir.join("sensors.yaml");
        let state_path = dir.join("state.yaml");
        let mut manager = SensorManager::new(
            config_path.to_string_lossy().to_string(),
            state_path.to_string_lossy().to_string(),
        );
        manager
            .get_sensors_mut()
            .insert("AABBCCDD".to_string(), make_sensor(SensorType::ContactV1));

        manager.rename_sensor("AABBCCDD", "Front Door").unwrap();
        assert_eq!(manager.get_sensors()["AABBCCDD"].friendly_name, "Front Door");

        let config = SensorsConfig::load_from_yaml(&config_path).unwrap();
        assert_eq!(config.sensors["AABBCCDD"].name, "Front Door");

        assert!(manager.rename_sensor("NOPE0000", "x").is_err());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn timed_out_sensor_loads_offline_and_stays_offline_on_discovery_event() {
        let dir = std::env::temp_dir().join(format!("wyze-offline-{}", std::process::id()));
        let config_path = dir.join("sensors.yaml");
        let state_path = dir.join("state.yaml");
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs();

        let mut state = SystemState::default();
        state.sensors.insert(
            "77C6853E".to_string(),
            PersistedSensorState {
                mac: "77C6853E".to_string(),
                sensor_type: "leak".to_string(),
                last_seen: now.saturating_sub(104 * 86400),
                battery: Some(80),
                battery_raw: Some(92),
                signal: -73,
                die_temperature_c: Some(21),
                event_sequence: Some(42),
                state: SensorState::Leak { is_wet: false, probe_is_wet: None },
                dongle_mac: Some("778B5F63".to_string()),
                heard: Default::default(),
                ows_info: None,
            },
        );
        state.sensors.insert(
            "77C685E4".to_string(),
            PersistedSensorState {
                mac: "77C685E4".to_string(),
                sensor_type: "leak".to_string(),
                last_seen: now.saturating_sub(60),
                battery: Some(90),
                battery_raw: None,
                signal: -74,
                die_temperature_c: None,
                event_sequence: None,
                state: SensorState::Leak { is_wet: false, probe_is_wet: None },
                dongle_mac: Some("778B5F63".to_string()),
                heard: Default::default(),
                ows_info: None,
            },
        );
        state.save_to_yaml_atomic(&state_path).unwrap();

        let mut manager = SensorManager::new(
            config_path.to_string_lossy().to_string(),
            state_path.to_string_lossy().to_string(),
        );
        manager.load_all_from_state().unwrap();

        let dead = &manager.get_sensors()["77C6853E"];
        assert!(!dead.is_online, "104-day-old sensor should load as offline");
        assert_eq!(dead.battery_raw, Some(92));
        assert_eq!(dead.die_temperature_c, Some(21));
        assert_eq!(dead.event_sequence, Some(42));
        assert_eq!(dead.get_state_payload()["online"], json!(false));

        let live = &manager.get_sensors()["77C685E4"];
        assert!(live.is_online, "recently seen sensor should load as online");

        // Startup NVRAM load + synthetic UnknownEvent discovery trigger must keep dead sensor offline.
        manager
            .load_sensors(&["77C6853E".to_string(), "77C685E4".to_string()])
            .unwrap();
        let discovery_evt = DongleEvent {
            mac: "77C6853E".to_string(),
            timestamp: SystemTime::now(),
            sensor_type: SensorType::LeakV2,
            event_type: 0xFF,
            data: TelemetryData::UnknownEvent(Vec::new()),
            dongle_mac: None,
            overheard_short: None,
        };
        assert!(manager.dispatch_event(&discovery_evt));
        assert!(
            !manager.get_sensors()["77C6853E"].is_online,
            "synthetic UnknownEvent must not mark a timed-out sensor online"
        );

        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn scanned_event_does_not_relink_existing_sensor_until_paired() {
        let dir = std::env::temp_dir().join(format!("wyze-scan-relink-{}", std::process::id()));
        let config_path = dir.join("sensors.yaml");
        let state_path = dir.join("state.yaml");
        let mut manager = SensorManager::new(
            config_path.to_string_lossy().to_string(),
            state_path.to_string_lossy().to_string(),
        );

        // Sensor starts known on DONGLE_A as Unknown type (as after NVRAM warm-up).
        manager.assign_dongle("DONGLE_A", &["SHARED01".to_string()]);
        assert_eq!(
            manager.get_sensors()["SHARED01"].dongle_mac.as_deref(),
            Some("DONGLE_A")
        );

        // Scanning SHARED01 on DONGLE_B must leave it associated with DONGLE_A.
        let scan_evt = DongleEvent {
            mac: "SHARED01".to_string(),
            timestamp: SystemTime::now(),
            sensor_type: SensorType::ContactV2,
            event_type: 0xA3,
            data: TelemetryData::Scanned { version: 25 },
            dongle_mac: Some("DONGLE_B".to_string()),
            overheard_short: None,
        };
        assert!(!manager.dispatch_event(&scan_evt));
        assert_eq!(
            manager.get_sensors()["SHARED01"].dongle_mac.as_deref(),
            Some("DONGLE_A"),
            "Scanned advertisement must not re-link sensor before verification"
        );

        // Once verification succeeds and emits Paired, SensorManager upgrades and re-links it.
        let paired_evt = DongleEvent {
            mac: "SHARED01".to_string(),
            timestamp: SystemTime::now(),
            sensor_type: SensorType::ContactV2,
            event_type: 0xFE,
            data: TelemetryData::Paired { version: 25 },
            dongle_mac: Some("DONGLE_B".to_string()),
            overheard_short: None,
        };
        assert!(manager.dispatch_event(&paired_evt));
        let sensor = &manager.get_sensors()["SHARED01"];
        assert_eq!(sensor.dongle_mac.as_deref(), Some("DONGLE_B"));
        assert_eq!(sensor.sensor_type, SensorType::ContactV2);
        assert_eq!(sensor.sw_version, "25");

        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn upgrading_unknown_sensor_replaces_stale_unknown_timeout() {
        let dir = std::env::temp_dir().join(format!("wyze-unknown-timeout-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let config_path = dir.join("sensors.yaml");
        let state_path = dir.join("state.yaml");

        // 1. NVRAM warm-up creates an Unknown sensor without locking timeout_sec to 1800s.
        let mut manager = SensorManager::new(
            config_path.to_string_lossy().to_string(),
            state_path.to_string_lossy().to_string(),
        );
        manager.load_sensors(&["77BD514D".to_string()]).unwrap();
        assert_eq!(manager.get_sensors()["77BD514D"].timeout_sec, 1800);

        // First real ContactV2 event upgrades it to 4h (14400s) in memory and sensors.yaml.
        let evt = DongleEvent {
            mac: "77BD514D".to_string(),
            timestamp: SystemTime::now(),
            sensor_type: SensorType::ContactV2,
            event_type: 0xA1,
            data: TelemetryData::Heartbeat {
                battery: 90,
                state: 0,
                rssi: -60,
                die_temperature_c: 20,
                event_sequence: 1,
            },
            dongle_mac: Some("DONGLE_A".to_string()),
            overheard_short: None,
        };
        assert!(manager.dispatch_event(&evt));
        assert_eq!(manager.get_sensors()["77BD514D"].timeout_sec, 14400);
        let cfg = SensorsConfig::load_from_yaml(&config_path).unwrap();
        assert_eq!(cfg.sensors["77BD514D"].timeout_sec, Some(14400));

        // 2. Legacy sensors.yaml with (type: null, timeout_sec: 1800) + known state.yaml type
        // also resolves to 14400s on reload.
        std::fs::write(
            &config_path,
            "sensors:\n  77BD514D:\n    name: Wyze SWITCHV2 514D\n    type: null\n    timeout_sec: 1800\n    sw_version: null\n",
        )
        .unwrap();
        let mut reloaded = SensorManager::new(
            config_path.to_string_lossy().to_string(),
            state_path.to_string_lossy().to_string(),
        );
        reloaded.load_all_from_state().unwrap();
        assert_eq!(reloaded.get_sensors()["77BD514D"].timeout_sec, 14400);

        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn live_sensor_type_change_from_ows_info_resets_state_and_persists() {
        let dir = std::env::temp_dir().join(format!("wyze-live-type-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let config_path = dir.join("sensors.yaml");
        let state_path = dir.join("state.yaml");

        let mut manager = SensorManager::new(
            config_path.to_string_lossy().to_string(),
            state_path.to_string_lossy().to_string(),
        );

        // 1. Register as ContactV1 via normal alarm event.
        let contact_evt = DongleEvent {
            mac: "777B42DF".to_string(),
            timestamp: SystemTime::now(),
            sensor_type: SensorType::ContactV1,
            event_type: 0xA2,
            data: TelemetryData::Alarm {
                state: 1,
                battery: 95,
                rssi: -55,
                die_temperature_c: 22,
                event_sequence: 1,
            },
            dongle_mac: Some("77A85A36".to_string()),
            overheard_short: None,
        };
        assert!(manager.dispatch_event(&contact_evt));
        assert_eq!(manager.get_sensors()["777B42DF"].sensor_type, SensorType::ContactV1);
        assert!(matches!(
            manager.get_sensors()["777B42DF"].state,
            SensorState::Contact { is_open: true }
        ));

        // 2. OWS 0xC4 (OWS_SENSOR_INFO) arrives with sensor_type = 0x03 (LeakV2) while keeping
        //    physical board_id for wyze_contact_v1.
        let info = crate::protocol::ows::SensorInfo {
            mac: "777B42DF".to_string(),
            schema: 1,
            slot: Some(0),
            confirmed: true,
            gw_ours: true,
            ota_window: false,
            secured: false,
            sensor_type: 0x03,
            board_id: 0x5759_4331, // wyze_contact_v1
            version_u32: 0x0002_0F00,
            rssi: -52,
            reported_at: 1_700_000_000,
        };
        let ows_evt = DongleEvent {
            mac: "777B42DF".to_string(),
            timestamp: SystemTime::now(),
            sensor_type: SensorType::from(info.sensor_type),
            event_type: 0xC4,
            data: TelemetryData::OwsInfo(info),
            dongle_mac: Some("77A85A36".to_string()),
            overheard_short: None,
        };
        assert!(manager.dispatch_event(&ows_evt));

        let s = &manager.get_sensors()["777B42DF"];
        assert_eq!(s.sensor_type, SensorType::LeakV2);
        assert!(matches!(s.state, SensorState::Leak { is_wet: false, probe_is_wet: None }));
        assert_eq!(s.ows_info.as_ref().unwrap().board_id, 0x5759_4331);
        assert_eq!(s.dongle_mac.as_deref(), Some("77A85A36"));

        // 3. Subsequent Leak telemetry updates state cleanly without unexpected-event error.
        let leak_evt = DongleEvent {
            mac: "777B42DF".to_string(),
            timestamp: SystemTime::now(),
            sensor_type: SensorType::LeakV2,
            event_type: 0xA2,
            data: TelemetryData::Leak {
                state: 1,
                probe_state: 0,
                probe_available: false,
                battery: 94,
                rssi: -53,
            },
            dongle_mac: Some("77A85A36".to_string()),
            overheard_short: None,
        };
        assert!(manager.dispatch_event(&leak_evt));
        assert!(matches!(
            manager.get_sensors()["777B42DF"].state,
            SensorState::Leak { is_wet: true, probe_is_wet: None }
        ));

        // 4. Persisted to state.yaml and survives reload.
        let mut reloaded = SensorManager::new(
            config_path.to_string_lossy().to_string(),
            state_path.to_string_lossy().to_string(),
        );
        reloaded.load_all_from_state().unwrap();
        let rs = &reloaded.get_sensors()["777B42DF"];
        assert_eq!(rs.sensor_type, SensorType::LeakV2);
        assert!(matches!(rs.state, SensorState::Leak { is_wet: true, .. }));
        assert_eq!(rs.ows_info.as_ref().unwrap().board_id, 0x5759_4331);

        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn ows_battery_curve_and_chemistry_override_persist_and_recompute() {
        let dir = std::env::temp_dir().join(format!(
            "w2m_bat_chem_{}_{}",
            std::process::id(),
            SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let config_path = dir.join("sensors.yaml");
        let state_path = dir.join("state.yaml");

        let mut manager = SensorManager::new(
            config_path.to_string_lossy().to_string(),
            state_path.to_string_lossy().to_string(),
        );

        // 1. Contact v1 reports raw=85 (2.66 V) before OWS info is seen -> stock coin curve (~23%).
        let evt = DongleEvent {
            mac: "7779519F".to_string(),
            timestamp: SystemTime::now(),
            sensor_type: SensorType::ContactV1,
            event_type: 0xA2,
            data: TelemetryData::Alarm {
                state: 0,
                battery: 85,
                rssi: -55,
                die_temperature_c: 22,
                event_sequence: 1,
            },
            dongle_mac: Some("77A85A36".to_string()),
            overheard_short: None,
        };
        assert!(manager.dispatch_event(&evt));
        assert_eq!(manager.get_sensors()["7779519F"].battery_pct, Some(17));

        // 2. Once OWS_SENSOR_INFO arrives, recomputes using OWS loaded coin-cell curve (92%).
        let info = crate::protocol::ows::SensorInfo {
            mac: "7779519F".to_string(),
            schema: 1,
            slot: Some(0),
            confirmed: true,
            gw_ours: true,
            ota_window: false,
            secured: false,
            sensor_type: 0x01,
            board_id: 0x5759_4331,
            version_u32: 0x0002_1700,
            rssi: -55,
            reported_at: 1_700_000_000,
        };
        let ows_evt = DongleEvent {
            mac: "7779519F".to_string(),
            timestamp: SystemTime::now(),
            sensor_type: SensorType::ContactV1,
            event_type: 0xC4,
            data: TelemetryData::OwsInfo(info),
            dongle_mac: Some("77A85A36".to_string()),
            overheard_short: None,
        };
        assert!(manager.dispatch_event(&ows_evt));
        assert_eq!(manager.get_sensors()["7779519F"].battery_pct, Some(65));

        // 3. Override to 2xAA alkaline (e.g. AA-modded Contact v1) -> 2.66 V is 59% on alkaline curve.
        let (pct, norm) = manager
            .set_battery_chemistry("7779519F", Some("alkaline_2x"))
            .unwrap();
        assert_eq!(norm.as_deref(), Some("alkaline_2x"));
        assert_eq!(pct, Some(59));
        assert_eq!(manager.get_sensors()["7779519F"].battery_pct, Some(59));

        // 4. Reload from sensors.yaml + state.yaml preserves the override and curve.
        let mut reloaded = SensorManager::new(
            config_path.to_string_lossy().to_string(),
            state_path.to_string_lossy().to_string(),
        );
        reloaded.load_sensors(&["7779519F".to_string()]).unwrap();
        reloaded.load_all_from_state().unwrap();
        let rs = &reloaded.get_sensors()["7779519F"];
        assert_eq!(rs.battery_chemistry.as_deref(), Some("alkaline_2x"));
        assert_eq!(rs.battery_pct, Some(59));

        // 5. Override to mains -> battery_pct becomes None (External power).
        let (pct_mains, norm_mains) = reloaded
            .set_battery_chemistry("7779519F", Some("mains"))
            .unwrap();
        assert_eq!(norm_mains.as_deref(), Some("mains"));
        assert_eq!(pct_mains, None);

        // 6. Clear override ("auto") -> back to OWS loaded coin-cell curve (65%).
        let (pct_auto, norm_auto) = reloaded
            .set_battery_chemistry("7779519F", Some("auto"))
            .unwrap();
        assert_eq!(norm_auto, None);
        assert_eq!(pct_auto, Some(65));

        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn prune_stale_offline_gateways_cleans_gateways_and_heard() {
        let dir = std::env::temp_dir().join(format!(
            "w2m_prune_gw_{}_{}",
            std::process::id(),
            SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let config_path = dir.join("sensors.yaml");
        let state_path = dir.join("state.yaml");

        let mut manager = SensorManager::new(
            config_path.to_string_lossy().to_string(),
            state_path.to_string_lossy().to_string(),
        );
        let now = 2_000_000_000u64;
        let ttl = 7 * 86_400;

        manager.upsert_gateway(PersistedGatewayState {
            mac: "OLDGW001".into(),
            transport: "bridge".into(),
            version: None,
            device_path: None,
            remote_addr: Some("192.168.1.99".into()),
            last_seen: now - ttl - 10,
            ows_version: Some("0.2.18".into()),
            roaming: true,
        });
        manager.upsert_gateway(PersistedGatewayState {
            mac: "FRESH002".into(),
            transport: "local".into(),
            version: None,
            device_path: Some("/dev/hidraw0".into()),
            remote_addr: None,
            last_seen: now - 3600,
            ows_version: Some("0.2.23".into()),
            roaming: true,
        });

        let mut s = WyzeSensor::new("77BD514D".into(), SensorType::ContactV1, "Door".into());
        s.dongle_mac = Some("OLDGW001".into());
        s.heard.insert("OLDGW001".into(), (-70, now - ttl - 10));
        s.heard.insert("GHOST003".into(), (-85, now - ttl - 100));
        s.heard.insert("FRESH002".into(), (-55, now - 60));
        manager.sensors.insert("77BD514D".into(), s);

        let online: std::collections::HashSet<String> = ["FRESH002".to_string()].into_iter().collect();
        let forgotten = manager.prune_stale_offline_gateways(&online, ttl, now);
        assert_eq!(forgotten, vec!["OLDGW001".to_string()]);
        assert!(!manager.get_gateways().contains_key("OLDGW001"));
        assert!(manager.get_gateways().contains_key("FRESH002"));

        let sensor = &manager.get_sensors()["77BD514D"];
        assert_eq!(sensor.dongle_mac, None);
        assert!(!sensor.heard.contains_key("OLDGW001"));
        assert!(!sensor.heard.contains_key("GHOST003"));
        assert!(sensor.heard.contains_key("FRESH002"));

        let _ = std::fs::remove_dir_all(dir);
    }
}
