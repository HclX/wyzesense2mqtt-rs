use std::time::{SystemTime, Duration};

use crate::protocol::keypad::KeypadEvent;

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum SensorType {
    ContactV1,
    MotionV1,
    LeakV2,
    Keypad,
    ClimateV2,
    Chime,
    ContactV2,
    MotionV2,
    Unknown(u8),
}

impl From<u8> for SensorType {
    fn from(val: u8) -> Self {
        match val {
            0x01 => SensorType::ContactV1,
            0x02 => SensorType::MotionV1,
            0x03 => SensorType::LeakV2,
            0x05 => SensorType::Keypad,
            0x07 => SensorType::ClimateV2,
            0x0C => SensorType::Chime,
            0x0E => SensorType::ContactV2,
            0x0F => SensorType::MotionV2,
            other => SensorType::Unknown(other),
        }
    }
}

impl SensorType {
    pub fn to_u8(&self) -> u8 {
        match self {
            SensorType::ContactV1 => 0x01,
            SensorType::MotionV1 => 0x02,
            SensorType::LeakV2 => 0x03,
            SensorType::Keypad => 0x05,
            SensorType::ClimateV2 => 0x07,
            SensorType::Chime => 0x0C,
            SensorType::ContactV2 => 0x0E,
            SensorType::MotionV2 => 0x0F,
            SensorType::Unknown(val) => *val,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            SensorType::ContactV1 => "switch",
            SensorType::ContactV2 => "switchv2",
            SensorType::MotionV1 => "motion",
            SensorType::MotionV2 => "motionv2",
            SensorType::LeakV2 => "leak",
            SensorType::Keypad => "keypad",
            SensorType::ClimateV2 => "climate",
            SensorType::Chime => "chime",
            SensorType::Unknown(_) => "unknown",
        }
    }

    pub fn model_str(&self) -> &'static str {
        match self {
            SensorType::ContactV1 => "Contact Sensor V1",
            SensorType::ContactV2 => "Contact Sensor V2",
            SensorType::MotionV1 => "Motion Sensor V1",
            SensorType::MotionV2 => "Motion Sensor V2",
            SensorType::LeakV2 => "Leak Sensor V2",
            SensorType::Keypad => "Keypad",
            SensorType::ClimateV2 => "Climate Sensor V2",
            SensorType::Chime => "Chime/Alarm V1",
            SensorType::Unknown(_) => "Unknown Sensor",
        }
    }
}

impl std::str::FromStr for SensorType {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "switch" | "contact" | "ContactV1" => Ok(SensorType::ContactV1),
            "switchv2" | "contactv2" | "ContactV2" => Ok(SensorType::ContactV2),
            "motion" | "MotionV1" => Ok(SensorType::MotionV1),
            "motionv2" | "MotionV2" => Ok(SensorType::MotionV2),
            "leak" | "LeakV2" => Ok(SensorType::LeakV2),
            "keypad" | "Keypad" => Ok(SensorType::Keypad),
            "climate" | "ClimateV2" => Ok(SensorType::ClimateV2),
            "chime" | "Chime" => Ok(SensorType::Chime),
            "unknown" => Ok(SensorType::Unknown(0)),
            other => Err(format!("Unknown sensor type string: {}", other)),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum TelemetryData {
    Heartbeat {
        battery: u8,
        /// The state byte: contact sensors send whether they are open, OpenWyzeSense
        /// motion sensors whether they are active. Stock motion sensors send the PIR
        /// pin as it is at that moment, leak sensors whether a probe is plugged in.
        state: u8,
        /// RSSI in negative dBm. Dongle-appended — NOT part of the sensor's
        /// transmitted RF payload; measured by the dongle during reception.
        rssi: i8,
        /// On-chip die temperature in °C, read from AON_BATMON:TEMP with
        /// battery-voltage compensation (§6.4). NOT ambient temperature;
        /// typically a few degrees warmer than ambient.
        die_temperature_c: i8,
        /// Monotonic event sequence counter (16-bit BE). Increments by 1 per
        /// state-transition event, NOT per reboot (§6.6 correction #3).
        event_sequence: u16,
    },
    Alarm {
        battery: u8,
        rssi: i8,
        state: u8,
        /// On-chip die temperature in °C (same source as Heartbeat).
        die_temperature_c: i8,
        /// Monotonic event sequence counter.
        event_sequence: u16,
    },
    /// Alarm ring buffer history: 12 bytes, each representing the count of
    /// alarm events in a time slot. Only sent by Motion V1 sensors (§6.1, 0xAB).
    AlarmData {
        rssi: i8,
        ring_buffer: [u8; 12],
    },
    Climate {
        battery: u8,
        rssi: i8,
        temperature: f32,
        humidity: u8,
        /// On-chip die temperature in °C (same source as Heartbeat/Alarm).
        die_temperature_c: i8,
        /// Monotonic event sequence counter (16-bit BE).
        event_sequence: u16,
    },
    Leak {
        battery: u8,
        rssi: i8,
        state: u8,
        probe_state: u8,
        probe_available: bool,
    },
    Keypad {
        event: KeypadEvent,
        rssi: i8,
        /// Raw battery byte, 0–155 scale (NOT the AON_BATMON encoding; pack
        /// voltage ≈ raw / 32.0, pct = raw × 100 / 155, see `battery.rs`).
        battery: u8,
        /// Per-keypad counter, +1 per event.
        sequence: u8,
    },
    UnknownEvent(Vec<u8>),
    Scanned { version: u8 },
    /// Synthetic event emitted by the engine after a sensor has been successfully
    /// paired and committed to NVRAM. Triggers auto-discovery in SensorManager.
    Paired { version: u8 },
    /// OpenWyzeSense sensor identity/version report (`0x53F1` sub `0x24`).
    OwsInfo(crate::protocol::ows::SensorInfo),
    /// OpenWyzeSense sensor debug uplink (`0x53F1` sub `0x26`, e.g. `OWS_BAT_DEBUG=1`).
    OwsDebug(crate::protocol::ows::SensorDebug),
    /// OpenWyzeSense generic sensor command response (`0x53F1` sub `0x29`, `APP_OWS_CMD_ACK` `0xC7`).
    OwsCmdRsp(crate::protocol::ows::SensorCmdRsp),
    /// OpenWyzeSense gateway boot/reset notification (`0x53F1` sub `0x27`).
    GwBoot { reset_source: u8, radio_ok: bool },
    /// Overheard secured OpenWyzeSense sensor frame (`0x53F1` sub `0x21`).
    ///
    /// Explicit exception to the MAC-only host-protocol rule: the sensor's MAC is
    /// sealed inside the owner-session `SL_FRAME`, so the overhearing gateway can
    /// only report its 16-bit short address (`DongleEvent::overheard_short`) and
    /// measured RSSI. Resolved to a MAC and consumed exclusively by `Roaming`
    /// (never emitted to `SensorManager` or MQTT).
    OverheardSealed {
        rssi: i8,
        /// Grouping key for `OwnerMissing` / `NotAcked` copy-tracking in `Roaming`:
        /// `SL_FRAME` session counter (`ctr_be32`) or `SL_HELLO` `snonce`.
        report_id: Option<u64>,
    },
    Offline,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DongleEvent {
    pub mac: String,
    pub timestamp: SystemTime,
    pub sensor_type: SensorType,
    pub event_type: u8,
    pub data: TelemetryData,
    /// Which dongle generated this event (set by the engine's reader loop).
    /// Used to associate newly discovered sensors with the correct dongle.
    pub dongle_mac: Option<String>,
    /// Set when the report was not the reporting gateway's own but one it
    /// overheard (OpenWyzeSense roaming, `0x53F1` sub `0x20`): the sensor's
    /// short address, which names it when the report carries a zero MAC.
    pub overheard_short: Option<u16>,
}

/// A gateway clock before this (2020-01-01) was never set.
const CLOCK_SET_MS: u64 = 1_577_836_800_000;
/// How far a gateway clock may run ahead of ours.
const CLOCK_AHEAD: Duration = Duration::from_secs(300);

/// When a report came in, by the gateway's clock; `now` if that clock is not
/// set yet (it starts at 1970) or runs ahead of ours.
fn report_time(gateway_ms: u64, now: SystemTime) -> SystemTime {
    if gateway_ms < CLOCK_SET_MS {
        return now;
    }
    match SystemTime::UNIX_EPOCH.checked_add(Duration::from_millis(gateway_ms)) {
        Some(t) if t <= now + CLOCK_AHEAD => t.min(now),
        _ => now,
    }
}

impl DongleEvent {
    pub const EVENT_TYPE_HEARTBEAT: u8 = 0xA1;
    pub const EVENT_TYPE_ALARM: u8 = 0xA2;
    /// 0xAB: Alarm ring buffer history — 12 slots of per-interval event counts.
    /// Only observed from Motion V1 sensors.
    pub const EVENT_TYPE_ALARM_DATA: u8 = 0xAB;
    pub const EVENT_TYPE_CLIMATE: u8 = 0xE8;
    pub const EVENT_TYPE_LEAK: u8 = 0xEA;
    // Documented in firmware RE (§5.10) but rare/unobserved in live captures.
    pub const EVENT_TYPE_EXTENDED_DATA: u8 = 0xD1;
    pub const EVENT_TYPE_EXTENDED_EVENT: u8 = 0xE1;
    pub const EVENT_TYPE_EXTENDED_STATUS: u8 = 0xE3;
    pub const EVENT_TYPE_OWS_INFO: u8 = 0xC4;
    pub const EVENT_TYPE_OWS_DEBUG: u8 = 0xC5;
    pub const EVENT_TYPE_OWS_CMD_ACK: u8 = 0xC7;

    /// Parses a scan event from the payload of a NOTIFY_SENSOR_SCAN (0x5320) packet.
    pub fn parse_scan(payload: &[u8]) -> Result<Self, &'static str> {
        if payload.len() < 11 {
            return Err("Scan payload too short (need 11 bytes: event_type + mac[8] + type + version)");
        }
        let event_type = payload[0]; // 0xA3
        let mac_bytes = &payload[1..9];
        let sensor_type_val = payload[9];
        let version = payload[10];

        let mac = String::from_utf8(mac_bytes.to_vec())
            .map_err(|_| "Invalid MAC characters (non-UTF8)")?;
        let sensor_type = SensorType::from(sensor_type_val);

        Ok(DongleEvent {
            mac,
            timestamp: SystemTime::now(),
            sensor_type,
            event_type,
            data: TelemetryData::Scanned { version },
            dongle_mac: None, overheard_short: None,
        })
    }

    /// Parses a telemetry event from the payload of a NOTIFY_SENSOR_ALARM (0x5319) packet.
    pub fn parse_alarm1(payload: &[u8]) -> Result<Self, &'static str> {
        if payload.len() < 18 {
            return Err("Alarm1 payload too short for header");
        }

        let timestamp_ms = u64::from_be_bytes(payload[0..8].try_into().unwrap());
        let event_type = payload[8];
        let mac_bytes = &payload[9..17];
        let sensor_type_val = payload[17];

        let mac = String::from_utf8(mac_bytes.to_vec())
            .map_err(|_| "Invalid MAC characters (non-UTF8)")?;
        let sensor_type = SensorType::from(sensor_type_val);
        let timestamp = report_time(timestamp_ms, SystemTime::now());
        let remaining = &payload[18..];

        // Common `remaining` byte layout pattern shared by 0xA1, 0xA2, and 0xE8:
        //
        //   Prefix (2 bytes):
        //     [0] = die temperature °C  (AON_BATMON:TEMP, battery-compensated, §6.4)
        //     [1] = battery raw byte    (AON_BATMON:BAT >> 3, voltage ≈ byte/32.0)
        //
        //   Middle (event-type-specific):
        //     [2..3]  = flags/marker    (varies per type; 0xA1/0xA2: flags + 0x01, 0xE8: 0x00 + 0x03)
        //     [4..N-3] = type-specific  (0xA1: state, 0xA2: state, 0xE8: temp_hi + temp_lo + humidity)
        //
        //   Suffix (3 bytes, always at the tail):
        //     [N-3..N-1] = event sequence counter (16-bit BE, monotonic +1 per event, §6.6)
        //     [N-1]      = RSSI (dongle-appended, negate for dBm; NOT sensor-transmitted)
        //
        // 0xAB (AlarmData) and 0xEA (Leak) do NOT follow this pattern.
        let data = match event_type {
            Self::EVENT_TYPE_HEARTBEAT => {
                // 0xA1 Status Report — AES-encrypted, 32B (2 blocks)
                // remaining layout (after timestamp + event_type + MAC + sensor_type):
                //   [0] = die temperature °C (AON_BATMON:TEMP, battery-compensated)
                //   [1] = battery voltage (AON_BATMON:BAT >> 3, voltage ≈ byte/32.0)
                //   [2] = config flags (typically 0x00)
                //   [3] = marker (constant 0x01)
                //   [4] = state, by sensor type (see TelemetryData::Heartbeat)
                //   [5..7] = event sequence counter (16-bit BE, monotonic +1 per event)
                //   [7] = RSSI (dongle-appended, negate for dBm)
                if remaining.len() < 8 {
                    return Err("Heartbeat payload too short");
                }
                let die_temperature_c = remaining[0] as i8;
                let battery = remaining[1];
                let state = remaining[4];
                let event_sequence = u16::from_be_bytes([remaining[5], remaining[6]]);
                let rssi = (remaining[7] as i8).saturating_neg();
                TelemetryData::Heartbeat { battery, state, rssi, die_temperature_c, event_sequence }
            }
            Self::EVENT_TYPE_ALARM => {
                // 0xA2 Registration — AES-encrypted, 32B (2 blocks)
                // Same byte layout as 0xA1; byte[4] = sensor state (0=inactive, 1=active)
                if remaining.len() < 8 {
                    return Err("Alarm payload too short");
                }
                let die_temperature_c = remaining[0] as i8;
                let battery = remaining[1];
                let state = remaining[4];
                let event_sequence = u16::from_be_bytes([remaining[5], remaining[6]]);
                let rssi = (remaining[7] as i8).saturating_neg();
                TelemetryData::Alarm { battery, rssi, state, die_temperature_c, event_sequence }
            }
            Self::EVENT_TYPE_ALARM_DATA => {
                // 0xAB Alarm Data — AES-encrypted, 32B (2 blocks)
                // Contains a 12-byte ring buffer of per-slot alarm event counts.
                // remaining layout:
                //   [0..12] = ring buffer (12 bytes, each = event count per time slot)
                //   [12..14] = flag bytes (typically 0x01, 0x01)
                //   RSSI: last byte if present (dongle-appended)
                if remaining.len() < 12 {
                    return Err("AlarmData payload too short");
                }
                let mut ring_buffer = [0u8; 12];
                ring_buffer.copy_from_slice(&remaining[0..12]);
                let rssi = if remaining.len() > 12 {
                    (remaining[remaining.len() - 1] as i8).saturating_neg()
                } else {
                    0
                };
                TelemetryData::AlarmData { rssi, ring_buffer }
            }
            Self::EVENT_TYPE_CLIMATE => {
                // 0xE8 Climate Data — dongle-synthesized from Climate V2 sensor
                if remaining.len() < 10 {
                    return Err("Climate payload too short");
                }
                let die_temperature_c = remaining[0] as i8;
                let battery = remaining[1];
                let temp_hi = remaining[4] as i8;
                // Hundredths, with the sign of the temperature: -5.25 is -5, -25
                let temp_lo = remaining[5] as i8;
                let humidity = remaining[6];
                let event_sequence = u16::from_be_bytes([remaining[7], remaining[8]]);
                // RSSI is the last byte, dongle-appended
                let rssi = (remaining[9] as i8).saturating_neg();
                let temperature = (temp_hi as f32) + ((temp_lo as f32) / 100.0);
                TelemetryData::Climate {
                    battery,
                    rssi,
                    temperature,
                    humidity,
                    die_temperature_c,
                    event_sequence,
                }
            }
            Self::EVENT_TYPE_EXTENDED_DATA | Self::EVENT_TYPE_EXTENDED_EVENT
            | Self::EVENT_TYPE_EXTENDED_STATUS => {
                // Documented in firmware RE (§5.10) but rare/unobserved in live captures.
                // Log at debug level and treat as unknown for now.
                tracing::debug!(
                    "Received known-but-unimplemented event type 0x{:02X} from {} ({} bytes)",
                    event_type, mac, remaining.len()
                );
                TelemetryData::UnknownEvent(remaining.to_vec())
            }
            _ => TelemetryData::UnknownEvent(remaining.to_vec()),
        };

        Ok(DongleEvent {
            mac,
            timestamp,
            sensor_type,
            event_type,
            data,
            dongle_mac: None, overheard_short: None,
        })
    }

    /// Parses a telemetry event from the payload of a NOTIFY_SENSOR_ALARM2 (0x5355) packet.
    pub fn parse_alarm2(payload: &[u8]) -> Result<Self, &'static str> {
        if payload.len() < 10 {
            return Err("Alarm2 payload too short for header");
        }

        let event_type = payload[0];
        let mac_bytes = &payload[1..9];
        let sensor_type_val = payload[9];

        let mac = String::from_utf8(mac_bytes.to_vec())
            .map_err(|_| "Invalid MAC characters (non-UTF8)")?;
        let sensor_type = SensorType::from(sensor_type_val);
        let timestamp = SystemTime::now();
        let remaining = &payload[10..];

        // Keypads share event type 0xEA with the leak sensor, so dispatch on
        // sensor type first. See `protocol::keypad` for the layout.
        if sensor_type == SensorType::Keypad {
            let len = *remaining.first().ok_or("Keypad payload too short")? as usize;
            // remaining[0] = len, [1..=3] header ([2] = battery, 0–155 scale),
            // [4] subtype, [5..len-1] data, [len-1] per-keypad constant,
            // [len] sequence, [len+1] signal
            if len < 6 || remaining.len() < len + 2 {
                return Err("Keypad payload too short");
            }
            let subtype = remaining[4];
            let data = &remaining[5..len - 1];
            let battery = remaining[2];
            let sequence = remaining[len];
            let rssi = (remaining[len + 1] as i8).saturating_neg();
            return Ok(DongleEvent {
                mac,
                timestamp,
                sensor_type,
                event_type,
                data: TelemetryData::Keypad { event: KeypadEvent::parse(subtype, data), rssi, battery, sequence },
                dongle_mac: None,
                overheard_short: None,
            });
        }

        let data = match event_type {
            Self::EVENT_TYPE_LEAK => {
                if remaining.len() < 11 {
                    return Err("Leak payload too short");
                }
                let battery = remaining[2];
                let state = remaining[5];
                let probe_state = remaining[6];
                let probe_available = remaining[7] == 1;
                let rssi = (remaining[10] as i8).saturating_neg();
                TelemetryData::Leak {
                    battery,
                    rssi,
                    state,
                    probe_state,
                    probe_available,
                }
            }
            _ => TelemetryData::UnknownEvent(remaining.to_vec()),
        };

        Ok(DongleEvent {
            mac,
            timestamp,
            sensor_type,
            event_type,
            data,
            dongle_mac: None, overheard_short: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_scan_extracts_version() {
        // Payload: event_type=0xA3, MAC="ABCD1234", type=ContactV1(0x01), version=23
        let payload = vec![
            0xA3,                               // event_type
            b'A', b'B', b'C', b'D', b'1', b'2', b'3', b'4', // MAC
            0x01,                               // ContactV1
            0x17,                               // version = 23
        ];
        let event = DongleEvent::parse_scan(&payload).unwrap();
        assert_eq!(event.mac, "ABCD1234");
        assert_eq!(event.sensor_type, SensorType::ContactV1);
        assert_eq!(event.event_type, 0xA3);
        assert_eq!(event.data, TelemetryData::Scanned { version: 23 });
    }

    #[test]
    fn test_parse_scan_motion_v2_version() {
        let payload = vec![
            0xA3,
            b'M', b'O', b'T', b'I', b'O', b'N', b'0', b'1',
            0x0F,  // MotionV2
            0x19,  // version = 25
        ];
        let event = DongleEvent::parse_scan(&payload).unwrap();
        assert_eq!(event.mac, "MOTION01");
        assert_eq!(event.sensor_type, SensorType::MotionV2);
        assert_eq!(event.data, TelemetryData::Scanned { version: 25 });
    }

    #[test]
    fn test_parse_scan_rejects_short_payload() {
        // Only 10 bytes — missing the version byte
        let payload = vec![
            0xA3,
            b'A', b'B', b'C', b'D', b'1', b'2', b'3', b'4',
            0x01,
        ];
        let result = DongleEvent::parse_scan(&payload);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("too short"));
    }

    #[test]
    fn test_parse_scan_version_zero() {
        let payload = vec![
            0xA3,
            b'Z', b'E', b'R', b'O', b'V', b'E', b'R', b'S',
            0x07,  // ClimateV2
            0x00,  // version = 0
        ];
        let event = DongleEvent::parse_scan(&payload).unwrap();
        assert_eq!(event.sensor_type, SensorType::ClimateV2);
        assert_eq!(event.data, TelemetryData::Scanned { version: 0 });
    }

    /// The payload of a 0x5319: gateway clock, event type, MAC, sensor type, data.
    fn alarm1(clock_ms: u64, event_type: u8, sensor_type: u8, data: &[u8]) -> Vec<u8> {
        let mut p = clock_ms.to_be_bytes().to_vec();
        p.push(event_type);
        p.extend(b"77C68193");
        p.push(sensor_type);
        p.extend(data);
        p
    }

    #[test]
    fn climate_temperatures_keep_their_sign() {
        for centi in [-1000i16, -525, -199, -50, -1, 0, 50, 2235, 9999] {
            let (hi, lo) = ((centi / 100) as i8, (centi % 100) as i8);
            let p = alarm1(0, 0xE8, 0x07, &[20, 90, 0, 3, hi as u8, lo as u8, 45, 0, 7, 50]);
            match DongleEvent::parse_alarm1(&p).unwrap().data {
                TelemetryData::Climate { temperature, humidity, .. } => {
                    assert!((temperature - centi as f32 / 100.0).abs() < 0.001, "{} read as {}", centi, temperature);
                    assert_eq!(humidity, 45);
                }
                other => panic!("{:?}", other),
            }
        }
    }

    #[test]
    fn heartbeats_carry_the_state_byte() {
        let p = alarm1(0, 0xA1, 0x0E, &[20, 90, 0, 1, 1, 0, 7, 50]);
        assert!(matches!(
            DongleEvent::parse_alarm1(&p).unwrap().data,
            TelemetryData::Heartbeat { state: 1, event_sequence: 7, .. }
        ));
    }

    #[test]
    fn a_gateway_clock_that_is_not_set_or_runs_ahead_is_not_used() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000);
        let ms = 1_800_000_000_000u64;
        assert_eq!(report_time(0, now), now);
        assert_eq!(report_time(3_600_000, now), now, "an hour after 1970: the gateway just started");
        assert_eq!(report_time(ms + 86_400_000, now), now, "a day ahead");
        assert_eq!(report_time(u64::MAX, now), now);
        assert_eq!(report_time(ms + 2_000, now), now, "a little ahead: never later than now");
        assert_eq!(report_time(ms - 7_200_000, now), now - Duration::from_secs(7200), "sent on from a buffer");
    }
}
