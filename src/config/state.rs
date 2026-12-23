use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;
use std::fs::{self, File};
use std::io::{Write, Read};

use crate::protocol::sensor::SensorState;

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct PersistedSensorState {
    pub mac: String,
    pub sensor_type: String, // e.g. "motion", "contact", "chime"
    pub last_seen: u64,      // Epoch seconds
    #[serde(default = "default_battery")]
    pub battery: Option<u8>, // 0..100, None for mains-powered devices (e.g., Chime)
    #[serde(default)]
    pub battery_raw: Option<u8>,
    pub signal: i8,          // RSSI dBm
    #[serde(default)]
    pub die_temperature_c: Option<i8>,
    #[serde(default)]
    pub event_sequence: Option<u16>,
    #[serde(default)]
    pub state: SensorState,  // Type-specific state (persisted)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dongle_mac: Option<String>, // Which dongle owns this sensor (None = unassociated)
    /// How strongly each gateway heard it last, and when (epoch seconds).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub heard: BTreeMap<String, HeardBy>,
    /// OpenWyzeSense sensor firmware identity (version, board_id, active slot, confirmed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ows_info: Option<crate::protocol::ows::SensorInfo>,
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq)]
pub struct HeardBy {
    pub rssi: i8,
    pub at: u64,
}

fn default_battery() -> Option<u8> {
    Some(100)
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct PersistedGatewayState {
    pub mac: String,
    pub transport: String, // "local" | "bridge"
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_addr: Option<String>,
    pub last_seen: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ows_version: Option<String>,
    #[serde(default)]
    pub roaming: bool,
}

#[derive(Debug, Serialize, Deserialize, Clone, Default, PartialEq)]
pub struct SystemState {
    pub sensors: BTreeMap<String, PersistedSensorState>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub gateways: BTreeMap<String, PersistedGatewayState>,
}

impl SystemState {
    /// Loads the state; a file that cannot be read is moved aside and an empty
    /// state is returned. An error means that it could not be moved either.
    pub fn load_or_set_aside<P: AsRef<Path>>(path: P) -> Result<Self, Box<dyn std::error::Error>> {
        let path = path.as_ref();
        Self::load_from_yaml(path).or_else(|e| {
            let kept = super::set_aside(path).map_err(|m| format!("{}: {} (and moving it aside failed: {})", path.display(), e, m))?;
            tracing::error!(
                "Could not read {}: {}. Starting without the saved sensor states; the file is kept as {}.",
                path.display(),
                e,
                kept.display()
            );
            Ok(Self::default())
        })
    }

    pub fn load_from_yaml<P: AsRef<Path>>(path: P) -> Result<Self, Box<dyn std::error::Error>> {
        if !path.as_ref().exists() {
            return Ok(SystemState::default());
        }
        let mut file = File::open(path)?;
        let mut contents = String::new();
        file.read_to_string(&mut contents)?;
        let state: SystemState = serde_yaml::from_str(&contents)?;
        Ok(state)
    }

    pub fn save_to_yaml_atomic<P: AsRef<Path>>(&self, path: P) -> Result<(), Box<dyn std::error::Error>> {
        let path = path.as_ref();
        
        // Automatically create parent directory if missing
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }

        let tmp_path = path.with_extension("tmp");

        // 1. Write to tmp file
        {
            let mut file = File::create(&tmp_path)?;
            let yaml_data = serde_yaml::to_string(self)?;
            file.write_all(yaml_data.as_bytes())?;
            file.flush()?;
            file.sync_all()?; // Ensure it's persisted to disk
        }

        // 2. Rename tmp to target (atomic)
        fs::rename(&tmp_path, path)?;

        Ok(())
    }
}
