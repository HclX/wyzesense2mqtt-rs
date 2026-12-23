use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::Path;

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct SensorMetadata {
    pub name: String,
    /// Deprecated: sensor type is now authoritative from state.yaml.
    /// Kept as optional for backward compatibility and manual bootstrap hints.
    #[serde(default)]
    pub r#type: Option<String>,
    pub timeout_sec: Option<u64>,
    #[serde(default)]
    pub sw_version: Option<String>,
    /// Optional battery chemistry override (`coin_3v`, `alkaline_2x`, `alkaline_1x`, `mains`).
    /// When omitted (`None`), chemistry is inferred from `sensor_type`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub battery_chemistry: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct SensorsConfig {
    pub sensors: HashMap<String, SensorMetadata>,
}

impl SensorsConfig {
    pub fn load_from_yaml<P: AsRef<Path>>(path: P) -> Result<Self, Box<dyn std::error::Error>> {
        let path_ref = path.as_ref();
        if !path_ref.exists() {
            return Ok(SensorsConfig { sensors: HashMap::new() });
        }
        let mut file = File::open(path_ref)?;
        let mut contents = String::new();
        file.read_to_string(&mut contents)?;
        let config: SensorsConfig = serde_yaml::from_str(&contents)?;
        Ok(config)
    }

    pub fn save_to_yaml_atomic<P: AsRef<Path>>(&self, path: P) -> Result<(), Box<dyn std::error::Error>> {
        let path = path.as_ref();

        // Automatically create parent directory if missing
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }

        // Never replace a file that cannot be read: it holds what the user wrote.
        if let Err(e) = Self::load_from_yaml(path) {
            return Err(
                format!("{} cannot be read, so it was not changed. Correct it first: {}", path.display(), e).into()
            );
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
