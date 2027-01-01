use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::Read;
use std::path::Path;

// --- Default Serde helper functions ---
fn default_dongle() -> String {
    "auto".to_string()
}
fn default_true() -> bool {
    true
}
fn default_false() -> bool {
    false
}
fn default_web_port() -> u16 {
    8080
}
fn default_mqtt_port() -> u16 {
    1883
}
fn default_self_topic() -> String {
    "wyzesense2mqtt".to_string()
}
fn default_hass_topic() -> String {
    "homeassistant".to_string()
}
fn default_log_level() -> String {
    "info".to_string()
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct UsbConfig {
    #[serde(default = "default_dongle")]
    pub dongle: String,
}

impl Default for UsbConfig {
    fn default() -> Self {
        Self { dongle: default_dongle() }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct WebConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_web_port")]
    pub port: u16,
}

impl Default for WebConfig {
    fn default() -> Self {
        Self { enabled: default_true(), port: default_web_port() }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct MqttConfig {
    #[serde(default = "default_false")]
    pub enabled: bool,
    pub host: Option<String>,
    #[serde(default = "default_mqtt_port")]
    pub port: u16,
    pub username: Option<String>,
    pub password: Option<String>,
    #[serde(default = "default_self_topic")]
    pub self_topic_root: String,
    #[serde(default = "default_hass_topic")]
    pub hass_topic_root: String,
}

impl Default for MqttConfig {
    fn default() -> Self {
        Self {
            enabled: default_false(),
            host: None,
            port: default_mqtt_port(),
            username: None,
            password: None,
            self_topic_root: default_self_topic(),
            hass_topic_root: default_hass_topic(),
        }
    }
}

fn default_max_log_files() -> usize {
    7
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct LoggingConfig {
    #[serde(default = "default_log_level")]
    pub level: String,
    /// Optional path to log file. If set, logs are written to a daily-rotating
    /// file instead of stdout. Example: "logs/wyzesense2mqtt-rs.log"
    #[serde(default)]
    pub log_file: Option<String>,
    /// Maximum number of rotated log files to keep (default: 7).
    /// Older files are automatically deleted.
    #[serde(default = "default_max_log_files")]
    pub max_log_files: usize,
    #[serde(default = "default_false")]
    pub no_ansi: bool,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self { level: default_log_level(), log_file: None, max_log_files: default_max_log_files(), no_ansi: false }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct BridgeConfig {
    #[serde(default = "default_false")]
    pub enabled: bool,
    #[serde(default)]
    pub auth_token: Option<String>,
}

impl Default for BridgeConfig {
    fn default() -> Self {
        Self { enabled: default_false(), auth_token: None }
    }
}

fn default_hysteresis_db() -> f32 {
    10.0
}
fn default_offline_gateway_forget_days() -> u64 {
    7
}
fn default_ota_channel() -> String {
    "stable".to_string()
}
fn default_ota_check_hours() -> u64 {
    6
}
fn default_ota_pending_hours() -> u64 {
    48
}
fn default_ota_overrides_file() -> String {
    "config/ota_overrides.yaml".to_string()
}

/// Automated OTA distribution, caching, and policy settings.
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct OtaConfig {
    /// Enable background catalog sync (never auto-flashes; explicit user confirmation is always required).
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Release channel: `"stable"` (default) or `"prerelease"`.
    #[serde(default = "default_ota_channel")]
    pub channel: String,
    /// Static `ota-catalog.json` URL (default: OpenWyzeSense `ota-catalog` branch).
    /// Set to `""` to disable remote catalog and use local/fallback sources only.
    #[serde(default)]
    pub catalog_url: Option<String>,
    /// How often to re-check upstream releases (hours, default: 6).
    #[serde(default = "default_ota_check_hours")]
    pub check_interval_hours: u64,
    /// Pre-download & SHA-256 verify firmware assets needed by connected devices (never flashes).
    #[serde(default = "default_true")]
    pub auto_download: bool,
    /// Path to operator-editable manual overrides YAML (default: `"config/ota_overrides.yaml"`).
    #[serde(default = "default_ota_overrides_file")]
    pub overrides_file: String,
    /// Maximum hours a confirmed sensor OTA waits for check-in before expiring (default: 48).
    #[serde(default = "default_ota_pending_hours")]
    pub pending_timeout_hours: u64,
}

impl Default for OtaConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            channel: default_ota_channel(),
            catalog_url: None,
            check_interval_hours: default_ota_check_hours(),
            auto_download: true,
            overrides_file: default_ota_overrides_file(),
            pending_timeout_hours: default_ota_pending_hours(),
        }
    }
}

/// OpenWyzeSense gateway features, each off unless turned on here. Gateways
/// are detected on every connect (a stock dongle ignores the probe and never
/// gets a flag).
#[derive(Debug, Serialize, Deserialize, Clone, Default, PartialEq)]
pub struct OwsFeatures {
    /// Forward each sensor resend once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dedup: Option<bool>,
    /// Give v1 contacts' zero-MAC reports their real MAC.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fix_zero_mac: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub announce: Option<bool>,
    /// Roaming: only the owner ACKs a sensor; the host hands sensors between
    /// gateways sharing one network identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub roam: Option<bool>,
    /// Emit `OWS_SUB_SECLINK_DIAG (0x2C)` async events (MAC/SL seq gaps & seclink init).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diag: Option<bool>,
}

impl OwsFeatures {
    /// `self` with `over`'s settings taking precedence.
    pub fn merged(&self, over: &OwsFeatures) -> OwsFeatures {
        OwsFeatures {
            dedup: over.dedup.or(self.dedup),
            fix_zero_mac: over.fix_zero_mac.or(self.fix_zero_mac),
            announce: over.announce.or(self.announce),
            roam: over.roam.or(self.roam),
            diag: over.diag.or(self.diag),
        }
    }

    /// As `0x53F0` flag bits. `announce`, `roam`, and `diag` default to `true`
    /// unless explicitly disabled.
    pub fn flags(&self) -> u32 {
        use crate::protocol::ows;
        let announce = self.announce.or(Some(true));
        let roam = self.roam.or(Some(true));
        let diag = self.diag.or(Some(true));
        [
            (self.dedup, ows::FLAG_DEDUP),
            (self.fix_zero_mac, ows::FLAG_FIX_ZERO_MAC),
            (announce, ows::FLAG_ANNOUNCE),
            (roam, ows::FLAG_ROAM),
            (diag, ows::FLAG_DIAG),
        ]
        .iter()
        .filter(|(on, _)| *on == Some(true))
        .fold(0, |acc, (_, bit)| acc | bit)
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct OwsSettings {
    /// Features for every OpenWyzeSense gateway...
    #[serde(flatten)]
    pub defaults: OwsFeatures,
    /// ... and per gateway (keyed by its MAC), overriding the defaults.
    #[serde(default)]
    pub gateways: std::collections::HashMap<String, OwsFeatures>,
    /// How much stronger (dB) another gateway must hear a sensor to take it over.
    #[serde(default = "default_hysteresis_db")]
    pub roam_hysteresis_db: f32,
    /// Where the firmware for USB dongles comes from: a release download URL
    /// (`{version}` is replaced) or a local directory holding the release's
    /// manifest.json and image. Default: automatic catalog discovery.
    #[serde(default)]
    pub firmware_source: Option<String>,
    /// Automated OTA catalog, pre-caching, and override settings.
    #[serde(default)]
    pub ota: OtaConfig,
    /// Optional 16-byte (32 hex chars) secured-link network key (`K_net`) pushed
    /// to every OpenWyzeSense gateway's RAM on connect (`OWS_SUB_NET_KEY`, `0x07`).
    #[serde(default)]
    pub network_key: Option<String>,
    /// Automatically forget offline gateways and prune stale `heard` entries after
    /// this many days of inactivity (`0` disables automatic pruning). Default: 7 days.
    #[serde(default = "default_offline_gateway_forget_days")]
    pub offline_gateway_forget_days: u64,
}

impl Default for OwsSettings {
    fn default() -> Self {
        Self {
            defaults: OwsFeatures::default(),
            gateways: Default::default(),
            roam_hysteresis_db: default_hysteresis_db(),
            firmware_source: None,
            ota: OtaConfig::default(),
            network_key: None,
            offline_gateway_forget_days: default_offline_gateway_forget_days(),
        }
    }
}

impl OwsSettings {
    /// The flags configured for one gateway.
    pub fn flags_for(&self, gateway_mac: &str) -> u32 {
        let over = self.gateways.iter().find(|(k, _)| k.eq_ignore_ascii_case(gateway_mac)).map(|(_, v)| v);
        over.map_or_else(|| self.defaults.flags(), |o| self.defaults.merged(o).flags())
    }

    /// Parses `network_key` (32 hex chars, optional `0x` prefix / whitespace) into 16 bytes.
    pub fn parsed_network_key(&self) -> Option<[u8; 16]> {
        let raw = self.network_key.as_deref()?.trim();
        let hex = raw.strip_prefix("0x").or_else(|| raw.strip_prefix("0X")).unwrap_or(raw);
        if hex.len() != 32 {
            eprintln!("ERROR: openwyzesense.network_key must be 32 hex chars (got {}); ignoring", hex.len());
            return None;
        }
        let mut out = [0u8; 16];
        for i in 0..16 {
            match u8::from_str_radix(&hex[2 * i..2 * i + 2], 16) {
                Ok(b) => out[i] = b,
                Err(_) => {
                    eprintln!("ERROR: openwyzesense.network_key contains non-hex characters; ignoring");
                    return None;
                }
            }
        }
        Some(out)
    }
}

fn default_keypad_timeout_ms() -> u64 {
    2000
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct KeypadConfig {
    /// Answer keypad requests (mode, PIN result) on behalf of the Wyze Hub.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// MQTT topic carrying the Home Assistant alarm state (e.g. Alarmo's
    /// `alarmo/state`). Default: `<self_topic_root>/keypad/alarm_state`.
    #[serde(default)]
    pub alarm_state_topic: Option<String>,
    /// How long to wait for Home Assistant to act on a keypad request before
    /// telling the keypad it needs a PIN (arm) or the PIN was wrong.
    #[serde(default = "default_keypad_timeout_ms")]
    pub response_timeout_ms: u64,
}

impl Default for KeypadConfig {
    fn default() -> Self {
        Self { enabled: default_true(), alarm_state_topic: None, response_timeout_ms: default_keypad_timeout_ms() }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone, Default)]
pub struct AppConfig {
    #[serde(default)]
    pub usb: UsbConfig,
    #[serde(default)]
    pub web: WebConfig,
    #[serde(default)]
    pub mqtt: MqttConfig,
    #[serde(default)]
    pub logging: LoggingConfig,
    #[serde(default)]
    pub bridge: BridgeConfig,
    #[serde(default)]
    pub openwyzesense: OwsSettings,
    #[serde(default)]
    pub keypad: KeypadConfig,
}

impl AppConfig {
    /// Loads configuration from a YAML file, falling back to environment variables and defaults.
    pub fn load<P: AsRef<Path>>(path: Option<P>) -> Self {
        let mut config = Self::default();

        // 1. Load from YAML if path exists
        if let Some(ref p) = path {
            if p.as_ref().exists() {
                match Self::load_from_yaml(p) {
                    Ok(loaded) => config = loaded,
                    // Logging isn't set up yet (it comes from this file).
                    Err(e) => eprintln!(
                        "ERROR: {} could not be read ({}); running with the default settings",
                        p.as_ref().display(),
                        e
                    ),
                }
            }
        } else {
            // Try fallback default file ./config.yaml
            let default_path = Path::new("config.yaml");
            if default_path.exists() {
                match Self::load_from_yaml(default_path) {
                    Ok(loaded) => config = loaded,
                    Err(e) => eprintln!(
                        "ERROR: {} could not be read ({}); running with the default settings",
                        default_path.display(),
                        e
                    ),
                }
            }
        }

        // 2. Override with Environment Variables. String-valued vars treat an
        // empty value as "not set" (rather than an explicit blank) so that
        // e.g. a docker-compose file forwarding `MQTT_HOST: "${MQTT_HOST:-}"`
        // doesn't clobber a value the user set directly in config.yaml just
        // because they never bothered to also set it on the host.
        if let Some(val) = std::env::var("USB_DONGLE").ok().filter(|v| !v.is_empty()) {
            config.usb.dongle = val;
        }
        if let Ok(val) = std::env::var("WEB_ENABLED") {
            config.web.enabled = val.parse().unwrap_or(config.web.enabled);
        }
        if let Ok(val) = std::env::var("WEB_PORT") {
            config.web.port = val.parse().unwrap_or(config.web.port);
        }
        if let Ok(val) = std::env::var("MQTT_ENABLED") {
            config.mqtt.enabled = val.parse().unwrap_or(config.mqtt.enabled);
        }
        if let Some(val) = std::env::var("MQTT_HOST").ok().filter(|v| !v.is_empty()) {
            config.mqtt.host = Some(val);
        }
        if let Ok(val) = std::env::var("MQTT_PORT") {
            config.mqtt.port = val.parse().unwrap_or(config.mqtt.port);
        }
        if let Some(val) = std::env::var("MQTT_USERNAME").ok().filter(|v| !v.is_empty()) {
            config.mqtt.username = Some(val);
        }
        if let Some(val) = std::env::var("MQTT_PASSWORD").ok().filter(|v| !v.is_empty()) {
            config.mqtt.password = Some(val);
        }
        if let Some(val) = std::env::var("SELF_TOPIC_ROOT").ok().filter(|v| !v.is_empty()) {
            config.mqtt.self_topic_root = val;
        }
        if let Some(val) = std::env::var("HASS_TOPIC_ROOT").ok().filter(|v| !v.is_empty()) {
            config.mqtt.hass_topic_root = val;
        }
        if let Some(val) = std::env::var("LOG_LEVEL").ok().filter(|v| !v.is_empty()) {
            config.logging.level = val;
        }
        if let Ok(val) = std::env::var("LOG_NO_ANSI") {
            config.logging.no_ansi = val.parse().unwrap_or(config.logging.no_ansi);
        }
        if let Ok(val) = std::env::var("BRIDGE_ENABLED") {
            config.bridge.enabled = val.parse().unwrap_or(config.bridge.enabled);
        }
        let ows = &mut config.openwyzesense.defaults;
        for (var, field) in [
            ("OWS_DEDUP", &mut ows.dedup),
            ("OWS_FIX_ZERO_MAC", &mut ows.fix_zero_mac),
            ("OWS_ANNOUNCE", &mut ows.announce),
            ("OWS_ROAM", &mut ows.roam),
        ] {
            if let Some(val) = std::env::var(var).ok().and_then(|v| v.parse().ok()) {
                *field = Some(val);
            }
        }
        if let Some(val) = std::env::var("OWS_FIRMWARE_SOURCE").ok().filter(|v| !v.is_empty()) {
            config.openwyzesense.firmware_source = Some(val);
        }
        if let Some(val) = std::env::var("OWS_NETWORK_KEY").ok().filter(|v| !v.is_empty()) {
            config.openwyzesense.network_key = Some(val);
        }
        if let Ok(val) = std::env::var("OWS_OTA_ENABLED") {
            config.openwyzesense.ota.enabled = val.parse().unwrap_or(config.openwyzesense.ota.enabled);
        }
        if let Some(val) = std::env::var("OWS_OTA_CHANNEL").ok().filter(|v| !v.is_empty()) {
            config.openwyzesense.ota.channel = val;
        }
        if let Ok(val) = std::env::var("OWS_OTA_CATALOG_URL") {
            config.openwyzesense.ota.catalog_url = Some(val);
        }
        if let Ok(val) = std::env::var("OWS_OTA_AUTO_DOWNLOAD") {
            config.openwyzesense.ota.auto_download = val.parse().unwrap_or(config.openwyzesense.ota.auto_download);
        }
        if let Ok(val) = std::env::var("OWS_OTA_CHECK_INTERVAL_HOURS") {
            config.openwyzesense.ota.check_interval_hours =
                val.parse().unwrap_or(config.openwyzesense.ota.check_interval_hours);
        }
        if let Some(val) = std::env::var("OWS_OTA_OVERRIDES_FILE").ok().filter(|v| !v.is_empty()) {
            config.openwyzesense.ota.overrides_file = val;
        }
        if let Some(val) = std::env::var("BRIDGE_AUTH_TOKEN").ok().filter(|v| !v.is_empty()) {
            config.bridge.auth_token = Some(val);
        }
        if let Ok(val) = std::env::var("KEYPAD_ENABLED") {
            config.keypad.enabled = val.parse().unwrap_or(config.keypad.enabled);
        }
        if let Some(val) = std::env::var("KEYPAD_ALARM_STATE_TOPIC").ok().filter(|v| !v.is_empty()) {
            config.keypad.alarm_state_topic = Some(val);
        }

        // Ensure that if host is set, MQTT is enabled
        if config.mqtt.host.is_some() {
            config.mqtt.enabled = true;
        }

        config
    }

    fn load_from_yaml<P: AsRef<Path>>(path: P) -> Result<Self, Box<dyn std::error::Error>> {
        let mut file = File::open(path)?;
        let mut contents = String::new();
        file.read_to_string(&mut contents)?;
        let config: AppConfig = serde_yaml::from_str(&contents)?;
        Ok(config)
    }

    /// Generates a clean sectioned YAML template string.
    pub fn to_template_string() -> String {
        r#"# Wyze Sense to MQTT Bridge (Rust) Sectioned Configuration Template
# ----------------------------------------------

# USB Dongle Settings
# (Set to "auto" to dynamically discover the dongle via sysfs)
usb:
  dongle: "auto"

# Web Console Panel Settings
web:
  enabled: true
  port: 8080

# MQTT Broker Gateway Integration Settings
# (Set host to automatically enable publishing)
mqtt:
  enabled: false
  host: "localhost"
  port: 1883
  username: "homeassistant"
  password: "your_secure_password"
  self_topic_root: "wyzesense2mqtt"
  hass_topic_root: "homeassistant"

# WebSocket Bridge Settings
# (Optional token-based authentication for remote dongle bridges)
bridge:
  enabled: false
  # auth_token: "your_secret_token"

# OpenWyzeSense gateway features (announce and roaming are automatic;
# stock dongles are detected and never touched). Per-gateway settings
# override the defaults.
openwyzesense:
  dedup: false            # forward each sensor resend once
  fix_zero_mac: false     # name v1 contacts' zero-MAC reports
  announce: true          # advertise OpenWyzeSense capabilities (enables sensor version reporting)
  # roam: true            # enabled by default on OpenWyzeSense gateways (set false to disable)
  roam_hysteresis_db: 10  # how much stronger another gateway must hear a sensor to take it
  # firmware_source: "/path/to/release"  # optional local release directory or URL template
  ota:
    enabled: true                         # background catalog sync (never auto-flashes)
    channel: "stable"                     # "stable" or "prerelease"
    # catalog_url: "https://raw.githubusercontent.com/HclX/openwyzesense/ota-catalog/ota-catalog.json"
    check_interval_hours: 6               # periodic catalog check interval
    auto_download: true                   # pre-cache verified assets for connected devices
    overrides_file: "config/ota_overrides.yaml"  # per-MAC / per-version manual overrides
    pending_timeout_hours: 48             # max wait for sensor check-in before pending OTA expires
  # gateways:
  #   "77E0000A": { roam: true, dedup: true }

# Keypad Settings
# The gateway answers keypad requests with the Home Assistant alarm state and
# forwards arm/disarm requests (with the PIN) to Home Assistant over MQTT.
keypad:
  enabled: true
  # alarm_state_topic: "alarmo/state"   # default: <self_topic_root>/keypad/alarm_state
  # response_timeout_ms: 2000

# Diagnostics Structural Logging Level
# (Options: trace, debug, info, warn, error)
# Set log_file to enable daily-rotating file logging (default: stdout only)
# Relative paths are resolved against this config file's directory.
# max_log_files controls how many rotated files to keep (default: 7)
logging:
  level: "info"
  # log_file: "logs/wyzesense2mqtt-rs.log"
  # max_log_files: 7
"#
        .to_string()
    }
}
