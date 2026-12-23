//! Firmware distribution, policy resolution, and execution for OpenWyzeSense
//! devices (local USB dongles, bridged Wi-Fi relays, and OWS sensors).
//!
//! - [`catalog`]: automated release catalog sync (`ota-catalog.json` with ETag
//!   and GitHub latest-manifest fallback), SHA-256 verification, and local
//!   custom firmware artifacts.
//! - [`policy`]: deterministic 4-tier upgrade resolver (device MAC override >
//!   local version rule > upstream catalog rule > automatic channel latest) +
//!   pre-flight checks.
//! - [`relay`]: Wi-Fi relay OTA against `HclX/wyzesenserelay` releases or
//!   manual overrides.
//! - [`sensors`]: persistent multi-gateway buttonless sensor OTA queue with
//!   roaming coordination and post-OTA verification.

pub mod catalog;
pub mod policy;
mod relay;
pub mod sensor_cfg;
mod sensors;

pub use catalog::{
    ArtifactSource, Catalog, CatalogConfig, CatalogRule, CatalogStatus, CatalogStore, LocalArtifact,
    ReleaseEntry, DEFAULT_CATALOG_URL, REPO_OWS, REPO_RELAY,
};
pub use policy::{
    DeviceKind, DeviceOverride, DeviceSnapshot, LinkSecurity, OtaOverrides, PlanStatus, UpgradePlan,
};
pub use relay::RelayInfo;
pub use sensor_cfg::{ConfigSyncStatus, SensorConfigShadow, SensorConfigView};
pub use sensors::{PendingSensorOta, SensorJob, SensorRow, SensorState, SensorStep};

use crate::config::app_config::OtaConfig;
use crate::engine::EnginesMap;
use crate::local_dongle::LocalDongles;
use crate::protocol::ows::OwsVersion;
use crate::roaming::Roaming;
use ows_host::dongle::{self, Backup, FlashOptions, Phase, Progress};
use ows_host::nv::{self, Dropped, NvChoice};
use ows_host::HidTransport;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::{error, info, warn};

/// Fallback release label when no catalog has been synced yet.
pub const RELEASE_VERSION: &str = "v0.2.8";
/// Legacy release download template (used only when `firmware_source` is set explicitly).
pub const DEFAULT_SOURCE: &str = "https://github.com/HclX/openwyzesense/releases/download/{version}";
/// The release file product for the USB dongle.
pub const PRODUCT: &str = "gateway-dongle";
/// How long a session gets to let go of its dongle.
const RESERVE_TIMEOUT: Duration = Duration::from_secs(20);
/// How long a replugged dongle is waited for.
const REPLUG_TIMEOUT: Duration = Duration::from_secs(15 * 60);
/// Maximum number of OTA history records kept on disk.
const MAX_HISTORY: usize = 100;

/// Opens a dongle's device node for the bootloader.
pub type Opener = Arc<dyn Fn(&Path) -> std::io::Result<Box<dyn HidTransport + Send>> + Send + Sync>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JobKind {
    Install,
    Restore,
    /// A bridged relay's own firmware, over Wi-Fi.
    Relay,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Step {
    /// Downloading and checking the release.
    Download,
    /// Reading the whole chip.
    Backup,
    /// Waiting for the user to confirm (install only).
    Review,
    /// Writing the firmware (install) or the backup (restore).
    Flash,
    /// Written and verified, but the dongle doesn't answer: unplug it and plug it back in.
    Replug,
    /// A relay restarting into its new firmware, until it reconnects.
    Restart,
    Done,
    Failed,
    Cancelled,
}

impl Step {
    /// Whether the job still holds the dongle or waits for the user.
    pub fn active(self) -> bool {
        matches!(
            self,
            Step::Download | Step::Backup | Step::Review | Step::Flash | Step::Replug | Step::Restart
        )
    }
}

/// What carries over to the new firmware.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Carried {
    pub sensors: Vec<String>,
    pub network: bool,
    pub summary: String,
}

/// The current (or last) dongle/relay job, as the dashboard shows it.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Job {
    pub id: u64,
    pub kind: JobKind,
    pub dongle: String,
    pub device_path: String,
    pub step: Step,
    /// The bootloader phase while backing up or flashing.
    pub phase: Option<String>,
    pub done: usize,
    pub total: usize,
    pub message: Option<String>,
    /// What the dongle ran when it was backed up: "stock" or "OpenWyzeSense <version>".
    pub current: Option<String>,
    /// The version being installed.
    pub target: Option<String>,
    /// Which rule/override selected this target.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rule_source: Option<String>,
    /// The backup directory's name.
    pub backup: Option<String>,
    pub carried: Option<Carried>,
    pub dropped: Vec<Dropped>,
}

/// A saved backup, as listed for a dongle.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BackupMeta {
    pub dongle: String,
    /// "stock" or "OpenWyzeSense <version>".
    pub firmware: String,
    pub time: String,
    #[serde(default)]
    pub dir: String,
}

/// Target kind inside a sequential rolling gateway update batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GatewayBatchKind {
    Dongle,
    Relay,
}

/// Lifecycle state of one item in a rolling gateway update batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GatewayBatchStatus {
    Queued,
    Running,
    Settling,
    Done,
    Failed,
    Skipped,
    Cancelled,
}

/// One gateway/relay entry in a sequential rolling update batch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GatewayBatchItem {
    pub kind: GatewayBatchKind,
    pub mac: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_hash: Option<String>,
    pub status: GatewayBatchStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// Snapshot of the active or most recent sequential rolling gateway update batch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GatewayBatch {
    pub id: u64,
    pub active: bool,
    pub cancel_requested: bool,
    pub items: Vec<GatewayBatchItem>,
}

/// One persisted OTA audit log record (`state/ota_history.json`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OtaHistoryEntry {
    pub time: u64,
    pub kind: DeviceKind,
    pub mac: String,
    pub product: String,
    pub from_version: Option<String>,
    pub target_version: Option<String>,
    pub rule_source: String,
    /// `"done"` | `"verified"` | `"rolled_back"` | `"refused"` | `"failed"` | `"cancelled"` | `"timed_out"`
    pub outcome: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// The release image, downloaded and checked.
#[derive(Clone)]
struct Release {
    version: String,
    image: Arc<Vec<u8>>,
}

pub struct Firmware {
    local: LocalDongles,
    engines: EnginesMap,
    roaming: Option<Arc<Roaming>>,
    broadcast_tx: tokio::sync::broadcast::Sender<()>,
    backups_dir: PathBuf,
    catalog: Arc<tokio::sync::Mutex<CatalogStore>>,
    overrides_path: PathBuf,
    overrides: Arc<Mutex<OtaOverrides>>,
    history_path: PathBuf,
    history: Arc<Mutex<Vec<OtaHistoryEntry>>>,
    queue_path: PathBuf,
    pending_queue: Arc<Mutex<Vec<PendingSensorOta>>>,
    /// Per-gateway active worker cancel signal.
    gateway_workers: Arc<Mutex<HashMap<String, Arc<tokio::sync::Notify>>>>,
    /// Whether background catalog sync is enabled.
    ota_enabled: bool,
    check_interval: Duration,
    pending_timeout: Duration,
    transfer_stall_timeout: Duration,
    /// Rotation window when other sensor updates are queued behind a wave on the same gateway (#72).
    wave_rotation_window: Duration,
    retry_cooldown_battery_secs: u64,
    retry_cooldown_rf_secs: u64,
    retry_cooldown_crc_secs: u64,
    supervisor_tick: Duration,
    /// Whether sensor OTA runs the asynchronous post-reboot `0x25` verification step.
    verify_after_ota: bool,
    opener: Opener,
    job: Arc<Mutex<Option<Job>>>,
    /// Sent as the relay's password when the dashboard gives none (a relay
    /// takes its bridge token too).
    bridge_token: Option<String>,
    /// The relays' web port (80; tests change it).
    relay_port: u16,
    /// Relay status by address, fetched at most every few seconds.
    relay_cache: Mutex<HashMap<String, (std::time::Instant, Option<RelayInfo>)>>,
    /// The release fetched for the job in review.
    release: Mutex<Option<Release>>,
    next_id: Mutex<u64>,
    /// The current (or last) sensor update summary (for dashboard & tests).
    sensor_job: Arc<Mutex<Option<SensorJob>>>,
    /// Active or most recent sequential rolling gateway/relay batch update.
    gateway_batch: Arc<Mutex<Option<GatewayBatch>>>,
    /// Set to stop all running sensor updates.
    sensor_cancel: Arc<tokio::sync::Notify>,
    /// Persistent per-sensor runtime configuration shadows (`state/sensor_configs.yaml`).
    sensor_configs_path: PathBuf,
    sensor_configs: Arc<Mutex<HashMap<String, SensorConfigShadow>>>,
    /// Persistent zero-touch remote Secured Link enrollment queue (`state/seclink_enroll.yaml`).
    enroll_path: PathBuf,
    pending_enrollments: Arc<Mutex<std::collections::BTreeMap<String, sensor_cfg::PendingEnroll>>>,
    migrate_path: PathBuf,
    pending_migrations: Arc<Mutex<std::collections::BTreeMap<String, sensor_cfg::PendingMigration>>>,
}

fn default_opener() -> Opener {
    Arc::new(|p: &Path| {
        ows_host::hidraw::Hidraw::open(p).map(|h| Box::new(h) as Box<dyn HidTransport + Send>)
    })
}

fn phase_name(p: Phase) -> &'static str {
    match p {
        Phase::Enter => "enter",
        Phase::Backup => "backup",
        Phase::Check => "check",
        Phase::Erase => "erase",
        Phase::Write => "write",
        Phase::Verify => "verify",
        Phase::Nv => "nv",
        Phase::Reset => "reset",
        Phase::Done => "done",
    }
}

pub(super) fn unix_now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

/// "stock", or "OpenWyzeSense <version>" when the image carries our build info.
fn firmware_of(flash: &[u8]) -> String {
    match ows_host::image::build_info(&flash[..ows_host::image::APP_END.min(flash.len())]) {
        Some(bi) => format!("OpenWyzeSense {}", bi.version),
        None => "stock".to_string(),
    }
}

impl Firmware {
    pub fn new(
        local: LocalDongles,
        engines: EnginesMap,
        roaming: Option<Arc<Roaming>>,
        broadcast_tx: tokio::sync::broadcast::Sender<()>,
        state_dir: &Path,
        source: Option<String>,
    ) -> Arc<Self> {
        let cache_dir = state_dir.join("firmware");
        let local_dir = cache_dir.join("local");
        let cfg = CatalogConfig {
            legacy_source: source,
            ..Default::default()
        };
        let store = CatalogStore::new(cache_dir, local_dir, cfg);
        let overrides_path = state_dir.join("ota_overrides.yaml");
        let overrides = OtaOverrides::load_from_yaml(&overrides_path).unwrap_or_default();
        let history_path = state_dir.join("ota_history.json");
        let history: Vec<OtaHistoryEntry> = std::fs::read_to_string(&history_path)
            .ok()
            .and_then(|t| serde_json::from_str(&t).ok())
            .unwrap_or_default();
        let queue_path = state_dir.join("ota_queue.yaml");
        let pending_queue: Vec<PendingSensorOta> = std::fs::read_to_string(&queue_path)
            .ok()
            .and_then(|t| serde_yaml::from_str(&t).ok())
            .unwrap_or_default();
        let max_id = pending_queue.iter().map(|q| q.id).max().unwrap_or(0);

        let sensor_configs_path = state_dir.join("sensor_configs.yaml");
        let sensor_configs = sensor_cfg::load_config_shadows(&sensor_configs_path);
        let enroll_path = state_dir.join("seclink_enroll.yaml");
        let pending_enrollments = sensor_cfg::load_pending_enrollments(&enroll_path);
        let migrate_path = state_dir.join("roaming_migrate.yaml");
        let pending_migrations = sensor_cfg::load_pending_migrations(&migrate_path);

        Arc::new(Self {
            local,
            engines,
            roaming,
            broadcast_tx,
            backups_dir: state_dir.join("backups"),
            catalog: Arc::new(tokio::sync::Mutex::new(store)),
            overrides_path,
            overrides: Arc::new(Mutex::new(overrides)),
            history_path,
            history: Arc::new(Mutex::new(history)),
            queue_path,
            pending_queue: Arc::new(Mutex::new(pending_queue)),
            gateway_workers: Arc::new(Mutex::new(HashMap::new())),
            ota_enabled: true,
            check_interval: Duration::from_secs(6 * 3600),
            pending_timeout: Duration::from_secs(48 * 3600),
            transfer_stall_timeout: Duration::from_secs(60),
            wave_rotation_window: Duration::from_secs(30 * 60),
            retry_cooldown_battery_secs: 900,
            retry_cooldown_rf_secs: 300,
            retry_cooldown_crc_secs: 60,
            supervisor_tick: Duration::from_secs(5),
            verify_after_ota: false,
            opener: default_opener(),
            job: Arc::new(Mutex::new(None)),
            bridge_token: None,
            relay_port: 80,
            relay_cache: Mutex::new(Default::default()),
            release: Mutex::new(None),
            next_id: Mutex::new(max_id + 1),
            sensor_job: Arc::new(Mutex::new(None)),
            gateway_batch: Arc::new(Mutex::new(None)),
            sensor_cancel: Arc::new(tokio::sync::Notify::new()),
            sensor_configs_path,
            sensor_configs: Arc::new(Mutex::new(sensor_configs)),
            enroll_path,
            pending_enrollments: Arc::new(Mutex::new(pending_enrollments)),
            migrate_path,
            pending_migrations: Arc::new(Mutex::new(pending_migrations)),
        })
    }

    /// Applies [`OtaConfig`] from `config.yaml` (catalog URL, channel, check interval, overrides file).
    pub fn with_ota_config(self: Arc<Self>, cfg: &OtaConfig, legacy_source: Option<String>, state_dir: &Path) -> Arc<Self> {
        let mut me = Arc::try_unwrap(self).ok().expect("with_ota_config before the firmware is shared");
        let cache_dir = state_dir.join("firmware");
        let local_dir = cache_dir.join("local");
        let catalog_url = match cfg.catalog_url.as_deref() {
            Some("") => None,
            Some(u) => Some(u.to_string()),
            None => Some(DEFAULT_CATALOG_URL.to_string()),
        };
        let cat_cfg = CatalogConfig {
            catalog_url,
            legacy_source,
            channel: cfg.channel.clone(),
            auto_download: cfg.auto_download,
            ..Default::default()
        };
        me.catalog = Arc::new(tokio::sync::Mutex::new(CatalogStore::new(cache_dir, local_dir, cat_cfg)));
        me.overrides_path = PathBuf::from(&cfg.overrides_file);
        me.overrides = Arc::new(Mutex::new(
            OtaOverrides::load_from_yaml(&me.overrides_path).unwrap_or_default(),
        ));
        me.ota_enabled = cfg.enabled;
        me.check_interval = Duration::from_secs(cfg.check_interval_hours.max(1) * 3600);
        me.pending_timeout = Duration::from_secs(cfg.pending_timeout_hours.max(1) * 3600);
        me.verify_after_ota = true;
        Arc::new(me)
    }

    /// For tests: enable or disable asynchronous post-OTA `0x25` verification.
    pub fn with_verify_after_ota(self: Arc<Self>, verify: bool) -> Arc<Self> {
        let mut me = Arc::try_unwrap(self).ok().expect("with_verify_after_ota before the firmware is shared");
        me.verify_after_ota = verify;
        Arc::new(me)
    }

    /// For tests: override stall timeout, retry cooldown base durations, and supervisor tick.
    pub fn with_retry_timings(
        self: Arc<Self>,
        stall_timeout: Duration,
        battery_secs: u64,
        rf_secs: u64,
        crc_secs: u64,
        supervisor_tick: Duration,
    ) -> Arc<Self> {
        let mut me = Arc::try_unwrap(self).ok().expect("with_retry_timings before the firmware is shared");
        me.transfer_stall_timeout = stall_timeout;
        me.retry_cooldown_battery_secs = battery_secs;
        me.retry_cooldown_rf_secs = rf_secs;
        me.retry_cooldown_crc_secs = crc_secs;
        me.supervisor_tick = supervisor_tick;
        Arc::new(me)
    }

    /// For tests: override the multi-product wave rotation window (#72).
    pub fn with_wave_rotation_window(self: Arc<Self>, window: Duration) -> Arc<Self> {
        let mut me = Arc::try_unwrap(self)
            .ok()
            .expect("with_wave_rotation_window before the firmware is shared");
        me.wave_rotation_window = window;
        Arc::new(me)
    }

    /// For tests: open dongles some other way.
    pub fn with_opener(self: Arc<Self>, opener: Opener) -> Arc<Self> {
        let mut me = Arc::try_unwrap(self).ok().expect("with_opener before the firmware is shared");
        me.opener = opener;
        Arc::new(me)
    }

    /// The bridge token, tried as a relay's password.
    pub fn with_bridge_token(self: Arc<Self>, token: Option<String>) -> Arc<Self> {
        let mut me = Arc::try_unwrap(self).ok().expect("with_bridge_token before the firmware is shared");
        me.bridge_token = token;
        Arc::new(me)
    }

    /// For tests: relays' web port.
    pub fn with_relay_port(self: Arc<Self>, port: u16) -> Arc<Self> {
        let mut me = Arc::try_unwrap(self).ok().expect("with_relay_port before the firmware is shared");
        me.relay_port = port;
        Arc::new(me)
    }

    /// Starts background tasks: periodic catalog sync + pre-caching (never auto-flashes),
    /// and the persistent sensor OTA queue dispatcher.
    pub fn spawn_background(self: &Arc<Self>) {
        // 1. Catalog sync loop
        if self.ota_enabled {
            let me = Arc::clone(self);
            let interval = self.check_interval;
            tokio::spawn(async move {
                // Brief startup delay so gateways connect before fleet pre-caching runs.
                tokio::time::sleep(Duration::from_secs(4)).await;
                loop {
                    if let Err(e) = me.sync_catalog().await {
                        warn!("Background OTA catalog sync failed: {}", e);
                    }
                    tokio::time::sleep(interval).await;
                }
            });
        }

        // 2. Persistent sensor OTA queue supervisor (resumes queued/pending items across restarts & roaming)
        let me = Arc::clone(self);
        tokio::spawn(async move {
            me.run_pending_queue_supervisor().await;
        });

        // 3. Resume post-OTA verification for any sensors persisted in `Verifying` across a restart
        self.resume_verifying_items();

        // 4. Listen for OWS_SUB_SENSOR_CMD_RSP (0x29) replies and update sensor config shadows
        let mut cmd_rx = self.local.sensor_manager.lock().unwrap().subscribe_cmd_rsp();
        let me_cmd = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                match cmd_rx.recv().await {
                    Ok(rsp) => me_cmd.on_sensor_cmd_rsp(&rsp),
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        });
    }

    /// Refreshes the upstream/local catalog and optionally pre-caches verified firmware
    /// assets for connected devices with available updates (never flashes).
    pub async fn sync_catalog(self: &Arc<Self>) -> Result<CatalogStatus, String> {
        let (status, auto_dl) = {
            let mut cat = self.catalog.lock().await;
            let status = cat.sync().await?;
            let auto_dl = cat.auto_download();
            (status, auto_dl)
        };
        if auto_dl {
            self.precache_fleet_assets().await;
        }
        let _ = self.broadcast_tx.send(());
        Ok(status)
    }

    async fn precache_fleet_assets(&self) {
        let plans = self.all_plans().await;
        let mut to_cache: Vec<(ArtifactSource, String)> = Vec::new();
        for plan in plans
            .dongles
            .values()
            .chain(plans.relays.values())
            .chain(plans.sensors.values())
        {
            if plan.status == PlanStatus::UpdateAvailable {
                if let Some(src) = &plan.artifact_source {
                    if matches!(src, ArtifactSource::CatalogRelease { .. }) {
                        let pair = (src.clone(), plan.product.clone());
                        if !to_cache.contains(&pair) {
                            to_cache.push(pair);
                        }
                    }
                }
            }
        }
        if to_cache.is_empty() {
            return;
        }
        let cat = self.catalog.lock().await;
        for (source, product) in to_cache {
            if let ArtifactSource::CatalogRelease { ref repo, ref version } = source {
                let Some(rel) = cat.find_release(repo, version).cloned() else { continue };
                if product.starts_with("sensor-") {
                    if let Some((a, b)) = rel.sensor_slot_files(&product) {
                        let _ = cat.fetch_asset(&source, a).await;
                        let _ = cat.fetch_asset(&source, b).await;
                    }
                } else if let Some(mf) = rel.product_file(&product) {
                    let _ = cat.fetch_asset(&source, mf).await;
                }
            }
        }
    }

    // --- Overrides & Local Artifacts CRUD ---

    pub fn overrides(&self) -> OtaOverrides {
        self.overrides.lock().unwrap().clone()
    }

    pub fn set_device_override(&self, mac: &str, ovr: DeviceOverride) -> Result<OtaOverrides, String> {
        let key = mac.trim().to_ascii_uppercase();
        if key.is_empty() {
            return Err("MAC must not be empty".into());
        }
        let updated = {
            let mut guard = self.overrides.lock().unwrap();
            guard.devices.insert(key, ovr);
            guard.save_to_yaml_atomic(&self.overrides_path)?;
            guard.clone()
        };
        let _ = self.broadcast_tx.send(());
        Ok(updated)
    }

    pub fn delete_device_override(&self, mac: &str) -> Result<OtaOverrides, String> {
        let key = mac.trim().to_ascii_uppercase();
        let updated = {
            let mut guard = self.overrides.lock().unwrap();
            guard.devices.remove(&key);
            guard.save_to_yaml_atomic(&self.overrides_path)?;
            guard.clone()
        };
        let _ = self.broadcast_tx.send(());
        Ok(updated)
    }

    pub fn upsert_local_rule(&self, rule: CatalogRule) -> Result<OtaOverrides, String> {
        if rule.id.trim().is_empty() || rule.product.trim().is_empty() {
            return Err("rule requires non-empty id and product".into());
        }
        if !matches!(rule.action.as_str(), "target" | "block" | "annotate") {
            return Err(format!("unsupported rule action {:?}", rule.action));
        }
        let updated = {
            let mut guard = self.overrides.lock().unwrap();
            guard.rules.retain(|r| r.id != rule.id);
            guard.rules.push(rule);
            guard.save_to_yaml_atomic(&self.overrides_path)?;
            guard.clone()
        };
        let _ = self.broadcast_tx.send(());
        Ok(updated)
    }

    pub fn delete_local_rule(&self, id: &str) -> Result<OtaOverrides, String> {
        let updated = {
            let mut guard = self.overrides.lock().unwrap();
            guard.rules.retain(|r| r.id != id);
            guard.save_to_yaml_atomic(&self.overrides_path)?;
            guard.clone()
        };
        let _ = self.broadcast_tx.send(());
        Ok(updated)
    }

    pub async fn register_local_artifact(
        &self,
        id: &str,
        product: &str,
        version: Option<&str>,
        note: Option<String>,
        files: Vec<(String, Vec<u8>)>,
    ) -> Result<LocalArtifact, String> {
        let art = self
            .catalog
            .lock()
            .await
            .register_local_artifact(id, product, version, note, files)?;
        let _ = self.broadcast_tx.send(());
        Ok(art)
    }

    pub async fn delete_local_artifact(&self, id: &str) -> Result<(), String> {
        self.catalog.lock().await.delete_local_artifact(id)?;
        let _ = self.broadcast_tx.send(());
        Ok(())
    }

    // --- Audit History ---

    pub fn history(&self) -> Vec<OtaHistoryEntry> {
        self.history.lock().unwrap().clone()
    }

    pub(super) fn record_history(&self, entry: OtaHistoryEntry) {
        let mut h = self.history.lock().unwrap();
        h.insert(0, entry);
        h.truncate(MAX_HISTORY);
        if let Some(parent) = self.history_path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        if let Ok(text) = serde_json::to_string_pretty(&*h) {
            let _ = std::fs::write(&self.history_path, text + "\n");
        }
    }

    // --- Plan Resolution ---

    pub async fn all_plans(&self) -> FleetPlans {
        let (local_macs, bridged): (Vec<String>, Vec<(String, Option<String>)>) = {
            let map = self.engines.lock().await;
            let local = map
                .iter()
                .filter(|(_, e)| e.transport_label == "local")
                .map(|(m, _)| m.clone())
                .collect();
            let bridged = map
                .iter()
                .filter(|(_, e)| e.transport_label == "bridge")
                .map(|(m, e)| (m.clone(), e.remote_addr.clone()))
                .collect();
            (local, bridged)
        };

        let mut relay_infos: HashMap<String, RelayInfo> = HashMap::new();
        for (mac, addr) in &bridged {
            if let Some(info) = self.relay_info(addr.as_deref()).await {
                relay_infos.insert(mac.clone(), info);
            }
        }

        let (catalog, local_artifacts, channel) = {
            let cat = self.catalog.lock().await;
            (cat.catalog().clone(), cat.local_artifacts().clone(), cat.channel().to_string())
        };
        let overrides = self.overrides();

        let mut dongles = HashMap::new();
        for mac in &local_macs {
            let snap = self.dongle_snapshot(mac);
            let plan = policy::resolve_plan(&snap, &catalog, &local_artifacts, &overrides, &channel);
            dongles.insert(mac.clone(), plan);
        }
        // Also resolve gateway-contact-v1 CC1310 updates for bridged OWS relays (flashed via POST /contact/flash?keep=1)
        for (mac, _) in &bridged {
            let snap = self.dongle_snapshot(mac);
            if snap.confirmed_ows {
                let plan = policy::resolve_plan(&snap, &catalog, &local_artifacts, &overrides, &channel);
                dongles.insert(mac.clone(), plan);
            }
        }

        let mut relays = HashMap::new();
        for (mac, info) in &relay_infos {
            if let Some(product) = &info.product {
                let snap = self.relay_snapshot(mac, info, product);
                let plan = policy::resolve_plan(&snap, &catalog, &local_artifacts, &overrides, &channel);
                relays.insert(mac.clone(), plan);
            }
        }

        let sensor_snaps = self.all_sensor_snapshots().await;
        let mut sensors = HashMap::new();
        for snap in sensor_snaps {
            let mac = snap.mac.clone();
            let plan = policy::resolve_plan(&snap, &catalog, &local_artifacts, &overrides, &channel);
            sensors.insert(mac, plan);
        }

        FleetPlans { dongles, relays, sensors }
    }

    pub async fn plan_for_dongle(&self, mac: &str) -> Result<UpgradePlan, String> {
        let mac = mac.to_ascii_uppercase();
        let snap = self.dongle_snapshot(&mac);
        let (catalog, locals, channel) = {
            let cat = self.catalog.lock().await;
            (cat.catalog().clone(), cat.local_artifacts().clone(), cat.channel().to_string())
        };
        Ok(policy::resolve_plan(&snap, &catalog, &locals, &self.overrides(), &channel))
    }

    pub async fn plan_for_relay(&self, mac: &str) -> Result<UpgradePlan, String> {
        let mac = mac.to_ascii_uppercase();
        let addr = {
            let map = self.engines.lock().await;
            let e = map.get(&mac).ok_or_else(|| format!("dongle {} is not connected", mac))?;
            e.remote_addr.clone().ok_or("only a bridged relay updates over Wi-Fi")?
        };
        let info = self
            .fetch_relay_info(&addr)
            .await
            .ok_or("the gateway's address doesn't answer as an OpenWyzeSense relay")?;
        let product = info
            .product
            .clone()
            .ok_or_else(|| format!("no relay firmware for a {}", info.chip))?;
        let snap = self.relay_snapshot(&mac, &info, &product);
        let (catalog, locals, channel) = {
            let cat = self.catalog.lock().await;
            (cat.catalog().clone(), cat.local_artifacts().clone(), cat.channel().to_string())
        };
        Ok(policy::resolve_plan(&snap, &catalog, &locals, &self.overrides(), &channel))
    }

    pub async fn plan_for_sensor(&self, mac: &str, picked_gateway: Option<&str>) -> Result<UpgradePlan, String> {
        let mac = mac.to_ascii_uppercase();
        let snap = self.sensor_snapshot(&mac, picked_gateway).await?;
        let (catalog, locals, channel) = {
            let cat = self.catalog.lock().await;
            (cat.catalog().clone(), cat.local_artifacts().clone(), cat.channel().to_string())
        };
        Ok(policy::resolve_plan(&snap, &catalog, &locals, &self.overrides(), &channel))
    }

    fn dongle_snapshot(&self, mac: &str) -> DeviceSnapshot {
        let gw = self.roaming.as_ref().and_then(|r| r.gateway_json(mac));
        let cur_ver = gw.as_ref().and_then(|g| g["version"].as_str().map(str::to_string));
        let cur_u32 = cur_ver.as_deref().and_then(OwsVersion::parse).map(|v| v.0);
        let product = gw
            .as_ref()
            .and_then(|g| g["build"]["product"].as_str())
            .filter(|s| !s.is_empty())
            .unwrap_or(PRODUCT)
            .to_string();
        let board_id = if product == "gateway-contact-v1" {
            crate::protocol::ows::board_id_of("wyze_contact_v1")
        } else {
            crate::protocol::ows::board_id_of("wyze_dongle")
        };
        DeviceSnapshot {
            mac: mac.to_string(),
            kind: DeviceKind::Dongle,
            product,
            board_id: Some(board_id),
            current_version: cur_ver.or_else(|| Some("stock".into())),
            current_version_u32: cur_u32,
            confirmed_ows: gw.is_some(),
            slot: None,
            probation: false,
            battery_mv: None,
            rssi: None,
            gateway_mac: None,
            gateway_version: None,
            gateway_ota_supported: false,
            link_authenticated: false,
            gateway_has_key: false,
        }
    }

    fn relay_snapshot(&self, mac: &str, info: &RelayInfo, product: &str) -> DeviceSnapshot {
        let cur_ver = (!info.build.is_empty()).then(|| info.build.clone());
        let cur_u32 = cur_ver.as_deref().and_then(OwsVersion::parse).map(|v| v.0);
        DeviceSnapshot {
            mac: mac.to_string(),
            kind: DeviceKind::Relay,
            product: product.to_string(),
            board_id: None,
            current_version: cur_ver,
            current_version_u32: cur_u32,
            confirmed_ows: true,
            slot: None,
            probation: false,
            battery_mv: None,
            rssi: None,
            gateway_mac: None,
            gateway_version: None,
            gateway_ota_supported: false,
            link_authenticated: false,
            gateway_has_key: false,
        }
    }

    async fn all_sensor_snapshots(&self) -> Vec<DeviceSnapshot> {
        let sensor_macs: Vec<String> = {
            let mgr = self.local.sensor_manager.lock().unwrap();
            mgr.get_sensors()
                .values()
                .filter(|s| {
                    s.ows_info.is_some()
                        || sensors::board_of(s.sensor_type).is_some()
                })
                .map(|s| s.mac.clone())
                .collect()
        };
        let mut out = Vec::new();
        for mac in sensor_macs {
            if let Ok(snap) = self.sensor_snapshot(&mac, None).await {
                out.push(snap);
            }
        }
        out
    }

    async fn sensor_snapshot(&self, mac: &str, picked_gateway: Option<&str>) -> Result<DeviceSnapshot, String> {
        let (board, board_id, ows_info, battery_mv, rssi, fallback_gw) = {
            let mgr = self.local.sensor_manager.lock().unwrap();
            let s = mgr
                .get_sensors()
                .get(mac)
                .ok_or_else(|| format!("sensor {} is unknown", mac))?;
            let ows_board = s
                .ows_info
                .as_ref()
                .and_then(|i| i.board_name())
                .and_then(crate::protocol::ows::short_board_name);
            let board = ows_board
                .or_else(|| sensors::board_of(s.sensor_type))
                .ok_or_else(|| format!("sensor {} does not run OpenWyzeSense firmware", mac))?;
            let brd_id = s.ows_info.as_ref().map(|i| i.board_id).or_else(|| {
                match board {
                    "contact-v1" => Some(crate::protocol::ows::board_id_of("wyze_contact_v1")),
                    "motion-v1" => Some(crate::protocol::ows::board_id_of("wyze_motion_v1")),
                    "leak-v2" => Some(crate::protocol::ows::board_id_of("wyze_leak")),
                    "climate-v2" => Some(crate::protocol::ows::board_id_of("wyze_climate")),
                    "launchpad" => Some(crate::protocol::ows::board_id_of("launchxl_cc1310")),
                    _ => None,
                }
            });
            let mv = s.battery_raw.map(|r| (r as u32) * 1000 / 32);
            let best_gw = sensors::best_gateway(s)
                .map(|(g, _)| g)
                .or_else(|| s.dongle_mac.clone());
            (board.to_string(), brd_id, s.ows_info.clone(), mv, Some(s.rssi_dbm), best_gw)
        };

        let gw_mac = picked_gateway
            .map(|p| self.gateway_for(p, mac))
            .or_else(|| {
                fallback_gw
                    .as_deref()
                    .map(|p| self.gateway_for(p, mac))
            });

        let (gw_ver, gw_ota_ok, gw_has_key) = match &gw_mac {
            Some(gw) => {
                let connected = self.engines.lock().await.contains_key(gw);
                let gjson = self.roaming.as_ref().and_then(|r| r.gateway_json(gw));
                let ver = gjson.as_ref().and_then(|g| g["version"].as_str().map(str::to_string));
                let sup = gjson
                    .as_ref()
                    .and_then(|g| g["flags_supported"].as_str().and_then(|h| u32::from_str_radix(h, 16).ok()))
                    .unwrap_or(0);
                let has_key = gjson
                    .as_ref()
                    .and_then(|g| g["net_key_loaded"].as_bool())
                    .unwrap_or(false);
                (ver, connected && (sup & ows_host::host::FLAG_OTA != 0), has_key)
            }
            None => (None, false, false),
        };

        let (cur_ver, cur_u32, confirmed_ows, slot, probation, sensor_secured) = match &ows_info {
            Some(info) => (
                Some(info.version_string()),
                Some(info.version_u32),
                true,
                info.slot,
                !info.confirmed,
                info.secured,
            ),
            None => (None, None, false, Some(0), false, false),
        };

        Ok(DeviceSnapshot {
            mac: mac.to_string(),
            kind: DeviceKind::Sensor,
            product: format!("sensor-{}", board),
            board_id,
            current_version: cur_ver,
            current_version_u32: cur_u32,
            confirmed_ows,
            slot,
            probation,
            battery_mv,
            rssi,
            gateway_mac: gw_mac,
            gateway_version: gw_ver,
            gateway_ota_supported: gw_ota_ok,
            // Real secured-link state (#93): authenticated only when gateway holds K_net AND sensor reports secured.
            link_authenticated: gw_has_key && sensor_secured,
            gateway_has_key: gw_has_key,
        })
    }

    pub fn job(&self) -> Option<Job> {
        self.job.lock().unwrap().clone()
    }

    /// Clear a finished (non-active) dongle/relay firmware job banner so it does not reappear
    /// across page reloads or other browsers. If `id` is `Some`, only clears when the job ID matches.
    pub fn dismiss_job(&self, id: Option<u64>) -> bool {
        let cleared = {
            let mut slot = self.job.lock().unwrap();
            let should_clear = slot
                .as_ref()
                .is_some_and(|j| !j.step.active() && id.is_none_or(|want| j.id == want));
            if should_clear {
                *slot = None;
                true
            } else {
                false
            }
        };
        if cleared {
            let _ = self.broadcast_tx.send(());
        }
        cleared
    }

    /// Whether a job is writing a gateway's flash.
    pub fn is_writing(&self) -> bool {
        self.job().is_some_and(|j| j.step == Step::Flash)
    }

    fn update(&self, f: impl FnOnce(&mut Job)) {
        if let Some(job) = self.job.lock().unwrap().as_mut() {
            f(job);
        }
        let _ = self.broadcast_tx.send(());
    }

    fn fail(&self, message: String) {
        error!("Firmware job failed: {}", message);
        let hist = {
            let mut slot = self.job.lock().unwrap();
            let h = slot.as_ref().map(|j| OtaHistoryEntry {
                time: unix_now(),
                kind: if j.kind == JobKind::Relay { DeviceKind::Relay } else { DeviceKind::Dongle },
                mac: j.dongle.clone(),
                product: if j.kind == JobKind::Relay { "relay".into() } else { PRODUCT.into() },
                from_version: j.current.clone(),
                target_version: j.target.clone(),
                rule_source: j.rule_source.clone().unwrap_or_else(|| "manual".into()),
                outcome: "failed".into(),
                message: Some(message.clone()),
            });
            if let Some(job) = slot.as_mut() {
                job.step = Step::Failed;
                job.message = Some(message);
            }
            h
        };
        if let Some(h) = hist {
            self.record_history(h);
        }
        let _ = self.broadcast_tx.send(());
    }

    /// Progress from the bootloader, throttled to whole percents and phase changes.
    fn progress_sink(
        job: Arc<Mutex<Option<Job>>>,
        tx: tokio::sync::broadcast::Sender<()>,
    ) -> impl FnMut(Progress) {
        let mut last = (String::new(), usize::MAX);
        move |p: Progress| {
            let name = phase_name(p.phase).to_string();
            let pct = if p.total > 0 { p.done * 100 / p.total } else { 0 };
            if let Some(j) = job.lock().unwrap().as_mut() {
                j.phase = Some(name.clone());
                j.done = p.done;
                j.total = p.total;
            }
            if (name.clone(), pct) != last {
                last = (name, pct);
                let _ = tx.send(());
            }
        }
    }

    /// The dashboard's view: catalog, overrides, plans, jobs, pending queue, history, and dongles.
    pub async fn status(&self) -> serde_json::Value {
        let (dongles, bridged): (Vec<(String, Option<String>)>, Vec<(String, Option<String>)>) = {
            let map = self.engines.lock().await;
            let local = map
                .iter()
                .filter(|(_, e)| e.transport_label == "local")
                .map(|(mac, e)| (mac.clone(), e.device_path.clone()))
                .collect();
            let bridged = map
                .iter()
                .filter(|(_, e)| e.transport_label == "bridge")
                .map(|(mac, e)| (mac.clone(), e.remote_addr.clone()))
                .collect();
            (local, bridged)
        };
        let catalog_status = self.catalog.lock().await.status();
        let plans = self.all_plans().await;
        let release_label = catalog_status
            .ows_latest
            .clone()
            .unwrap_or_else(|| RELEASE_VERSION.to_string());

        let mut out = serde_json::Map::new();
        for (mac, addr) in bridged {
            if let Some(info) = self.relay_info(addr.as_deref()).await {
                let plan = plans.relays.get(&mac);
                out.insert(mac, serde_json::json!({ "relay": info, "plan": plan }));
            }
        }
        for (mac, path) in dongles {
            let firmware = match self.roaming.as_ref().map(|r| r.gateway_json(&mac)) {
                Some(Some(g)) => {
                    format!("OpenWyzeSense {}", g["version"].as_str().unwrap_or("")).trim().to_string()
                }
                Some(None) => "stock".to_string(),
                None => "unknown".to_string(),
            };
            let backups = self.backups(&mac);
            let plan = plans.dongles.get(&mac);
            out.insert(
                mac,
                serde_json::json!({
                    "device_path": path,
                    "firmware": firmware,
                    "backups": backups,
                    "can_restore_stock": backups.iter().any(|b| b.firmware == "stock"),
                    "plan": plan,
                }),
            );
        }

        // Sensor updates per OWS gateway
        let gateways: Vec<String> = self.engines.lock().await.keys().cloned().collect();
        for mac in gateways {
            let supported = self
                .roaming
                .as_ref()
                .and_then(|r| r.gateway_json(&mac))
                .and_then(|g| g["flags_supported"].as_str().and_then(|h| u32::from_str_radix(h, 16).ok()));
            let Some(supported) = supported else { continue };
            let sensors_list: Vec<serde_json::Value> = {
                let manager = self.local.sensor_manager.lock().unwrap();
                let mut list: Vec<_> = manager
                    .get_sensors()
                    .values()
                    .filter_map(|s| {
                        let board = match (
                            s.ows_info
                                .as_ref()
                                .and_then(|i| i.board_name())
                                .and_then(crate::protocol::ows::short_board_name)
                                .or_else(|| sensors::board_of(s.sensor_type)),
                            s.sensor_type,
                        ) {
                            (Some(b), _) => Some(b),
                            (None, crate::protocol::telemetry::SensorType::Unknown(_)) => None,
                            _ => return None,
                        };
                        let best = sensors::best_gateway(s);
                        let plan = plans.sensors.get(&s.mac);
                        Some(serde_json::json!({
                            "mac": s.mac,
                            "board": board,
                            "heard_here": best.as_ref().map(|(g, _)| g == &mac).unwrap_or(s.dongle_mac.as_deref() == Some(mac.as_str())),
                            "heard_by": best.as_ref().map(|(g, _)| g.clone()).or_else(|| s.dongle_mac.clone()),
                            "rssi_here": sensors::recent(s, &mac),
                            "rssi_best": best.map(|(_, r)| r),
                            "plan": plan,
                        }))
                    })
                    .collect();
                list.sort_by_key(|s| {
                    (
                        !s["heard_here"].as_bool().unwrap_or(false),
                        s["mac"].as_str().unwrap_or("").to_string(),
                    )
                });
                list
            };
            let entry = out.entry(mac).or_insert_with(|| serde_json::json!({}));
            entry["ota"] = serde_json::json!({
                "supported": supported & ows_host::host::FLAG_OTA != 0,
                "sensors": sensors_list,
            });
        }

        let dongle_updates = plans.dongles.values().filter(|p| p.status == PlanStatus::UpdateAvailable).count();
        let relay_updates = plans.relays.values().filter(|p| p.status == PlanStatus::UpdateAvailable).count();
        let sensor_updates = plans.sensors.values().filter(|p| p.status == PlanStatus::UpdateAvailable).count();
        let queue = self.pending_sensor_queue();
        let pending_sensors = queue.iter().filter(|q| q.active()).count();
        let downlink_queue = self.pending_downlinks();

        serde_json::json!({
            "release": release_label,
            "catalog": catalog_status,
            "overrides": self.overrides(),
            "plans": plans,
            "summary": {
                "total_updates": dongle_updates + relay_updates + sensor_updates,
                "dongles": dongle_updates,
                "relays": relay_updates,
                "sensors": sensor_updates,
                "pending_sensors": pending_sensors,
                "pending_downlinks": downlink_queue.len(),
            },
            "job": self.job(),
            "gateway_batch": self.gateway_batch(),
            "sensor_job": self.sensor_job(),
            "sensor_queue": queue,
            "downlink_queue": downlink_queue,
            "enrolling_secured": self.enrolling_sensors(),
            "migrating_roaming": self.migrating_sensors(),
            "history": self.history(),
            "dongles": out,
        })
    }

    /// Backups saved for a dongle, newest first.
    pub fn backups(&self, mac: &str) -> Vec<BackupMeta> {
        let mut list: Vec<(u64, BackupMeta)> = std::fs::read_dir(&self.backups_dir)
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().to_string();
                let stamp: u64 = name.strip_prefix(&format!("{}-", mac))?.parse().ok()?;
                let text = std::fs::read_to_string(e.path().join("w2m.json")).ok()?;
                let mut meta: BackupMeta = serde_json::from_str(&text).ok()?;
                meta.dir = name;
                Some((stamp, meta))
            })
            .collect();
        list.sort_by(|a, b| b.0.cmp(&a.0));
        list.into_iter().map(|(_, m)| m).collect()
    }

    /// Starts a job on a local dongle or bridged relay, if none is running.
    async fn begin(&self, mac: &str, kind: JobKind) -> Result<Job, String> {
        let path = {
            let map = self.engines.lock().await;
            let engine = map.get(mac).ok_or_else(|| format!("dongle {} is not connected", mac))?;
            match (kind, engine.transport_label.as_str()) {
                (JobKind::Relay | JobKind::Install, "bridge") => {
                    engine.remote_addr.clone().ok_or("the relay's address is unknown")?
                }
                (JobKind::Relay, _) => return Err("only a bridged relay updates over Wi-Fi".into()),
                (_, "local") => engine.device_path.clone().ok_or("the dongle has no device path")?,
                _ => {
                    return Err(
                        "only local USB dongles can be restored here".into(),
                    )
                }
            }
        };
        if self.has_active_sensor_ota_on(mac) {
            return Err(format!("a sensor update is running on gateway {}", mac));
        }
        let mut slot = self.job.lock().unwrap();
        if let Some(j) = slot.as_ref().filter(|j| j.step.active()) {
            return Err(format!("a firmware job is already running on dongle {}", j.dongle));
        }
        let id = self.alloc_id();
        let job = Job {
            id,
            kind,
            dongle: mac.to_string(),
            device_path: path,
            step: if kind == JobKind::Restore { Step::Flash } else { Step::Download },
            phase: None,
            done: 0,
            total: 0,
            message: None,
            current: None,
            target: None,
            rule_source: None,
            backup: None,
            carried: None,
            dropped: Vec::new(),
        };
        *slot = Some(job.clone());
        drop(slot);
        let _ = self.broadcast_tx.send(());
        Ok(job)
    }

    pub(super) fn alloc_id(&self) -> u64 {
        let mut n = self.next_id.lock().unwrap();
        let id = *n;
        *n += 1;
        id
    }

    /// Install or update a USB dongle: download, back up, then wait for [`Firmware::confirm`].
    pub async fn start_install(self: &Arc<Self>, mac: &str) -> Result<Job, String> {
        self.start_install_confirmed(mac, None).await
    }

    /// Same as [`Firmware::start_install`], validating `expected_plan_hash` when provided.
    /// When `expected_plan_hash` is provided (from the UI confirmation dialog), automatically proceeds
    /// from backup straight into flashing without pausing for a redundant third confirmation.
    pub async fn start_install_confirmed(
        self: &Arc<Self>,
        mac: &str,
        expected_plan_hash: Option<&str>,
    ) -> Result<Job, String> {
        let mac = mac.to_ascii_uppercase();
        let is_bridge = {
            let map = self.engines.lock().await;
            let engine = map.get(&mac).ok_or_else(|| format!("dongle {} is not connected", mac))?;
            if engine.transport_label != "local" && engine.transport_label != "bridge" {
                return Err(format!("unsupported gateway transport {:?}", engine.transport_label));
            }
            engine.transport_label == "bridge"
        };
        let plan = self.plan_for_dongle(&mac).await?;
        if let Some(want) = expected_plan_hash {
            if plan.plan_hash != want {
                return Err("the firmware plan changed since preview; review and confirm again".into());
            }
        }
        if !plan.blockers.is_empty() && plan.artifact_source.is_none() {
            return Err(plan.blockers.join("; "));
        }
        let job = self.begin(&mac, JobKind::Install).await?;
        self.update(|j| {
            j.target = plan.target_version.clone();
            j.rule_source = Some(plan.rule_source.clone());
        });
        let auto_confirm = expected_plan_hash.is_some();
        let me = Arc::clone(self);
        let task = job.clone();
        tokio::spawn(async move {
            let res = if is_bridge {
                me.run_bridged_contact_update(&task, &plan).await
            } else {
                me.prepare(&task, &plan, auto_confirm).await
            };
            if let Err(e) = res {
                me.fail(e);
            }
        });
        Ok(self.job().unwrap_or(job))
    }

    async fn prepare(&self, job: &Job, plan: &UpgradePlan, auto_confirm: bool) -> Result<(), String> {
        let release = self.fetch_dongle_release(plan).await?;
        self.update(|j| j.target = Some(release.version.clone()));
        if !auto_confirm {
            *self.release.lock().unwrap() = Some(release.clone());
        }

        self.update(|j| j.step = Step::Backup);
        let reservation = self.local.reserve(&job.device_path, RESERVE_TIMEOUT).await?;
        let opener = Arc::clone(&self.opener);
        let path = PathBuf::from(&job.device_path);
        let mut progress = Self::progress_sink(Arc::clone(&self.job), self.broadcast_tx.clone());
        let backup = tokio::task::spawn_blocking(move || -> Result<Backup, String> {
            let mut t = opener(&path).map_err(|e| format!("open {}: {}", path.display(), e))?;
            dongle::backup(&mut *t, &mut progress).map_err(|e| explain(&e, "backup"))
        })
        .await
        .map_err(|e| e.to_string())?;
        if auto_confirm && backup.is_ok() {
            // Give the CC1310 + CH554 USB bridge time to finish resetting out of SBL after
            // backup's SBL RESET before write() immediately calls Sbl::enter(); hold the
            // reservation across the pause so the dongle supervisor does not reattach mid-reset.
            tokio::time::sleep(Duration::from_millis(1500)).await;
        }
        drop(reservation);
        let backup = backup?;

        let current = firmware_of(&backup.flash);
        let dir_name = format!("{}-{}", job.dongle, unix_now());
        let dir = self.backups_dir.join(&dir_name);
        backup.save(&dir).map_err(|e| format!("saving the backup: {}", e))?;
        let meta = BackupMeta {
            dongle: job.dongle.clone(),
            firmware: current.clone(),
            time: backup.info["time"].as_str().unwrap_or("").to_string(),
            dir: String::new(),
        };
        std::fs::write(dir.join("w2m.json"), serde_json::to_string_pretty(&meta).unwrap() + "\n")
            .map_err(|e| format!("saving the backup: {}", e))?;
        info!("Backed up dongle {} ({}) to {}", job.dongle, current, dir.display());

        let doc = nv::export(backup.nv_page());
        self.update(|j| {
            j.step = if auto_confirm { Step::Flash } else { Step::Review };
            j.phase = None;
            j.current = Some(current);
            j.backup = Some(dir_name.clone());
            j.carried = Some(Carried {
                sensors: doc.sensors.iter().map(|s| s.mac.clone()).collect(),
                network: doc.network.is_some(),
                summary: doc.summary(),
            });
            j.dropped = doc.dropped.clone();
        });
        if auto_confirm {
            let updated_job = self.job().unwrap_or_else(|| job.clone());
            return self.write(&updated_job, Some(release)).await;
        }
        Ok(())
    }

    /// Flashes the firmware for the job in review.
    pub async fn confirm(self: &Arc<Self>) -> Result<Job, String> {
        let job = {
            let mut slot = self.job.lock().unwrap();
            let job = slot
                .as_mut()
                .filter(|j| j.step == Step::Review)
                .ok_or("no firmware job is waiting for confirmation")?;
            job.step = Step::Flash;
            job.clone()
        };
        let _ = self.broadcast_tx.send(());
        let release = self.release.lock().unwrap().take();
        let me = Arc::clone(self);
        tokio::spawn(async move {
            let res = match release {
                Some(r) => me.write(&job, Some(r)).await,
                None => Err("the downloaded firmware is gone; start again".to_string()),
            };
            if let Err(e) = res {
                me.fail(e);
            }
        });
        Ok(self.job().unwrap())
    }

    /// Drops the job in review (the backup stays).
    pub fn cancel(&self) -> Result<(), String> {
        let mut slot = self.job.lock().unwrap();
        let job = slot
            .as_mut()
            .filter(|j| j.step == Step::Review)
            .ok_or("no firmware job is waiting for confirmation")?;
        job.step = Step::Cancelled;
        drop(slot);
        self.release.lock().unwrap().take();
        let _ = self.broadcast_tx.send(());
        Ok(())
    }

    /// Returns the active or most recent sequential rolling gateway batch.
    pub fn gateway_batch(&self) -> Option<GatewayBatch> {
        self.gateway_batch.lock().unwrap().clone()
    }

    /// Requests cancellation of any remaining queued gateways in the active rolling batch.
    /// The gateway currently being flashed is allowed to finish safely rather than interrupting
    /// mid-flash.
    pub fn cancel_gateway_batch(&self) -> Result<GatewayBatch, String> {
        let updated = {
            let mut slot = self.gateway_batch.lock().unwrap();
            let batch = slot
                .as_mut()
                .filter(|b| b.active)
                .ok_or("no rolling gateway update batch is running")?;
            batch.cancel_requested = true;
            for item in &mut batch.items {
                if item.status == GatewayBatchStatus::Queued {
                    item.status = GatewayBatchStatus::Cancelled;
                    item.message = Some("Cancelled before starting".into());
                }
            }
            batch.clone()
        };
        let _ = self.broadcast_tx.send(());
        Ok(updated)
    }

    /// Dismisses a finished rolling gateway batch banner from the dashboard.
    pub fn dismiss_gateway_batch(&self) -> bool {
        let mut slot = self.gateway_batch.lock().unwrap();
        if slot.as_ref().is_some_and(|b| !b.active) {
            *slot = None;
            drop(slot);
            let _ = self.broadcast_tx.send(());
            return true;
        }
        false
    }

    fn update_batch(&self, f: impl FnOnce(&mut GatewayBatch)) {
        let mut slot = self.gateway_batch.lock().unwrap();
        if let Some(b) = slot.as_mut() {
            f(b);
        }
        drop(slot);
        let _ = self.broadcast_tx.send(());
    }

    /// Starts a sequential rolling firmware update across one or more gateways/relays.
    ///
    /// Gateways are updated strictly one at a time; after each gateway finishes flashing,
    /// the worker waits for it to reconnect online before starting the next gateway.
    /// If any gateway fails (or fails to reconnect), remaining queued items are marked
    /// `Skipped` so a bad image cannot take down every gateway at once.
    pub async fn start_gateway_batch(
        self: &Arc<Self>,
        req_items: Vec<(GatewayBatchKind, String, Option<String>)>,
        password: Option<String>,
    ) -> Result<GatewayBatch, String> {
        if req_items.is_empty() {
            return Err("no gateways specified for rolling update".into());
        }
        if self.job().is_some_and(|j| j.step.active()) {
            return Err("a firmware job is already running".into());
        }
        if self.gateway_batch().is_some_and(|b| b.active) {
            return Err("a rolling gateway update batch is already running".into());
        }

        // Deduplicate (kind, MAC) preserving caller order and pre-validate plans.
        let mut seen = std::collections::HashSet::new();
        let mut items: Vec<GatewayBatchItem> = Vec::new();
        for (kind, raw_mac, expected_hash) in req_items {
            let mac = raw_mac.trim().to_ascii_uppercase();
            if mac.is_empty() || !seen.insert((kind, mac.clone())) {
                continue;
            }
            let plan = match kind {
                GatewayBatchKind::Dongle => self.plan_for_dongle(&mac).await?,
                GatewayBatchKind::Relay => self.plan_for_relay(&mac).await?,
            };
            if let Some(ref want) = expected_hash {
                if plan.plan_hash != *want {
                    return Err(format!(
                        "plan changed for {} before confirmation; refresh and review again",
                        mac
                    ));
                }
            }
            if !plan.blockers.is_empty() {
                return Err(format!("{}: {}", mac, plan.blockers.join("; ")));
            }
            items.push(GatewayBatchItem {
                kind,
                mac,
                plan_hash: Some(plan.plan_hash),
                status: GatewayBatchStatus::Queued,
                message: None,
            });
        }
        if items.is_empty() {
            return Err("no valid gateways specified for rolling update".into());
        }

        let batch = GatewayBatch {
            id: self.alloc_id(),
            active: true,
            cancel_requested: false,
            items: items.clone(),
        };
        *self.gateway_batch.lock().unwrap() = Some(batch.clone());
        let _ = self.broadcast_tx.send(());

        let me = Arc::clone(self);
        tokio::spawn(async move {
            for idx in 0..items.len() {
                let cancelled = me
                    .gateway_batch()
                    .map_or(true, |b| b.cancel_requested);
                if cancelled {
                    me.update_batch(|b| {
                        for it in &mut b.items[idx..] {
                            if it.status == GatewayBatchStatus::Queued {
                                it.status = GatewayBatchStatus::Cancelled;
                                it.message = Some("Cancelled before starting".into());
                            }
                        }
                    });
                    break;
                }

                let item = items[idx].clone();
                me.update_batch(|b| {
                    if let Some(it) = b.items.get_mut(idx) {
                        it.status = GatewayBatchStatus::Running;
                        it.message = None;
                    }
                });

                let started = match item.kind {
                    GatewayBatchKind::Dongle => {
                        me.start_install_confirmed(&item.mac, item.plan_hash.as_deref()).await
                    }
                    GatewayBatchKind::Relay => {
                        me.start_relay_update_confirmed(
                            &item.mac,
                            password.clone(),
                            item.plan_hash.as_deref(),
                        )
                        .await
                    }
                };

                let job_id = match started {
                    Ok(j) => j.id,
                    Err(e) => {
                        me.update_batch(|b| {
                            if let Some(it) = b.items.get_mut(idx) {
                                it.status = GatewayBatchStatus::Failed;
                                it.message = Some(e);
                            }
                            for rest in &mut b.items[idx + 1..] {
                                if rest.status == GatewayBatchStatus::Queued {
                                    rest.status = GatewayBatchStatus::Skipped;
                                    rest.message = Some("Stopped after previous gateway failure".into());
                                }
                            }
                        });
                        break;
                    }
                };

                // Wait for the single gateway job to reach a terminal state.
                let final_job = loop {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    if let Some(j) = me.job() {
                        if j.id == job_id && !j.step.active() {
                            break j;
                        }
                    } else {
                        break Job {
                            id: job_id,
                            kind: JobKind::Install,
                            dongle: item.mac.clone(),
                            device_path: String::new(),
                            step: Step::Failed,
                            phase: None,
                            done: 0,
                            total: 0,
                            message: Some("job state disappeared".into()),
                            current: None,
                            target: None,
                            rule_source: None,
                            backup: None,
                            carried: None,
                            dropped: Vec::new(),
                        };
                    }
                };

                if final_job.step != Step::Done {
                    let is_cancelled = final_job.step == Step::Cancelled;
                    me.update_batch(|b| {
                        if let Some(it) = b.items.get_mut(idx) {
                            it.status = if is_cancelled {
                                GatewayBatchStatus::Cancelled
                            } else {
                                GatewayBatchStatus::Failed
                            };
                            it.message = final_job.message.clone();
                        }
                        for rest in &mut b.items[idx + 1..] {
                            if rest.status == GatewayBatchStatus::Queued {
                                rest.status = GatewayBatchStatus::Skipped;
                                rest.message = Some("Stopped after previous gateway failure".into());
                            }
                        }
                    });
                    break;
                }

                // If more gateways remain, wait for this gateway to reconnect online so we never
                // take two gateways offline at the same time.
                if idx + 1 < items.len() {
                    me.update_batch(|b| {
                        if let Some(it) = b.items.get_mut(idx) {
                            it.status = GatewayBatchStatus::Settling;
                            it.message = Some("Waiting for gateway to reconnect…".into());
                        }
                    });
                    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
                    let mut reconnected = false;
                    while tokio::time::Instant::now() < deadline {
                        if me.engines.lock().await.contains_key(&item.mac) {
                            reconnected = true;
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(500)).await;
                    }
                    if !reconnected {
                        me.update_batch(|b| {
                            if let Some(it) = b.items.get_mut(idx) {
                                it.status = GatewayBatchStatus::Failed;
                                it.message = Some("Gateway did not reconnect within 30s".into());
                            }
                            for rest in &mut b.items[idx + 1..] {
                                if rest.status == GatewayBatchStatus::Queued {
                                    rest.status = GatewayBatchStatus::Skipped;
                                    rest.message = Some("Stopped after previous gateway failed to reconnect".into());
                                }
                            }
                        });
                        break;
                    }
                    // Brief settle pause so roaming network key re-push completes.
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }

                me.update_batch(|b| {
                    if let Some(it) = b.items.get_mut(idx) {
                        it.status = GatewayBatchStatus::Done;
                        it.message = None;
                    }
                });
            }

            me.update_batch(|b| {
                b.active = false;
            });
        });

        Ok(batch)
    }

    /// Restore stock firmware from the newest stock backup of this dongle.
    pub async fn start_restore(self: &Arc<Self>, mac: &str) -> Result<Job, String> {
        let stock = self
            .backups(mac)
            .into_iter()
            .find(|b| b.firmware == "stock")
            .ok_or_else(|| format!("no backup of dongle {} running stock firmware", mac))?;
        let job = self.begin(mac, JobKind::Restore).await?;
        self.update(|j| {
            j.backup = Some(stock.dir.clone());
            j.target = Some("stock".into());
            j.rule_source = Some("Stock backup restore".into());
        });
        let job = self.job().unwrap_or(job);
        let me = Arc::clone(self);
        tokio::spawn(async move {
            if let Err(e) = me.write(&job, None).await {
                me.fail(e);
            }
        });
        Ok(self.job().unwrap())
    }

    /// Writes the release (install) or the job's backup (restore), then checks the dongle came back.
    async fn write(&self, job: &Job, release: Option<Release>) -> Result<(), String> {
        let dir = self
            .backups_dir
            .join(job.backup.as_deref().ok_or("the job has no backup")?);
        let backup = Backup::load(&dir).map_err(|e| format!("backup {}: {}", dir.display(), e))?;

        let path = {
            let map = self.engines.lock().await;
            map.get(&job.dongle)
                .and_then(|e| e.device_path.clone())
                .unwrap_or_else(|| job.device_path.clone())
        };
        self.update(|j| j.device_path = path.clone());
        let reservation = self.local.reserve(&path, RESERVE_TIMEOUT).await?;
        let opener = Arc::clone(&self.opener);
        let node = PathBuf::from(&path);
        let mut progress = Self::progress_sink(Arc::clone(&self.job), self.broadcast_tx.clone());
        let outcome = tokio::task::spawn_blocking(move || -> Result<(dongle::FlashReport, bool, bool), String> {
            let mut t = opener(&node).map_err(|e| format!("open {}: {}", node.display(), e))?;
            let report = match &release {
                Some(r) => dongle::flash(
                    &mut *t,
                    &r.image,
                    &backup,
                    &FlashOptions { fast: false, nv: NvChoice::Migrate },
                    &mut progress,
                ),
                None => dongle::restore(&mut *t, &backup, false, &mut progress),
            }
            .map_err(|e| e.to_string())?;
            drop(t);
            std::thread::sleep(Duration::from_millis(500));
            let (back, radio) = match opener(&node) {
                Ok(mut t) => {
                    let back = dongle::inquiry(&mut *t).unwrap_or(false);
                    let radio = back
                        && (0..3).any(|i| {
                            if i > 0 {
                                std::thread::sleep(Duration::from_secs(1));
                            }
                            dongle::radio_answers(&mut *t).unwrap_or(false)
                        });
                    (back, radio)
                }
                Err(_) => (false, false),
            };
            Ok((report, back, radio))
        })
        .await
        .map_err(|e| e.to_string())?;
        drop(reservation);
        let (report, back, radio) = outcome.map_err(|e| {
            format!(
                "{} (the dongle may still be in update mode: try again, or unplug it and plug it back in)",
                e
            )
        })?;

        if let Some(doc) = &report.nv_doc {
            let _ = std::fs::write(dir.join("nv.json"), doc.to_json());
            let _ = std::fs::write(dir.join("nv_before.bin"), &report.nv_before);
        }
        info!(
            "Dongle {}: {} written in {:.1} s{}",
            job.dongle,
            job.target.as_deref().unwrap_or("firmware"),
            report.seconds,
            if !back {
                "; it needs a replug"
            } else if !radio {
                "; its radio chip doesn't answer"
            } else {
                ""
            }
        );
        let dropped = report.nv_doc.as_ref().map(|d| d.dropped.clone());
        self.update(|j| {
            j.phase = None;
            if let Some(d) = dropped {
                j.dropped = d;
            }
            if back && radio {
                j.step = Step::Done;
            } else if back {
                j.step = Step::Failed;
                j.message = Some(
                    "The firmware was written, but the dongle's radio chip doesn't answer. Unplug the dongle and plug \
                     it back in; if it still doesn't come up, restore its backup."
                        .into(),
                );
            } else {
                j.step = Step::Replug;
                j.message = Some("Unplug the dongle and plug it back in.".into());
            }
        });
        if back && radio {
            self.record_history(OtaHistoryEntry {
                time: unix_now(),
                kind: DeviceKind::Dongle,
                mac: job.dongle.clone(),
                product: PRODUCT.into(),
                from_version: job.current.clone(),
                target_version: job.target.clone(),
                rule_source: job.rule_source.clone().unwrap_or_else(|| "manual".into()),
                outcome: "done".into(),
                message: None,
            });
        }
        if !back {
            self.await_replug(job.dongle.clone());
        }
        Ok(())
    }

    /// Finishes a job in `replug` once the dongle is attached again.
    fn await_replug(&self, mac: String) {
        let engines = Arc::clone(&self.engines);
        let job = Arc::clone(&self.job);
        let tx = self.broadcast_tx.clone();
        tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + REPLUG_TIMEOUT;
            tokio::time::sleep(Duration::from_secs(3)).await;
            while tokio::time::Instant::now() < deadline {
                if engines.lock().await.contains_key(&mac) {
                    if let Some(j) = job.lock().unwrap().as_mut().filter(|j| j.dongle == mac && j.step == Step::Replug) {
                        j.step = Step::Done;
                        j.message = None;
                    }
                    let _ = tx.send(());
                    return;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            warn!("Dongle {} did not come back after its firmware job", mac);
        });
    }

    /// Downloads & verifies a single-file artifact (`gateway-dongle` or `relay-*`) for `plan`.
    pub(super) async fn fetch_single_for_source(
        &self,
        source: &ArtifactSource,
        product: &str,
    ) -> Result<(String, String, Vec<u8>), String> {
        let cat = self.catalog.lock().await;
        match source {
            ArtifactSource::CatalogRelease { repo, version } => {
                let rel = cat
                    .find_release(repo, version)
                    .ok_or_else(|| format!("release {} ({}) not in catalog", version, repo))?
                    .clone();
                let mf = rel
                    .product_file(product)
                    .ok_or_else(|| format!("release {} has no {} image", version, product))?
                    .clone();
                let data = cat.fetch_asset(source, &mf).await?;
                Ok((rel.version, mf.file, data))
            }
            ArtifactSource::LocalArtifact { id } => {
                let art = cat
                    .local_artifacts()
                    .get(id)
                    .ok_or_else(|| format!("local artifact {:?} not found", id))?
                    .clone();
                let mf = art
                    .product_file()
                    .ok_or_else(|| format!("local artifact {:?} has no file", id))?
                    .clone();
                let data = cat.fetch_asset(source, &mf).await?;
                Ok((art.version, mf.file, data))
            }
        }
    }

    /// Collects all verified `[slot_a, slot_b]` pairs for `product` already cached on local disk
    /// so `ows_host::ota::Ota` can synthesize intra-page bindiff patches (`CAP_DELTA`).
    pub(super) async fn cached_sensor_slot_pairs(&self, product: &str) -> Vec<[Vec<u8>; 2]> {
        self.catalog.lock().await.cached_sensor_slot_pairs(product)
    }

    /// Downloads & verifies Slot A + Slot B sensor images for `source` and `product`.
    pub(super) async fn fetch_sensor_slots_for_source(
        &self,
        source: &ArtifactSource,
        product: &str,
    ) -> Result<(String, [Vec<u8>; 2]), String> {
        let cat = self.catalog.lock().await;
        match source {
            ArtifactSource::CatalogRelease { repo, version } => {
                let rel = cat
                    .find_release(repo, version)
                    .ok_or_else(|| format!("release {} ({}) not in catalog", version, repo))?
                    .clone();
                let (mf_a, mf_b) = rel
                    .sensor_slot_files(product)
                    .ok_or_else(|| format!("release {} has no {} slot A/B images", version, product))?;
                let (mf_a, mf_b) = (mf_a.clone(), mf_b.clone());
                let a = cat.fetch_asset(source, &mf_a).await?;
                let b = cat.fetch_asset(source, &mf_b).await?;
                Ok((rel.version, [a, b]))
            }
            ArtifactSource::LocalArtifact { id } => {
                let art = cat
                    .local_artifacts()
                    .get(id)
                    .ok_or_else(|| format!("local artifact {:?} not found", id))?
                    .clone();
                let (mf_a, mf_b) = art
                    .sensor_slot_files()
                    .ok_or_else(|| format!("local artifact {:?} lacks slot A/B images", id))?;
                let (mf_a, mf_b) = (mf_a.clone(), mf_b.clone());
                let a = cat.fetch_asset(source, &mf_a).await?;
                let b = cat.fetch_asset(source, &mf_b).await?;
                Ok((art.version, [a, b]))
            }
        }
    }

    async fn fetch_dongle_release(&self, plan: &UpgradePlan) -> Result<Release, String> {
        let source = plan
            .artifact_source
            .as_ref()
            .ok_or_else(|| format!("no {} release available in catalog", PRODUCT))?;
        let (version, file, image) = self.fetch_single_for_source(source, PRODUCT).await?;
        let (_, bi) = ows_host::image::check_product(&image, PRODUCT).map_err(|e| e.to_string())?;
        info!("OpenWyzeSense release {} ready: {} ({})", version, file, bi.version);
        Ok(Release { version, image: Arc::new(image) })
    }
}

/// All resolved upgrade plans across the fleet.
#[derive(Debug, Clone, Default, Serialize)]
pub struct FleetPlans {
    pub dongles: HashMap<String, UpgradePlan>,
    pub relays: HashMap<String, UpgradePlan>,
    pub sensors: HashMap<String, UpgradePlan>,
}

/// A bootloader error in words a user can act on.
fn explain(e: &ows_host::Error, step: &str) -> String {
    let text = e.to_string();
    if text.contains("no bootloader") {
        return "this dongle's bootloader can't be reached (it is turned off in the chip's configuration), \
                so it can't be flashed over USB. Nothing was changed, and the dongle keeps working as before."
            .to_string();
    }
    format!("{}: {}", step, text)
}

#[cfg(test)]
mod batch_tests {
    use super::*;

    fn test_firmware(dir: &Path) -> Arc<Firmware> {
        let sensor_manager = Arc::new(Mutex::new(crate::protocol::sensor::SensorManager::new(
            dir.join("sensors.yaml").to_string_lossy().to_string(),
            dir.join("state.yaml").to_string_lossy().to_string(),
        )));
        let (event_tx, _event_rx) = tokio::sync::mpsc::channel(8);
        let (status_tx, _status_rx) = tokio::sync::mpsc::channel(8);
        let (broadcast_tx, _) = tokio::sync::broadcast::channel(8);
        let engines: EnginesMap = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let local = LocalDongles::new(
            engines.clone(),
            sensor_manager,
            event_tx,
            status_tx,
            broadcast_tx.clone(),
        );
        Firmware::new(local, engines, None, broadcast_tx, dir, None)
    }

    #[tokio::test]
    async fn a_flashed_gateway_that_never_reports_is_not_done() {
        let dir = std::env::temp_dir().join(format!("w2m_unverified_{}_{}", std::process::id(), unix_now()));
        std::fs::create_dir_all(&dir).unwrap();
        let fw = test_firmware(&dir);
        let job = Job {
            id: 1,
            kind: JobKind::Install,
            dongle: "9A78CCF6".into(),
            device_path: String::new(),
            step: Step::Restart,
            phase: None,
            done: 0,
            total: 0,
            message: None,
            current: None,
            target: None,
            rule_source: None,
            backup: None,
            carried: None,
            dropped: Vec::new(),
        };
        *fw.job.lock().unwrap() = Some(job.clone());
        let plan = fw.plan_for_dongle("9A78CCF6").await.unwrap();

        fw.finish_bridged_contact_update(&job, &plan, "v0.2.24", "written", Duration::from_millis(20)).await;

        // "Update all" goes on only after Step::Done.
        let end = fw.job().unwrap();
        assert_eq!(end.step, Step::Failed);
        assert!(end.message.unwrap().contains("did not confirm"));
        let last = fw.history.lock().unwrap().first().cloned().unwrap();
        assert_eq!((last.outcome.as_str(), last.target_version.as_deref()), ("unverified", Some("v0.2.24")));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn gateway_batch_cancel_and_dismiss_lifecycle() {
        let dir = std::env::temp_dir().join(format!(
            "w2m_gw_batch_{}_{}",
            std::process::id(),
            unix_now()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let fw = test_firmware(&dir);

        // Empty batch rejected.
        assert!(fw.start_gateway_batch(vec![], None).await.is_err());

        // Seed an active batch with 1 running + 2 queued items.
        *fw.gateway_batch.lock().unwrap() = Some(GatewayBatch {
            id: 42,
            active: true,
            cancel_requested: false,
            items: vec![
                GatewayBatchItem {
                    kind: GatewayBatchKind::Dongle,
                    mac: "77A85A36".into(),
                    plan_hash: None,
                    status: GatewayBatchStatus::Running,
                    message: None,
                },
                GatewayBatchItem {
                    kind: GatewayBatchKind::Relay,
                    mac: "77A9B885".into(),
                    plan_hash: None,
                    status: GatewayBatchStatus::Queued,
                    message: None,
                },
            ],
        });

        // Cancelling marks queued items cancelled while letting the running gateway finish.
        let cancelled = fw.cancel_gateway_batch().unwrap();
        assert!(cancelled.cancel_requested);
        assert_eq!(cancelled.items[0].status, GatewayBatchStatus::Running);
        assert_eq!(cancelled.items[1].status, GatewayBatchStatus::Cancelled);

        // Cannot dismiss while active; can dismiss once inactive.
        assert!(!fw.dismiss_gateway_batch());
        fw.update_batch(|b| b.active = false);
        assert!(fw.dismiss_gateway_batch());
        assert!(fw.gateway_batch().is_none());

        let _ = std::fs::remove_dir_all(dir);
    }
}
