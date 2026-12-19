//! Automated firmware catalog discovery, caching, and local custom artifact storage.
//!
//! Fetches `ota-catalog.json` (aggregating `HclX/openwyzesense` and `HclX/wyzesenserelay`
//! releases plus upstream compatibility rules) using HTTP ETag caching, with automatic
//! fallback to each repository's static `/releases/latest/download/manifest.json` redirect
//! (zero GitHub API rate limit) or a local directory (`firmware_source`).
//!
//! Also manages operator-supplied local/hotfix firmware bundles under `state/firmware/local/`
//! with strict OWSI / product / SHA-256 verification.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ows_host::manifest::{sha256_hex, Manifest, ManifestFile};
use serde::{Deserialize, Serialize};
use tracing::{debug, info, warn};

use crate::protocol::ows::OwsVersion;

pub const CATALOG_FORMAT: &str = "openwyzesense-ota-catalog";
pub const DEFAULT_CATALOG_URL: &str =
    "https://raw.githubusercontent.com/HclX/openwyzesense/ota-catalog/ota-catalog.json";
pub const DEFAULT_OWS_LATEST_MANIFEST: &str =
    "https://github.com/HclX/openwyzesense/releases/latest/download/manifest.json";
pub const DEFAULT_RELAY_LATEST_MANIFEST: &str =
    "https://github.com/HclX/wyzesenserelay/releases/latest/download/manifest.json";

pub const REPO_OWS: &str = "openwyzesense";
pub const REPO_RELAY: &str = "wyzesenserelay";

fn default_channel() -> String {
    "stable".to_string()
}

/// Aggregated OTA catalog (`ota-catalog.json`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Catalog {
    #[serde(default)]
    pub format: String,
    #[serde(default)]
    pub schema: u32,
    #[serde(default)]
    pub generated_at: String,
    /// Releases grouped by repo key (`"openwyzesense"`, `"wyzesenserelay"`), newest first.
    #[serde(default)]
    pub releases: BTreeMap<String, Vec<ReleaseEntry>>,
    /// Upstream compatibility / stepping-stone / block / annotation rules.
    #[serde(default)]
    pub rules: Vec<CatalogRule>,
}

/// One release entry inside [`Catalog`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReleaseEntry {
    pub version: String,
    #[serde(default)]
    pub version_u32: Option<u32>,
    #[serde(default = "default_channel")]
    pub channel: String,
    #[serde(default)]
    pub published_at: String,
    #[serde(default)]
    pub release_url: String,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub base_url: String,
    #[serde(default)]
    pub manifest_url: String,
    #[serde(default)]
    pub files: Vec<ManifestFile>,
}

impl ReleaseEntry {
    pub fn effective_version_u32(&self) -> Option<u32> {
        self.version_u32.or_else(|| OwsVersion::parse(&self.version).map(|v| v.0))
    }

    pub fn has_product(&self, product: &str) -> bool {
        if product.starts_with("sensor-") {
            self.sensor_slot_files(product).is_some()
        } else {
            self.product_file(product).is_some()
        }
    }

    pub fn product_file(&self, product: &str) -> Option<&ManifestFile> {
        self.files.iter().find(|f| f.product.as_deref() == Some(product))
    }

    pub fn sensor_slot_files(&self, product: &str) -> Option<(&ManifestFile, &ManifestFile)> {
        let a = self
            .files
            .iter()
            .find(|f| f.product.as_deref() == Some(product) && f.file.contains("-slot-a"))?;
        let b = self
            .files
            .iter()
            .find(|f| f.product.as_deref() == Some(product) && f.file.contains("-slot-b"))?;
        Some((a, b))
    }
}

/// Compatibility / upgrade-path rule (used both in upstream `catalog.rules` and local `overrides.rules`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CatalogRule {
    pub id: String,
    /// Exact product (`"sensor-contact-v1"`) or prefix wildcard (`"sensor-*"`, `"relay-*"`, `"*"`).
    pub product: String,
    /// Optional hex board ID filter (e.g. `"0x12345678"` or `"12345678"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub board_id: Option<String>,
    /// Version constraint on current firmware: `"*"`, `"unknown"`, `"<0.2.8"`, `">=0.2.0, <0.2.6"`, `"==0.2.7"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_version: Option<String>,
    /// `"target"` | `"block"` | `"annotate"`.
    pub action: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_artifact: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_gateway_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_battery_mv: Option<u32>,
    #[serde(default)]
    pub legacy_button_hint: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// An operator-supplied custom/hotfix firmware bundle stored under `state/firmware/local/<id>/`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LocalArtifact {
    pub id: String,
    pub product: String,
    pub version: String,
    #[serde(default)]
    pub version_u32: Option<u32>,
    #[serde(default)]
    pub board_id: Option<u32>,
    #[serde(default)]
    pub note: Option<String>,
    pub files: Vec<ManifestFile>,
    #[serde(default)]
    pub created_at: u64,
}

impl LocalArtifact {
    pub fn effective_version_u32(&self) -> Option<u32> {
        self.version_u32.or_else(|| OwsVersion::parse(&self.version).map(|v| v.0))
    }

    pub fn product_file(&self) -> Option<&ManifestFile> {
        self.files.first()
    }

    pub fn sensor_slot_files(&self) -> Option<(&ManifestFile, &ManifestFile)> {
        let a = self.files.iter().find(|f| f.file.contains("slot-a") || f.what == "slot_a")?;
        let b = self.files.iter().find(|f| f.file.contains("slot-b") || f.what == "slot_b")?;
        Some((a, b))
    }
}

/// Summary status returned by `GET /api/firmware`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct CatalogStatus {
    pub source: String,
    pub channel: String,
    pub last_checked: Option<u64>,
    pub last_error: Option<String>,
    pub generated_at: Option<String>,
    pub ows_latest: Option<String>,
    pub relay_latest: Option<String>,
    pub ows_versions: Vec<String>,
    pub relay_versions: Vec<String>,
    pub upstream_rules_count: usize,
    pub local_artifacts: Vec<LocalArtifact>,
}

/// Where a resolved target artifact comes from.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ArtifactSource {
    CatalogRelease { repo: String, version: String },
    LocalArtifact { id: String },
}

#[derive(Debug, Clone)]
pub struct CatalogConfig {
    pub catalog_url: Option<String>,
    pub ows_manifest_url: String,
    pub relay_manifest_url: String,
    /// Optional explicit local release directory or URL template (backward-compatible `firmware_source`).
    pub legacy_source: Option<String>,
    pub channel: String,
    pub auto_download: bool,
}

impl Default for CatalogConfig {
    fn default() -> Self {
        Self {
            catalog_url: Some(DEFAULT_CATALOG_URL.to_string()),
            ows_manifest_url: DEFAULT_OWS_LATEST_MANIFEST.to_string(),
            relay_manifest_url: DEFAULT_RELAY_LATEST_MANIFEST.to_string(),
            legacy_source: None,
            channel: "stable".to_string(),
            auto_download: true,
        }
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct CachedMeta {
    etag: Option<String>,
    last_checked: Option<u64>,
}

pub struct CatalogStore {
    config: CatalogConfig,
    cache_dir: PathBuf,
    local_dir: PathBuf,
    catalog: Catalog,
    etag: Option<String>,
    last_checked: Option<u64>,
    last_error: Option<String>,
    local_artifacts: HashMap<String, LocalArtifact>,
}

fn unix_now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

pub fn repo_for_product(product: &str) -> &'static str {
    if product.starts_with("relay-") {
        REPO_RELAY
    } else {
        REPO_OWS
    }
}

impl CatalogStore {
    pub fn new(cache_dir: PathBuf, local_dir: PathBuf, config: CatalogConfig) -> Self {
        let mut store = Self {
            config,
            cache_dir,
            local_dir,
            catalog: Catalog::default(),
            etag: None,
            last_checked: None,
            last_error: None,
            local_artifacts: HashMap::new(),
        };
        store.load_from_disk();
        store.reload_local_artifacts();
        // If a local firmware_source directory is configured (e.g. offline mode or tests),
        // load it immediately so status()/plan() work without a network sync.
        if let Some(src) = store.config.legacy_source.clone() {
            if !src.starts_with("http://") && !src.starts_with("https://") {
                if let Ok(cat) = load_local_source_catalog(Path::new(&src)) {
                    store.catalog = cat;
                    store.last_checked = Some(unix_now());
                    store.last_error = None;
                }
            }
        }
        store
    }

    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub fn channel(&self) -> &str {
        &self.config.channel
    }

    pub fn auto_download(&self) -> bool {
        self.config.auto_download
    }

    pub fn local_artifacts(&self) -> &HashMap<String, LocalArtifact> {
        &self.local_artifacts
    }

    pub fn status(&self) -> CatalogStatus {
        let ows_rels = self.catalog.releases.get(REPO_OWS).cloned().unwrap_or_default();
        let relay_rels = self.catalog.releases.get(REPO_RELAY).cloned().unwrap_or_default();
        let latest_for = |rels: &[ReleaseEntry]| -> Option<String> {
            rels.iter()
                .find(|r| self.config.channel == "prerelease" || r.channel == "stable")
                .map(|r| r.version.clone())
        };
        let mut locals: Vec<LocalArtifact> = self.local_artifacts.values().cloned().collect();
        locals.sort_by(|a, b| b.created_at.cmp(&a.created_at).then_with(|| a.id.cmp(&b.id)));
        CatalogStatus {
            source: self
                .config
                .legacy_source
                .clone()
                .or_else(|| self.config.catalog_url.clone())
                .unwrap_or_else(|| "local-only".into()),
            channel: self.config.channel.clone(),
            last_checked: self.last_checked,
            last_error: self.last_error.clone(),
            generated_at: (!self.catalog.generated_at.is_empty()).then(|| self.catalog.generated_at.clone()),
            ows_latest: latest_for(&ows_rels),
            relay_latest: latest_for(&relay_rels),
            ows_versions: ows_rels.iter().map(|r| r.version.clone()).collect(),
            relay_versions: relay_rels.iter().map(|r| r.version.clone()).collect(),
            upstream_rules_count: self.catalog.rules.len(),
            local_artifacts: locals,
        }
    }

    fn load_from_disk(&mut self) {
        if let Ok(text) = std::fs::read_to_string(self.cache_dir.join("catalog.json")) {
            if let Ok(cat) = serde_json::from_str::<Catalog>(&text) {
                self.catalog = cat;
            }
        }
        if let Ok(text) = std::fs::read_to_string(self.cache_dir.join("catalog_meta.json")) {
            if let Ok(meta) = serde_json::from_str::<CachedMeta>(&text) {
                self.etag = meta.etag;
                self.last_checked = meta.last_checked;
            }
        }
    }

    fn save_to_disk(&self) {
        let _ = std::fs::create_dir_all(&self.cache_dir);
        if let Ok(text) = serde_json::to_string_pretty(&self.catalog) {
            let _ = std::fs::write(self.cache_dir.join("catalog.json"), text + "\n");
        }
        let meta = CachedMeta { etag: self.etag.clone(), last_checked: self.last_checked };
        if let Ok(text) = serde_json::to_string_pretty(&meta) {
            let _ = std::fs::write(self.cache_dir.join("catalog_meta.json"), text + "\n");
        }
    }

    /// Scans `local_dir` for operator-supplied firmware artifacts (`<id>/artifact.json`).
    pub fn reload_local_artifacts(&mut self) {
        self.local_artifacts.clear();
        let Ok(entries) = std::fs::read_dir(&self.local_dir) else { return };
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let meta_path = path.join("artifact.json");
            let Ok(text) = std::fs::read_to_string(&meta_path) else { continue };
            match serde_json::from_str::<LocalArtifact>(&text) {
                Ok(art) => {
                    self.local_artifacts.insert(art.id.clone(), art);
                }
                Err(e) => warn!("Ignoring invalid local firmware metadata {}: {}", meta_path.display(), e),
            }
        }
    }

    /// Validates and saves a custom local firmware artifact (sensor slot A+B pair, dongle bin, or relay bin).
    pub fn register_local_artifact(
        &mut self,
        id: &str,
        product: &str,
        version_override: Option<&str>,
        note: Option<String>,
        uploaded_files: Vec<(String, Vec<u8>)>,
    ) -> Result<LocalArtifact, String> {
        let clean_id = sanitize_id(id)?;
        if uploaded_files.is_empty() {
            return Err("no firmware file provided".into());
        }

        let (version, version_u32, board_id, manifest_files) = if product.starts_with("sensor-") {
            if uploaded_files.len() != 2 {
                return Err("sensor custom firmware requires both slot A and slot B .img files".into());
            }
            let (slot_a, slot_b) = order_sensor_slots(uploaded_files)?;
            ows_host::ota::validate_builds(&[slot_a.1.clone(), slot_b.1.clone()])
                .map_err(|e| format!("invalid sensor slot images: {}", e))?;
            let (brd, ver, _, _) = ows_host::ota::header(&slot_a.1);
            if let Some(expected_spec) = crate::protocol::ows::board_spec_by_name(product) {
                let expected_brd = crate::protocol::ows::board_id_of(expected_spec.firmware_name);
                if brd != expected_brd {
                    return Err(format!(
                        "board ID mismatch: image header is {:08X} ({}), expected {:08X} ({}) for {}",
                        brd,
                        crate::protocol::ows::board_name_of(brd).unwrap_or("unknown"),
                        expected_brd,
                        expected_spec.slug,
                        product
                    ));
                }
            }
            let ver_str = version_override
                .filter(|s| !s.trim().is_empty())
                .map(|s| s.trim().to_string())
                .unwrap_or_else(|| OwsVersion(ver).format_short());
            let files = vec![
                ManifestFile {
                    file: slot_a.0.clone(),
                    device: product.to_string(),
                    what: "slot_a".into(),
                    board: crate::protocol::ows::board_name_of(brd).map(str::to_string),
                    product: Some(product.to_string()),
                    size: slot_a.1.len() as u64,
                    sha256: sha256_hex(&slot_a.1),
                },
                ManifestFile {
                    file: slot_b.0.clone(),
                    device: product.to_string(),
                    what: "slot_b".into(),
                    board: crate::protocol::ows::board_name_of(brd).map(str::to_string),
                    product: Some(product.to_string()),
                    size: slot_b.1.len() as u64,
                    sha256: sha256_hex(&slot_b.1),
                },
            ];
            let dir = self.local_dir.join(&clean_id);
            std::fs::create_dir_all(&dir).map_err(|e| format!("create {}: {}", dir.display(), e))?;
            std::fs::write(dir.join(&slot_a.0), &slot_a.1).map_err(|e| e.to_string())?;
            std::fs::write(dir.join(&slot_b.0), &slot_b.1).map_err(|e| e.to_string())?;
            (ver_str, Some(ver), Some(brd), files)
        } else if product == "gateway-dongle" {
            let (name, bytes) = &uploaded_files[0];
            let (_, bi) = ows_host::image::check_product(bytes, "gateway-dongle")
                .map_err(|e| format!("invalid dongle image: {}", e))?;
            let ver_str = version_override
                .filter(|s| !s.trim().is_empty())
                .map(|s| s.trim().to_string())
                .unwrap_or_else(|| bi.version.clone());
            let ver_u32 = OwsVersion::parse(&ver_str).map(|v| v.0);
            let dir = self.local_dir.join(&clean_id);
            std::fs::create_dir_all(&dir).map_err(|e| format!("create {}: {}", dir.display(), e))?;
            let fname = sanitize_filename(name)?;
            std::fs::write(dir.join(&fname), bytes).map_err(|e| e.to_string())?;
            let mf = ManifestFile {
                file: fname,
                device: "Wyze USB dongle".into(),
                what: "gateway".into(),
                board: Some("wyze_dongle".into()),
                product: Some(product.to_string()),
                size: bytes.len() as u64,
                sha256: sha256_hex(bytes),
            };
            (ver_str, ver_u32, None, vec![mf])
        } else if product.starts_with("relay-") {
            let (name, bytes) = &uploaded_files[0];
            let built_as = super::relay::relay_image_version(bytes)
                .ok_or_else(|| "not a valid OpenWyzeSense relay image (missing OWS-RELAY-VERSION marker)".to_string())?;
            let ver_str = version_override
                .filter(|s| !s.trim().is_empty())
                .map(|s| s.trim().to_string())
                .unwrap_or(built_as);
            let ver_u32 = OwsVersion::parse(&ver_str).map(|v| v.0);
            let dir = self.local_dir.join(&clean_id);
            std::fs::create_dir_all(&dir).map_err(|e| format!("create {}: {}", dir.display(), e))?;
            let fname = sanitize_filename(name)?;
            std::fs::write(dir.join(&fname), bytes).map_err(|e| e.to_string())?;
            let mf = ManifestFile {
                file: fname,
                device: product.to_string(),
                what: "relay".into(),
                board: None,
                product: Some(product.to_string()),
                size: bytes.len() as u64,
                sha256: sha256_hex(bytes),
            };
            (ver_str, ver_u32, None, vec![mf])
        } else {
            return Err(format!("unsupported product {:?}", product));
        };

        let artifact = LocalArtifact {
            id: clean_id.clone(),
            product: product.to_string(),
            version,
            version_u32,
            board_id,
            note,
            files: manifest_files,
            created_at: unix_now(),
        };
        let meta_path = self.local_dir.join(&clean_id).join("artifact.json");
        let text = serde_json::to_string_pretty(&artifact).map_err(|e| e.to_string())? + "\n";
        std::fs::write(&meta_path, text).map_err(|e| format!("write {}: {}", meta_path.display(), e))?;
        self.local_artifacts.insert(clean_id, artifact.clone());
        Ok(artifact)
    }

    pub fn delete_local_artifact(&mut self, id: &str) -> Result<(), String> {
        let clean_id = sanitize_id(id)?;
        if self.local_artifacts.remove(&clean_id).is_none() {
            return Err(format!("local artifact {:?} not found", clean_id));
        }
        let dir = self.local_dir.join(&clean_id);
        if dir.exists() {
            std::fs::remove_dir_all(&dir).map_err(|e| format!("remove {}: {}", dir.display(), e))?;
        }
        Ok(())
    }

    /// Looks up a release entry by repo key and exact version string.
    pub fn find_release(&self, repo: &str, version: &str) -> Option<&ReleaseEntry> {
        self.catalog.releases.get(repo)?.iter().find(|r| r.version == version)
    }

    /// Returns all verified `[slot_a, slot_b]` image pairs for `product` already present on local disk
    /// (both uploaded local artifacts and already-cached catalog releases, without network I/O).
    pub fn cached_sensor_slot_pairs(&self, product: &str) -> Vec<[Vec<u8>; 2]> {
        let mut out = Vec::new();
        let mut local_ids: Vec<&String> = self.local_artifacts.keys().collect();
        local_ids.sort();
        for id in local_ids {
            let art = &self.local_artifacts[id];
            if art.product != product {
                continue;
            }
            let Some((mf_a, mf_b)) = art.sensor_slot_files() else { continue };
            let dir = self.local_dir.join(&art.id);
            let (Ok(a), Ok(b)) = (std::fs::read(dir.join(&mf_a.file)), std::fs::read(dir.join(&mf_b.file))) else {
                continue;
            };
            if mf_a.verify(&a).is_ok() && mf_b.verify(&b).is_ok() {
                out.push([a, b]);
            }
        }
        let repo = repo_for_product(product);
        if let Some(rels) = self.catalog.releases.get(repo) {
            for rel in rels {
                let Some((mf_a, mf_b)) = rel.sensor_slot_files(product) else { continue };
                let remote = rel.base_url.starts_with("http://") || rel.base_url.starts_with("https://");
                let dir = if remote {
                    self.cache_dir.join("assets").join(repo).join(&rel.version)
                } else {
                    PathBuf::from(&rel.base_url)
                };
                let (Ok(a), Ok(b)) = (std::fs::read(dir.join(&mf_a.file)), std::fs::read(dir.join(&mf_b.file))) else {
                    continue;
                };
                if mf_a.verify(&a).is_ok() && mf_b.verify(&b).is_ok() {
                    out.push([a, b]);
                }
            }
        }
        out
    }

    /// Finds remote catalog release versions for `product` matching `(from_version, from_version_u32)`
    /// whose slot A/B assets are not yet cached on local disk, so `run_wave` can best-effort prefetch
    /// a sensor's active base build for `OTA_CAP_DELTA` intra-page patching.
    pub fn uncached_matching_release_versions(
        &self,
        product: &str,
        from_version: Option<&str>,
        from_version_u32: Option<u32>,
    ) -> Vec<String> {
        let mut out = Vec::new();
        if !self.config.auto_download || (from_version.is_none() && from_version_u32.is_none()) {
            return out;
        }
        let repo = repo_for_product(product);
        let Some(rels) = self.catalog.releases.get(repo) else { return out };
        for rel in rels {
            let ver_matches = from_version.is_some_and(|v| rel.version == v)
                || (from_version_u32.is_some() && rel.effective_version_u32() == from_version_u32);
            if !ver_matches {
                continue;
            }
            let Some((mf_a, mf_b)) = rel.sensor_slot_files(product) else { continue };
            let remote = rel.base_url.starts_with("http://") || rel.base_url.starts_with("https://");
            if !remote {
                continue;
            }
            let dir = self.cache_dir.join("assets").join(repo).join(&rel.version);
            let a_ok = std::fs::read(dir.join(&mf_a.file)).is_ok_and(|a| mf_a.verify(&a).is_ok());
            let b_ok = std::fs::read(dir.join(&mf_b.file)).is_ok_and(|b| mf_b.verify(&b).is_ok());
            if !(a_ok && b_ok) {
                out.push(rel.version.clone());
            }
        }
        out
    }

    /// Reads a cached/local file or downloads & verifies it against `mf`.
    pub async fn fetch_asset(
        &self,
        source: &ArtifactSource,
        mf: &ManifestFile,
    ) -> Result<Vec<u8>, String> {
        match source {
            ArtifactSource::LocalArtifact { id } => {
                let path = self.local_dir.join(id).join(&mf.file);
                let data = std::fs::read(&path).map_err(|e| format!("{}: {}", path.display(), e))?;
                mf.verify(&data).map_err(|e| e.to_string())?;
                Ok(data)
            }
            ArtifactSource::CatalogRelease { repo, version } => {
                let rel = self
                    .find_release(repo, version)
                    .ok_or_else(|| format!("release {} ({}) not in catalog", version, repo))?;
                let remote = rel.base_url.starts_with("http://") || rel.base_url.starts_with("https://");
                if !remote {
                    let path = Path::new(&rel.base_url).join(&mf.file);
                    let data = std::fs::read(&path).map_err(|e| format!("{}: {}", path.display(), e))?;
                    mf.verify(&data).map_err(|e| e.to_string())?;
                    return Ok(data);
                }
                let asset_cache = self.cache_dir.join("assets").join(repo).join(version);
                let cached_path = asset_cache.join(&mf.file);
                if let Ok(data) = std::fs::read(&cached_path) {
                    if mf.verify(&data).is_ok() {
                        return Ok(data);
                    }
                }
                let url = format!("{}/{}", rel.base_url.trim_end_matches('/'), mf.file);
                let data = download_bytes(&url).await?;
                mf.verify(&data).map_err(|e| e.to_string())?;
                let _ = std::fs::create_dir_all(&asset_cache);
                let _ = std::fs::write(&cached_path, &data);
                Ok(data)
            }
        }
    }

    /// Refreshes the catalog from local directory, `catalog_url` (ETag), or latest-manifest fallback.
    pub async fn sync(&mut self) -> Result<CatalogStatus, String> {
        self.reload_local_artifacts();

        // 1. Explicit legacy `firmware_source`
        if let Some(src) = self.config.legacy_source.clone() {
            if !src.starts_with("http://") && !src.starts_with("https://") {
                let cat = load_local_source_catalog(Path::new(&src))?;
                self.catalog = cat;
                self.last_checked = Some(unix_now());
                self.last_error = None;
                return Ok(self.status());
            }
            // Remote explicit template URL (e.g. ".../{version}")
            let url = src.replace("{version}", super::RELEASE_VERSION);
            let manifest_url = format!("{}/manifest.json", url.trim_end_matches('/'));
            match fetch_single_manifest(&manifest_url, &url).await {
                Ok(rel) => {
                    let mut cat = Catalog { format: CATALOG_FORMAT.into(), schema: 1, ..Default::default() };
                    let has_relay = rel.files.iter().any(|f| f.product.as_deref().is_some_and(|p| p.starts_with("relay-")));
                    let has_ows = rel.files.iter().any(|f| f.product.as_deref().is_some_and(|p| !p.starts_with("relay-")));
                    if has_ows {
                        cat.releases.insert(REPO_OWS.into(), vec![rel.clone()]);
                    }
                    if has_relay {
                        cat.releases.insert(REPO_RELAY.into(), vec![rel]);
                    }
                    self.catalog = cat;
                    self.last_checked = Some(unix_now());
                    self.last_error = None;
                    self.save_to_disk();
                    return Ok(self.status());
                }
                Err(e) => {
                    self.last_error = Some(e.clone());
                    return Err(e);
                }
            }
        }

        // 2. Primary catalog URL with ETag
        if let Some(url) = self.config.catalog_url.clone() {
            match fetch_catalog_url(&url, self.etag.as_deref()).await {
                Ok(FetchOutcome::NotModified) => {
                    debug!("OTA catalog unchanged (304 Not Modified)");
                    self.last_checked = Some(unix_now());
                    self.last_error = None;
                    self.save_to_disk();
                    return Ok(self.status());
                }
                Ok(FetchOutcome::Updated(cat, new_etag)) => {
                    info!(
                        "OTA catalog synced: {} openwyzesense release(s), {} relay release(s), {} rule(s)",
                        cat.releases.get(REPO_OWS).map_or(0, Vec::len),
                        cat.releases.get(REPO_RELAY).map_or(0, Vec::len),
                        cat.rules.len()
                    );
                    self.catalog = cat;
                    self.etag = new_etag;
                    self.last_checked = Some(unix_now());
                    self.last_error = None;
                    self.save_to_disk();
                    return Ok(self.status());
                }
                Err(e) => {
                    warn!("Primary OTA catalog fetch failed ({}): {}; falling back to latest release manifests", url, e);
                }
            }
        }

        // 3. Fallback: fetch each repo's `/releases/latest/download/manifest.json` directly (zero API rate limit)
        let mut releases: BTreeMap<String, Vec<ReleaseEntry>> = BTreeMap::new();
        let mut errs = Vec::new();
        for (repo, manifest_url) in [
            (REPO_OWS, self.config.ows_manifest_url.as_str()),
            (REPO_RELAY, self.config.relay_manifest_url.as_str()),
        ] {
            match fetch_latest_manifest_redirect(manifest_url).await {
                Ok(rel) => {
                    info!("Fetched latest {} release manifest: {}", repo, rel.version);
                    releases.insert(repo.to_string(), vec![rel]);
                }
                Err(e) => {
                    warn!("Fetching latest {} manifest failed: {}", repo, e);
                    errs.push(format!("{}: {}", repo, e));
                }
            }
        }

        if releases.is_empty() {
            let msg = errs.join("; ");
            self.last_error = Some(msg.clone());
            return Err(msg);
        }

        // Merge with existing cached catalog releases so historical entries aren't lost on fallback
        for (repo, mut new_list) in releases {
            let entry = self.catalog.releases.entry(repo).or_default();
            for rel in new_list.drain(..) {
                entry.retain(|existing| existing.version != rel.version);
                entry.insert(0, rel);
            }
        }
        self.catalog.format = CATALOG_FORMAT.to_string();
        self.catalog.schema = 1;
        self.last_checked = Some(unix_now());
        self.last_error = if errs.is_empty() { None } else { Some(errs.join("; ")) };
        self.save_to_disk();
        Ok(self.status())
    }
}

enum FetchOutcome {
    NotModified,
    Updated(Catalog, Option<String>),
}

async fn fetch_catalog_url(url: &str, etag: Option<&str>) -> Result<FetchOutcome, String> {
    let client = reqwest::Client::builder()
        .user_agent(concat!("wyzesense2mqtt-rs/", env!("CARGO_PKG_VERSION")))
        .timeout(Duration::from_secs(30))
        .build()
        .map_err(|e| e.to_string())?;
    let mut req = client.get(url);
    if let Some(tag) = etag {
        req = req.header("If-None-Match", tag);
    }
    let resp = req.send().await.map_err(|e| format!("{}: {}", url, e))?;
    if resp.status() == reqwest::StatusCode::NOT_MODIFIED {
        return Ok(FetchOutcome::NotModified);
    }
    if !resp.status().is_success() {
        return Err(format!("{}: HTTP {}", url, resp.status()));
    }
    let new_etag = resp
        .headers()
        .get("etag")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let text = resp.text().await.map_err(|e| format!("{}: {}", url, e))?;
    let cat: Catalog = serde_json::from_str(&text).map_err(|e| format!("parsing catalog {}: {}", url, e))?;
    if !cat.format.is_empty() && cat.format != CATALOG_FORMAT {
        return Err(format!("unexpected catalog format {:?}", cat.format));
    }
    Ok(FetchOutcome::Updated(cat, new_etag))
}

async fn fetch_latest_manifest_redirect(manifest_url: &str) -> Result<ReleaseEntry, String> {
    let client = reqwest::Client::builder()
        .user_agent(concat!("wyzesense2mqtt-rs/", env!("CARGO_PKG_VERSION")))
        .timeout(Duration::from_secs(30))
        .build()
        .map_err(|e| e.to_string())?;
    let resp = client.get(manifest_url).send().await.map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("HTTP {}", resp.status()));
    }
    let final_url = resp.url().as_str().to_string();
    let base_url = final_url
        .rsplit_once('/')
        .map(|(b, _)| b.to_string())
        .unwrap_or_else(|| final_url.clone());
    let text = resp.text().await.map_err(|e| e.to_string())?;
    let manifest = Manifest::from_json(&text).map_err(|e| e.to_string())?;
    let version_u32 = OwsVersion::parse(&manifest.version).map(|v| v.0);
    let channel = if manifest.version.contains('-') { "prerelease" } else { "stable" }.to_string();
    Ok(ReleaseEntry {
        version: manifest.version,
        version_u32,
        channel,
        published_at: String::new(),
        release_url: String::new(),
        summary: String::new(),
        base_url,
        manifest_url: final_url,
        files: manifest.files,
    })
}

async fn fetch_single_manifest(manifest_url: &str, base_url: &str) -> Result<ReleaseEntry, String> {
    let bytes = download_bytes(manifest_url).await?;
    let text = String::from_utf8_lossy(&bytes);
    let manifest = Manifest::from_json(&text).map_err(|e| e.to_string())?;
    let version_u32 = OwsVersion::parse(&manifest.version).map(|v| v.0);
    let channel = if manifest.version.contains('-') { "prerelease" } else { "stable" }.to_string();
    Ok(ReleaseEntry {
        version: manifest.version,
        version_u32,
        channel,
        published_at: String::new(),
        release_url: String::new(),
        summary: String::new(),
        base_url: base_url.to_string(),
        manifest_url: manifest_url.to_string(),
        files: manifest.files,
    })
}

pub(crate) async fn download_bytes(url: &str) -> Result<Vec<u8>, String> {
    info!("Downloading {}", url);
    let resp = reqwest::Client::builder()
        .user_agent(concat!("wyzesense2mqtt-rs/", env!("CARGO_PKG_VERSION")))
        .timeout(Duration::from_secs(60))
        .build()
        .map_err(|e| e.to_string())?
        .get(url)
        .send()
        .await
        .map_err(|e| format!("{}: {}", url, e))?;
    if !resp.status().is_success() {
        return Err(format!("{}: HTTP {}", url, resp.status()));
    }
    resp.bytes().await.map(|b| b.to_vec()).map_err(|e| format!("{}: {}", url, e))
}

/// Loads either an `ota-catalog.json` or a single-release `manifest.json` from a local directory.
pub fn load_local_source_catalog(dir: &Path) -> Result<Catalog, String> {
    let catalog_path = dir.join("ota-catalog.json");
    if catalog_path.is_file() {
        let text = std::fs::read_to_string(&catalog_path)
            .map_err(|e| format!("{}: {}", catalog_path.display(), e))?;
        let mut cat: Catalog =
            serde_json::from_str(&text).map_err(|e| format!("{}: {}", catalog_path.display(), e))?;
        // Resolve relative base_urls against `dir`
        for rels in cat.releases.values_mut() {
            for rel in rels.iter_mut() {
                if !rel.base_url.starts_with("http://")
                    && !rel.base_url.starts_with("https://")
                    && !Path::new(&rel.base_url).is_absolute()
                {
                    rel.base_url = dir.join(&rel.base_url).to_string_lossy().to_string();
                }
            }
        }
        return Ok(cat);
    }

    let manifest_path = dir.join("manifest.json");
    let text = std::fs::read_to_string(&manifest_path)
        .map_err(|e| format!("{}: {}", manifest_path.display(), e))?;
    let manifest = Manifest::from_json(&text).map_err(|e| e.to_string())?;
    let base = dir.to_string_lossy().to_string();
    let version_u32 = OwsVersion::parse(&manifest.version).map(|v| v.0);
    let channel = if manifest.version.contains('-') { "prerelease" } else { "stable" }.to_string();
    let rel = ReleaseEntry {
        version: manifest.version,
        version_u32,
        channel,
        published_at: String::new(),
        release_url: String::new(),
        summary: String::new(),
        base_url: base.clone(),
        manifest_url: manifest_path.to_string_lossy().to_string(),
        files: manifest.files,
    };
    let mut cat = Catalog { format: CATALOG_FORMAT.into(), schema: 1, ..Default::default() };
    let has_relay = rel.files.iter().any(|f| f.product.as_deref().is_some_and(|p| p.starts_with("relay-")));
    let has_ows = rel.files.iter().any(|f| f.product.as_deref().is_some_and(|p| !p.starts_with("relay-")));
    if has_ows {
        cat.releases.insert(REPO_OWS.into(), vec![rel.clone()]);
    }
    if has_relay {
        cat.releases.insert(REPO_RELAY.into(), vec![rel]);
    }
    Ok(cat)
}

fn sanitize_id(id: &str) -> Result<String, String> {
    let trimmed = id.trim();
    if trimmed.is_empty() || trimmed.len() > 64 {
        return Err("artifact id must be 1..64 characters".into());
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'+'))
        || trimmed.starts_with('.')
    {
        return Err("artifact id may only contain letters, digits, '-', '_', '.', '+'".into());
    }
    Ok(trimmed.to_string())
}

fn sanitize_filename(name: &str) -> Result<String, String> {
    let base = Path::new(name)
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| format!("invalid filename {:?}", name))?;
    if base.is_empty() || base.starts_with('.') {
        return Err(format!("invalid filename {:?}", name));
    }
    Ok(base.to_string())
}

type NamedBytes = (String, Vec<u8>);

fn order_sensor_slots(files: Vec<NamedBytes>) -> Result<(NamedBytes, NamedBytes), String> {
    let mut a = None;
    let mut b = None;
    for (name, bytes) in files {
        let fname = sanitize_filename(&name)?;
        // Infer slot from OWSI header word at +20 if present, else filename.
        let hdr_slot = if bytes.len() >= 24 && &bytes[0..4] == b"OWSI" {
            u32::from_le_bytes(bytes[20..24].try_into().unwrap())
        } else {
            u32::MAX
        };
        if hdr_slot == 0 || (hdr_slot == u32::MAX && fname.to_ascii_lowercase().contains("slot-a")) {
            a = Some((fname, bytes));
        } else if hdr_slot == 1 || (hdr_slot == u32::MAX && fname.to_ascii_lowercase().contains("slot-b")) {
            b = Some((fname, bytes));
        } else {
            return Err(format!("could not determine slot A/B for {}", fname));
        }
    }
    match (a, b) {
        (Some(a), Some(b)) => Ok((a, b)),
        _ => Err("sensor custom firmware requires one Slot A image and one Slot B image".into()),
    }
}

/// Minimal standard Base64 decoder (for JSON custom firmware uploads without adding external crates).
pub fn decode_base64(input: &str) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(input.len() * 3 / 4);
    let mut buf: u32 = 0;
    let mut bits: u8 = 0;
    for byte in input.bytes() {
        if byte.is_ascii_whitespace() {
            continue;
        }
        if byte == b'=' {
            break;
        }
        let val = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return Err(format!("invalid base64 byte 0x{:02X}", byte)),
        };
        buf = (buf << 6) | val as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buf >> bits) as u8);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_roundtrip() {
        assert_eq!(decode_base64("SGVsbG8h").unwrap(), b"Hello!");
        assert_eq!(decode_base64("T1dTSQ==").unwrap(), b"OWSI");
        assert!(decode_base64("!!!").is_err());
    }

    #[test]
    fn local_manifest_loads_into_catalog() {
        let id = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        let dir = std::env::temp_dir().join(format!("w2m_cat_test_{}", id));
        std::fs::create_dir_all(&dir).unwrap();
        let bytes = b"test-image";
        std::fs::write(dir.join("ows-gateway-dongle-v0.2.8.bin"), bytes).unwrap();
        let manifest = serde_json::json!({
            "format": "openwyzesense-release",
            "version": "v0.2.8",
            "files": [{
                "file": "ows-gateway-dongle-v0.2.8.bin",
                "device": "Wyze USB dongle",
                "what": "gateway",
                "board": "wyze_dongle",
                "product": "gateway-dongle",
                "size": bytes.len(),
                "sha256": sha256_hex(bytes),
            }]
        });
        std::fs::write(dir.join("manifest.json"), manifest.to_string()).unwrap();

        let cat = load_local_source_catalog(&dir).unwrap();
        assert_eq!(cat.releases[REPO_OWS].len(), 1);
        assert_eq!(cat.releases[REPO_OWS][0].version, "v0.2.8");
        assert_eq!(cat.releases[REPO_OWS][0].effective_version_u32(), Some(OwsVersion::new(0, 2, 8, 0).0));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn etag_sync_handles_200_and_304() {
        use axum::extract::State;
        use axum::http::{HeaderMap, StatusCode};
        use axum::routing::get;
        use axum::Router;
        use std::sync::{Arc, Mutex};

        let hits = Arc::new(Mutex::new(0usize));
        let hits_c = Arc::clone(&hits);
        let app = Router::new().route(
            "/ota-catalog.json",
            get(move |State(h): State<Arc<Mutex<usize>>>, headers: HeaderMap| async move {
                *h.lock().unwrap() += 1;
                if headers.get("if-none-match").and_then(|v| v.to_str().ok()) == Some("\"v1\"") {
                    return (StatusCode::NOT_MODIFIED, HeaderMap::new(), String::new());
                }
                let mut out_headers = HeaderMap::new();
                out_headers.insert("etag", "\"v1\"".parse().unwrap());
                let body = serde_json::json!({
                    "format": CATALOG_FORMAT,
                    "schema": 1,
                    "generated_at": "2026-12-01T00:00:00Z",
                    "releases": {
                        "openwyzesense": [{
                            "version": "v0.2.8",
                            "channel": "stable",
                            "base_url": "http://example.invalid/v0.2.8",
                            "files": []
                        }]
                    },
                    "rules": []
                })
                .to_string();
                (StatusCode::OK, out_headers, body)
            }),
        )
        .with_state(hits_c);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let id = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        let dir = std::env::temp_dir().join(format!("w2m_cat_etag_{}", id));
        let mut store = CatalogStore::new(
            dir.join("cache"),
            dir.join("local"),
            CatalogConfig {
                catalog_url: Some(format!("http://{}/ota-catalog.json", addr)),
                ..Default::default()
            },
        );
        let st1 = store.sync().await.unwrap();
        assert_eq!(st1.ows_latest.as_deref(), Some("v0.2.8"));
        let st2 = store.sync().await.unwrap();
        assert_eq!(st2.ows_latest.as_deref(), Some("v0.2.8"));
        assert_eq!(*hits.lock().unwrap(), 2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cached_sensor_slot_pairs_collects_local_artifacts_and_cached_releases() {
        let mk_slot = |slot: u32, brd: u32, ver: u32| -> Vec<u8> {
            let base = [0x01000u32, 0x0F000][slot as usize];
            let mut code: Vec<u8> = (0..512u32).map(|i| (i * 17 + ver) as u8).collect();
            code[0..4].copy_from_slice(&0x2000_5000u32.to_le_bytes());
            code[4..8].copy_from_slice(&((base + 0x100 + 0x41) | 1).to_le_bytes());
            let mut img = vec![0xFFu8; 0x100];
            img[0..4].copy_from_slice(b"OWSI");
            img[4..8].copy_from_slice(&brd.to_le_bytes());
            img[8..12].copy_from_slice(&ver.to_le_bytes());
            img[12..16].copy_from_slice(&(code.len() as u32).to_le_bytes());
            img[16..20].copy_from_slice(&crc32fast::hash(&code).to_le_bytes());
            img[20..24].copy_from_slice(&slot.to_le_bytes());
            img.extend_from_slice(&code);
            img
        };
        let id = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        let dir = std::env::temp_dir().join(format!("w2m_cat_pairs_{}", id));
        let rel_dir = dir.join("rel");
        std::fs::create_dir_all(&rel_dir).unwrap();
        let brd = crate::protocol::ows::board_id_of(
            crate::protocol::ows::board_spec_by_name("sensor-contact-v1").unwrap().firmware_name,
        );
        let (rel_a, rel_b) = (mk_slot(0, brd, 10), mk_slot(1, brd, 10));
        std::fs::write(rel_dir.join("ows-sensor-contact-v1-slot-a-v0.2.10.img"), &rel_a).unwrap();
        std::fs::write(rel_dir.join("ows-sensor-contact-v1-slot-b-v0.2.10.img"), &rel_b).unwrap();
        let manifest = serde_json::json!({
            "format": "openwyzesense-release",
            "version": "v0.2.10",
            "files": [
                {
                    "file": "ows-sensor-contact-v1-slot-a-v0.2.10.img",
                    "device": "Wyze v1 contact",
                    "what": "sensor",
                    "product": "sensor-contact-v1",
                    "size": rel_a.len(),
                    "sha256": sha256_hex(&rel_a),
                },
                {
                    "file": "ows-sensor-contact-v1-slot-b-v0.2.10.img",
                    "device": "Wyze v1 contact",
                    "what": "sensor",
                    "product": "sensor-contact-v1",
                    "size": rel_b.len(),
                    "sha256": sha256_hex(&rel_b),
                }
            ]
        });
        std::fs::write(rel_dir.join("manifest.json"), manifest.to_string()).unwrap();

        let mut store = CatalogStore::new(
            dir.join("cache"),
            dir.join("local"),
            CatalogConfig {
                legacy_source: Some(rel_dir.to_string_lossy().into_owned()),
                ..Default::default()
            },
        );
        let (loc_a, loc_b) = (mk_slot(0, brd, 11), mk_slot(1, brd, 11));
        store
            .register_local_artifact(
                "local-v11",
                "sensor-contact-v1",
                Some("v0.2.11"),
                None,
                vec![
                    ("slot-a.img".into(), loc_a.clone()),
                    ("slot-b.img".into(), loc_b.clone()),
                ],
            )
            .unwrap();

        let pairs = store.cached_sensor_slot_pairs("sensor-contact-v1");
        assert_eq!(pairs.len(), 2);
        assert_eq!(pairs[0], [loc_a, loc_b]);
        assert_eq!(pairs[1], [rel_a, rel_b]);
        assert!(store.cached_sensor_slot_pairs("sensor-motion-v1").is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
