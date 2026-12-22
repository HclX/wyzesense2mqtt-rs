//! Deterministic OTA upgrade policy resolver & local manual overrides.
//!
//! Precedence chain (highest to lowest):
//! 1. Local per-device MAC override (`overrides.devices[MAC]`)
//! 2. Local product + version rule (`overrides.rules`)
//! 3. Upstream catalog compatibility rule (`catalog.rules`)
//! 4. Automatic channel policy (latest compatible release for `product`)

use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use ows_host::manifest::sha256_hex;
use serde::{Deserialize, Serialize};

use super::catalog::{repo_for_product, ArtifactSource, Catalog, CatalogRule, LocalArtifact, ReleaseEntry};
use crate::protocol::ows::OwsVersion;

/// Default minimum sensor battery voltage for safe flash erase/write (matches `sensor_app.c` `OTA_MIN_MV`).
pub const DEFAULT_MIN_BATTERY_MV: u32 = 1800;
/// Battery voltage below which we show a warning before starting OTA.
pub const WARN_BATTERY_MV: u32 = 2300;
/// RSSI threshold below which we warn about weak signal during OTA.
pub const WARN_RSSI_DBM: i8 = -85;

/// Per-product minimum raw battery voltage (mV) matching firmware `BOARD_OTA_MIN_MV`.
pub fn default_min_battery_mv(product: &str) -> u32 {
    match product {
        "sensor-contact-v2" => 900,  // single 1.5 V AAA (boosted)
        "sensor-motion-v2" => 1800,  // 2xAAA (boosted)
        _ => DEFAULT_MIN_BATTERY_MV,
    }
}

/// Per-product low-battery warning voltage (mV) matching firmware `BOARD_LOW_BAT_WARN_MV`.
pub fn default_warn_battery_mv(product: &str) -> u32 {
    match product {
        "sensor-contact-v2" => 1150, // single 1.5 V AAA (boosted)
        "sensor-motion-v2" => 2063,  // 2xAAA (boosted)
        _ => WARN_BATTERY_MV,
    }
}

/// Operator-editable overrides file (`config/ota_overrides.yaml`).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct OtaOverrides {
    /// Per-device overrides keyed by uppercase MAC (e.g. `"777B42DF"`).
    #[serde(default)]
    pub devices: BTreeMap<String, DeviceOverride>,
    /// Local product/version rules evaluated ahead of upstream catalog rules.
    #[serde(default)]
    pub rules: Vec<CatalogRule>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct DeviceOverride {
    /// Pin this device to a specific release version in the catalog (e.g. `"v0.2.8"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_version: Option<String>,
    /// Point this device to a local custom artifact ID in `state/firmware/local/`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_artifact: Option<String>,
    /// Override release channel (`"stable"` | `"prerelease"`) for this device.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel: Option<String>,
    /// Suppress updates for this device.
    #[serde(default)]
    pub hold: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

impl OtaOverrides {
    pub fn load_from_yaml(path: &Path) -> Result<Self, String> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {}", path.display(), e))?;
        let mut parsed: Self = serde_yaml::from_str(&text).map_err(|e| format!("{}: {}", path.display(), e))?;
        // Normalize device MAC keys to uppercase
        parsed.devices = parsed
            .devices
            .into_iter()
            .map(|(k, v)| (k.to_ascii_uppercase(), v))
            .collect();
        Ok(parsed)
    }

    pub fn save_to_yaml_atomic(&self, path: &Path) -> Result<(), String> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
        let tmp = path.with_extension("tmp");
        let yaml = serde_yaml::to_string(self).map_err(|e| e.to_string())?;
        std::fs::write(&tmp, yaml).map_err(|e| e.to_string())?;
        std::fs::rename(&tmp, path).map_err(|e| e.to_string())?;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeviceKind {
    Dongle,
    Relay,
    Sensor,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlanStatus {
    UpToDate,
    UpdateAvailable,
    Blocked,
    Held,
    /// Unidentified v1 sensor (could be stock or pre-v0.2.8 OWS without `0xC4` reporting).
    LegacyManual,
    /// No release exists for this product in the catalog.
    Unavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LinkSecurity {
    Authenticated,
    Plaintext,
    LocalUsb,
    LanHttp,
}

/// Snapshot of a single device passed into [`resolve_plan`].
#[derive(Debug, Clone)]
pub struct DeviceSnapshot {
    pub mac: String,
    pub kind: DeviceKind,
    pub product: String,
    pub board_id: Option<u32>,
    pub current_version: Option<String>,
    pub current_version_u32: Option<u32>,
    pub confirmed_ows: bool,
    pub slot: Option<u8>,
    pub probation: bool,
    pub battery_mv: Option<u32>,
    pub rssi: Option<i8>,
    pub gateway_mac: Option<String>,
    pub gateway_version: Option<String>,
    pub gateway_ota_supported: bool,
    pub link_authenticated: bool,
    /// True when the sensor's owning gateway currently holds `K_net` (`net_key_loaded == true`) (#93).
    pub gateway_has_key: bool,
}

/// Resolved upgrade plan returned to the UI, API, and OTA executor.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UpgradePlan {
    pub mac: String,
    pub kind: DeviceKind,
    pub product: String,
    pub status: PlanStatus,
    pub current_version: Option<String>,
    pub target_version: Option<String>,
    pub target_version_u32: Option<u32>,
    pub artifact_source: Option<ArtifactSource>,
    pub rule_source: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub release_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    pub legacy_button_hint: bool,
    pub link_security: LinkSecurity,
    pub blockers: Vec<String>,
    pub warnings: Vec<String>,
    pub plan_hash: String,
}

/// Evaluates whether `product` matches a rule pattern (`"*"`, `"sensor-*"`, `"sensor-contact-v1"`).
pub fn product_matches(pattern: &str, product: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    if let Some(prefix) = pattern.strip_suffix('*') {
        return product.starts_with(prefix);
    }
    pattern == product
}

/// Evaluates whether a current version matches a constraint string:
/// `"*"`, `"unknown"`, or comma-separated clauses (`"<0.2.8"`, `">=0.2.0, <0.2.6"`, `"==0.2.7"`, `"!=0.2.5"`).
pub fn version_matches(constraint: &str, current: Option<u32>) -> bool {
    let trimmed = constraint.trim();
    if trimmed.is_empty() || trimmed == "*" {
        return true;
    }
    if trimmed.eq_ignore_ascii_case("unknown") {
        return current.is_none();
    }
    let Some(cur) = current else {
        return false;
    };
    for clause in trimmed.split(',') {
        let c = clause.trim();
        if c.is_empty() {
            continue;
        }
        let (op, ver_str) = if let Some(rest) = c.strip_prefix(">=") {
            (">=", rest)
        } else if let Some(rest) = c.strip_prefix("<=") {
            ("<=", rest)
        } else if let Some(rest) = c.strip_prefix("==") {
            ("==", rest)
        } else if let Some(rest) = c.strip_prefix("!=") {
            ("!=", rest)
        } else if let Some(rest) = c.strip_prefix('>') {
            (">", rest)
        } else if let Some(rest) = c.strip_prefix('<') {
            ("<", rest)
        } else {
            ("==", c)
        };
        let Some(target) = OwsVersion::parse(ver_str).map(|v| v.0) else {
            return false;
        };
        let ok = match op {
            ">=" => cur >= target,
            "<=" => cur <= target,
            "==" => cur == target,
            "!=" => cur != target,
            ">" => cur > target,
            "<" => cur < target,
            _ => false,
        };
        if !ok {
            return false;
        }
    }
    true
}

fn rule_matches(rule: &CatalogRule, dev: &DeviceSnapshot) -> bool {
    if !product_matches(&rule.product, &dev.product) {
        return false;
    }
    if let Some(want_brd) = &rule.board_id {
        let clean = want_brd.trim().trim_start_matches("0x").trim_start_matches("0X");
        let Ok(want) = u32::from_str_radix(clean, 16) else { return false };
        if dev.board_id != Some(want) {
            return false;
        }
    }
    if let Some(constraint) = &rule.from_version {
        if !version_matches(constraint, dev.current_version_u32) {
            return false;
        }
    }
    true
}

fn compute_plan_hash(
    mac: &str,
    product: &str,
    target_version: Option<&str>,
    source: Option<&ArtifactSource>,
) -> String {
    let raw = format!(
        "{}|{}|{}|{}",
        mac,
        product,
        target_version.unwrap_or(""),
        source
            .map(|s| serde_json::to_string(s).unwrap_or_default())
            .unwrap_or_default()
    );
    sha256_hex(raw.as_bytes())[..16].to_string()
}

fn pick_latest_release<'a>(
    catalog: &'a Catalog,
    repo: &str,
    product: &str,
    channel: &str,
) -> Option<&'a ReleaseEntry> {
    catalog
        .releases
        .get(repo)?
        .iter()
        .filter(|r| (channel == "prerelease" || r.channel == "stable") && r.has_product(product))
        .max_by_key(|r| (r.effective_version_u32().unwrap_or(0), r.version.clone()))
}

fn find_release<'a>(catalog: &'a Catalog, repo: &str, version: &str, product: &str) -> Option<&'a ReleaseEntry> {
    catalog
        .releases
        .get(repo)?
        .iter()
        .find(|r| r.version == version && r.has_product(product))
}

/// Resolves the deterministic [`UpgradePlan`] for one device.
pub fn resolve_plan(
    dev: &DeviceSnapshot,
    catalog: &Catalog,
    local_artifacts: &HashMap<String, LocalArtifact>,
    overrides: &OtaOverrides,
    default_channel: &str,
) -> UpgradePlan {
    let mac = dev.mac.to_ascii_uppercase();
    let repo = repo_for_product(&dev.product);
    let link_security = match dev.kind {
        DeviceKind::Dongle => LinkSecurity::LocalUsb,
        DeviceKind::Relay => LinkSecurity::LanHttp,
        DeviceKind::Sensor => {
            if dev.link_authenticated {
                LinkSecurity::Authenticated
            } else {
                LinkSecurity::Plaintext
            }
        }
    };

    let mut blockers = Vec::new();
    let mut warnings = Vec::new();
    let mut legacy_button_hint = false;
    let mut min_gateway_version: Option<String> = None;
    let mut min_battery_mv = default_min_battery_mv(&dev.product);
    let warn_battery_mv = default_warn_battery_mv(&dev.product);
    let mut rule_reason: Option<String> = None;

    // Step 1: Collect matching annotations from upstream catalog rules & local rules
    for rule in catalog.rules.iter().chain(overrides.rules.iter()) {
        if rule.action == "annotate" && rule_matches(rule, dev) {
            if rule.legacy_button_hint {
                legacy_button_hint = true;
            }
            if let Some(mgw) = &rule.min_gateway_version {
                min_gateway_version = Some(mgw.clone());
            }
            if let Some(mv) = rule.min_battery_mv {
                min_battery_mv = min_battery_mv.max(mv);
            }
            if let Some(r) = &rule.reason {
                if rule_reason.is_none() {
                    rule_reason = Some(r.clone());
                }
            }
        }
    }

    // Step 2: Resolve target through the 4-tier precedence chain
    let device_ovr = overrides.devices.get(&mac);
    if let Some(ovr) = device_ovr {
        if ovr.hold {
            let reason = ovr.note.clone().or_else(|| Some("Held by local device override".into()));
            return UpgradePlan {
                mac: mac.clone(),
                kind: dev.kind,
                product: dev.product.clone(),
                status: PlanStatus::Held,
                current_version: dev.current_version.clone(),
                target_version: None,
                target_version_u32: None,
                artifact_source: None,
                rule_source: format!("Device override (hold) for {}", mac),
                reason,
                release_url: None,
                summary: None,
                legacy_button_hint: false,
                link_security,
                blockers: vec!["Updates are held for this device by a manual override".into()],
                warnings: vec![],
                plan_hash: compute_plan_hash(&mac, &dev.product, None, None),
            };
        }
    }

    struct ChosenTarget {
        version: String,
        version_u32: Option<u32>,
        board_id: Option<u32>,
        source: ArtifactSource,
        rule_source: String,
        release_url: Option<String>,
        summary: Option<String>,
        explicit_override: bool,
    }

    let mut chosen: Option<ChosenTarget> = None;
    let mut blocked_by: Option<(String, String)> = None;
    let mut effective_channel = default_channel.to_string();

    // Tier 1: Local device MAC override
    if let Some(ovr) = device_ovr {
        if let Some(ch) = &ovr.channel {
            effective_channel = ch.clone();
        }
        if let Some(local_id) = &ovr.local_artifact {
            match local_artifacts.get(local_id) {
                Some(art) if art.product == dev.product => {
                    if let Some(note) = &ovr.note {
                        rule_reason = Some(note.clone());
                    }
                    chosen = Some(ChosenTarget {
                        version: art.version.clone(),
                        version_u32: art.effective_version_u32(),
                        board_id: art.board_id,
                        source: ArtifactSource::LocalArtifact { id: art.id.clone() },
                        rule_source: format!("Device override (local: {})", art.id),
                        release_url: None,
                        summary: art.note.clone(),
                        explicit_override: true,
                    });
                }
                Some(art) => {
                    blocked_by = Some((
                        format!("Device override ({})", mac),
                        format!("local artifact {} is for {}, not {}", art.id, art.product, dev.product),
                    ));
                }
                None => {
                    blocked_by = Some((
                        format!("Device override ({})", mac),
                        format!("local artifact {:?} does not exist", local_id),
                    ));
                }
            }
        } else if let Some(target_ver) = &ovr.target_version {
            match find_release(catalog, repo, target_ver, &dev.product) {
                Some(rel) => {
                    if let Some(note) = &ovr.note {
                        rule_reason = Some(note.clone());
                    }
                    chosen = Some(ChosenTarget {
                        version: rel.version.clone(),
                        version_u32: rel.effective_version_u32(),
                        board_id: None,
                        source: ArtifactSource::CatalogRelease { repo: repo.into(), version: rel.version.clone() },
                        rule_source: format!("Device override ({})", mac),
                        release_url: (!rel.release_url.is_empty()).then(|| rel.release_url.clone()),
                        summary: (!rel.summary.is_empty()).then(|| rel.summary.clone()),
                        explicit_override: true,
                    });
                }
                None => {
                    blocked_by = Some((
                        format!("Device override ({})", mac),
                        format!("release {} for {} is not in the catalog", target_ver, dev.product),
                    ));
                }
            }
        }
    }

    // Tier 2 & 3: Local version rules, then upstream catalog rules
    if chosen.is_none() && blocked_by.is_none() {
        let tiered_rules = overrides
            .rules
            .iter()
            .map(|r| ("Local rule", r, true))
            .chain(catalog.rules.iter().map(|r| ("Catalog rule", r, false)));

        for (tier_label, rule, is_local) in tiered_rules {
            if rule.action == "annotate" || !rule_matches(rule, dev) {
                continue;
            }
            if rule.legacy_button_hint {
                legacy_button_hint = true;
            }
            if let Some(mgw) = &rule.min_gateway_version {
                min_gateway_version = Some(mgw.clone());
            }
            if let Some(mv) = rule.min_battery_mv {
                min_battery_mv = min_battery_mv.max(mv);
            }
            if let Some(r) = &rule.reason {
                rule_reason = Some(r.clone());
            }

            if rule.action == "block" {
                blocked_by = Some((
                    format!("{}: {}", tier_label, rule.id),
                    rule.reason.clone().unwrap_or_else(|| "Blocked by compatibility rule".into()),
                ));
                break;
            }

            if rule.action == "target" {
                if let Some(local_id) = &rule.local_artifact {
                    match local_artifacts.get(local_id) {
                        Some(art) if art.product == dev.product => {
                            chosen = Some(ChosenTarget {
                                version: art.version.clone(),
                                version_u32: art.effective_version_u32(),
                                board_id: art.board_id,
                                source: ArtifactSource::LocalArtifact { id: art.id.clone() },
                                rule_source: format!("{}: {} (local: {})", tier_label, rule.id, art.id),
                                release_url: None,
                                summary: art.note.clone(),
                                explicit_override: is_local,
                            });
                        }
                        _ => {
                            blocked_by = Some((
                                format!("{}: {}", tier_label, rule.id),
                                format!("local artifact {:?} is missing or wrong product", local_id),
                            ));
                        }
                    }
                    break;
                }
                if let Some(target_ver) = &rule.target_version {
                    match find_release(catalog, repo, target_ver, &dev.product) {
                        Some(rel) => {
                            chosen = Some(ChosenTarget {
                                version: rel.version.clone(),
                                version_u32: rel.effective_version_u32(),
                                board_id: None,
                                source: ArtifactSource::CatalogRelease { repo: repo.into(), version: rel.version.clone() },
                                rule_source: format!("{}: {}", tier_label, rule.id),
                                release_url: (!rel.release_url.is_empty()).then(|| rel.release_url.clone()),
                                summary: (!rel.summary.is_empty()).then(|| rel.summary.clone()),
                                explicit_override: is_local,
                            });
                        }
                        None => {
                            blocked_by = Some((
                                format!("{}: {}", tier_label, rule.id),
                                format!("rule target {} for {} is not in the catalog", target_ver, dev.product),
                            ));
                        }
                    }
                    break;
                }
            }
        }
    }

    // Tier 4: Automatic channel policy (latest release containing this product)
    if chosen.is_none() && blocked_by.is_none() {
        if let Some(rel) = pick_latest_release(catalog, repo, &dev.product, &effective_channel) {
            chosen = Some(ChosenTarget {
                version: rel.version.clone(),
                version_u32: rel.effective_version_u32(),
                board_id: None,
                source: ArtifactSource::CatalogRelease { repo: repo.into(), version: rel.version.clone() },
                rule_source: format!("Auto (latest {})", effective_channel),
                release_url: (!rel.release_url.is_empty()).then(|| rel.release_url.clone()),
                summary: (!rel.summary.is_empty()).then(|| rel.summary.clone()),
                explicit_override: false,
            });
        }
    }

    if let Some((rule_source, why)) = blocked_by {
        blockers.push(why.clone());
        return UpgradePlan {
            mac: mac.clone(),
            kind: dev.kind,
            product: dev.product.clone(),
            status: PlanStatus::Blocked,
            current_version: dev.current_version.clone(),
            target_version: None,
            target_version_u32: None,
            artifact_source: None,
            rule_source,
            reason: Some(why),
            release_url: None,
            summary: None,
            legacy_button_hint,
            link_security,
            blockers,
            warnings,
            plan_hash: compute_plan_hash(&mac, &dev.product, None, None),
        };
    }

    let Some(target) = chosen else {
        return UpgradePlan {
            mac: mac.clone(),
            kind: dev.kind,
            product: dev.product.clone(),
            status: PlanStatus::Unavailable,
            current_version: dev.current_version.clone(),
            target_version: None,
            target_version_u32: None,
            artifact_source: None,
            rule_source: "No matching release".into(),
            reason: Some(format!("No release available for {}", dev.product)),
            release_url: None,
            summary: None,
            legacy_button_hint,
            link_security,
            blockers: vec![format!("No firmware release found for {}", dev.product)],
            warnings,
            plan_hash: compute_plan_hash(&mac, &dev.product, None, None),
        };
    };

    // Step 3: Pre-flight checks & status computation
    let mut status = match dev.kind {
        DeviceKind::Sensor => {
            if !dev.confirmed_ows {
                // Unknown v1 sensor: could be stock or pre-v0.2.8 OWS.
                // Never show automatic "update available" spam; expose manual legacy option.
                if target.explicit_override {
                    PlanStatus::UpdateAvailable
                } else {
                    PlanStatus::LegacyManual
                }
            } else if dev.slot.is_none() {
                blockers.push("This sensor runs a single-image build without dual OTA slots and cannot update over the air".into());
                PlanStatus::Blocked
            } else {
                match (dev.current_version_u32, target.version_u32) {
                    (Some(cur), Some(tgt)) if tgt > cur => PlanStatus::UpdateAvailable,
                    (Some(cur), Some(tgt)) if tgt == cur => PlanStatus::UpToDate,
                    // Running a newer build than the automatic catalog latest (e.g. dev/hotfix) is up to date,
                    // not a blocked downgrade; only explicit overrides/local rules targeting an older version block.
                    (Some(_cur), Some(_tgt)) if !target.explicit_override => PlanStatus::UpToDate,
                    (Some(cur), Some(tgt)) => {
                        blockers.push(format!(
                            "Target {} ({}) is not newer than current {} ({}): CC1310 sensor bootloader rejects downgrades or same-version OTA",
                            target.version, tgt, OwsVersion(cur), cur
                        ));
                        PlanStatus::Blocked
                    }
                    _ => PlanStatus::UpdateAvailable,
                }
            }
        }
        DeviceKind::Dongle => {
            let cur_str = dev.current_version.as_deref().unwrap_or("");
            if !dev.confirmed_ows {
                // Stock USB dongle -> can install OWS
                PlanStatus::UpdateAvailable
            } else if cur_str == target.version
                || (dev.current_version_u32.is_some() && dev.current_version_u32 == target.version_u32)
                || (!target.explicit_override
                    && matches!((dev.current_version_u32, target.version_u32), (Some(cur), Some(tgt)) if cur > tgt))
            {
                PlanStatus::UpToDate
            } else {
                PlanStatus::UpdateAvailable
            }
        }
        DeviceKind::Relay => {
            let cur_str = dev.current_version.as_deref().unwrap_or("");
            if cur_str.starts_with(&target.version)
                || (dev.current_version_u32.is_some() && dev.current_version_u32 == target.version_u32)
                || (!target.explicit_override
                    && matches!((dev.current_version_u32, target.version_u32), (Some(cur), Some(tgt)) if cur > tgt))
            {
                PlanStatus::UpToDate
            } else {
                PlanStatus::UpdateAvailable
            }
        }
    };

    // Sensor-specific pre-flight checks
    if dev.kind == DeviceKind::Sensor {
        if !dev.gateway_ota_supported {
            blockers.push("Owning gateway does not support OpenWyzeSense sensor OTA (update the gateway first)".into());
        }
        if let Some(min_gw) = &min_gateway_version {
            let min_u32 = OwsVersion::parse(min_gw).map(|v| v.0);
            let gw_u32 = dev.gateway_version.as_deref().and_then(OwsVersion::parse).map(|v| v.0);
            if let Some(need) = min_u32 {
                if gw_u32.is_none_or(|cur| cur < need) {
                    blockers.push(format!(
                        "Requires gateway firmware {} or newer (current: {}) — update the gateway first",
                        min_gw,
                        dev.gateway_version.as_deref().unwrap_or("unknown")
                    ));
                }
            }
        }
        if let (Some(dev_brd), Some(art_brd)) = (dev.board_id, target.board_id) {
            if dev_brd != art_brd {
                blockers.push(format!(
                    "Board ID mismatch: sensor is {:08X}, custom firmware is {:08X}",
                    dev_brd, art_brd
                ));
            }
        }
        if let Some(mv) = dev.battery_mv {
            if mv < min_battery_mv {
                warnings.push(format!(
                    "Battery voltage is {:.2} V (minimum {:.2} V required — sensor will refuse flash writes until battery is replaced)",
                    mv as f32 / 1000.0,
                    min_battery_mv as f32 / 1000.0
                ));
            } else if mv < warn_battery_mv {
                warnings.push(format!(
                    "Battery voltage is low ({:.2} V); OTA may abort if voltage sags under RF load",
                    mv as f32 / 1000.0
                ));
            }
        }
        if let Some(rssi) = dev.rssi {
            if rssi < WARN_RSSI_DBM {
                warnings.push(format!("Weak signal ({} dBm); OTA may take longer or retry blocks", rssi));
            }
        }
        if dev.probation {
            warnings.push("Sensor is still on boot probation (wait ~60 s for it to confirm its current firmware)".into());
        }
        if !dev.link_authenticated {
            if dev.gateway_has_key {
                warnings.push(
                    "Sensor not yet enrolled in secured link (re-pair once to enable AES-CCM authentication)"
                        .into(),
                );
            } else {
                warnings.push(
                    "Plaintext link (no network key configured): OTA runs without link-layer authentication"
                        .into(),
                );
            }
        }
        if legacy_button_hint || (!dev.confirmed_ows && status == PlanStatus::LegacyManual) {
            warnings.push(
                "Legacy pre-v0.2.8 firmware still requires one final short button press (< 1 s) to accept this update; later updates apply automatically on check-in."
                    .into(),
            );
            legacy_button_hint = true;
        }
    }

    if !blockers.is_empty() && status == PlanStatus::UpdateAvailable {
        status = PlanStatus::Blocked;
    }

    let plan_hash = compute_plan_hash(&mac, &dev.product, Some(&target.version), Some(&target.source));
    UpgradePlan {
        mac,
        kind: dev.kind,
        product: dev.product.clone(),
        status,
        current_version: dev.current_version.clone(),
        target_version: Some(target.version),
        target_version_u32: target.version_u32,
        artifact_source: Some(target.source),
        rule_source: target.rule_source,
        reason: rule_reason,
        release_url: target.release_url,
        summary: target.summary,
        legacy_button_hint,
        link_security,
        blockers,
        warnings,
        plan_hash,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::firmware::catalog::{REPO_OWS, REPO_RELAY};
    use ows_host::manifest::ManifestFile;

    fn dummy_sensor_release(version: &str, channel: &str) -> ReleaseEntry {
        ReleaseEntry {
            version: version.into(),
            version_u32: OwsVersion::parse(version).map(|v| v.0),
            channel: channel.into(),
            published_at: String::new(),
            release_url: format!("https://example.invalid/{}", version),
            summary: format!("Release {}", version),
            base_url: format!("https://example.invalid/dl/{}", version),
            manifest_url: String::new(),
            files: vec![
                ManifestFile {
                    file: format!("ows-sensor-contact-v1-slot-a-{}.img", version),
                    device: "Wyze v1 contact".into(),
                    what: "sensor: slot A".into(),
                    board: Some("wyze_contact_v1".into()),
                    product: Some("sensor-contact-v1".into()),
                    size: 100,
                    sha256: "0".repeat(64),
                },
                ManifestFile {
                    file: format!("ows-sensor-contact-v1-slot-b-{}.img", version),
                    device: "Wyze v1 contact".into(),
                    what: "sensor: slot B".into(),
                    board: Some("wyze_contact_v1".into()),
                    product: Some("sensor-contact-v1".into()),
                    size: 100,
                    sha256: "0".repeat(64),
                },
            ],
        }
    }

    fn base_sensor(ver: &str) -> DeviceSnapshot {
        DeviceSnapshot {
            mac: "777B42DF".into(),
            kind: DeviceKind::Sensor,
            product: "sensor-contact-v1".into(),
            board_id: Some(crate::protocol::ows::board_id_of("wyze_contact_v1")),
            current_version: Some(ver.into()),
            current_version_u32: OwsVersion::parse(ver).map(|v| v.0),
            confirmed_ows: true,
            slot: Some(0),
            probation: false,
            battery_mv: Some(3000),
            rssi: Some(-55),
            gateway_mac: Some("GWAAAAAA".into()),
            gateway_version: Some("v0.2.8".into()),
            gateway_ota_supported: true,
            link_authenticated: false,
            gateway_has_key: false,
        }
    }

    #[test]
    fn version_constraint_evaluation() {
        let v027 = OwsVersion::parse("v0.2.7").map(|v| v.0);
        let v028 = OwsVersion::parse("v0.2.8").map(|v| v.0);
        assert!(version_matches("<0.2.8", v027));
        assert!(!version_matches("<0.2.8", v028));
        assert!(version_matches(">=0.2.0, <0.2.8", v027));
        assert!(version_matches("==0.2.8", v028));
        assert!(version_matches("unknown", None));
        assert!(!version_matches("unknown", v027));
    }

    #[test]
    fn auto_picks_latest_stable_and_warns_plaintext() {
        let mut cat = Catalog::default();
        cat.releases.insert(
            REPO_OWS.into(),
            vec![
                dummy_sensor_release("v0.3.0-rc1", "prerelease"),
                dummy_sensor_release("v0.2.9", "stable"),
                dummy_sensor_release("v0.2.8", "stable"),
            ],
        );
        let plan = resolve_plan(&base_sensor("v0.2.8"), &cat, &HashMap::new(), &OtaOverrides::default(), "stable");
        assert_eq!(plan.status, PlanStatus::UpdateAvailable);
        assert_eq!(plan.target_version.as_deref(), Some("v0.2.9"));
        assert_eq!(plan.link_security, LinkSecurity::Plaintext);
        assert!(plan.warnings.iter().any(|w| w.contains("Plaintext link")));
    }

    #[test]
    fn stepping_stone_rule_and_mac_override_precedence() {
        let mut cat = Catalog::default();
        cat.releases.insert(
            REPO_OWS.into(),
            vec![
                dummy_sensor_release("v0.3.0", "stable"),
                dummy_sensor_release("v0.2.8", "stable"),
            ],
        );
        cat.rules.push(CatalogRule {
            id: "step-to-028".into(),
            product: "sensor-contact-v1".into(),
            board_id: None,
            from_version: Some("<0.2.8".into()),
            action: "target".into(),
            target_version: Some("v0.2.8".into()),
            local_artifact: None,
            min_gateway_version: Some("v0.2.8".into()),
            min_battery_mv: None,
            legacy_button_hint: true,
            reason: Some("Upgrade via v0.2.8 first".into()),
        });

        // Sensor on v0.2.6 follows stepping stone -> v0.2.8
        let p1 = resolve_plan(&base_sensor("v0.2.6"), &cat, &HashMap::new(), &OtaOverrides::default(), "stable");
        assert_eq!(p1.status, PlanStatus::UpdateAvailable);
        assert_eq!(p1.target_version.as_deref(), Some("v0.2.8"));
        assert!(p1.legacy_button_hint);

        // MAC override beats catalog rule -> pin to v0.3.0
        let mut ovr = OtaOverrides::default();
        ovr.devices.insert(
            "777B42DF".into(),
            DeviceOverride { target_version: Some("v0.3.0".into()), ..Default::default() },
        );
        let p2 = resolve_plan(&base_sensor("v0.2.6"), &cat, &HashMap::new(), &ovr, "stable");
        assert_eq!(p2.status, PlanStatus::UpdateAvailable);
        assert_eq!(p2.target_version.as_deref(), Some("v0.3.0"));
        assert!(p2.rule_source.contains("Device override"));

        // Gateway version check blocks if gateway < v0.2.8
        let mut dev_old_gw = base_sensor("v0.2.6");
        dev_old_gw.gateway_version = Some("v0.2.7".into());
        let p3 = resolve_plan(&dev_old_gw, &cat, &HashMap::new(), &OtaOverrides::default(), "stable");
        assert_eq!(p3.status, PlanStatus::Blocked);
        assert!(p3.blockers.iter().any(|b| b.contains("Requires gateway firmware v0.2.8")));
    }

    #[test]
    fn sensor_downgrade_is_blocked_and_unknown_v1_is_legacy_manual() {
        let mut cat = Catalog::default();
        cat.releases.insert(REPO_OWS.into(), vec![dummy_sensor_release("v0.2.7", "stable")]);
        let mut ovr = OtaOverrides::default();
        ovr.devices.insert(
            "777B42DF".into(),
            DeviceOverride { target_version: Some("v0.2.7".into()), ..Default::default() },
        );
        let p_down = resolve_plan(&base_sensor("v0.2.8"), &cat, &HashMap::new(), &ovr, "stable");
        assert_eq!(p_down.status, PlanStatus::Blocked);
        assert!(p_down.blockers.iter().any(|b| b.contains("rejects downgrades")));

        let mut stock_or_legacy = base_sensor("v0.2.7");
        stock_or_legacy.confirmed_ows = false;
        stock_or_legacy.current_version = None;
        stock_or_legacy.current_version_u32 = None;
        let p_legacy = resolve_plan(&stock_or_legacy, &cat, &HashMap::new(), &OtaOverrides::default(), "stable");
        assert_eq!(p_legacy.status, PlanStatus::LegacyManual);
    }

    #[test]
    fn relay_resolves_from_relay_repo() {
        let mut cat = Catalog::default();
        cat.releases.insert(
            REPO_RELAY.into(),
            vec![ReleaseEntry {
                version: "v0.1.0".into(),
                version_u32: OwsVersion::parse("v0.1.0").map(|v| v.0),
                channel: "stable".into(),
                published_at: String::new(),
                release_url: String::new(),
                summary: String::new(),
                base_url: "https://example.invalid/relay".into(),
                manifest_url: String::new(),
                files: vec![ManifestFile {
                    file: "ows-relay-esp32-ota-v0.1.0.bin".into(),
                    device: "ESP32".into(),
                    what: "relay".into(),
                    board: None,
                    product: Some("relay-esp32-ota".into()),
                    size: 1000,
                    sha256: "0".repeat(64),
                }],
            }],
        );
        let relay = DeviceSnapshot {
            mac: "7788CCF6".into(),
            kind: DeviceKind::Relay,
            product: "relay-esp32-ota".into(),
            board_id: None,
            current_version: Some("v0.0.9 (ota_0)".into()),
            current_version_u32: OwsVersion::parse("v0.0.9").map(|v| v.0),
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
        };
        let plan = resolve_plan(&relay, &cat, &HashMap::new(), &OtaOverrides::default(), "stable");
        assert_eq!(plan.status, PlanStatus::UpdateAvailable);
        assert_eq!(plan.target_version.as_deref(), Some("v0.1.0"));
    }

    #[test]
    fn newer_than_catalog_auto_is_up_to_date_not_blocked() {
        let mut cat = Catalog::default();
        cat.releases.insert(
            REPO_OWS.into(),
            vec![
                dummy_sensor_release("v0.2.9", "stable"),
                dummy_sensor_release("v0.2.8", "stable"),
            ],
        );

        // Sensor running dev/hotfix v0.2.11 under Auto (latest stable) -> UpToDate, zero blockers
        let s_newer = base_sensor("v0.2.11");
        let p_auto = resolve_plan(&s_newer, &cat, &HashMap::new(), &OtaOverrides::default(), "stable");
        assert_eq!(p_auto.status, PlanStatus::UpToDate);
        assert!(p_auto.blockers.is_empty(), "unexpected blockers: {:?}", p_auto.blockers);

        // Explicit device override targeting older v0.2.8 -> still Blocked by bootloader rule
        let mut ov = OtaOverrides::default();
        ov.devices.insert(
            "777B42DF".into(),
            DeviceOverride {
                target_version: Some("v0.2.8".into()),
                ..Default::default()
            },
        );
        let p_downgrade = resolve_plan(&s_newer, &cat, &HashMap::new(), &ov, "stable");
        assert_eq!(p_downgrade.status, PlanStatus::Blocked);
        assert!(p_downgrade.blockers.iter().any(|b| b.contains("rejects downgrades")));

        // Dongle running newer build than catalog under Auto -> UpToDate (no auto-downgrade)
        let mut dongle_cat = Catalog::default();
        dongle_cat.releases.insert(
            REPO_OWS.into(),
            vec![ReleaseEntry {
                version: "v0.2.9".into(),
                version_u32: OwsVersion::parse("v0.2.9").map(|v| v.0),
                channel: "stable".into(),
                published_at: String::new(),
                release_url: String::new(),
                summary: String::new(),
                base_url: "https://example.invalid/v0.2.9".into(),
                manifest_url: String::new(),
                files: vec![ManifestFile {
                    file: "ows-gateway-dongle-v0.2.9.bin".into(),
                    device: "Dongle".into(),
                    what: "gateway".into(),
                    board: None,
                    product: Some("gateway-dongle".into()),
                    size: 40000,
                    sha256: "0".repeat(64),
                }],
            }],
        );
        let dongle = DeviceSnapshot {
            mac: "77A85A36".into(),
            kind: DeviceKind::Dongle,
            product: "gateway-dongle".into(),
            board_id: None,
            current_version: Some("v0.2.11".into()),
            current_version_u32: OwsVersion::parse("v0.2.11").map(|v| v.0),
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
        };
        let p_dongle = resolve_plan(&dongle, &dongle_cat, &HashMap::new(), &OtaOverrides::default(), "stable");
        assert_eq!(p_dongle.status, PlanStatus::UpToDate);
    }

    #[test]
    fn per_board_battery_thresholds_for_boosted_v2_sensors() {
        let mut cat = Catalog::default();
        cat.releases.insert(
            REPO_OWS.into(),
            vec![ReleaseEntry {
                version: "v0.2.24".into(),
                version_u32: OwsVersion::parse("v0.2.24").map(|v| v.0),
                channel: "stable".into(),
                published_at: String::new(),
                release_url: String::new(),
                summary: String::new(),
                base_url: "https://example.invalid/v0.2.24".into(),
                manifest_url: String::new(),
                files: vec![
                    ManifestFile {
                        file: "ows-sensor-contact-v2-slot-a.img".into(),
                        device: "Wyze v2 contact".into(),
                        what: "sensor: slot A".into(),
                        board: Some("wyze_contact_v2".into()),
                        product: Some("sensor-contact-v2".into()),
                        size: 53000,
                        sha256: "0".repeat(64),
                    },
                    ManifestFile {
                        file: "ows-sensor-contact-v2-slot-b.img".into(),
                        device: "Wyze v2 contact".into(),
                        what: "sensor: slot B".into(),
                        board: Some("wyze_contact_v2".into()),
                        product: Some("sensor-contact-v2".into()),
                        size: 53000,
                        sha256: "0".repeat(64),
                    },
                    ManifestFile {
                        file: "ows-sensor-motion-v2-slot-a.img".into(),
                        device: "Wyze v2 motion".into(),
                        what: "sensor: slot A".into(),
                        board: Some("wyze_motion_v2".into()),
                        product: Some("sensor-motion-v2".into()),
                        size: 53000,
                        sha256: "1".repeat(64),
                    },
                    ManifestFile {
                        file: "ows-sensor-motion-v2-slot-b.img".into(),
                        device: "Wyze v2 motion".into(),
                        what: "sensor: slot B".into(),
                        board: Some("wyze_motion_v2".into()),
                        product: Some("sensor-motion-v2".into()),
                        size: 53000,
                        sha256: "1".repeat(64),
                    },
                    ManifestFile {
                        file: "ows-sensor-contact-v1-slot-a.img".into(),
                        device: "Wyze v1 contact".into(),
                        what: "sensor: slot A".into(),
                        board: Some("wyze_contact_v1".into()),
                        product: Some("sensor-contact-v1".into()),
                        size: 53000,
                        sha256: "2".repeat(64),
                    },
                    ManifestFile {
                        file: "ows-sensor-contact-v1-slot-b.img".into(),
                        device: "Wyze v1 contact".into(),
                        what: "sensor: slot B".into(),
                        board: Some("wyze_contact_v1".into()),
                        product: Some("sensor-contact-v1".into()),
                        size: 53000,
                        sha256: "2".repeat(64),
                    },
                ],
            }],
        );
        let mk = |product: &str, mv: u32| DeviceSnapshot {
            mac: "77BD514D".into(),
            kind: DeviceKind::Sensor,
            product: product.into(),
            board_id: None,
            current_version: Some("v0.2.23".into()),
            current_version_u32: OwsVersion::parse("v0.2.23").map(|v| v.0),
            confirmed_ows: true,
            slot: Some(0),
            probation: false,
            battery_mv: Some(mv),
            rssi: Some(-62),
            gateway_mac: Some("77A85A36".into()),
            gateway_version: Some("v0.2.24".into()),
            gateway_ota_supported: true,
            link_authenticated: true,
            gateway_has_key: true,
        };
        // Fresh 1xAAA contact-v2 (1.53 V): zero battery warnings!
        let c_ok = resolve_plan(&mk("sensor-contact-v2", 1531), &cat, &HashMap::new(), &OtaOverrides::default(), "stable");
        assert_eq!(c_ok.status, PlanStatus::UpdateAvailable);
        assert!(c_ok.warnings.iter().all(|w| !w.contains("Battery")), "unexpected warning: {:?}", c_ok.warnings);
        // Low 1xAAA contact-v2 (1.05 V): low warning, not below 0.90 V minimum.
        let c_low = resolve_plan(&mk("sensor-contact-v2", 1050), &cat, &HashMap::new(), &OtaOverrides::default(), "stable");
        assert!(c_low.warnings.iter().any(|w| w.contains("low")));
        // Critical 1xAAA contact-v2 (0.85 V): minimum 0.90 V warning.
        let c_crit = resolve_plan(&mk("sensor-contact-v2", 850), &cat, &HashMap::new(), &OtaOverrides::default(), "stable");
        assert!(c_crit.warnings.iter().any(|w| w.contains("minimum 0.90 V")));
        // 2xAAA motion-v2 (2.20 V): no warning (above 2.063 V warn); 1.95 V warns low; 1.75 V warns minimum 1.80 V.
        assert!(resolve_plan(&mk("sensor-motion-v2", 2200), &cat, &HashMap::new(), &OtaOverrides::default(), "stable")
            .warnings.iter().all(|w| !w.contains("Battery")));
        assert!(resolve_plan(&mk("sensor-motion-v2", 1950), &cat, &HashMap::new(), &OtaOverrides::default(), "stable")
            .warnings.iter().any(|w| w.contains("low")));
        assert!(resolve_plan(&mk("sensor-motion-v2", 1750), &cat, &HashMap::new(), &OtaOverrides::default(), "stable")
            .warnings.iter().any(|w| w.contains("minimum 1.80 V")));
        // Standard 3 V contact-v1 (1.53 V) still warns minimum 1.80 V.
        assert!(resolve_plan(&mk("sensor-contact-v1", 1531), &cat, &HashMap::new(), &OtaOverrides::default(), "stable")
            .warnings.iter().any(|w| w.contains("minimum 1.80 V")));
    }
}
