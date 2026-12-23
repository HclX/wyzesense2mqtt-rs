//! Sensor updates over the air through an OpenWyzeSense gateway, against the
//! virtual dongle's emulation of the gateway's update messages.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::mpsc;
use wyzesense2mqtt_rs::engine::{Engine, EnginesMap};
use wyzesense2mqtt_rs::firmware::{Firmware, SensorJob, SensorState};
use wyzesense2mqtt_rs::local_dongle::LocalDongles;
use wyzesense2mqtt_rs::protocol::ows::{self, NetworkIdentity, NvSensor};
use wyzesense2mqtt_rs::protocol::sensor::SensorManager;
use wyzesense2mqtt_rs::roaming::{Roaming, RoamingConfig};
use wyzesense2mqtt_rs::transport::virtual_dongle::VirtualDongle;

const GW: &str = "GWAAAAAA";
const S: &str = "777B42DF";
const NET: NetworkIdentity = NetworkIdentity { pan: 0x65FE, short: 0, ext: 0x00124B00E2E0000A };

/// A slot image as tools/slot_image.py makes it: header, then code linked for the slot.
fn slot_image(slot: u32, board: u32, version: u32, code_len: usize) -> Vec<u8> {
    let base = [0x01000u32, 0x0F000][slot as usize];
    let mut code: Vec<u8> = (0..code_len as u32).map(|i| (i * 31 + slot) as u8).collect();
    code[0..4].copy_from_slice(&0x2000_5000u32.to_le_bytes());
    code[4..8].copy_from_slice(&((base + 0x100 + 0x41) | 1).to_le_bytes());
    let mut img = vec![0xFFu8; 0x100];
    img[0..4].copy_from_slice(b"OWSI");
    img[4..8].copy_from_slice(&board.to_le_bytes());
    img[8..12].copy_from_slice(&version.to_le_bytes());
    img[12..16].copy_from_slice(&(code.len() as u32).to_le_bytes());
    img[16..20].copy_from_slice(&crc32fast::hash(&code).to_le_bytes());
    img[20..24].copy_from_slice(&slot.to_le_bytes());
    img.extend_from_slice(&code);
    img
}

fn release_dir(root: &Path, a: &[u8], b: &[u8]) -> PathBuf {
    let dir = root.join("release");
    std::fs::create_dir_all(&dir).unwrap();
    let mut files = Vec::new();
    for (name, img) in [("ows-sensor-contact-v1-slot-a-v0.2.4.img", a), ("ows-sensor-contact-v1-slot-b-v0.2.4.img", b)] {
        std::fs::write(dir.join(name), img).unwrap();
        files.push(serde_json::json!({
            "file": name, "device": "Wyze v1 contact", "what": "sensor", "board": "wyze_contact_v1",
            "product": "sensor-contact-v1", "size": img.len(), "sha256": ows_host::manifest::sha256_hex(img),
        }));
    }
    let manifest = serde_json::json!({ "format": "openwyzesense-release", "version": "v0.2.4", "files": files });
    std::fs::write(dir.join("manifest.json"), manifest.to_string()).unwrap();
    dir
}

struct Ctx {
    firmware: Arc<Firmware>,
    roaming: Arc<Roaming>,
    sm: Arc<Mutex<SensorManager>>,
    gw: VirtualDongle,
    image_a: Vec<u8>,
    dir: PathBuf,
    _exit: tokio::sync::oneshot::Sender<()>,
}

impl Drop for Ctx {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

async fn ctx(tag: &str, ours: bool) -> Ctx {
    ctx_ex(tag, ours, None).await
}

async fn ctx_ex(tag: &str, ours: bool, fast_stall: Option<Duration>) -> Ctx {
    let id = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("w2m_sota_{}_{}", tag, id));
    std::fs::create_dir_all(&dir).unwrap();
    let (a, b) = (slot_image(0, 0x1234_5678, 6, 1000), slot_image(1, 0x1234_5678, 6, 1000));
    let source = release_dir(&dir, &a, &b);

    let (event_tx, event_rx) = mpsc::channel(256);
    std::mem::forget(event_rx);
    let (status_tx, status_rx) = mpsc::channel(64);
    std::mem::forget(status_rx);
    let (broadcast_tx, _) = tokio::sync::broadcast::channel(1024);
    let engines: EnginesMap = Arc::new(tokio::sync::Mutex::new(Default::default()));
    let sm = Arc::new(Mutex::new(SensorManager::new(
        dir.join("sensors.yaml").to_string_lossy().to_string(),
        dir.join("state.yaml").to_string_lossy().to_string(),
    )));
    let roaming = Roaming::new(
        RoamingConfig { probe_timeout: Duration::from_millis(300), ..Default::default() },
        Arc::clone(&engines),
        Arc::clone(&sm),
        broadcast_tx.clone(),
    );

    let gw = if ours {
        VirtualDongle::new(GW, "OWS").with_ows(NET, vec![NvSensor { mac: S.into(), short: 0x0003, sensor_type: 0x01 }])
    } else {
        VirtualDongle::new(GW, "0.0.0.47").with_sensors(vec![S.into()])
    };
    let mut engine = Engine::new(gw.transport(), event_tx.clone());
    let exit = engine.start();
    engine.initialize_handshake().await.unwrap();
    let list = engine.get_sensor_list().await.unwrap();
    {
        let mut mgr = sm.lock().unwrap();
        mgr.assign_dongle(GW, &list);
    }
    engines.lock().await.insert(GW.into(), engine);
    roaming.gateway_connected(GW).await;

    let local = LocalDongles::new(Arc::clone(&engines), Arc::clone(&sm), event_tx, status_tx, broadcast_tx.clone());
    let mut firmware = Firmware::new(
        local,
        engines,
        Some(Arc::clone(&roaming)),
        broadcast_tx,
        &dir.join("state"),
        Some(source.to_string_lossy().to_string()),
    );
    if let Some(stall) = fast_stall {
        firmware = firmware.with_retry_timings(stall, 1, 1, 1, Duration::from_millis(100));
        firmware.spawn_background();
    }
    Ctx { firmware, roaming, sm, gw, image_a: a, dir, _exit: exit }
}

async fn wait(f: &Firmware, what: &str, cond: impl Fn(&SensorJob) -> bool) -> SensorJob {
    for _ in 0..200 {
        if let Some(j) = f.sensor_job() {
            if cond(&j) {
                return j;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {}: {:?}", what, f.sensor_job());
}

#[tokio::test]
async fn a_sensor_takes_its_update_block_by_block() {
    let c = ctx("ok", true).await;
    c.firmware.start_sensor_update(GW, vec![S.into()], "contact-v1").await.unwrap();
    let staged = wait(&c.firmware, "the offer", |j| j.sensors[0].state == SensorState::PendingCheckIn).await;
    assert_eq!(staged.target, "v0.2.4");
    assert_eq!(c.gw.ows().ota_offers, vec![S.to_string()]);
    assert_ne!(c.gw.ows().flags & ows::FLAG_OTA, 0, "the update flag is on while it runs");

    // The sensor (button pressed) asks for slot A block by block.
    let mut off = 0u32;
    while (off as usize) < c.image_a.len() {
        let before = c.gw.ows().ota_data.len();
        c.gw.inject_ota_need(S, 0, off, 96);
        for _ in 0..100 {
            if c.gw.ows().ota_data.len() > before {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        off += 96;
    }
    let j = wait(&c.firmware, "progress", |j| j.sensors[0].state == SensorState::Updating).await;
    assert!(j.sensors[0].total > 0);
    c.gw.inject_ota_done(S, 0);
    let done = wait(&c.firmware, "the end", |j| !j.active()).await;
    assert_eq!(done.sensors[0].state, SensorState::Done, "{:?}", done);

    // What reached the gateway is slot A, whole.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let sim = c.gw.ows();
    let mut got = vec![0u8; c.image_a.len()];
    for (o, d) in &sim.ota_data {
        let o = *o as usize;
        got[o..o + d.len()].copy_from_slice(d);
    }
    assert_eq!(got, c.image_a);
    // Afterwards: offers withdrawn, the update flag as it was.
    assert!(sim.ota_cancels >= 1);
    assert_eq!(sim.flags & ows::FLAG_OTA, 0);
}

#[tokio::test]
async fn a_sensor_that_turns_it_down_is_reported() {
    let c = ctx("refused", true).await;
    c.firmware.start_sensor_update(GW, vec![S.into()], "contact-v1").await.unwrap();
    wait(&c.firmware, "the offer", |j| j.sensors[0].state == SensorState::PendingCheckIn).await;
    c.gw.inject_ota_done(S, 2); // refused: e.g. already on this version
    let done = wait(&c.firmware, "the end", |j| !j.active()).await;
    assert_eq!(done.sensors[0].state, SensorState::Refused);
    assert!(done.sensors[0].message.as_deref().unwrap().contains("already runs this version"));
}

#[tokio::test]
async fn stopping_withdraws_the_offers_and_restores_the_flag() {
    let c = ctx("stop", true).await;
    c.firmware.start_sensor_update(GW, vec![S.into()], "contact-v1").await.unwrap();
    wait(&c.firmware, "the offer", |j| j.sensors[0].state == SensorState::PendingCheckIn).await;
    c.firmware.cancel_sensor_update().unwrap();
    let j = wait(&c.firmware, "the stop", |j| !j.active()).await;
    assert_eq!(format!("{:?}", j.step), "Cancelled");
    assert_eq!(j.sensors[0].state, SensorState::Stopped);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let sim = c.gw.ows();
    assert!(sim.ota_offers.is_empty() && sim.ota_cancels >= 1);
    assert_eq!(sim.flags & ows::FLAG_OTA, 0);
}

#[tokio::test]
async fn only_through_our_gateway() {
    let c = ctx("stock", false).await;
    let err = c.firmware.start_sensor_update(GW, vec![S.into()], "contact-v1").await.unwrap_err();
    assert!(err.contains("OpenWyzeSense"), "{}", err);
}

#[tokio::test]
async fn a_sensor_heard_far_better_elsewhere_goes_through_that_gateway() {
    let c = ctx("where", true).await;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    {
        let mut sm = c.sm.lock().unwrap();
        let s = sm.get_sensors_mut().get_mut(S).unwrap();
        s.heard.insert("GWBEST00".into(), (-48, now));
        s.heard.insert(GW.into(), (-94, now));
    }
    assert_eq!(c.firmware.gateway_for(GW, S), "GWBEST00");
    // Started from GW, it goes to the better gateway (not connected here).
    let err = c.firmware.start_sensor_update(GW, vec![S.into()], "contact-v1").await.unwrap_err();
    assert!(err.contains("GWBEST00"), "{}", err);

    // Heard about as well here: it stays here.
    c.sm.lock().unwrap().get_sensors_mut().get_mut(S).unwrap().heard.insert(GW.into(), (-52, now));
    assert_eq!(c.firmware.gateway_for(GW, S), GW);
    c.firmware.start_sensor_update(GW, vec![S.into()], "contact-v1").await.unwrap();
}

#[tokio::test]
async fn per_sensor_local_artifact_override_and_plan_hash_confirmation() {
    use std::collections::HashMap;
    use wyzesense2mqtt_rs::firmware::{DeviceOverride, PlanStatus};
    use wyzesense2mqtt_rs::protocol::ows::{board_id_of, OwsVersion, SensorInfo};

    let c = ctx("override", true).await;
    let board_id = board_id_of("wyze_contact_v1");
    let v024 = OwsVersion::new(0, 2, 4, 0).0;
    let v029 = OwsVersion::new(0, 2, 9, 0).0;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();

    // Mark sensor as confirmed OWS running v0.2.4 in Slot A
    {
        let mut sm = c.sm.lock().unwrap();
        let s = sm.get_sensors_mut().get_mut(S).unwrap();
        s.sensor_type = wyzesense2mqtt_rs::protocol::telemetry::SensorType::ContactV1;
        s.ows_info = Some(SensorInfo {
            mac: S.into(),
            schema: 1,
            slot: Some(0),
            confirmed: true,
            gw_ours: true,
            ota_window: false,
            secured: false,
            sensor_type: 0x01,
            version_u32: v024,
            board_id,
            rssi: -52,
            reported_at: now,
        });
    }

    // Without override, sensor on v0.2.4 against v0.2.4 catalog is up to date
    let plan0 = c.firmware.plan_for_sensor(S, Some(GW)).await.unwrap();
    assert_eq!(plan0.status, PlanStatus::UpToDate);

    // Register a custom local hotfix artifact (v0.2.9) and bind it to sensor S via MAC override
    let hotfix_a = slot_image(0, board_id, v029, 960);
    let hotfix_b = slot_image(1, board_id, v029, 960);
    let art = c
        .firmware
        .register_local_artifact(
            "contact-hotfix-v0.2.9",
            "sensor-contact-v1",
            None,
            Some("Targeted hotfix for sensor S".into()),
            vec![
                ("hotfix-slot-a.img".into(), hotfix_a.clone()),
                ("hotfix-slot-b.img".into(), hotfix_b.clone()),
            ],
        )
        .await
        .unwrap();
    assert_eq!(art.version, "v0.2.9");
    assert_eq!(art.version_u32, Some(v029));

    c.firmware
        .set_device_override(
            S,
            DeviceOverride {
                local_artifact: Some("contact-hotfix-v0.2.9".into()),
                note: Some("Test targeted hotfix".into()),
                ..Default::default()
            },
        )
        .unwrap();

    let plan = c.firmware.plan_for_sensor(S, Some(GW)).await.unwrap();
    assert_eq!(plan.status, PlanStatus::UpdateAvailable);
    assert_eq!(plan.target_version.as_deref(), Some("v0.2.9"));
    assert!(plan.rule_source.contains("Device override"));

    // Wrong plan_hash or missing MAC in expected_plans is rejected
    let bad_hash = HashMap::from([(S.to_string(), "wronghash".to_string())]);
    assert!(c.firmware.enqueue_sensor_updates(vec![S.into()], Some(GW), Some(&bad_hash)).await.is_err());
    let empty_hashes = HashMap::new();
    assert!(c.firmware.enqueue_sensor_updates(vec![S.into()], Some(GW), Some(&empty_hashes)).await.is_err());

    // Uploading a motion-v1 image under sensor-contact-v1 is rejected by board_id check
    let motion_brd = board_id_of("wyze_motion_v1");
    let wrong_a = slot_image(0, motion_brd, v029, 960);
    let wrong_b = slot_image(1, motion_brd, v029, 960);
    let err = c
        .firmware
        .register_local_artifact(
            "wrong-board-test",
            "sensor-contact-v1",
            None,
            None,
            vec![("a.img".into(), wrong_a), ("b.img".into(), wrong_b)],
        )
        .await
        .unwrap_err();
    assert!(err.contains("board ID mismatch"), "unexpected error: {}", err);

    // Matching plan_hash enqueues and serves the custom hotfix image
    let good_hash = HashMap::from([(S.to_string(), plan.plan_hash.clone())]);
    let queued = c.firmware
        .enqueue_sensor_updates(vec![S.into()], Some(GW), Some(&good_hash))
        .await
        .unwrap();
    assert_eq!(queued[0].from_version_u32, Some(v024));
    wait(&c.firmware, "custom hotfix offer", |j| j.sensors[0].state == SensorState::PendingCheckIn).await;

    let mut off = 0u32;
    while (off as usize) < hotfix_b.len() {
        let before = c.gw.ows().ota_data.len();
        c.gw.inject_ota_need(S, 1, off, 96);
        for _ in 0..100 {
            if c.gw.ows().ota_data.len() > before {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        off += 96;
    }
    c.gw.inject_ota_done(S, 0);
    let done = wait(&c.firmware, "custom hotfix done", |j| !j.active()).await;
    assert_eq!(done.sensors[0].state, SensorState::Done);
    assert!(!c.firmware.history().is_empty());
    assert_eq!(c.firmware.history()[0].target_version.as_deref(), Some("v0.2.9"));
}

#[tokio::test]
async fn launchpad_sensor_identified_by_board_id_and_updated_via_local_artifact() {
    use wyzesense2mqtt_rs::firmware::{DeviceOverride, PlanStatus};
    use wyzesense2mqtt_rs::protocol::ows::{board_id_of, OwsVersion, SensorInfo};

    let c = ctx("launchpad", true).await;
    let lp_brd = board_id_of("LAUNCHXL-CC1310");
    assert_eq!(lp_brd, 0x8A28_DA17);
    let v028 = OwsVersion::new(0, 2, 8, 0).0;
    let v029 = OwsVersion::new(0, 2, 9, 0).0;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();

    {
        let mut sm = c.sm.lock().unwrap();
        let s = sm.get_sensors_mut().get_mut(S).unwrap();
        // LaunchPad defaults to sensor type 0x0E (v2 contact); must still resolve via board_id!
        s.sensor_type = wyzesense2mqtt_rs::protocol::telemetry::SensorType::from(0x0E);
        s.ows_info = Some(SensorInfo {
            mac: S.into(),
            schema: 1,
            slot: Some(0),
            confirmed: true,
            gw_ours: true,
            ota_window: false,
            secured: false,
            sensor_type: 0x0E,
            version_u32: v028,
            board_id: lp_brd,
            rssi: -40,
            reported_at: now,
        });
    }

    let art = c
        .firmware
        .register_local_artifact(
            "launchpad-v0.2.9",
            "sensor-launchpad",
            None,
            Some("LaunchPad test build".into()),
            vec![
                ("lp-slot-a.img".into(), slot_image(0, lp_brd, v029, 960)),
                ("lp-slot-b.img".into(), slot_image(1, lp_brd, v029, 960)),
            ],
        )
        .await
        .unwrap();
    assert_eq!(art.files[0].board.as_deref(), Some("launchxl_cc1310"));

    c.firmware
        .set_device_override(
            S,
            DeviceOverride {
                local_artifact: Some("launchpad-v0.2.9".into()),
                ..Default::default()
            },
        )
        .unwrap();

    let plan = c.firmware.plan_for_sensor(S, Some(GW)).await.unwrap();
    assert_eq!(plan.product, "sensor-launchpad");
    assert_eq!(plan.status, PlanStatus::UpdateAvailable);
    assert_eq!(plan.target_version.as_deref(), Some("v0.2.9"));
}

async fn ctx_fast(tag: &str, stall: Duration) -> Ctx {
    ctx_ex(tag, true, Some(stall)).await
}

async fn wait_queue(
    f: &Firmware,
    what: &str,
    cond: impl Fn(&wyzesense2mqtt_rs::firmware::PendingSensorOta) -> bool,
) -> wyzesense2mqtt_rs::firmware::PendingSensorOta {
    for _ in 0..200 {
        if let Some(q) = f.pending_sensor_queue().into_iter().find(|i| i.mac == S) {
            if cond(&q) {
                return q;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {}: {:?}", what, f.pending_sensor_queue());
}

#[tokio::test]
async fn battery_defer_enters_cooldown_with_mv_and_resumes_after_cooldown() {
    let c = ctx_fast("bat_defer", Duration::from_secs(60)).await;
    c.firmware.start_sensor_update(GW, vec![S.into()], "contact-v1").await.unwrap();
    wait_queue(&c.firmware, "first offer", |q| q.state == SensorState::PendingCheckIn).await;

    c.gw.inject_ota_need(S, 0, 0, 80);
    wait_queue(&c.firmware, "updating", |q| q.state == SensorState::Updating).await;

    // Sensor defers with status 5 (OTA_DEFERRED_BATTERY) and 1968 mV detail
    c.gw.inject_ota_done_detail(S, 5, 1968);
    let cd = wait_queue(&c.firmware, "cooling down", |q| q.state == SensorState::CoolingDown).await;
    assert_eq!(cd.retry_count, 1);
    assert_eq!(cd.last_outcome.as_deref(), Some("deferred_battery"));
    assert_eq!(cd.last_detail_mv, Some(1968));
    assert!(cd.message.as_deref().unwrap().contains("1.97 V"), "{:?}", cd.message);

    // While cooling down, FLAG_OTA must be cleared so other waves aren't blocked
    for _ in 0..40 {
        if c.gw.ows().flags & ows::FLAG_OTA == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(c.gw.ows().flags & ows::FLAG_OTA, 0);

    // After 1s cooldown, supervisor re-queues and re-stages the same target version
    wait_queue(&c.firmware, "re-staged", |q| q.state == SensorState::PendingCheckIn).await;

    // Sensor resumes at non-zero offset (e.g. 512 inside our 1256 B test image)
    c.gw.inject_ota_need(S, 0, 512, 80);
    let res = wait_queue(&c.firmware, "resumed updating", |q| q.state == SensorState::Updating).await;
    assert_eq!(res.resumed_offset, Some(512));

    c.gw.inject_ota_done(S, 0);
    let done = wait_queue(&c.firmware, "done", |q| q.state == SensorState::Done).await;
    assert_eq!(done.retry_count, 1);
}

#[tokio::test]
async fn flash_failure_does_not_auto_retry_and_bad_crc_retries_once() {
    // Status 4 (flash write failure): terminal Failed immediately, no cooldown
    let c = ctx_fast("flash_fail", Duration::from_secs(60)).await;
    c.firmware.start_sensor_update(GW, vec![S.into()], "contact-v1").await.unwrap();
    wait_queue(&c.firmware, "offer", |q| q.state == SensorState::PendingCheckIn).await;
    c.gw.inject_ota_done(S, 4);
    let failed = wait_queue(&c.firmware, "flash failed", |q| q.state == SensorState::Failed).await;
    assert_eq!(failed.retry_count, 0);
    assert_eq!(failed.last_outcome.as_deref(), Some("flash_failed"));

    // Status 1 (bad CRC): retried at most once
    let c2 = ctx_fast("bad_crc", Duration::from_secs(60)).await;
    c2.firmware.start_sensor_update(GW, vec![S.into()], "contact-v1").await.unwrap();
    wait_queue(&c2.firmware, "offer 1", |q| q.state == SensorState::PendingCheckIn).await;
    c2.gw.inject_ota_done(S, 1);
    let cd = wait_queue(&c2.firmware, "crc cooldown", |q| q.state == SensorState::CoolingDown).await;
    assert_eq!(cd.retry_count, 1);
    assert!(cd.bad_crc_retried);
    wait_queue(&c2.firmware, "offer 2", |q| q.state == SensorState::PendingCheckIn).await;
    c2.gw.inject_ota_done(S, 1);
    let f2 = wait_queue(&c2.firmware, "crc terminal fail", |q| q.state == SensorState::Failed).await;
    assert_eq!(f2.retry_count, 1);
}

#[tokio::test]
async fn mid_transfer_stall_triggers_cooldown_and_clears_flag_ota() {
    let c = ctx_fast("stall", Duration::from_millis(300)).await;
    c.firmware.start_sensor_update(GW, vec![S.into()], "contact-v1").await.unwrap();
    wait_queue(&c.firmware, "offer", |q| q.state == SensorState::PendingCheckIn).await;

    // Sensor requests one block then disappears (OTA_DONE lost)
    c.gw.inject_ota_need(S, 0, 0, 80);
    wait_queue(&c.firmware, "updating", |q| q.state == SensorState::Updating).await;

    let cd = wait_queue(&c.firmware, "stalled -> cooling down", |q| q.state == SensorState::CoolingDown).await;
    assert_eq!(cd.retry_count, 1);
    assert_eq!(cd.last_outcome.as_deref(), Some("stalled"));
    for _ in 0..200 {
        if c.gw.ows().flags & ows::FLAG_OTA == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the gateway's OTA flag was not cleared after the stall");
}

#[tokio::test]
async fn multi_sensor_wave_stages_all_without_dropping_offer_acks() {
    // Regression for #90: multiple identical 53F1 [10, 00] replies in one wave must NOT be dropped by is_resend().
    let c = ctx("multi_stage", true).await;
    let macs = vec![S.to_string(), "777B42E0".to_string(), "777B42E1".to_string()];
    c.firmware.start_sensor_update(GW, macs.clone(), "contact-v1").await.unwrap();
    for m in &macs {
        for _ in 0..200 {
            if c.firmware
                .pending_sensor_queue()
                .iter()
                .any(|q| &q.mac == m && q.state == SensorState::PendingCheckIn)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let item = c
            .firmware
            .pending_sensor_queue()
            .into_iter()
            .find(|q| &q.mac == m)
            .expect("sensor in queue");
        assert_eq!(
            item.state,
            SensorState::PendingCheckIn,
            "sensor {} stuck in {:?} (53F1 [10, 00] dropped?)",
            m,
            item.state
        );
    }
    assert_eq!(c.gw.ows().ota_offers.len(), 3);
}

#[tokio::test]
async fn mid_wave_gateway_restart_re_stages_remaining_sensors() {
    // Regression for #90: if the gateway restarts mid-wave and loses FLAG_OTA/RAM offers, run_wave() must
    // exit cleanly and re-stage the remaining sensors automatically.
    let c = ctx_fast("gw_restart", Duration::from_secs(60)).await;
    c.firmware.start_sensor_update(GW, vec![S.into()], "contact-v1").await.unwrap();
    wait_queue(&c.firmware, "initial stage", |q| q.state == SensorState::PendingCheckIn).await;
    let offers_before = c.gw.ows().ota_offers.len();
    assert_eq!(offers_before, 1);

    // Simulate gateway rebooting and roaming restoring flags without FLAG_OTA (0x18 instead of 0x1C)
    c.gw.ows().flags = ows::FLAG_ANNOUNCE | ows::FLAG_ROAM;
    c.gw.ows().ota_offers.clear();
    c.roaming.update_gateway_flags(GW, ows::FLAG_ANNOUNCE | ows::FLAG_ROAM);

    // Worker must detect lost FLAG_OTA, re-enable FLAG_OTA, and re-stage the offer automatically
    for _ in 0..120 {
        let sim = c.gw.ows();
        if (sim.flags & ows::FLAG_OTA != 0) && sim.ota_offers.contains(&S.to_string()) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let sim = c.gw.ows();
    panic!(
        "wave did not recover after gateway lost FLAG_OTA: flags={:08X} offers={:?} queue={:?}",
        sim.flags,
        sim.ota_offers,
        c.firmware.pending_sensor_queue()
    );
}

#[tokio::test]
async fn dismiss_sensor_queue_clears_only_terminal_entries() {
    let c = ctx("dismiss_queue", true).await;
    c.firmware.start_sensor_update(GW, vec![S.into()], "contact-v1").await.unwrap();
    wait_queue(&c.firmware, "staged", |q| q.state == SensorState::PendingCheckIn).await;

    let item_id = c.firmware.pending_sensor_queue()[0].id;
    // Active entry must not be dismissed.
    assert_eq!(c.firmware.dismiss_sensor_queue(Some(item_id)), 0);
    assert_eq!(c.firmware.dismiss_sensor_queue(None), 0);
    assert_eq!(c.firmware.pending_sensor_queue().len(), 1);

    // Cancel moves the entry to terminal `Stopped`; dismissing it removes it from the queue.
    c.firmware.cancel_pending_sensor(Some(S)).unwrap();
    wait_queue(&c.firmware, "stopped", |q| q.state == SensorState::Stopped).await;

    // Non-matching ID leaves it intact.
    assert_eq!(c.firmware.dismiss_sensor_queue(Some(item_id + 999)), 0);
    assert_eq!(c.firmware.pending_sensor_queue().len(), 1);

    // Matching ID removes it.
    assert_eq!(c.firmware.dismiss_sensor_queue(Some(item_id)), 1);
    assert!(c.firmware.pending_sensor_queue().is_empty());
}

#[tokio::test]
async fn stale_queue_item_marked_already_up_to_date_before_staging() {
    let c = ctx("stale_up_to_date", true).await;
    // Sensor is already running v0.2.4 (confirmed) — target release is also v0.2.4.
    {
        let mut sm = c.sm.lock().unwrap();
        let s = sm.get_sensors_mut().get_mut(S).unwrap();
        s.ows_info = Some(ows::SensorInfo {
            mac: S.into(),
            schema: 1,
            slot: Some(0),
            confirmed: true,
            gw_ours: true,
            ota_window: false,
            secured: false,
            sensor_type: 0x01,
            version_u32: 0x0002_0400, // v0.2.4
            board_id: 0x1234_5678,
            rssi: -50,
            reported_at: 1_700_000_000,
        });
    }

    c.firmware.start_sensor_update(GW, vec![S.into()], "contact-v1").await.unwrap();
    wait_queue(&c.firmware, "already up to date", |q| {
        q.state == SensorState::Done
            && q.message.as_deref().is_some_and(|m| m.contains("Already up to date"))
    })
    .await;

    // Must not have staged any OTA offer on the gateway.
    assert!(c.gw.ows().ota_offers.is_empty());
}

#[tokio::test]
async fn reboot_action_rejected_during_active_ota_or_unconfirmed_probation() {
    let c = ctx("reboot_guard", true).await;

    // 1. Unconfirmed probation image blocks REBOOT.
    {
        let mut sm = c.sm.lock().unwrap();
        let s = sm.get_sensors_mut().get_mut(S).unwrap();
        s.ows_info = Some(ows::SensorInfo {
            mac: S.into(),
            schema: 1,
            slot: Some(1),
            confirmed: false,
            gw_ours: true,
            ota_window: false,
            secured: false,
            sensor_type: 0x01,
            version_u32: 0x0002_0400,
            board_id: 0x1234_5678,
            rssi: -50,
            reported_at: 1_700_000_000,
        });
    }
    let err = c.firmware.send_sensor_action(S, ows::CMD_REBOOT, &[]).await.unwrap_err();
    assert!(err.contains("unconfirmed probation"), "unexpected error: {}", err);

    // 2. Confirmed image, but active OTA in progress blocks REBOOT.
    {
        let mut sm = c.sm.lock().unwrap();
        let s = sm.get_sensors_mut().get_mut(S).unwrap();
        s.ows_info.as_mut().unwrap().confirmed = true;
        s.ows_info.as_mut().unwrap().version_u32 = 0x0002_0300;
    }
    c.firmware.start_sensor_update(GW, vec![S.into()], "contact-v1").await.unwrap();
    wait_queue(&c.firmware, "staged", |q| q.state == SensorState::PendingCheckIn).await;

    let err = c.firmware.send_sensor_action(S, ows::CMD_REBOOT, &[]).await.unwrap_err();
    assert!(err.contains("OTA is in progress"), "unexpected error: {}", err);
}

#[tokio::test]
async fn idle_wave_rotates_so_waiting_sensors_get_staged() {
    // Regression for #72: a 9th sensor queued behind an 8-sensor wave that never checks in
    // shows a waiting hint and gets rotated in after wave_rotation_window.
    let id = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("w2m_sota_rotate_{}", id));
    std::fs::create_dir_all(&dir).unwrap();
    let (a, b) = (slot_image(0, 0x1234_5678, 6, 1000), slot_image(1, 0x1234_5678, 6, 1000));
    let source = release_dir(&dir, &a, &b);

    let (event_tx, event_rx) = mpsc::channel(256);
    std::mem::forget(event_rx);
    let (status_tx, status_rx) = mpsc::channel(64);
    std::mem::forget(status_rx);
    let (broadcast_tx, _) = tokio::sync::broadcast::channel(1024);
    let engines: EnginesMap = Arc::new(tokio::sync::Mutex::new(Default::default()));
    let sm = Arc::new(Mutex::new(SensorManager::new(
        dir.join("sensors.yaml").to_string_lossy().to_string(),
        dir.join("state.yaml").to_string_lossy().to_string(),
    )));
    let roaming = Roaming::new(
        RoamingConfig { probe_timeout: Duration::from_millis(300), ..Default::default() },
        Arc::clone(&engines),
        Arc::clone(&sm),
        broadcast_tx.clone(),
    );

    let macs: Vec<String> = (1..=9).map(|i| format!("777B42{:02X}", i)).collect();
    let nv: Vec<NvSensor> = macs
        .iter()
        .enumerate()
        .map(|(i, m)| NvSensor { mac: m.clone(), short: (i + 3) as u16, sensor_type: 0x01 })
        .collect();
    let gw = VirtualDongle::new(GW, "OWS").with_ows(NET, nv);
    let mut engine = Engine::new(gw.transport(), event_tx.clone());
    let exit_tx = engine.start();
    engine.initialize_handshake().await.unwrap();
    let list = engine.get_sensor_list().await.unwrap();
    {
        let mut mgr = sm.lock().unwrap();
        mgr.assign_dongle(GW, &list);
    }
    engines.lock().await.insert(GW.into(), engine);
    roaming.gateway_connected(GW).await;

    let local = LocalDongles::new(Arc::clone(&engines), Arc::clone(&sm), event_tx, status_tx, broadcast_tx.clone());
    let firmware = Firmware::new(
        local,
        engines,
        Some(Arc::clone(&roaming)),
        broadcast_tx,
        &dir.join("state"),
        Some(source.to_string_lossy().to_string()),
    )
    .with_verify_after_ota(false)
    .with_wave_rotation_window(Duration::from_millis(600));

    firmware.start_sensor_update(GW, macs.clone(), "contact-v1").await.unwrap();

    // Wait for the 9th sensor to show the waiting-behind-wave hint, then get rotated into PendingCheckIn.
    let ninth = &macs[8];
    let mut saw_hint = false;
    let mut ninth_staged = false;
    for _ in 0..80 {
        if let Some(item) = firmware.pending_sensor_queue().into_iter().find(|q| &q.mac == ninth) {
            if item.state == SensorState::Queued
                && item.message.as_deref().is_some_and(|m| m.contains("Waiting behind contact-v1 wave"))
            {
                saw_hint = true;
            }
            if item.state == SensorState::PendingCheckIn {
                ninth_staged = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(saw_hint, "9th sensor never showed waiting-behind-wave hint");
    assert!(ninth_staged, "9th sensor was never rotated into PendingCheckIn");

    drop(exit_tx);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn remote_seclink_enroll_defers_during_probation_stages_0x2a_and_clears_when_secured() {
    use wyzesense2mqtt_rs::roaming::NetworkKeyAction;

    let c = ctx("remote_enroll", true).await;
    // Configure an active network key and hot-push it to GW.
    c.roaming
        .configure_network_key(NetworkKeyAction::Passphrase {
            passphrase: "enroll-test-pass".into(),
            confirm_overwrite: false,
        })
        .await
        .unwrap();

    // 1. Sensor is on unconfirmed probation -> enrollment queues in state/seclink_enroll.yaml but defers 0x2A.
    {
        let mut sm = c.sm.lock().unwrap();
        let s = sm.get_sensors_mut().get_mut(S).unwrap();
        s.ows_info = Some(ows::SensorInfo {
            mac: S.into(),
            schema: 1,
            slot: Some(0),
            confirmed: false,
            gw_ours: true,
            ota_window: false,
            secured: false,
            sensor_type: 0x01,
            version_u32: 0x0002_1100,
            board_id: 0x1234_5678,
            rssi: -50,
            reported_at: 1_700_000_000,
        });
    }
    let res = c.firmware.enroll_secured_sensors(Some(S)).await.unwrap();
    assert_eq!(res["queued"], 1);
    assert_eq!(res["staged"], 0, "must defer 0x2A while sensor is on unconfirmed probation");
    assert!(c.gw.ows().provisioned_macs.is_empty());
    assert_eq!(c.firmware.enrolling_sensors(), vec![S.to_string()]);

    // 2. Once confirmed, reconciling stages OWS_SUB_PROVISION_KEY (0x2A) on the gateway.
    {
        let mut sm = c.sm.lock().unwrap();
        sm.get_sensors_mut().get_mut(S).unwrap().ows_info.as_mut().unwrap().confirmed = true;
    }
    let res2 = c.firmware.enroll_secured_sensors(None).await.unwrap();
    assert_eq!(res2["staged"], 1);
    assert_eq!(c.gw.ows().provisioned_macs, vec![S.to_string()]);

    // 3. Once sensor reports secured=true (0xC4 bit 5), enrollment clears automatically.
    {
        let mut sm = c.sm.lock().unwrap();
        sm.get_sensors_mut().get_mut(S).unwrap().ows_info.as_mut().unwrap().secured = true;
    }
    let _ = c.firmware.enroll_secured_sensors(None).await.unwrap();
    assert!(c.firmware.enrolling_sensors().is_empty());
}

#[tokio::test]
async fn remote_roaming_migration_preregisters_stages_cmd_and_cleans_source() {
    let id = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("w2m_rmig_{}", id));
    std::fs::create_dir_all(&dir).unwrap();

    let (event_tx, event_rx) = mpsc::channel(256);
    std::mem::forget(event_rx);
    let (status_tx, status_rx) = mpsc::channel(64);
    std::mem::forget(status_rx);
    let (broadcast_tx, _) = tokio::sync::broadcast::channel(1024);
    let engines: EnginesMap = Arc::new(tokio::sync::Mutex::new(Default::default()));
    let sm = Arc::new(Mutex::new(SensorManager::new(
        dir.join("sensors.yaml").to_string_lossy().to_string(),
        dir.join("state.yaml").to_string_lossy().to_string(),
    )));
    let roaming = Roaming::new(
        RoamingConfig {
            probe_timeout: Duration::from_millis(300),
            ..Default::default()
        },
        Arc::clone(&engines),
        Arc::clone(&sm),
        broadcast_tx.clone(),
    );

    const GW_PRIMARY: &str = "AA000001";
    const GW_SECONDARY: &str = "BB000002";
    const S_MIG: &str = "77MIG001";
    const NET_PRIMARY: NetworkIdentity = NetworkIdentity { pan: 0x1111, short: 0x2222, ext: 0x0102030405060708 };
    const NET_SECONDARY: NetworkIdentity = NetworkIdentity { pan: 0x3333, short: 0x4444, ext: 0x1112131415161718 };

    // Primary gateway on NET_PRIMARY (holds S at 0x0001)
    let gw_a = VirtualDongle::new(GW_PRIMARY, "OWS")
        .with_ows(NET_PRIMARY, vec![NvSensor { mac: S.into(), short: 0x0001, sensor_type: 0x01 }]);
    let mut eng_a = Engine::new(gw_a.transport(), event_tx.clone());
    let _exit_a = eng_a.start();
    eng_a.initialize_handshake().await.unwrap();
    let list_a = eng_a.get_sensor_list().await.unwrap();
    sm.lock().unwrap().assign_dongle(GW_PRIMARY, &list_a);
    engines.lock().await.insert(GW_PRIMARY.into(), eng_a);
    roaming.gateway_connected(GW_PRIMARY).await;

    // Secondary gateway on NET_SECONDARY (holds S_MIG at 0x0005)
    let gw_b = VirtualDongle::new(GW_SECONDARY, "OWS")
        .with_ows(NET_SECONDARY, vec![NvSensor { mac: S_MIG.into(), short: 0x0005, sensor_type: 0x0E }]);
    let mut eng_b = Engine::new(gw_b.transport(), event_tx.clone());
    let _exit_b = eng_b.start();
    eng_b.initialize_handshake().await.unwrap();
    let list_b = eng_b.get_sensor_list().await.unwrap();
    sm.lock().unwrap().assign_dongle(GW_SECONDARY, &list_b);
    engines.lock().await.insert(GW_SECONDARY.into(), eng_b);
    roaming.gateway_connected(GW_SECONDARY).await;

    // Mark S_MIG as an OpenWyzeSense sensor (confirmed).
    {
        let mut mgr = sm.lock().unwrap();
        let s = mgr.get_sensors_mut().get_mut(S_MIG).unwrap();
        s.ows_info = Some(ows::SensorInfo {
            mac: S_MIG.into(),
            schema: 1,
            slot: Some(0),
            confirmed: true,
            gw_ours: true,
            ota_window: false,
            secured: false,
            sensor_type: 0x0E,
            version_u32: 0x0002_1200,
            board_id: 0x1234_5678,
            rssi: -50,
            reported_at: 1_700_000_000,
        });
    }

    let local = LocalDongles::new(Arc::clone(&engines), Arc::clone(&sm), event_tx, status_tx, broadcast_tx.clone());
    let firmware = Firmware::new(local, engines, Some(Arc::clone(&roaming)), broadcast_tx, &dir.join("state"), None);

    // 1. Trigger migration for all OWS sensors on GW_SECONDARY.
    let res = firmware.migrate_sensors_to_roaming(Some(GW_SECONDARY), None).await.unwrap();
    assert_eq!(res["queued"], 1);
    assert_eq!(res["staged"], 1);
    assert_eq!(firmware.migrating_sensors(), vec![S_MIG.to_string()]);

    // Verify S_MIG was pre-registered on GW_PRIMARY with a non-colliding short address (0x0002, since 0x0001 is taken).
    let added = gw_a.ows().table.iter().find(|e| e.mac == S_MIG).cloned().expect("pre-registered on primary gw");
    assert_eq!(added.short, 0x0002);

    // Verify OWS_CMD_SET_NETWORK (0x08) was staged on GW_SECONDARY with [11, 11, 22, 22, 00, 02].
    let cmds = gw_b.ows().sensor_cmds.clone();
    assert_eq!(cmds.len(), 1);
    assert_eq!(cmds[0].0, S_MIG);
    assert_eq!(cmds[0].2, ows::CMD_SET_NETWORK);
    assert_eq!(cmds[0].3, vec![0x11, 0x11, 0x22, 0x22, 0x00, 0x02]);

    // 2. Simulate S_MIG checking in on GW_PRIMARY -> reconcile detects completion & removes S_MIG from GW_SECONDARY!
    {
        let mut mgr = sm.lock().unwrap();
        mgr.get_sensors_mut().get_mut(S_MIG).unwrap().dongle_mac = Some(GW_PRIMARY.into());
    }
    let _ = firmware.migrate_sensors_to_roaming(None, None).await.unwrap();
    assert!(firmware.migrating_sensors().is_empty());
    assert!(
        !gw_b.ows().table.iter().any(|e| e.mac == S_MIG),
        "old gateway must have migrated sensor removed"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ota_cap_delta_serves_local_base_patch_and_snaps_progress_to_100_on_done() {
    let id = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("w2m_sota_cap_delta_{}", id));
    std::fs::create_dir_all(&dir).unwrap();
    let brd = ows::board_id_of(ows::board_spec_by_name("sensor-contact-v1").unwrap().firmware_name);

    // Build a 2-page (0x2000 code bytes + 0x100 header = 8,448 B) base v5 and edited target v6 pair.
    let mk_pair = |version: u32, patch_p1: Option<&[u8]>| -> [Vec<u8>; 2] {
        [0u32, 1u32].map(|slot| {
            let mut img = slot_image(slot, brd, version, 0x2000);
            // Plant two cross-slot relocated pointer words in Page 1 (image offset >= 0x1000).
            let slot_base = [0x01000u32, 0x0F000][slot as usize];
            img[0x1020..0x1024].copy_from_slice(&(slot_base + 0x455).to_le_bytes());
            img[0x1080..0x1084].copy_from_slice(&(slot_base + 0x9AD).to_le_bytes());
            if let Some(edit) = patch_p1 {
                img[0x1200..0x1200 + edit.len()].copy_from_slice(edit);
            }
            let crc = crc32fast::hash(&img[0x100..]);
            img[16..20].copy_from_slice(&crc.to_le_bytes());
            img
        })
    };
    let [base_a, base_b] = mk_pair(5, None);
    let [retag_a, retag_b] = mk_pair(55, None); // identical [0x100..] payload, different header version
    let [target_a, target_b] = mk_pair(6, Some(b"W2M-CAP-DELTA-PATCH-V6"));
    let total_len = target_a.len();
    let source = release_dir(&dir, &target_a, &target_b);

    let (event_tx, event_rx) = mpsc::channel(256);
    std::mem::forget(event_rx);
    let (status_tx, status_rx) = mpsc::channel(64);
    std::mem::forget(status_rx);
    let (broadcast_tx, _) = tokio::sync::broadcast::channel(1024);
    let engines: EnginesMap = Arc::new(tokio::sync::Mutex::new(Default::default()));
    let sm = Arc::new(Mutex::new(SensorManager::new(
        dir.join("sensors.yaml").to_string_lossy().to_string(),
        dir.join("state.yaml").to_string_lossy().to_string(),
    )));
    let roaming = Roaming::new(
        RoamingConfig { probe_timeout: Duration::from_millis(300), ..Default::default() },
        Arc::clone(&engines),
        Arc::clone(&sm),
        broadcast_tx.clone(),
    );

    let gw = VirtualDongle::new(GW, "OWS").with_ows(
        NET,
        vec![
            NvSensor { mac: S.into(), short: 0x0003, sensor_type: 0x01 },
            NvSensor { mac: "778B8C64".into(), short: 0x0004, sensor_type: 0x01 },
        ],
    );
    let mut engine = Engine::new(gw.transport(), event_tx.clone());
    let _exit = engine.start();
    engine.initialize_handshake().await.unwrap();
    let list = engine.get_sensor_list().await.unwrap();
    sm.lock().unwrap().assign_dongle(GW, &list);
    engines.lock().await.insert(GW.into(), engine);
    roaming.gateway_connected(GW).await;

    let local = LocalDongles::new(Arc::clone(&engines), Arc::clone(&sm), event_tx, status_tx, broadcast_tx.clone());
    let firmware = Firmware::new(
        local,
        engines,
        Some(Arc::clone(&roaming)),
        broadcast_tx,
        &dir.join("state"),
        Some(source.to_string_lossy().to_string()),
    )
    .with_verify_after_ota(false);

    // Register both base v5 and retagged v55 (same [0x100..] payload) as local artifacts.
    firmware
        .register_local_artifact(
            "base-v5",
            "sensor-contact-v1",
            Some("v0.2.3+5"),
            None,
            vec![("slot-a.img".into(), base_a.clone()), ("slot-b.img".into(), base_b.clone())],
        )
        .await
        .unwrap();
    firmware
        .register_local_artifact(
            "base-v5-retag",
            "sensor-contact-v1",
            Some("v0.2.3+55"),
            None,
            vec![("slot-a.img".into(), retag_a), ("slot-b.img".into(), retag_b)],
        )
        .await
        .unwrap();

    firmware
        .start_sensor_update(GW, vec![S.into(), "778B8C64".into()], "contact-v1")
        .await
        .unwrap();
    wait(&firmware, "both staged", |j| {
        j.sensors.iter().all(|r| r.state == SensorState::PendingCheckIn)
    })
    .await;

    // 1. Sensor S runs an unknown base (crc14 = 0x3ABC): pure sparse stream caps intermediate progress at 4096 B,
    //    and `OTA_DONE_OK` snaps `done` cleanly to `total_len` (100%).
    let unknown_off = ows_host::ota::DELTA_BASE | (0x3ABCu32 << 16);
    let before = gw.ows().ota_data.len();
    gw.inject_ota_need(S, 1, unknown_off, 80);
    for _ in 0..100 {
        if gw.ows().ota_data.len() > before {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mid = wait(&firmware, "unknown-base progress", |j| j.sensors[0].state == SensorState::Updating).await;
    assert_eq!(mid.sensors[0].done, 4096);
    assert_eq!(mid.sensors[0].total, total_len);
    assert_eq!(gw.ows().ota_data[before].1[0], ows_host::ota::DELTA_MODE_RELOC_SPARSE);

    gw.inject_ota_done(S, 0);
    let after_s = wait(&firmware, "S done at 100%", |j| j.sensors[0].state == SensorState::Done).await;
    assert_eq!(after_s.sensors[0].done, total_len, "OTA_DONE_OK must snap done to 100%");
    let q_s = firmware.pending_sensor_queue().into_iter().find(|q| q.mac == S).unwrap();
    assert_eq!(q_s.done, total_len);

    // 2. Sensor 778B8C64 runs base_a (Slot A active -> updating Slot B = 1): `cached_sensor_slot_pairs` supplies
    //    `base-v5` (without false ambiguity from `base-v5-retag`) and serves `DELTA_MODE_PATCH` (0x02)!
    let crc14_a = ows_host::ota::header(&base_a).3 & ows_host::ota::DELTA_CRC_MASK;
    let patch_off = ows_host::ota::DELTA_BASE | (crc14_a << 16);
    let before2 = gw.ows().ota_data.len();
    for step_off in [0u32, 80, 160] {
        let prev_len = gw.ows().ota_data.len();
        gw.inject_ota_need("778B8C64", 1, patch_off + step_off, 80);
        for _ in 0..100 {
            if gw.ows().ota_data.len() > prev_len {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    assert_eq!(
        gw.ows().ota_data[before2].1[0],
        ows_host::ota::DELTA_MODE_PATCH,
        "registered local artifact must enable intra-page DELTA_MODE_PATCH"
    );
    let mid2 = wait(&firmware, "known-base patch progress", |j| j.sensors[1].done == total_len).await;
    assert_eq!(mid2.sensors[1].done, total_len);
    gw.inject_ota_done("778B8C64", 0);
    let done = wait(&firmware, "wave finished", |j| !j.active()).await;
    assert!(done.sensors.iter().all(|r| r.state == SensorState::Done && r.done == total_len));

    let _ = std::fs::remove_dir_all(&dir);
}
