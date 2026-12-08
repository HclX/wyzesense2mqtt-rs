//! HTTP API end-to-end tests for OpenWyzeSense Roaming, Secured Link,
//! zero-touch enrollment (`0x2A`), cross-PAN migration (`0x08`), sensor config
//! shadow / actions (`0x28`), and queue persistence across restarts.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use reqwest::Client;
use serde_json::{json, Value};
use tokio::sync::mpsc;

use wyzesense2mqtt_rs::engine::{Engine, EnginesMap};
use wyzesense2mqtt_rs::firmware::Firmware;
use wyzesense2mqtt_rs::local_dongle::LocalDongles;
use wyzesense2mqtt_rs::protocol::ows::{self, NetworkIdentity, NvSensor, SensorInfo};
use wyzesense2mqtt_rs::protocol::sensor::SensorManager;
use wyzesense2mqtt_rs::roaming::{Roaming, RoamingConfig};
use wyzesense2mqtt_rs::transport::virtual_dongle::VirtualDongle;
use wyzesense2mqtt_rs::web::start_web_server;

const GW_A: &str = "AA110001";
const GW_B: &str = "BB220002";
const S_A: &str = "77E2E001";
const S_B: &str = "77E2E002";
const NET_A: NetworkIdentity = NetworkIdentity {
    pan: 0x1111,
    short: 0x2222,
    ext: 0x0102030405060708,
};
const NET_B: NetworkIdentity = NetworkIdentity {
    pan: 0x3333,
    short: 0x4444,
    ext: 0x1112131415161718,
};

struct OwsApiHarness {
    client: Client,
    base_url: String,
    dir: PathBuf,
    sm: Arc<Mutex<SensorManager>>,
    engines: EnginesMap,
    roaming: Arc<Roaming>,
    firmware: Arc<Firmware>,
    gw_a: VirtualDongle,
    gw_b: VirtualDongle,
    _exits: Vec<tokio::sync::oneshot::Sender<()>>,
}

impl Drop for OwsApiHarness {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn make_ows_info(mac: &str, sensor_type: u8, confirmed: bool, secured: bool) -> SensorInfo {
    SensorInfo {
        mac: mac.into(),
        schema: 1,
        slot: Some(0),
        confirmed,
        gw_ours: true,
        ota_window: false,
        secured,
        sensor_type,
        version_u32: 0x0002_1200,
        board_id: 0x1234_5678,
        rssi: -50,
        reported_at: 1_700_000_000,
    }
}

async fn boot_ows_api(tag: &str, confirmed: bool) -> OwsApiHarness {
    let id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("w2m_ows_api_{}_{}", tag, id));
    std::fs::create_dir_all(dir.join("state")).unwrap();

    let (event_tx, event_rx) = mpsc::channel(256);
    std::mem::forget(event_rx);
    let (status_tx, status_rx) = mpsc::channel(64);
    std::mem::forget(status_rx);
    let (broadcast_tx, _) = tokio::sync::broadcast::channel(1024);

    let engines: EnginesMap = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
    let sm = Arc::new(Mutex::new(SensorManager::new(
        dir.join("sensors.yaml").to_string_lossy().to_string(),
        dir.join("state.yaml").to_string_lossy().to_string(),
    )));

    let roaming = Roaming::new(
        RoamingConfig {
            probe_timeout: Duration::from_millis(300),
            state_dir: Some(dir.join("state")),
            ..Default::default()
        },
        Arc::clone(&engines),
        Arc::clone(&sm),
        broadcast_tx.clone(),
    );

    let gw_a = VirtualDongle::new(GW_A, "OWS").with_ows(
        NET_A,
        vec![NvSensor {
            mac: S_A.into(),
            short: 0x0001,
            sensor_type: 0x01,
        }],
    );
    let gw_b = VirtualDongle::new(GW_B, "OWS").with_ows(
        NET_B,
        vec![NvSensor {
            mac: S_B.into(),
            short: 0x0005,
            sensor_type: 0x0E,
        }],
    );

    let mut exits = Vec::new();
    for (gw_mac, gw) in [(GW_A, &gw_a), (GW_B, &gw_b)] {
        let mut eng = Engine::new(gw.transport(), event_tx.clone());
        exits.push(eng.start());
        eng.initialize_handshake().await.unwrap();
        let list = eng.get_sensor_list().await.unwrap();
        sm.lock().unwrap().assign_dongle(gw_mac, &list);
        engines.lock().await.insert(gw_mac.into(), eng);
        roaming.gateway_connected(gw_mac).await;
    }

    {
        let mut mgr = sm.lock().unwrap();
        mgr.get_sensors_mut().get_mut(S_A).unwrap().ows_info =
            Some(make_ows_info(S_A, 0x01, confirmed, false));
        mgr.get_sensors_mut().get_mut(S_B).unwrap().ows_info =
            Some(make_ows_info(S_B, 0x0E, confirmed, false));
    }

    let local = LocalDongles::new(
        Arc::clone(&engines),
        Arc::clone(&sm),
        event_tx.clone(),
        status_tx.clone(),
        broadcast_tx.clone(),
    );
    let firmware = Firmware::new(
        local,
        Arc::clone(&engines),
        Some(Arc::clone(&roaming)),
        broadcast_tx.clone(),
        &dir.join("state"),
        None,
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);

    let engines_s = Arc::clone(&engines);
    let sm_s = Arc::clone(&sm);
    let roam_s = Arc::clone(&roaming);
    let fw_s = Arc::clone(&firmware);
    let dcfg = dir.join("dongles.yaml").to_string_lossy().to_string();
    tokio::spawn(async move {
        let _ = start_web_server(
            engines_s,
            sm_s,
            broadcast_tx,
            event_tx,
            port,
            None,
            status_tx,
            Some(roam_s),
            Some(fw_s),
            dcfg,
        )
        .await;
    });
    tokio::time::sleep(Duration::from_millis(100)).await;

    OwsApiHarness {
        client: Client::new(),
        base_url: format!("http://127.0.0.1:{}", port),
        dir,
        sm,
        engines,
        roaming,
        firmware,
        gw_a,
        gw_b,
        _exits: exits,
    }
}

#[tokio::test]
async fn ows_roaming_seclink_enroll_and_migrate_http_api_e2e() {
    let h = boot_ows_api("full", true).await;

    // 1. GET /api/roaming reports GW_A joined and GW_B needs_join.
    let roam: Value = h
        .client
        .get(format!("{}/api/roaming", h.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(roam["enabled"], true);
    let gws = roam["status"]["gateways"].as_array().unwrap();
    let g_a = gws.iter().find(|g| g["mac"] == GW_A).unwrap();
    let g_b = gws.iter().find(|g| g["mac"] == GW_B).unwrap();
    assert_eq!(g_a["roaming_status"], "joined");
    assert_eq!(g_b["roaming_status"], "needs_join");

    // 2. POST /api/roaming/network-key sets a passphrase-derived K_net and hot-pushes it.
    let r = h
        .client
        .post(format!("{}/api/roaming/network-key", h.base_url))
        .json(&json!({ "passphrase": "e2e-test-passphrase" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert!(h.gw_a.ows().net_key.is_some());
    assert!(h.gw_b.ows().net_key.is_some());

    // 3. POST /api/roaming/enroll-secured stages 0x2A for S_A, and rejects once secured.
    let r = h
        .client
        .post(format!("{}/api/roaming/enroll-secured", h.base_url))
        .json(&json!({ "mac": S_A }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let body: Value = r.json().await.unwrap();
    assert_eq!(body["staged"], 1);
    assert_eq!(h.gw_a.ows().provisioned_macs, vec![S_A.to_string()]);

    {
        let mut mgr = h.sm.lock().unwrap();
        mgr.get_sensors_mut()
            .get_mut(S_A)
            .unwrap()
            .ows_info
            .as_mut()
            .unwrap()
            .secured = true;
    }
    let r_dup = h
        .client
        .post(format!("{}/api/roaming/enroll-secured", h.base_url))
        .json(&json!({ "mac": S_A }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_dup.status(), 400);

    // 4. POST /api/roaming/migrate-sensors pre-registers S_B on GW_A and stages 0x08 on GW_B.
    let r_mig = h
        .client
        .post(format!("{}/api/roaming/migrate-sensors", h.base_url))
        .json(&json!({ "gateway": GW_B }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_mig.status(), 200);
    let mig_body: Value = r_mig.json().await.unwrap();
    assert_eq!(mig_body["queued"], 1);
    assert_eq!(mig_body["staged"], 1);
    assert!(h.gw_a.ows().table.iter().any(|e| e.mac == S_B));
    assert!(h
        .gw_b
        .ows()
        .sensor_cmds
        .iter()
        .any(|(m, _, op, _)| m == S_B && *op == ows::CMD_SET_NETWORK));

    // 5. POST /api/roaming/join with confirm_wipe moves GW_B onto primary PAN live.
    let r_join = h
        .client
        .post(format!("{}/api/roaming/join", h.base_url))
        .json(&json!({ "gateway": GW_B, "confirm_wipe": true }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_join.status(), 200);
    assert_eq!(h.gw_b.ows().network, NET_A);
}

#[tokio::test]
async fn ows_sensor_config_shadow_and_actions_http_api_e2e() {
    let h = boot_ows_api("cfg", true).await;

    // 1. POST /api/firmware/sensors/:mac/config stages OWS_CMD_CFG_SET (0x06).
    let r = h
        .client
        .post(format!("{}/api/firmware/sensors/{}/config", h.base_url, S_A))
        .json(&json!({
            "params": {
                "24": { "size": "u16", "value": 300 },
                "2": { "size": "u8", "value": 1 }
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert!(h
        .gw_a
        .ows()
        .sensor_cmds
        .iter()
        .any(|(m, _, op, _)| m == S_A && *op == ows::CMD_CFG_SET));

    // 2. GET /api/firmware/sensors/:mac/config returns the pending shadow.
    let shadow: Value = h
        .client
        .get(format!("{}/api/firmware/sensors/{}/config", h.base_url, S_A))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(shadow["status"], "pending_sync");

    // 3. POST /api/firmware/sensors/:mac/action stages IDENTIFY (0x03) and PING (0x01).
    let r_id = h
        .client
        .post(format!("{}/api/firmware/sensors/{}/action", h.base_url, S_A))
        .json(&json!({ "action": "identify", "seconds": 5 }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_id.status(), 200);
    let r_ping = h
        .client
        .post(format!("{}/api/firmware/sensors/{}/action", h.base_url, S_A))
        .json(&json!({ "action": "ping" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_ping.status(), 200);
    assert!(h
        .gw_a
        .ows()
        .sensor_cmds
        .iter()
        .any(|(m, _, op, _)| m == S_A && *op == ows::CMD_IDENTIFY));
    assert!(h
        .gw_a
        .ows()
        .sensor_cmds
        .iter()
        .any(|(m, _, op, _)| m == S_A && *op == ows::CMD_PING));
}

#[tokio::test]
async fn ows_enroll_and_migrate_queues_persist_across_restart() {
    // Boot with confirmed=false so both enrollment and migration queue to disk while deferring RF staging.
    let h = boot_ows_api("persist", false).await;

    let _ = h
        .client
        .post(format!("{}/api/roaming/network-key", h.base_url))
        .json(&json!({ "passphrase": "persist-pass" }))
        .send()
        .await
        .unwrap();

    let r1 = h
        .client
        .post(format!("{}/api/roaming/enroll-secured", h.base_url))
        .json(&json!({ "mac": S_A }))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);

    let r2 = h
        .client
        .post(format!("{}/api/roaming/migrate-sensors", h.base_url))
        .json(&json!({ "gateway": GW_B }))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);

    assert_eq!(h.firmware.enrolling_sensors(), vec![S_A.to_string()]);
    assert_eq!(h.firmware.migrating_sensors(), vec![S_B.to_string()]);

    // Construct a fresh Firmware instance against the same state directory (simulating daemon restart).
    let (event_tx, _event_rx) = mpsc::channel(16);
    let (status_tx, _status_rx) = mpsc::channel(16);
    let (broadcast_tx, _) = tokio::sync::broadcast::channel(16);
    let local2 = LocalDongles::new(
        Arc::clone(&h.engines),
        Arc::clone(&h.sm),
        event_tx,
        status_tx,
        broadcast_tx.clone(),
    );
    let fw_restarted = Firmware::new(
        local2,
        Arc::clone(&h.engines),
        Some(Arc::clone(&h.roaming)),
        broadcast_tx,
        &h.dir.join("state"),
        None,
    );
    assert_eq!(fw_restarted.enrolling_sensors(), vec![S_A.to_string()]);
    assert_eq!(fw_restarted.migrating_sensors(), vec![S_B.to_string()]);
}

#[tokio::test]
async fn ows_cmd_rsp_syncs_config_shadow_and_cleans_up_rejected_migration() {
    let h = boot_ows_api("rsp", true).await;

    // 1. Stage CFG_SET (heartbeat_sec = 300) via HTTP -> pending_sync.
    let r = h
        .client
        .post(format!("{}/api/firmware/sensors/{}/config", h.base_url, S_A))
        .json(&json!({ "params": { "24": { "size": "u16", "value": 300 } } }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let seq = h
        .gw_a
        .ows()
        .sensor_cmds
        .iter()
        .find(|(m, _, op, _)| m == S_A && *op == ows::CMD_CFG_SET)
        .expect("CFG_SET staged")
        .1;

    // 2. Deliver simulated 0x29 CMD_RSP with echoed BE TLV -> shadow transitions to synced!
    let echoed = ows::encode_tlv_entries(&[(ows::CFG_HEARTBEAT_SEC, ows::TlvValue::U16(300))]).unwrap();
    h.firmware.on_sensor_cmd_rsp(&ows::SensorCmdRsp {
        mac: S_A.into(),
        seq,
        op: ows::CMD_CFG_SET,
        status: ows::CMD_STATUS_OK,
        data: echoed,
        rssi: -50,
        timestamp_ms: 1_700_000_000_000,
    });
    let shadow: Value = h
        .client
        .get(format!("{}/api/firmware/sensors/{}/config", h.base_url, S_A))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(shadow["status"], "synced");
    assert_eq!(shadow["reported"]["24"]["value"], 300);

    // 3. Stage cross-PAN migration for S_B (pre-registers on GW_A), then simulate CMD_STATUS_UNSUPPORTED.
    let r_mig = h
        .client
        .post(format!("{}/api/roaming/migrate-sensors", h.base_url))
        .json(&json!({ "gateway": GW_B }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_mig.status(), 200);
    assert!(h.gw_a.ows().table.iter().any(|e| e.mac == S_B));
    let mig_seq = h
        .gw_b
        .ows()
        .sensor_cmds
        .iter()
        .find(|(m, _, op, _)| m == S_B && *op == ows::CMD_SET_NETWORK)
        .expect("CMD_SET_NETWORK staged")
        .1;

    h.firmware.on_sensor_cmd_rsp(&ows::SensorCmdRsp {
        mac: S_B.into(),
        seq: mig_seq,
        op: ows::CMD_SET_NETWORK,
        status: ows::CMD_STATUS_UNSUPPORTED,
        data: vec![],
        rssi: -52,
        timestamp_ms: 1_700_000_001_000,
    });
    assert!(h.firmware.migrating_sensors().is_empty());
    // Async cleanup removes pre-registered S_B from GW_A.
    for _ in 0..40 {
        if !h.gw_a.ows().table.iter().any(|e| e.mac == S_B) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        !h.gw_a.ows().table.iter().any(|e| e.mac == S_B),
        "rejected migration must clean up pre-registered sensor from primary gateway"
    );
}

#[tokio::test]
async fn ows_reboot_action_refused_over_http_during_unconfirmed_probation() {
    let h = boot_ows_api("reboot_guard", false).await;

    let r_reb = h
        .client
        .post(format!("{}/api/firmware/sensors/{}/action", h.base_url, S_A))
        .json(&json!({ "action": "reboot" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_reb.status(), 409, "REBOOT must be rejected while on unconfirmed probation");
    assert!(
        !h.gw_a.ows().sensor_cmds.iter().any(|(_, _, op, _)| *op == ows::CMD_REBOOT),
        "no CMD_REBOOT may be staged while unconfirmed"
    );

    // Non-disruptive actions like identify still succeed during probation.
    let r_id = h
        .client
        .post(format!("{}/api/firmware/sensors/{}/action", h.base_url, S_A))
        .json(&json!({ "action": "identify", "seconds": 3 }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_id.status(), 200);
}

#[tokio::test]
async fn downlink_queue_aggregates_and_cancels_all_kinds() {
    let h = boot_ows_api("dl_queue", true).await;

    // 1. Configure network key so enroll & migrate can be queued
    let r_key = h
        .client
        .post(format!("{}/api/roaming/network-key", h.base_url))
        .json(&json!({ "passphrase": "dl-queue-test-passphrase" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_key.status(), 200);

    // 2. Queue config, action, enroll (on S_A), and migrate (on S_B)
    assert_eq!(
        h.client
            .post(format!("{}/api/firmware/sensors/{}/config", h.base_url, S_A))
            .json(&json!({
                "params": {
                    "7": { "size": "u16", "value": 2100 },
                    "10": { "size": "u16", "value": 60 }
                }
            }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        h.client
            .post(format!("{}/api/firmware/sensors/{}/action", h.base_url, S_A))
            .json(&json!({ "action": "identify", "seconds": 4 }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        h.client
            .post(format!("{}/api/roaming/enroll-secured", h.base_url))
            .json(&json!({ "mac": S_A }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(
        h.client
            .post(format!("{}/api/roaming/migrate-sensors", h.base_url))
            .json(&json!({ "gateway": GW_B }))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );

    // 3. GET /api/firmware exposes all 4 pending downlink items
    let fw: Value = h
        .client
        .get(format!("{}/api/firmware", h.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let dl = fw["downlink_queue"].as_array().expect("downlink_queue array");
    let kinds: Vec<&str> = dl.iter().filter_map(|i| i["kind"].as_str()).collect();
    assert!(kinds.contains(&"config"), "expected config in {:?}", dl);
    assert!(kinds.contains(&"action"), "expected action in {:?}", dl);
    assert!(kinds.contains(&"enroll"), "expected enroll in {:?}", dl);
    assert!(kinds.contains(&"migrate"), "expected migrate in {:?}", dl);
    assert_eq!(fw["summary"]["pending_downlinks"].as_u64(), Some(4));

    // 4. Cancel each kind via POST /api/downlinks/cancel
    for (kind, mac, op) in [
        ("config", S_A, None),
        ("action", S_A, Some(ows::CMD_IDENTIFY)),
        ("enroll", S_A, None),
        ("migrate", S_B, None),
    ] {
        let mut body = json!({ "kind": kind, "mac": mac });
        if let Some(code) = op {
            body["op"] = json!(code);
        }
        let r = h
            .client
            .post(format!("{}/api/downlinks/cancel", h.base_url))
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
        let j: Value = r.json().await.unwrap();
        assert_eq!(j["removed"], true, "expected removed=true for {}", kind);
    }

    let fw2: Value = h
        .client
        .get(format!("{}/api/firmware", h.base_url))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(fw2["downlink_queue"].as_array().unwrap().len(), 0);
}
