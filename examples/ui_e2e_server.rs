//! Standalone mock-dongle HTTP server for Playwright Web UI E2E tests.
//!
//! Spawns two OpenWyzeSense virtual gateways on different PANs with paired OWS
//! sensors and roaming enabled (network key initially unconfigured, so
//! `needs_setup` is true on first load). Prints `READY http://127.0.0.1:<port>`
//! once listening and runs until terminated.

use std::collections::HashMap;
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::mpsc;

use wyzesense2mqtt_rs::engine::{Engine, EnginesMap};
use wyzesense2mqtt_rs::firmware::Firmware;
use wyzesense2mqtt_rs::local_dongle::LocalDongles;
use wyzesense2mqtt_rs::protocol::ows::{NetworkIdentity, NvSensor, SensorInfo};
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

fn make_ows_info(mac: &str, sensor_type: u8) -> SensorInfo {
    SensorInfo {
        mac: mac.into(),
        schema: 1,
        slot: Some(0),
        confirmed: true,
        gw_ours: true,
        ota_window: false,
        secured: false,
        sensor_type,
        version_u32: 0x0002_1200,
        board_id: 0x1234_5678,
        rssi: -48,
        reported_at: 1_700_000_000,
    }
}

#[tokio::main]
async fn main() {
    let id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("w2m_ui_e2e_{}", id));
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

    let mut _exits = Vec::new();
    for (gw_mac, gw) in [(GW_A, &gw_a), (GW_B, &gw_b)] {
        let mut eng = Engine::new(gw.transport(), event_tx.clone());
        _exits.push(eng.start());
        eng.initialize_handshake().await.unwrap();
        let list = eng.get_sensor_list().await.unwrap();
        sm.lock().unwrap().assign_dongle(gw_mac, &list);
        engines.lock().await.insert(gw_mac.into(), eng);
        roaming.gateway_connected(gw_mac).await;
    }

    {
        let mut mgr = sm.lock().unwrap();
        mgr.get_sensors_mut().get_mut(S_A).unwrap().ows_info = Some(make_ows_info(S_A, 0x01));
        mgr.get_sensors_mut().get_mut(S_B).unwrap().ows_info = Some(make_ows_info(S_B, 0x0E));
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

    let port: u16 = std::env::var("UI_E2E_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        });

    let dcfg = dir.join("dongles.yaml").to_string_lossy().to_string();
    let server_handle = tokio::spawn(start_web_server(
        Arc::clone(&engines),
        Arc::clone(&sm),
        broadcast_tx,
        event_tx,
        port,
        None,
        status_tx,
        Some(Arc::clone(&roaming)),
        Some(Arc::clone(&firmware)),
        dcfg,
    ));

    let base_url = format!("http://127.0.0.1:{}", port);
    let client = reqwest::Client::new();
    for _ in 0..100 {
        if let Ok(resp) = client.get(format!("{}/api/dongles", base_url)).send().await {
            if resp.status().is_success() {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    println!("READY {}", base_url);
    let _ = std::io::stdout().flush();

    let _ = tokio::signal::ctrl_c().await;
    server_handle.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
