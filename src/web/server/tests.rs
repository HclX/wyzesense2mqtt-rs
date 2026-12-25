//! Tests of the web interface: the bridge connection, the API, and the dashboard's script (run with Node.js).

use super::*;
use crate::engine::Engine;
use crate::protocol::packet::Packet;
use crate::protocol::packet::{PacketPayload, commands};
use crate::protocol::telemetry::SensorType;
use crate::transport::AsyncTransport;
use crate::transport::replay::ReplayTransport;
use crate::transport::virtual_dongle::VirtualDongle;
use axum::{Json, http::StatusCode};
use futures_util::{SinkExt, StreamExt};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message as WsMessage;

type Client = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn start_server(bridge: BridgeSettings) -> (Client, Arc<WebState>, mpsc::Receiver<DongleStatus>) {
    let (event_tx, _) = mpsc::channel(128);
    let (dongle_status_tx, dongle_status_rx) = mpsc::channel(8);
    let state = Arc::new(WebState {
        engines: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
        sensor_manager: Arc::new(std::sync::Mutex::new(SensorManager::new(
            "/nonexistent/sensors.yaml".to_string(),
            "/nonexistent/state.yaml".to_string(),
        ))),
        dongle_names: Arc::new(std::sync::Mutex::new(DonglesConfig::default())),
        dongle_config_path: "/nonexistent/dongles.yaml".to_string(),
        broadcast_tx: tokio::sync::broadcast::channel(16).0,
        event_tx,
        dongle_status_tx,
        bridge_auth_token: None,
        bridge,
        roaming: None,
        firmware: None,
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = router(Arc::clone(&state)).into_make_service_with_connect_info::<SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, app).await });
    let (client, _) = tokio_tungstenite::connect_async(format!("ws://{}/ws/bridge", addr)).await.unwrap();
    (client, state, dongle_status_rx)
}

/// Relays frames between the bridge connection and a virtual dongle until `until` completes.
async fn pump_until<F: std::future::Future>(client: &mut Client, dongle: &mut ReplayTransport, until: F) -> F::Output {
    tokio::pin!(until);
    let mut buf = [0u8; 1024];
    loop {
        tokio::select! {
            out = &mut until => return out,
            msg = client.next() => match msg {
                Some(Ok(WsMessage::Binary(data))) => dongle.write(&data).await.unwrap(),
                Some(Ok(_)) => {}
                other => panic!("bridge connection ended: {:?}", other),
            },
            n = dongle.read(&mut buf) => {
                client.send(WsMessage::Binary(buf[..n.unwrap()].to_vec())).await.unwrap();
            }
        }
    }
}

/// Reads until the server's close frame, returning it and how many Inquiries came before it.
async fn read_until_close(client: &mut Client) -> (u16, String, usize) {
    let mut inquiries = 0;
    loop {
        match client.next().await {
            Some(Ok(WsMessage::Binary(data))) => {
                if Packet::parse(&data).is_ok_and(|(p, _)| p.cmd() == commands::CMD_INQUIRY) {
                    inquiries += 1;
                }
            }
            Some(Ok(WsMessage::Close(Some(frame)))) => {
                return (frame.code.into(), frame.reason.to_string(), inquiries);
            }
            Some(Ok(_)) => {}
            other => panic!("connection ended without a close frame: {:?}", other),
        }
    }
}

fn fast_settings() -> BridgeSettings {
    BridgeSettings {
        handshake_timeout: Duration::from_secs(3),
        inquiry_timeout: Duration::from_millis(200),
        ping_interval: Duration::from_millis(100),
        max_missed_pongs: 3,
    }
}

/// The three files make one whole page, with nothing left to fill in.
#[test]
fn dashboard_is_one_page() {
    assert!(!HTML_CONTENT.contains("@@"), "a placeholder was not filled in");
    assert!(HTML_CONTENT.contains(concat!("v", env!("CARGO_PKG_VERSION"), env!("W2M_GIT_SUFFIX"), "</span>")));
    for (tag, inside) in [("style", "body {"), ("script", "function loadDongles(")] {
        let start = HTML_CONTENT.find(&format!("<{tag}>")).expect("opening tag");
        let end = HTML_CONTENT.rfind(&format!("</{tag}>")).expect("closing tag");
        assert!(HTML_CONTENT[start..end].contains(inside), "{tag} is not in its place");
    }
    // The page would end at the first of these inside the script.
    assert_eq!(HTML_CONTENT.matches("</script>").count(), HTML_CONTENT.matches("<script").count());
}

#[tokio::test]
async fn handshake_failure_closes_bridge_connection() {
    let (mut client, state, _status_rx) = start_server(fast_settings()).await;

    // Never answer the handshake.
    let (code, reason, inquiries) = tokio::time::timeout(Duration::from_secs(5), read_until_close(&mut client))
        .await
        .expect("server did not close the connection");

    assert_eq!(code, 1011);
    assert!(reason.starts_with("handshake failed"), "reason: {}", reason);
    assert_eq!(inquiries, 3, "Inquiry should be retried before giving up");
    assert!(state.engines.lock().await.is_empty());
}

#[tokio::test]
async fn handshake_survives_one_lost_inquiry() {
    let (mut client, state, mut status_rx) = start_server(fast_settings()).await;
    let dongle = VirtualDongle::new("DONGLE01", "V1.0").with_sensors(vec![]);
    let mut transport = dongle.replay_transport().clone();

    // Drop the first Inquiry, then behave.
    loop {
        if let Some(Ok(WsMessage::Binary(data))) = client.next().await
            && Packet::parse(&data).is_ok_and(|(p, _)| p.cmd() == commands::CMD_INQUIRY)
        {
            break;
        }
    }
    let status =
        tokio::time::timeout(Duration::from_secs(5), pump_until(&mut client, &mut transport, status_rx.recv()))
            .await
            .expect("dongle never registered")
            .unwrap();
    assert_eq!(status, DongleStatus { mac: "DONGLE01".into(), online: true, version: Some("V1.0".into()) });
    assert!(state.engines.lock().await.contains_key("DONGLE01"));
}

#[tokio::test]
async fn unresponsive_bridge_client_is_dropped() {
    let (mut client, state, mut status_rx) = start_server(fast_settings()).await;
    let dongle = VirtualDongle::new("DONGLE01", "V1.0").with_sensors(vec![]);
    let mut transport = dongle.replay_transport().clone();

    let status =
        tokio::time::timeout(Duration::from_secs(5), pump_until(&mut client, &mut transport, status_rx.recv()))
            .await
            .expect("dongle never registered")
            .unwrap();
    assert!(status.online);

    // While the client keeps reading (and so answers pings), it stays connected.
    pump_until(&mut client, &mut transport, tokio::time::sleep(Duration::from_millis(600))).await;
    assert!(status_rx.try_recv().is_err());
    assert!(state.engines.lock().await.contains_key("DONGLE01"));

    // Stop reading: pings go unanswered, but the TCP connection stays up.
    let status =
        tokio::time::timeout(Duration::from_secs(3), status_rx.recv()).await.expect("dongle was not dropped").unwrap();
    assert_eq!(status, DongleStatus { mac: "DONGLE01".into(), online: false, version: None });
    assert!(state.engines.lock().await.is_empty());

    let (code, reason, _) =
        tokio::time::timeout(Duration::from_secs(2), read_until_close(&mut client)).await.expect("no close frame");
    assert_eq!((code, reason.as_str()), (1011, "heartbeat timeout"));
}

#[tokio::test]
async fn api_raw_handles_standard_ows_and_ack_only_commands() {
    use crate::protocol::ows::{self, NetworkIdentity};
    let net = NetworkIdentity { pan: 0x65FE, short: 0x0000, ext: 0x00124B00E2E0000A };
    let dongle = VirtualDongle::new("DONGLE01", "OWS").with_ows(net, vec![]);

    let (event_tx, _event_rx) = tokio::sync::mpsc::channel(64);
    let (dongle_status_tx, _dongle_status_rx) = tokio::sync::mpsc::channel(16);
    let mut engine = Engine::new(dongle.transport(), event_tx.clone());
    let _exit_tx = engine.start();
    engine.initialize_handshake().await.unwrap();

    let engines: EnginesMap = Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new()));
    engines.lock().await.insert("DONGLE01".to_string(), engine);

    let state = Arc::new(WebState {
        engines,
        sensor_manager: Arc::new(std::sync::Mutex::new(SensorManager::new(
            "/nonexistent/sensors.yaml".to_string(),
            "/nonexistent/state.yaml".to_string(),
        ))),
        dongle_names: Arc::new(std::sync::Mutex::new(DonglesConfig::default())),
        dongle_config_path: "/nonexistent/dongles.yaml".to_string(),
        broadcast_tx: tokio::sync::broadcast::channel(16).0,
        event_tx,
        dongle_status_tx,
        bridge_auth_token: None,
        bridge: fast_settings(),
        roaming: None,
        firmware: None,
    });

    // 1. Standard command: CMD_GET_MAC (0x4304 -> 0x4305)
    dongle.replay_transport().register_response(
        commands::CMD_GET_MAC,
        Packet::new_sync((commands::CMD_MAC_RESPONSE & 0xFF) as u8, b"DONGLE01".to_vec()).to_bytes(),
    );
    let get_mac = Packet::new_sync(0x04, vec![]).to_bytes();
    let resp = send_raw_packet(
        State(Arc::clone(&state)),
        Json(RawPacketRequest { bytes: get_mac, dongle_mac: "DONGLE01".to_string() }),
    )
    .await
    .into_response();
    assert_eq!(resp.status(), StatusCode::OK);

    // 2. OpenWyzeSense command: CMD_OWS (0x53F0 [0x01] -> 0x53F1 [0x01, ...])
    let ows_probe = Packet::new_async((ows::CMD_OWS & 0xFF) as u8, vec![ows::SUB_FLAGS]).to_bytes();
    let resp = tokio::time::timeout(
        Duration::from_millis(500),
        send_raw_packet(
            State(Arc::clone(&state)),
            Json(RawPacketRequest { bytes: ows_probe, dongle_mac: "DONGLE01".to_string() }),
        ),
    )
    .await
    .expect("0x53F0 via /api/raw must not time out waiting for 0x53F1")
    .into_response();
    assert_eq!(resp.status(), StatusCode::OK);

    // 3. ACK-only command: CMD_SEND_KEYPAD (0x5353 -> ACK(0x5353))
    dongle
        .replay_transport()
        .register_response(commands::CMD_SEND_KEYPAD, Packet::new_ack(commands::CMD_SEND_KEYPAD).to_bytes());
    let keypad_pkt = Packet::new_async((commands::CMD_SEND_KEYPAD & 0xFF) as u8, b"77KEYPAD\x01".to_vec()).to_bytes();
    let resp = tokio::time::timeout(
        Duration::from_millis(500),
        send_raw_packet(
            State(Arc::clone(&state)),
            Json(RawPacketRequest { bytes: keypad_pkt, dongle_mac: "DONGLE01".to_string() }),
        ),
    )
    .await
    .expect("ACK-only command via /api/raw must not time out")
    .into_response();
    assert_eq!(resp.status(), StatusCode::OK);
}

fn parse_written_commands(bytes: &[u8]) -> Vec<u16> {
    let mut cmds = Vec::new();
    let mut slice = bytes;
    while !slice.is_empty() {
        match Packet::parse(slice) {
            Ok((pkt, consumed)) => {
                if !matches!(pkt.payload, PacketPayload::Ack(_)) {
                    cmds.push(pkt.cmd());
                }
                slice = &slice[consumed..];
            }
            Err(_) => break,
        }
    }
    cmds
}

#[tokio::test]
async fn api_fix_targets_requested_dongle_only() {
    let (_client, state, _status_rx) = start_server(fast_settings()).await;

    let d1 = VirtualDongle::new("DONGLE01", "V1.0").with_sensors(vec!["00000000".into()]);
    let d2 = VirtualDongle::new("DONGLE02", "V1.0").with_sensors(vec!["00000000".into()]);

    let (tx1, _) = mpsc::channel(16);
    let mut e1 = Engine::new(d1.transport(), tx1);
    let _exit1 = e1.start();
    e1.initialize_handshake().await.unwrap();

    let (tx2, _) = mpsc::channel(16);
    let mut e2 = Engine::new(d2.transport(), tx2);
    let _exit2 = e2.start();
    e2.initialize_handshake().await.unwrap();

    d1.replay_transport().clear_written();
    d2.replay_transport().clear_written();

    {
        let mut engines = state.engines.lock().await;
        engines.insert("DONGLE01".into(), e1);
        engines.insert("DONGLE02".into(), e2);
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = router(Arc::clone(&state)).into_make_service_with_connect_info::<SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, app).await });

    let http = reqwest::Client::new();
    let resp = http
        .post(format!("http://{}/api/fix", addr))
        .json(&serde_json::json!({ "dongle_mac": "DONGLE01" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let cmds1 = parse_written_commands(&d1.replay_transport().get_written());
    let cmds2 = parse_written_commands(&d2.replay_transport().get_written());
    assert!(
        cmds1.contains(&commands::CMD_DELETE_SENSOR),
        "expected DONGLE01 to purge 00000000, got commands: {:04X?}",
        cmds1
    );
    assert!(
        cmds2.is_empty(),
        "expected DONGLE02 not to be touched when dongle_mac=DONGLE01, got commands: {:04X?}",
        cmds2
    );
}

#[tokio::test]
async fn api_verify_exchanges_r1_stops_scan_and_emits_paired_event() {
    let (event_tx, mut event_rx) = mpsc::channel(128);
    let (dongle_status_tx, _) = mpsc::channel(8);
    let state = Arc::new(WebState {
        engines: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
        sensor_manager: Arc::new(std::sync::Mutex::new(SensorManager::new(
            "/nonexistent/sensors.yaml".to_string(),
            "/nonexistent/state.yaml".to_string(),
        ))),
        dongle_names: Arc::new(std::sync::Mutex::new(DonglesConfig::default())),
        dongle_config_path: "/nonexistent/dongles.yaml".to_string(),
        broadcast_tx: tokio::sync::broadcast::channel(16).0,
        event_tx: event_tx.clone(),
        dongle_status_tx,
        bridge_auth_token: None,
        bridge: fast_settings(),
        roaming: None,
        firmware: None,
    });

    let d1 = VirtualDongle::new("DONGLE01", "V1.0");
    d1.replay_transport().register_response(commands::CMD_GET_R1, Packet::new_async(0x22, vec![0x42; 16]).to_bytes());

    let mut e1 = Engine::new(d1.transport(), event_tx);
    let _exit1 = e1.start();
    e1.initialize_handshake().await.unwrap();
    e1.set_scan(true).await.unwrap();
    assert!(e1.is_scanning());
    d1.replay_transport().clear_written();

    state.engines.lock().await.insert("DONGLE01".into(), e1.clone());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = router(Arc::clone(&state)).into_make_service_with_connect_info::<SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, app).await });

    let http = reqwest::Client::new();
    let resp = http
        .post(format!("http://{}/api/verify", addr))
        .json(&serde_json::json!({
            "mac": "SENSOR01",
            "dongle_mac": "DONGLE01",
            "sensor_type": "contact_v2"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let cmds = parse_written_commands(&d1.replay_transport().get_written());
    assert_eq!(
        cmds,
        vec![commands::CMD_GET_R1, commands::CMD_SET_SCAN, commands::CMD_VERIFY_SENSOR,],
        "verify endpoint should exchange R1, stop scan, and verify sensor in order"
    );
    assert!(!e1.is_scanning(), "scan mode should be disabled after manual verify");

    let evt = event_rx.try_recv().expect("expected Paired event to be emitted");
    assert_eq!(evt.mac, "SENSOR01");
    assert_eq!(evt.dongle_mac.as_deref(), Some("DONGLE01"));
    assert!(matches!(evt.data, crate::protocol::telemetry::TelemetryData::Paired { .. }));
}

#[tokio::test]
async fn list_dongles_includes_offline_gateway_sensors_and_dongle_names() {
    let (event_tx, _) = mpsc::channel(128);
    let (dongle_status_tx, _) = mpsc::channel(8);
    let mut dongle_names = DonglesConfig::default();
    dongle_names.set_name("OFFLINE01", "Garage Relay");

    let mut manager =
        SensorManager::new("/nonexistent/sensors.yaml".to_string(), "/nonexistent/state.yaml".to_string());
    manager.assign_dongle("OFFLINE01", &["77000001".to_string()]);

    let state = Arc::new(WebState {
        engines: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
        sensor_manager: Arc::new(std::sync::Mutex::new(manager)),
        dongle_names: Arc::new(std::sync::Mutex::new(dongle_names)),
        dongle_config_path: "/nonexistent/dongles.yaml".to_string(),
        broadcast_tx: tokio::sync::broadcast::channel(16).0,
        event_tx,
        dongle_status_tx,
        bridge_auth_token: None,
        bridge: fast_settings(),
        roaming: None,
        firmware: None,
    });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = router(Arc::clone(&state)).into_make_service_with_connect_info::<SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, app).await });

    let http = reqwest::Client::new();
    let body: serde_json::Value =
        http.get(format!("http://{}/api/dongles", addr)).send().await.unwrap().json().await.unwrap();

    let orphans = body["unassociated_sensors"].as_array().unwrap();
    assert_eq!(orphans.len(), 1);
    assert_eq!(orphans[0]["mac"], "77000001");
    assert_eq!(orphans[0]["dongle_mac"], "OFFLINE01");
    assert_eq!(body["dongle_names"]["OFFLINE01"], "Garage Relay");
}

#[tokio::test]
async fn dongles_api_exposes_online_status_and_dashboard_highlights_offline() {
    use crate::protocol::sensor::WyzeSensor;

    let (event_tx, _) = mpsc::channel(128);
    let (dongle_status_tx, _) = mpsc::channel(8);
    let d1 = VirtualDongle::new("DONGLE01", "V1.0");
    let mut e1 = Engine::new(d1.transport(), event_tx.clone());
    let _exit1 = e1.start();
    e1.initialize_handshake().await.unwrap();

    let mut manager =
        SensorManager::new("/nonexistent/sensors.yaml".to_string(), "/nonexistent/state.yaml".to_string());
    let mut live = WyzeSensor::new("77000001".to_string(), SensorType::ContactV2, "Live Sensor".to_string());
    live.is_online = true;
    live.dongle_mac = Some("DONGLE01".to_string());
    manager.get_sensors_mut().insert("77000001".to_string(), live);
    let mut offline = WyzeSensor::new("77000002".to_string(), SensorType::MotionV2, "Offline Sensor".to_string());
    offline.is_online = false;
    offline.last_seen = 1_000;
    manager.get_sensors_mut().insert("77000002".to_string(), offline);

    let mut engines_map = std::collections::HashMap::new();
    engines_map.insert("DONGLE01".to_string(), e1);
    let state = Arc::new(WebState {
        engines: Arc::new(tokio::sync::Mutex::new(engines_map)),
        sensor_manager: Arc::new(std::sync::Mutex::new(manager)),
        dongle_names: Arc::new(std::sync::Mutex::new(DonglesConfig::default())),
        dongle_config_path: "/nonexistent/dongles.yaml".to_string(),
        broadcast_tx: tokio::sync::broadcast::channel(16).0,
        event_tx,
        dongle_status_tx,
        bridge_auth_token: None,
        bridge: fast_settings(),
        firmware: None,
        roaming: None,
    });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = router(Arc::clone(&state)).into_make_service_with_connect_info::<SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, app).await });

    let http = reqwest::Client::new();
    let body: serde_json::Value =
        http.get(format!("http://{}/api/dongles", addr)).send().await.unwrap().json().await.unwrap();
    let dongle_sensors = body["dongles"][0]["sensors"].as_array().unwrap();
    assert_eq!(dongle_sensors.len(), 1);
    assert_eq!(dongle_sensors[0]["mac"], "77000001");
    assert_eq!(dongle_sensors[0]["online"], true);
    assert!(
        dongle_sensors[0].get("is_online").is_none(),
        "/api/dongles should use `online` like the MQTT state payload"
    );

    let orphans = body["unassociated_sensors"].as_array().unwrap();
    assert_eq!(orphans.len(), 1);
    assert_eq!(orphans[0]["mac"], "77000002");
    assert_eq!(orphans[0]["online"], false);

    let html = http.get(format!("http://{}/", addr)).send().await.unwrap().text().await.unwrap();
    assert!(
        html.contains("sensor-row.offline") && html.contains("sensor-card.offline"),
        "dashboard should style offline sensor rows and cards"
    );

    // Execute the served dashboard script against the real /api/dongles
    // payload when Node is available (always present on ubuntu-latest CI).
    let node_available = std::process::Command::new("node").arg("--version").output().is_ok_and(|o| o.status.success());
    if !node_available {
        assert!(
            std::env::var_os("CI").is_none(),
            "node must be available in CI to run dashboard behavioural assertions"
        );
        return;
    }

    let script_start = html.find("<script>\n").expect("inline dashboard <script> should exist") + "<script>\n".len();
    let script_end = html[script_start..].find("</script>").expect("closing </script> should exist") + script_start;
    let dashboard_js = &html[script_start..script_end];

    let harness = r#"
const vm = require("vm");
const assert = require("assert");
const payload = JSON.parse(process.env.DONGLES_JSON);
const scriptCode = require("fs").readFileSync(process.env.DASHBOARD_JS_PATH, "utf8");
const els = new Map();
const mk = () => ({
  innerHTML: "", innerText: "", textContent: "", className: "", value: "",
  classList: { s: new Set(), add(...c){c.forEach(x=>this.s.add(x));}, remove(...c){c.forEach(x=>this.s.delete(x));}, toggle(c,f){if(f===undefined){this.s.has(c)?this.s.delete(c):this.s.add(c);}else if(f)this.s.add(c);else this.s.delete(c);}, contains(c){return this.s.has(c);} },
  contains: () => false,
});
const ctx = {
  console, Date, Math, Number, String, Object, Array, Set, Map, Promise,
  encodeURIComponent, parseInt, isNaN, isFinite,
  setTimeout: () => 1, clearTimeout: () => {}, setInterval: () => 1, clearInterval: () => {},
  CSS: { escape: s => s },
  EventSource: function() {},
  fetch: async () => ({ ok: true, status: 200, json: async () => payload }),
  document: {
    activeElement: null,
    body: { appendChild() {} },
    getElementById: id => { if (!els.has(id)) els.set(id, mk()); return els.get(id); },
    querySelector: () => null,
    querySelectorAll: () => [],
    addEventListener: () => {},
    createElement: () => mk(),
  },
};
vm.createContext(ctx);
vm.runInContext(scriptCode, ctx);
(async () => {
  await ctx.loadDongles();
  const out = els.get("dongles-container").innerHTML;
  assert(out.includes("1 offline"), "Sensors header should show '1 offline'");
  assert(out.includes(">Offline</span>"), "Offline sensor should render an Offline badge");
  assert(out.includes("check its battery or whether it&#39;s in range"), "Tooltip should suggest next steps");
  assert(!out.includes("Dead") && !out.includes("💀"), "Dashboard should use Offline wording rather than Dead");
  const offlineRow = out.match(/<tr data-sensor-row="77000002"[^>]*>/);
  const liveRow = out.match(/<tr data-sensor-row="77000001"[^>]*>/);
  assert(offlineRow && offlineRow[0].includes("offline"), "Offline sensor row should carry .offline class");
  assert(liveRow && !liveRow[0].includes("offline"), "Online sensor row must not carry .offline class");
})().catch(e => { console.error(e); process.exit(1); });
"#;
    let js_path = std::env::temp_dir().join(format!("w2m_dash_js_1_{}.js", std::process::id()));
    std::fs::write(&js_path, dashboard_js).unwrap();
    let out = std::process::Command::new("node")
        .arg("-e")
        .arg(harness)
        .env("DONGLES_JSON", serde_json::to_string(&body).unwrap())
        .env("DASHBOARD_JS_PATH", &js_path)
        .output()
        .expect("failed to execute node");
    let _ = std::fs::remove_file(&js_path);
    assert!(out.status.success(), "dashboard JS assertion failed: {}", String::from_utf8_lossy(&out.stderr));
}

#[tokio::test]
async fn dashboard_pairing_confirmation_names_the_paired_device() {
    use crate::protocol::sensor::WyzeSensor;

    let dir = std::env::temp_dir().join(format!("w2m_pair_confirm_{}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    let sensors_path = dir.join("sensors.yaml").to_string_lossy().to_string();
    let state_path = dir.join("state.yaml").to_string_lossy().to_string();
    let dongles_path = dir.join("dongles.yaml").to_string_lossy().to_string();

    let (event_tx, _) = mpsc::channel(128);
    let (dongle_status_tx, _) = mpsc::channel(8);

    let d_a = VirtualDongle::new("DONGLE0A", "V1.0");
    let mut e_a = Engine::new(d_a.transport(), event_tx.clone());
    let _exit_a = e_a.start();
    e_a.initialize_handshake().await.unwrap();

    let d_b = VirtualDongle::new("DONGLE0B", "V1.0");
    d_b.register_extra_scan_responses(2, 2);
    let mut e_b = Engine::new(d_b.transport(), event_tx.clone());
    let _exit_b = e_b.start();
    e_b.initialize_handshake().await.unwrap();

    let mut dongle_names = DonglesConfig::default();
    dongle_names.set_name("DONGLE0B", "Living Room");

    let mut manager = SensorManager::new(sensors_path, state_path);
    let mut existing = WyzeSensor::new("77000001".to_string(), SensorType::ContactV2, "Front Door".to_string());
    existing.dongle_mac = Some("DONGLE0A".to_string());
    manager.get_sensors_mut().insert("77000001".to_string(), existing);

    let mut engines = std::collections::HashMap::new();
    engines.insert("DONGLE0A".to_string(), e_a);
    engines.insert("DONGLE0B".to_string(), e_b.clone());

    let state = Arc::new(WebState {
        engines: Arc::new(tokio::sync::Mutex::new(engines)),
        sensor_manager: Arc::new(std::sync::Mutex::new(manager)),
        dongle_names: Arc::new(std::sync::Mutex::new(dongle_names)),
        dongle_config_path: dongles_path,
        broadcast_tx: tokio::sync::broadcast::channel(16).0,
        event_tx,
        dongle_status_tx,
        bridge_auth_token: None,
        bridge: fast_settings(),
        firmware: None,
        roaming: None,
    });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = router(Arc::clone(&state)).into_make_service_with_connect_info::<SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, app).await });

    let base_url = format!("http://{}", addr);
    let html = reqwest::Client::new().get(format!("{}/", base_url)).send().await.unwrap().text().await.unwrap();
    assert!(
        html.contains("id=\"pair-confirm-modal\""),
        "dashboard should render the pairing confirmation modal element"
    );

    let node_available = std::process::Command::new("node").arg("--version").output().is_ok_and(|o| o.status.success());
    if !node_available {
        let _ = std::fs::remove_dir_all(&dir);
        assert!(
            std::env::var_os("CI").is_none(),
            "node must be available in CI to run dashboard behavioural assertions"
        );
        return;
    }

    let script_start = html.find("<script>\n").expect("inline dashboard <script> should exist") + "<script>\n".len();
    let script_end = html[script_start..].find("</script>").expect("closing </script> should exist") + script_start;
    let dashboard_js = html[script_start..script_end].to_string();

    // Spawn a Node runner that drives the real dashboard script against our
    // live Axum server in two phases:
    //   Phase 1: scan already running on DONGLE0B, existing sensor 77000001
    //            moves from DONGLE0A to DONGLE0B -> must NOT open dialog.
    //   Phase 2: scan started via toggleScan("DONGLE0B"), brand-new sensor
    //            77AB1234 pairs -> opens dialog with Rename + View actions.
    e_b.set_scan(true).await.unwrap();

    let state_for_node = Arc::clone(&state);
    let e_b_for_node = e_b.clone();
    let ctrl_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ctrl_addr = ctrl_listener.local_addr().unwrap();
    let ctrl_app = Router::new()
        .route(
            "/relink-existing",
            post({
                let st = Arc::clone(&state_for_node);
                let eb = e_b_for_node.clone();
                move || {
                    let st = Arc::clone(&st);
                    let mut eb = eb.clone();
                    async move {
                        st.sensor_manager.lock().unwrap().get_sensors_mut().get_mut("77000001").unwrap().dongle_mac =
                            Some("DONGLE0B".to_string());
                        eb.set_scan(false).await.unwrap();
                        StatusCode::OK
                    }
                }
            }),
        )
        .route(
            "/pair-new",
            post(move || {
                let st = Arc::clone(&state_for_node);
                let mut eb = e_b_for_node.clone();
                async move {
                    let mut s = WyzeSensor::new(
                        "77AB1234".to_string(),
                        SensorType::ContactV2,
                        "Wyze SWITCHV2 1234".to_string(),
                    );
                    s.dongle_mac = Some("DONGLE0B".to_string());
                    s.last_seen = 1_700_000_000;
                    st.sensor_manager.lock().unwrap().get_sensors_mut().insert("77AB1234".to_string(), s);
                    eb.set_scan(false).await.unwrap();
                    StatusCode::OK
                }
            }),
        );
    tokio::spawn(async move { axum::serve(ctrl_listener, ctrl_app).await });

    let harness = r#"
const vm = require("vm");
const assert = require("assert");
const base = process.env.BASE_URL;
const ctrl = process.env.CTRL_URL;
const scriptCode = require("fs").readFileSync(process.env.DASHBOARD_JS_PATH, "utf8").replace('const API = "";', `const API = ${JSON.stringify(base)};`);

const els = new Map();
const toasts = [];
const mk = () => ({
  innerHTML: "", innerText: "", textContent: "", className: "", value: "",
  focus() {}, select() {}, remove() {}, scrollIntoView() {},
  classList: { s: new Set(), add(...c){c.forEach(x=>this.s.add(x));}, remove(...c){c.forEach(x=>this.s.delete(x));}, toggle(c,f){if(f===undefined){this.s.has(c)?this.s.delete(c):this.s.add(c);}else if(f)this.s.add(c);else this.s.delete(c);}, contains(c){return this.s.has(c);} },
  contains: () => false,
});
const ctx = {
  console, Date, Math, Number, String, Object, Array, Set, Map, Promise,
  encodeURIComponent, parseInt, isNaN, isFinite, fetch,
  confirm: () => true,
  setTimeout: (fn, ms) => { if (ms === 0) fn(); return 1; },
  clearTimeout: () => {},
  setInterval: () => 1,
  clearInterval: () => {},
  CSS: { escape: s => s },
  EventSource: function() {},
  document: {
    activeElement: null,
    body: { appendChild(el) { toasts.push(el.textContent); } },
    getElementById: id => { if (!els.has(id)) els.set(id, mk()); return els.get(id); },
    querySelector: () => null,
    querySelectorAll: () => [],
    addEventListener: () => {},
    createElement: () => mk(),
  },
};
vm.createContext(ctx);
vm.runInContext(scriptCode, ctx);

(async () => {
  // Initial load while DONGLE0B is already scanning (simulates another open tab).
  await ctx.loadDongles();
  assert(!els.get("pair-confirm-modal")?.classList.contains("open"));

  // Existing sensor 77000001 moves from DONGLE0A to DONGLE0B while scanning, then scan stops.
  await fetch(`${ctrl}/relink-existing`, { method: "POST" });
  await ctx.loadDongles();
  assert(
    els.get("pair-confirm-modal")?.classList.contains("open"),
    "re-pairing an existing sensor from another gateway should open the confirmation modal"
  );
  assert.strictEqual(els.get("pair-confirm-title").textContent, "🔁 Sensor re-paired");
  const repairedHtml = els.get("pair-confirm-list").innerHTML;
  assert(repairedHtml.includes("77000001"), "re-pair dialog should show sensor MAC");
  assert(repairedHtml.includes("Re-paired"), "re-pair dialog should show Re-paired badge");
  assert(repairedHtml.includes("DONGLE0A") && repairedHtml.includes("Living Room"), "re-pair dialog should show source and destination gateways");
  assert(!toasts.some(t => t.includes("Sensor paired")), "generic 'Sensor paired' toast must not appear");
  ctx.closePairConfirm();

  // Start a new scan on DONGLE0B from the dashboard, then pair a brand-new sensor.
  await ctx.toggleScan("DONGLE0B");
  await fetch(`${ctrl}/pair-new`, { method: "POST" });
  await ctx.loadDongles();

  assert(
    els.get("pair-confirm-modal").classList.contains("open"),
    "newly paired sensor should open the confirmation modal"
  );
  assert.strictEqual(els.get("pair-confirm-title").textContent, "✅ Sensor paired");
  const cardHtml = els.get("pair-confirm-list").innerHTML;
  assert(!cardHtml.includes("Re-paired"), "new sensor should not be labeled Re-paired");
  assert(cardHtml.includes("Wyze SWITCHV2 1234"), "dialog should show sensor default name");
  assert(cardHtml.includes("77AB1234"), "dialog should show sensor MAC");
  assert(cardHtml.includes("Contact"), "dialog should show sensor type tag");
  assert(cardHtml.includes("Living Room"), "dialog should show gateway name tag");
  assert(!cardHtml.includes("Gateway:"), "gateway must not be repeated on a second 'Gateway:' line");

  // View button expands the sensor in the list and closes the modal.
  ctx.viewPairedSensor("77AB1234");
  assert(!els.get("pair-confirm-modal").classList.contains("open"), "View should close confirmation modal");
  assert(els.get("dongles-container").innerHTML.includes("77AB1234"), "sensor should render in list");

  // Re-open and exercise the Rename shortcut end-to-end against POST /api/sensors/:mac/rename.
  els.get("pair-confirm-modal").classList.add("open");
  ctx.renamePairedSensor("77AB1234");
  assert(!els.get("pair-confirm-modal").classList.contains("open"), "Rename should close confirmation modal");
  assert(els.get("rename-modal").classList.contains("open"), "Rename should open rename modal");
  assert.strictEqual(els.get("rename-input").value, "Wyze SWITCHV2 1234");
  els.get("rename-input").value = "Back Patio";
  await ctx.saveRename();
  assert(!els.get("rename-modal").classList.contains("open"), "saveRename should close rename modal");
  assert(els.get("dongles-container").innerHTML.includes("Back Patio"), "renamed sensor should render with new name");

  // Delete button removes the sensor via DELETE /api/sensors/:mac.
  assert(els.get("dongles-container").innerHTML.includes("deleteSensor('77AB1234')"), "sensor detail should render Delete button");
  await ctx.deleteSensor("77AB1234");
  assert(!els.get("dongles-container").innerHTML.includes("77AB1234"), "deleted sensor should no longer render in list");
})().catch(e => { console.error(e); process.exit(1); });
"#;

    let js_path = dir.join("dashboard.js");
    std::fs::write(&js_path, &dashboard_js).unwrap();
    let out = tokio::task::spawn_blocking(move || {
        std::process::Command::new("node")
            .arg("-e")
            .arg(harness)
            .env("BASE_URL", &base_url)
            .env("CTRL_URL", format!("http://{}", ctrl_addr))
            .env("DASHBOARD_JS_PATH", &js_path)
            .output()
            .expect("failed to execute node")
    })
    .await
    .unwrap();

    let _ = std::fs::remove_dir_all(&dir);
    assert!(
        out.status.success(),
        "dashboard pairing confirmation JS test failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        !state.sensor_manager.lock().unwrap().get_sensors().contains_key("77AB1234"),
        "Delete button should remove the sensor from SensorManager"
    );
}

#[tokio::test]
async fn delete_sensor_handles_unassociated_associated_and_multi_dongle_nvram() {
    let (_client, state, _status_rx) = start_server(fast_settings()).await;

    let d1 = VirtualDongle::new("DONGLE01", "V1.0").with_sensors(vec!["77ASSOC1".into(), "77MULTI1".into()]);
    let d2 = VirtualDongle::new("DONGLE02", "V1.0").with_sensors(vec!["77MULTI1".into()]);

    let (tx1, _) = mpsc::channel(16);
    let mut e1 = Engine::new(d1.transport(), tx1);
    let _exit1 = e1.start();
    e1.initialize_handshake().await.unwrap();
    assert_eq!(e1.get_sensor_list().await.unwrap(), vec!["77ASSOC1", "77MULTI1"]);

    let (tx2, _) = mpsc::channel(16);
    let mut e2 = Engine::new(d2.transport(), tx2);
    let _exit2 = e2.start();
    e2.initialize_handshake().await.unwrap();
    assert_eq!(e2.get_sensor_list().await.unwrap(), vec!["77MULTI1"]);

    // Queue a delete response for each of the 3 DELETE calls on both dongles.
    let del_ack = crate::protocol::packet::Packet::new_async(0x26, vec![0x01]).to_bytes();
    for _ in 0..2 {
        d1.replay_transport().register_response(crate::protocol::packet::commands::CMD_DELETE_SENSOR, del_ack.clone());
        d2.replay_transport().register_response(crate::protocol::packet::commands::CMD_DELETE_SENSOR, del_ack.clone());
    }

    {
        let mut mgr = state.sensor_manager.lock().unwrap();
        let _ = mgr.load_sensors(&["77UNASS1".into()]);
        mgr.assign_dongle("DONGLE01", &["77ASSOC1".into(), "77MULTI1".into()]);
    }
    {
        let mut engines = state.engines.lock().await;
        engines.insert("DONGLE01".into(), e1);
        engines.insert("DONGLE02".into(), e2);
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = router(Arc::clone(&state)).into_make_service_with_connect_info::<SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, app).await });

    let http = reqwest::Client::new();

    // 1. Unassociated sensor: not in any dongle NVRAM, removed from SensorManager.
    let r1 = http.delete(format!("http://{}/api/sensors/77UNASS1", addr)).send().await.unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    assert!(!state.sensor_manager.lock().unwrap().get_sensors().contains_key("77UNASS1"));

    // 2. Associated sensor: removed from DONGLE01 paired_sensors (via CMD_DELETE_SENSOR) and SensorManager.
    d1.replay_transport().clear_written();
    let r2 = http.delete(format!("http://{}/api/sensors/77ASSOC1", addr)).send().await.unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    assert!(!state.sensor_manager.lock().unwrap().get_sensors().contains_key("77ASSOC1"));
    {
        let engines = state.engines.lock().await;
        assert!(!engines["DONGLE01"].has_paired_sensor("77ASSOC1"));
        assert!(engines["DONGLE01"].has_paired_sensor("77MULTI1"));
    }
    assert!(
        parse_written_commands(&d1.replay_transport().get_written())
            .contains(&crate::protocol::packet::commands::CMD_DELETE_SENSOR)
    );

    // 3. Sensor present in multiple dongles' NVRAMs: CMD_DELETE_SENSOR sent to both dongles and removed from both + SensorManager.
    d1.replay_transport().clear_written();
    d2.replay_transport().clear_written();
    let r3 = http.delete(format!("http://{}/api/sensors/77MULTI1", addr)).send().await.unwrap();
    assert_eq!(r3.status(), StatusCode::OK);
    assert!(!state.sensor_manager.lock().unwrap().get_sensors().contains_key("77MULTI1"));
    {
        let engines = state.engines.lock().await;
        assert!(!engines["DONGLE01"].has_paired_sensor("77MULTI1"));
        assert!(!engines["DONGLE02"].has_paired_sensor("77MULTI1"));
    }
    assert!(
        parse_written_commands(&d1.replay_transport().get_written())
            .contains(&crate::protocol::packet::commands::CMD_DELETE_SENSOR)
    );
    assert!(
        parse_written_commands(&d2.replay_transport().get_written())
            .contains(&crate::protocol::packet::commands::CMD_DELETE_SENSOR)
    );
}

#[tokio::test]
async fn sensor_lists_default_to_last_seen_newest_first() {
    use crate::protocol::sensor::WyzeSensor;

    let (event_tx, _) = mpsc::channel(128);
    let (dongle_status_tx, _) = mpsc::channel(8);
    let mut manager =
        SensorManager::new("/nonexistent/sensors.yaml".to_string(), "/nonexistent/state.yaml".to_string());
    // Deliberately inserted out of order (and out of MAC order) so the
    // test only passes if the endpoints sort by last_seen, newest first.
    for (mac, last_seen) in [("77000001", 1_000u64), ("77000003", 3_000u64), ("77000002", 2_000u64)] {
        let mut sensor = WyzeSensor::new(mac.to_string(), SensorType::ContactV2, format!("Sensor {}", mac));
        sensor.last_seen = last_seen;
        manager.get_sensors_mut().insert(mac.to_string(), sensor);
    }

    let state = Arc::new(WebState {
        engines: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
        sensor_manager: Arc::new(std::sync::Mutex::new(manager)),
        dongle_names: Arc::new(std::sync::Mutex::new(DonglesConfig::default())),
        dongle_config_path: "/nonexistent/dongles.yaml".to_string(),
        broadcast_tx: tokio::sync::broadcast::channel(16).0,
        event_tx,
        dongle_status_tx,
        bridge_auth_token: None,
        bridge: fast_settings(),
        firmware: None,
        roaming: None,
    });

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = router(Arc::clone(&state)).into_make_service_with_connect_info::<SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, app).await });

    let http = reqwest::Client::new();
    for path in ["/api/sensors", "/api/sensors/cached"] {
        let body: serde_json::Value =
            http.get(format!("http://{}{}", addr, path)).send().await.unwrap().json().await.unwrap();
        let macs: Vec<&str> = body["sensors"].as_array().unwrap().iter().map(|s| s["mac"].as_str().unwrap()).collect();
        assert_eq!(
            macs,
            vec!["77000003", "77000002", "77000001"],
            "{} should list sensors newest-first by last_seen",
            path
        );
    }

    // The dashboard defaults to sorting by sensor name (A-Z).
    let html = http.get(format!("http://{}/", addr)).send().await.unwrap().text().await.unwrap();
    assert!(
        html.contains("let sensorSort = { key: \"name\", dir: \"asc\" }"),
        "dashboard should default to sorting by name, ascending"
    );
}

#[test]
fn dashboard_seclink_modal_opens_without_load_error() {
    let start = HTML_CONTENT.find("<script>").expect("dashboard script tag") + "<script>".len();
    let end = HTML_CONTENT.rfind("</script>").expect("dashboard closing script tag");
    let dashboard_js = &HTML_CONTENT[start..end];
    assert!(HTML_CONTENT.contains("id=\"generic-modal\""));

    let node_available = std::process::Command::new("node").arg("--version").output().is_ok_and(|o| o.status.success());
    if !node_available {
        return;
    }

    let harness = r#"
const vm = require("vm");
const assert = require("assert");
const scriptCode = require("fs").readFileSync(process.env.DASHBOARD_JS_PATH, "utf8");
const els = new Map();
const mk = () => ({
  innerHTML: "", innerText: "", textContent: "", className: "", value: "",
  classList: { s: new Set(), add(...c){c.forEach(x=>this.s.add(x));}, remove(...c){c.forEach(x=>this.s.delete(x));}, toggle(c,f){if(f===undefined){this.s.has(c)?this.s.delete(c):this.s.add(c);}else if(f)this.s.add(c);else this.s.delete(c);}, contains(c){return this.s.has(c);} },
  contains: () => false,
});
const ctx = {
  console, Date, Math, Number, String, Object, Array, Set, Map, Promise,
  encodeURIComponent, parseInt, isNaN, isFinite,
  setTimeout: () => 1, clearTimeout: () => {}, setInterval: () => 1, clearInterval: () => {},
  CSS: { escape: s => s },
  EventSource: function() {},
  fetch: async (url) => {
    if (url.endsWith("/api/dongles")) {
      return { ok: true, status: 200, json: async () => ({
        dongles: [{
          mac: "77A85A36",
          connected: true,
          sensors: [{
            mac: "77BD514D",
            name: "Test Contact",
            sensor_type: "switch",
            sw_version: "v0.2.23",
            ows_info: { slot: "B", confirmed: true, secured: true, board: "contact-v1" },
            last_seen: Math.floor(Date.now() / 1000) - 30,
            battery: 65,
            battery_raw: 85,
            battery_chemistry: null,
            bat_debug: { idle_mv: 2940, tx_min_mv: 2660, delta_mv: 280, reported_at: 1700000000 },
            signal: -55,
            die_temperature_c: 23,
            event_sequence: 42,
            state: { type: "contact", is_open: false },
            dongle_mac: "77A85A36",
            heard: [],
            online: true,
          }],
        }],
        unassociated_sensors: [],
      }) };
    }
    if (url.endsWith("/api/roaming")) {
      return { ok: true, status: 200, json: async () => ({ enabled: true, status: { security: { state: "unconfigured", needs_setup: true } } }) };
    }
    return { ok: true, status: 200, json: async () => ({}) };
  },
  document: {
    activeElement: null,
    body: { appendChild() {} },
    getElementById: id => { if (!els.has(id)) els.set(id, mk()); return els.get(id); },
    querySelector: () => null,
    querySelectorAll: () => [],
    addEventListener: () => {},
    createElement: () => mk(),
  },
};
vm.createContext(ctx);
vm.runInContext(scriptCode, ctx);
(async () => {
  await ctx.loadDongles();
  const container = els.get("dongles-container").innerHTML;
  assert(!container.includes("Failed to load"), "loadDongles must not fail when needs_setup is true");
  assert(container.includes("OWS🔒"), "OWS sensor should render OWS micro-badge");
  assert(container.includes("setSensorBatteryChemistry('77BD514D'"), "detailCard must render battery chemistry selector");
  assert(container.includes("idle 2.94 V · sag 280 mV"), "detailCard must render bat_debug idle/sag subtitle");
  assert(container.includes("Advanced &amp; Debug"), "dongleActions should include mobile Advanced & Debug details");
  assert(container.includes("openSecLinkModal()"), "security banner should render Set Up Network Key button");
  assert(els.get("generic-modal").classList.contains("open"), "generic modal should auto-open on needs_setup");
  assert(els.get("generic-modal-body").innerHTML.includes("seclink-pass"), "modal body should contain passphrase input");
  ctx.closeModal();
  assert(!els.get("generic-modal").classList.contains("open"), "closeModal should close generic modal");
  ctx.openSecLinkModal();
  assert(els.get("generic-modal").classList.contains("open"), "clicking Set Up Network Key should reopen modal");
})().catch(e => { console.error(e); process.exit(1); });
"#;
    let js_path = std::env::temp_dir().join(format!("w2m_dash_seclink_{}.js", std::process::id()));
    std::fs::write(&js_path, dashboard_js).unwrap();
    let out = std::process::Command::new("node")
        .arg("-e")
        .arg(harness)
        .env("DASHBOARD_JS_PATH", &js_path)
        .output()
        .expect("failed to execute node");
    let _ = std::fs::remove_file(&js_path);
    assert!(out.status.success(), "seclink modal JS assertion failed: {}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn dashboard_html_js_handlers_and_ids_are_consistent() {
    use std::collections::HashSet;

    let script_start = HTML_CONTENT.find("<script>").expect("script open") + "<script>".len();
    let script_end = HTML_CONTENT.rfind("</script>").expect("script close");
    let script = &HTML_CONTENT[script_start..script_end];

    // 1. Collect all declared top-level/helper functions in <script>.
    let mut defined_fns: HashSet<String> = HashSet::new();
    for (idx, _) in script.match_indices("function ") {
        let rest = &script[idx + "function ".len()..];
        let name: String = rest.chars().take_while(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '$').collect();
        if !name.is_empty() {
            defined_fns.insert(name);
        }
    }
    assert!(defined_fns.len() > 50, "expected >50 JS functions, got {}", defined_fns.len());

    // 2. Scan every inline on*="..." event handler in HTML_CONTENT (including template literals)
    //    and assert every bare function call resolves to a defined function or JS builtin.
    let builtins: HashSet<&str> = [
        "if",
        "else",
        "return",
        "event",
        "navigator",
        "document",
        "window",
        "console",
        "this",
        "alert",
        "confirm",
        "prompt",
        "parseInt",
        "parseFloat",
        "Boolean",
        "Number",
        "String",
        "Array",
        "Object",
        "Math",
        "Date",
        "JSON",
        "encodeURIComponent",
        "decodeURIComponent",
        "setTimeout",
        "clearTimeout",
        "setInterval",
        "clearInterval",
        "fetch",
    ]
    .into_iter()
    .collect();

    let attrs = [
        "onclick=\"",
        "onchange=\"",
        "oninput=\"",
        "onsubmit=\"",
        "onkeydown=\"",
        "onkeyup=\"",
        "onfocus=\"",
        "onblur=\"",
    ];
    let mut handler_count = 0usize;
    let mut missing_fns = Vec::new();
    for attr in attrs {
        let mut pos = 0;
        while let Some(rel) = HTML_CONTENT[pos..].find(attr) {
            let start = pos + rel + attr.len();
            let Some(end_rel) = HTML_CONTENT[start..].find('"') else { break };
            let handler = &HTML_CONTENT[start..start + end_rel];
            handler_count += 1;
            // Strip single-quoted string literals before scanning for bare `ident(`.
            let mut cleaned = String::with_capacity(handler.len());
            let mut in_sq = false;
            let mut esc = false;
            for ch in handler.chars() {
                if esc {
                    esc = false;
                    continue;
                }
                if ch == '\\' && in_sq {
                    esc = true;
                    continue;
                }
                if ch == '\'' {
                    in_sq = !in_sq;
                    continue;
                }
                if !in_sq {
                    cleaned.push(ch);
                }
            }
            let chars: Vec<char> = cleaned.chars().collect();
            let mut k = 0;
            while k < chars.len() {
                if chars[k].is_ascii_alphabetic() || chars[k] == '_' || chars[k] == '$' {
                    let prev = if k > 0 { Some(chars[k - 1]) } else { None };
                    let start_id = k;
                    while k < chars.len() && (chars[k].is_ascii_alphanumeric() || chars[k] == '_' || chars[k] == '$') {
                        k += 1;
                    }
                    let mut look = k;
                    while look < chars.len() && chars[look].is_whitespace() {
                        look += 1;
                    }
                    if look < chars.len() && chars[look] == '(' && prev != Some('.') {
                        let ident: String = chars[start_id..k].iter().collect();
                        if !defined_fns.contains(&ident) && !builtins.contains(ident.as_str()) {
                            missing_fns.push(format!("{} in `{}`", ident, handler));
                        }
                    }
                } else {
                    k += 1;
                }
            }
            pos = start + end_rel + 1;
        }
    }
    assert!(handler_count > 50, "expected >50 inline handlers, got {}", handler_count);
    assert!(missing_fns.is_empty(), "inline HTML handlers call undefined JS functions:\n{}", missing_fns.join("\n"));

    // 3. Collect all static id="..." attributes in HTML_CONTENT and verify every static
    //    getElementById("...") in <script> targets an existing element ID.
    let mut defined_ids: HashSet<String> = HashSet::new();
    let mut pos = 0;
    while let Some(rel) = HTML_CONTENT[pos..].find("id=\"") {
        let start = pos + rel + 4;
        let Some(end_rel) = HTML_CONTENT[start..].find('"') else { break };
        let id = &HTML_CONTENT[start..start + end_rel];
        if !id.is_empty() && !id.contains("${") {
            defined_ids.insert(id.to_string());
        }
        pos = start + end_rel + 1;
    }
    let mut missing_ids = Vec::new();
    for needle in ["getElementById(\"", "getElementById('"] {
        let quote = needle.chars().last().unwrap();
        let mut p = 0;
        while let Some(rel) = script[p..].find(needle) {
            let start = p + rel + needle.len();
            let Some(end_rel) = script[start..].find(quote) else { break };
            let id = &script[start..start + end_rel];
            if !id.is_empty() && !defined_ids.contains(id) {
                missing_ids.push(id.to_string());
            }
            p = start + end_rel + 1;
        }
    }
    assert!(missing_ids.is_empty(), "JS getElementById() references missing HTML IDs: {:?}", missing_ids);
}
