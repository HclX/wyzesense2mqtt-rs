//! Roaming across two emulated OpenWyzeSense gateways sharing one network
//! identity: real `Engine`s and the `Roaming` coordinator, with `VirtualDongle`
//! answering 0x53F0 like our gateway firmware does.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::mpsc;
use wyzesense2mqtt_rs::engine::{Engine, EnginesMap};
use wyzesense2mqtt_rs::protocol::ows::{self, NetworkIdentity, NvSensor};
use wyzesense2mqtt_rs::protocol::sensor::SensorManager;
use wyzesense2mqtt_rs::protocol::telemetry::{DongleEvent, SensorType, TelemetryData};
use wyzesense2mqtt_rs::roaming::{Roaming, RoamingConfig};
use wyzesense2mqtt_rs::transport::virtual_dongle::VirtualDongle;

const NET: NetworkIdentity = NetworkIdentity { pan: 0x65FE, short: 0x0000, ext: 0x00124B00E2E0000A };
const S: &str = "77BD514D";
const S_SHORT: u16 = 0x0005;

/// Roaming turned on for every gateway (it is off unless configured).
fn roam() -> RoamingConfig {
    RoamingConfig { default_flags: ows::FLAG_ROAM, ..Default::default() }
}

/// Roaming, with reports judged after 100 ms instead of seconds.
fn fast() -> RoamingConfig {
    RoamingConfig { settle: Duration::from_millis(100), tick: Duration::from_millis(50), ..roam() }
}

fn entry(mac: &str, short: u16) -> NvSensor {
    NvSensor { mac: mac.into(), short, sensor_type: SensorType::ContactV2.to_u8() }
}

struct World {
    engines: EnginesMap,
    sensors: Arc<Mutex<SensorManager>>,
    roaming: Arc<Roaming>,
    raw_tx: mpsc::Sender<DongleEvent>,
    events: mpsc::Receiver<DongleEvent>,
    exits: Vec<tokio::sync::oneshot::Sender<()>>,
    temp_files: Vec<String>,
}

impl Drop for World {
    fn drop(&mut self) {
        for path in &self.temp_files {
            let _ = std::fs::remove_file(path);
        }
    }
}

impl World {
    async fn new(cfg: RoamingConfig) -> Self {
        let _ = tracing_subscriber::fmt().with_max_level(tracing::Level::DEBUG).try_init();
        let id = format!("{}_{:?}", std::process::id(), std::time::SystemTime::now());
        let id: String = id.chars().filter(|c| c.is_ascii_alphanumeric()).collect();
        let config_path = format!("/tmp/roam_{}_config.yaml", id);
        let state_path = format!("/tmp/roam_{}_state.yaml", id);
        let sensors = Arc::new(Mutex::new(SensorManager::new(
            config_path.clone(),
            state_path.clone(),
        )));
        let engines: EnginesMap = Arc::new(tokio::sync::Mutex::new(Default::default()));
        let (broadcast_tx, _) = tokio::sync::broadcast::channel(16);
        let roaming = Roaming::new(cfg, Arc::clone(&engines), Arc::clone(&sensors), broadcast_tx);
        let (raw_tx, raw_rx) = mpsc::channel(128);
        let (event_tx, events) = mpsc::channel(128);
        roaming.spawn(raw_rx, event_tx);
        World { engines, sensors, roaming, raw_tx, events, exits: Vec::new(), temp_files: vec![config_path, state_path] }
    }

    /// Connects a dongle the way the daemon does: handshake, sensor list,
    /// registry, then the coordinator.
    async fn connect(&mut self, dongle: &VirtualDongle) {
        let mut engine = Engine::new(dongle.transport(), self.raw_tx.clone());
        self.exits.push(engine.start());
        engine.initialize_handshake().await.unwrap();
        let list = engine.get_sensor_list().await.unwrap();
        self.sensors.lock().unwrap().assign_dongle(dongle.mac(), &list);
        self.engines.lock().await.insert(dongle.mac().to_string(), engine);
        self.roaming.gateway_connected(dongle.mac()).await;
    }

    async fn disconnect(&mut self, dongle: &VirtualDongle) {
        self.engines.lock().await.remove(dongle.mac());
        self.roaming.gateway_disconnected(dongle.mac());
    }

    async fn next_event(&mut self) -> Option<DongleEvent> {
        tokio::time::timeout(Duration::from_millis(500), self.events.recv()).await.ok().flatten()
    }

    fn owner(&self, mac: &str) -> Option<String> {
        self.sensors.lock().unwrap().get_sensors().get(mac).and_then(|s| s.dongle_mac.clone())
    }
}

async fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    for _ in 0..100 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out waiting for {}", what);
}

fn gateways(a_table: Vec<NvSensor>, b_table: Vec<NvSensor>) -> (VirtualDongle, VirtualDongle) {
    (
        VirtualDongle::new("GWAAAAAA", "OWS").with_ows(NET, a_table),
        VirtualDongle::new("GWBBBBBB", "OWS").with_ows(NET, b_table),
    )
}

#[tokio::test]
async fn a_single_gateway_gets_no_flag_unless_configured() {
    let a = VirtualDongle::new("GWAAAAAA", "OWS").with_ows(NET, vec![entry(S, S_SHORT)]);
    let mut w = World::new(RoamingConfig::default()).await;
    w.connect(&a).await;
    assert_eq!(a.ows().flags, 0);
    let info = w.roaming.gateway_json("GWAAAAAA").expect("detected as ours");
    assert_eq!(info["flags_supported"], "00000017");
    assert_eq!(info["roaming"], false);
}

#[tokio::test]
async fn gateways_sharing_a_network_roam_automatically() {
    let (a, b) = gateways(vec![entry(S, S_SHORT)], vec![]);
    let mut w = World::new(RoamingConfig::default()).await;
    w.connect(&a).await;
    assert_eq!(a.ows().flags, 0, "alone on its network: no roaming");
    w.connect(&b).await;
    // The second gateway on the network turns roaming on for both.
    assert_eq!((a.ows().flags, b.ows().flags), (ows::FLAG_ROAM, ows::FLAG_ROAM));
    let status = w.roaming.status_json();
    assert!(status["gateways"].as_array().unwrap().iter().all(|g| g["roaming"] == true));
}

#[tokio::test]
async fn roam_false_keeps_a_gateway_out() {
    let (a, b) = gateways(vec![entry(S, S_SHORT)], vec![]);
    let cfg = RoamingConfig { roam_gateways: [("GWBBBBBB".to_string(), false)].into(), ..Default::default() };
    let mut w = World::new(cfg).await;
    w.connect(&a).await;
    w.connect(&b).await;
    assert_eq!((a.ows().flags, b.ows().flags), (0, 0), "one of two opted out: no roaming group");
    // overheard reports are not merged without roaming
    b.inject_overheard(S_SHORT, S, SensorType::ContactV2, 1, 7, 80);
    assert!(w.next_event().await.is_none());
}

#[tokio::test]
async fn configured_flags_are_applied_per_gateway() {
    let c = VirtualDongle::new("GWCCCCCC", "OWS").with_ows(NetworkIdentity { pan: 0x1234, ..NET }, vec![]);
    let (a, _) = gateways(vec![entry(S, S_SHORT)], vec![]);
    let cfg = RoamingConfig {
        default_flags: ows::FLAG_ROAM | ows::FLAG_DEDUP | ows::FLAG_ANNOUNCE,
        gateway_flags: [("GWCCCCCC".to_string(), ows::FLAG_FIX_ZERO_MAC)].into(),
        ..Default::default()
    };
    let mut w = World::new(cfg).await;
    w.connect(&a).await;
    w.connect(&c).await;
    // ANNOUNCE is configured but the emulated firmware does not support it;
    // DEDUP is never set with ROAM (the host must see resends)
    assert_eq!(a.ows().flags, ows::FLAG_ROAM);
    assert_eq!(c.ows().flags, ows::FLAG_FIX_ZERO_MAC);
}

#[tokio::test]
async fn flags_lost_to_a_gateway_restart_are_set_again() {
    let (a, _) = gateways(vec![], vec![]);
    let cfg = RoamingConfig {
        default_flags: ows::FLAG_DEDUP,
        flag_check_interval: Duration::from_millis(100),
        tick: Duration::from_millis(50),
        ..Default::default()
    };
    let mut w = World::new(cfg).await;
    w.connect(&a).await;
    assert_eq!(a.ows().flags, ows::FLAG_DEDUP);
    a.ows_restart();
    wait_for("flags set again", || a.ows().flags == ows::FLAG_DEDUP).await;
}

#[tokio::test]
async fn a_gateway_flashed_back_to_stock_is_forgotten() {
    let ours = VirtualDongle::new("GWAAAAAA", "OWS").with_ows(NET, vec![entry(S, S_SHORT)]);
    let mut w = World::new(RoamingConfig { probe_timeout: Duration::from_millis(200), ..Default::default() }).await;
    w.connect(&ours).await;
    assert!(w.roaming.gateway_json("GWAAAAAA").is_some());
    w.disconnect(&ours).await;
    // Stock restored: the same MAC comes back without our extensions.
    let stock = VirtualDongle::new("GWAAAAAA", "0.0.0.47").with_sensors(vec![S.into()]);
    w.connect(&stock).await;
    assert!(w.roaming.gateway_json("GWAAAAAA").is_none());
}

#[tokio::test]
async fn stock_dongle_is_left_alone() {
    let stock = VirtualDongle::new("STOCK001", "0.0.0.30").with_sensors(vec![S.into()]);
    let mut w = World::new(RoamingConfig { probe_timeout: Duration::from_millis(200), ..Default::default() }).await;
    w.connect(&stock).await;
    let written = stock.replay_transport().get_written();
    // one probe (0x53F0 [0x01]) and nothing after it
    let probe = wyzesense2mqtt_rs::protocol::packet::Packet::new_async(0xF0, vec![0x01]).to_bytes();
    assert_eq!(written.windows(probe.len()).filter(|w| *w == probe.as_slice()).count(), 1);
    // its reports pass through untouched
    stock.inject_report(S, SensorType::ContactV2, 1, 1, 60);
    let e = w.next_event().await.expect("report");
    assert_eq!((e.mac.as_str(), e.dongle_mac.as_deref()), (S, Some("STOCK001")));
}

#[tokio::test]
async fn owner_report_and_overheard_copy_make_one_event() {
    let (a, b) = gateways(vec![entry(S, S_SHORT)], vec![]);
    let mut w = World::new(roam()).await;
    w.connect(&a).await;
    w.connect(&b).await;

    b.inject_overheard(S_SHORT, S, SensorType::ContactV2, 1, 7, 80);
    a.inject_report(S, SensorType::ContactV2, 1, 7, 60);
    let e = w.next_event().await.expect("one event");
    assert_eq!(e.mac, S);
    assert_eq!(e.dongle_mac.as_deref(), Some("GWAAAAAA"), "named after the owner, whichever copy came first");
    assert!(matches!(e.data, TelemetryData::Alarm { state: 1, .. }));
    assert!(w.next_event().await.is_none(), "the second copy is dropped");

    // the next report (new counter) gets through
    a.inject_report(S, SensorType::ContactV2, 0, 8, 60);
    assert!(w.next_event().await.is_some());
}

#[tokio::test]
async fn zero_mac_overheard_report_is_named_by_short_address() {
    let (a, b) = gateways(vec![entry(S, S_SHORT)], vec![]);
    let mut w = World::new(roam()).await;
    w.connect(&a).await;
    w.connect(&b).await;

    b.inject_overheard(S_SHORT, "\0\0\0\0\0\0\0\0", SensorType::ContactV1, 1, 3, 70);
    let e = w.next_event().await.expect("event");
    assert_eq!(e.mac, S);

    // a sensor no gateway of ours owns is ignored
    b.inject_overheard(0x0999, "\0\0\0\0\0\0\0\0", SensorType::ContactV1, 1, 4, 70);
    b.inject_overheard(0x0998, "7FFFFFFF", SensorType::ContactV2, 1, 4, 70);
    assert!(w.next_event().await.is_none());
}

#[tokio::test]
async fn stronger_gateway_takes_the_sensor_over() {
    let (a, b) = gateways(vec![entry(S, S_SHORT)], vec![]);
    let mut w = World::new(roam()).await;
    w.connect(&a).await;
    w.connect(&b).await;

    for seq in 1..=6 {
        a.inject_report(S, SensorType::ContactV2, 1, seq, 85); // -85 dBm at the owner
        b.inject_overheard(S_SHORT, S, SensorType::ContactV2, 1, seq, 60); // -60 dBm at B
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    wait_for("handover to B", || b.ows().table.iter().any(|s| s.mac == S)).await;
    assert!(a.ows().table.is_empty(), "dropped at the old owner");
    assert_eq!(a.ows().log, vec![format!("delete {}", S)]);
    assert_eq!(b.ows().log, vec![format!("add {} {:04X}", S, S_SHORT)], "same short address");
    assert_eq!(b.ows().table[0].sensor_type, SensorType::ContactV2.to_u8(), "type kept");
    wait_for("owner recorded", || w.owner(S).as_deref() == Some("GWBBBBBB")).await;

    // B's own reports now name B; A's overheard copies are merged into them
    while w.next_event().await.is_some() {}
    a.inject_overheard(S_SHORT, S, SensorType::ContactV2, 0, 9, 85);
    b.inject_report(S, SensorType::ContactV2, 0, 9, 60);
    let e = w.next_event().await.expect("event");
    assert_eq!(e.dongle_mac.as_deref(), Some("GWBBBBBB"));
    assert!(w.next_event().await.is_none());
}

#[tokio::test]
async fn small_signal_differences_do_not_move_a_sensor() {
    let (a, b) = gateways(vec![entry(S, S_SHORT)], vec![]);
    let mut w = World::new(roam()).await;
    w.connect(&a).await;
    w.connect(&b).await;
    for seq in 1..=6 {
        a.inject_report(S, SensorType::ContactV2, 1, seq, 70);
        b.inject_overheard(S_SHORT, S, SensorType::ContactV2, 1, seq, 64); // 6 dB better: under the hysteresis
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(a.ows().log.is_empty() && b.ows().log.is_empty());
}

#[tokio::test]
async fn an_owner_cut_off_from_the_host_keeps_its_sensor_until_resends_show_its_radio_is_gone() {
    let (a, b) = gateways(vec![entry(S, S_SHORT)], vec![]);
    let mut w = World::new(fast()).await;
    w.connect(&a).await;
    w.connect(&b).await;
    a.inject_report(S, SensorType::ContactV2, 1, 1, 60);
    assert!(w.next_event().await.is_some());

    // A's bridge drops; its radio keeps ACKing (a relay buffers the reports).
    // B's overheard copies keep the events coming, and the sensor stays on A.
    w.disconnect(&a).await;
    for seq in 2..=8 {
        b.inject_overheard(S_SHORT, S, SensorType::ContactV2, (seq % 2) as u8, seq, 50);
        let e = w.next_event().await.expect("event through B");
        assert_eq!(e.dongle_mac.as_deref(), Some("GWAAAAAA"), "still A's");
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(b.ows().log.is_empty(), "no handover while nothing says A's radio is gone");

    // Up to 3 copies (lost ACKs) are what a healthy stock sensor sends anyway.
    for seq in 9..=13 {
        for _ in 0..3 {
            b.inject_overheard(S_SHORT, S, SensorType::ContactV2, 1, seq, 80);
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(b.ows().log.is_empty(), "no handover for lost ACKs");

    // Now nobody ACKs: the stock sensor's 6-copy bursts, B missing some.
    for (seq, copies) in (14..).zip([6, 2, 5, 6]) {
        for _ in 0..copies {
            b.inject_overheard(S_SHORT, S, SensorType::ContactV2, 0, seq, 80);
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    wait_for("handover to B", || b.ows().table.iter().any(|s| s.mac == S)).await;
    assert!(a.ows().log.is_empty(), "the disconnected owner was not touched");
    while w.next_event().await.is_some() {}

    // A comes back (a new connection) still holding the sensor, and its relay
    // sends on what it buffered: A forgets the sensor, the replays are dropped.
    let a = VirtualDongle::new("GWAAAAAA", "OWS").with_ows(NET, a.ows().table);
    w.connect(&a).await;
    assert_eq!(a.ows().log, vec![format!("delete {}", S)]);
    assert!(b.ows().table.iter().any(|s| s.mac == S));
    assert_eq!(w.owner(S).as_deref(), Some("GWBBBBBB"));
    for seq in 2..=8 {
        a.inject_report(S, SensorType::ContactV2, (seq % 2) as u8, seq, 60);
    }
    assert!(w.next_event().await.is_none(), "stale replays dropped");
    b.inject_report(S, SensorType::ContactV2, 0, 20, 60);
    assert_eq!(w.next_event().await.expect("new event").dongle_mac.as_deref(), Some("GWBBBBBB"));
}

#[tokio::test]
async fn a_connected_owner_whose_radio_misses_reports_loses_the_sensor() {
    let (a, b) = gateways(vec![entry(S, S_SHORT)], vec![]);
    let mut w = World::new(fast()).await;
    w.connect(&a).await;
    w.connect(&b).await;

    // B overhears reports A never delivers, though A is connected; A delivers
    // one in between, which breaks the streak.
    for seq in [1, 2] {
        b.inject_overheard(S_SHORT, S, SensorType::ContactV2, 1, seq, 70);
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    a.inject_report(S, SensorType::ContactV2, 1, 3, 70);
    b.inject_overheard(S_SHORT, S, SensorType::ContactV2, 1, 3, 70);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(a.ows().log.is_empty());

    for seq in 4..=6 {
        b.inject_overheard(S_SHORT, S, SensorType::ContactV2, (seq % 2) as u8, seq, 70);
        let e = w.next_event().await.expect("delivered from B's copy meanwhile");
        assert_eq!(e.dongle_mac.as_deref(), Some("GWAAAAAA"));
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    wait_for("handover to B", || b.ows().table.iter().any(|s| s.mac == S)).await;
    assert_eq!(a.ows().log, vec![format!("delete {}", S)], "deleted at the connected owner first");
}

#[tokio::test]
async fn an_owner_that_lost_power_loses_the_sensor_though_its_connection_looks_alive() {
    let (a, b) = gateways(vec![entry(S, S_SHORT)], vec![]);
    let mut w = World::new(fast()).await;
    w.connect(&a).await;
    w.connect(&b).await;

    // A loses power; its connection has not timed out yet, so it still looks
    // connected, and the delete there will time out. B hears the sensor's
    // retry bursts (seen on hardware: 2, 6, 4, 4 copies).
    a.ows_power_off();
    for (seq, copies) in (1..).zip([2, 6, 4, 4]) {
        for _ in 0..copies {
            b.inject_overheard(S_SHORT, S, SensorType::ContactV2, (seq % 2) as u8, seq, 40);
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    // Each delete at the unpowered owner waits out its 5 s timeout.
    for _ in 0..1000 {
        if b.ows().table.iter().any(|s| s.mac == S) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(b.ows().table.iter().any(|s| s.mac == S), "handed over despite the unreachable owner");
    assert_eq!(w.owner(S).as_deref(), Some("GWBBBBBB"));
}

#[tokio::test]
async fn pairing_gets_a_range_above_every_short_address_in_use() {
    let (a, b) = gateways(vec![entry(S, S_SHORT)], vec![entry("77AAAAAA", 0x4002)]);
    let mut w = World::new(roam()).await;
    w.connect(&a).await;
    w.connect(&b).await;

    w.roaming.prepare_pairing("GWAAAAAA").await.unwrap();
    assert_eq!(a.ows().range, (0x4003, ows::ADDR_LAST));
    assert_eq!(b.ows().range, (ows::ADDR_FIRST, ows::ADDR_LAST), "the other gateway is not changed");

    // pairing stops on the other gateway of the network
    b.register_extra_scan_responses(1, 1);
    let mut eb = w.engines.lock().await.get("GWBBBBBB").cloned().unwrap();
    eb.set_scan(true).await.unwrap();
    w.roaming.prepare_pairing("GWAAAAAA").await.unwrap();
    assert!(!eb.is_scanning());
}

#[tokio::test]
async fn a_report_first_overheard_far_away_carries_the_owners_signal() {
    let (a, b) = gateways(vec![entry(S, S_SHORT)], vec![]);
    let mut w = World::new(roam()).await;
    w.connect(&a).await;
    w.connect(&b).await;
    let rssi = |e: &DongleEvent| match e.data {
        TelemetryData::Alarm { rssi, .. } => rssi,
        _ => panic!("not an alarm: {:?}", e.data),
    };

    // The owner hears it well.
    a.inject_report(S, SensorType::ContactV2, 1, 7, 50);
    let near = rssi(&w.next_event().await.expect("first report"));

    // Next report: the far gateway's copy arrives first.
    b.inject_overheard(S_SHORT, S, SensorType::ContactV2, 0, 8, 90);
    let e = w.next_event().await.expect("second report");
    assert_eq!(e.dongle_mac.as_deref(), Some("GWAAAAAA"));
    assert_eq!(rssi(&e), near, "the owner's signal, not the far copy's");
    a.inject_report(S, SensorType::ContactV2, 0, 8, 50);
    assert!(w.next_event().await.is_none(), "the owner's copy is the duplicate");
}

#[tokio::test]
async fn a_sensor_sharing_another_ones_short_address_is_flagged() {
    // GWAAAAAA holds S at S_SHORT; "77A8C793" isn't in any table but uses the same short.
    let (a, b) = gateways(vec![entry(S, S_SHORT)], vec![]);
    let mut w = World::new(roam()).await;
    w.connect(&a).await;
    w.connect(&b).await;
    w.sensors.lock().unwrap().assign_dongle("GWAAAAAA", &["77A8C793".to_string()]);
    b.inject_overheard(S_SHORT, "77A8C793", SensorType::ContactV2, 1, 7, 60);
    let e = w.next_event().await;
    assert!(e.is_none(), "not passed on as another sensor's report: {:?}", e);
    let c = &w.roaming.status_json()["address_conflicts"]["77A8C793"];
    assert_eq!(c["held_by"], S);
    assert_eq!(c["gateway"], "GWAAAAAA");
    assert_eq!(c["short"], format!("{:04X}", S_SHORT));
}

#[tokio::test]
async fn a_gateway_reporting_a_sensor_it_does_not_hold_is_flagged() {
    let (a, b) = gateways(vec![entry(S, S_SHORT)], vec![]);
    let mut w = World::new(roam()).await;
    w.connect(&a).await;
    w.connect(&b).await;
    // A's radio answers "77A8C793" as S (same short) and reports it as its own.
    a.inject_report("77A8C793", SensorType::ContactV2, 1, 3, 60);
    assert!(w.next_event().await.is_some(), "its report still gets through");
    let c = &w.roaming.status_json()["address_conflicts"]["77A8C793"];
    assert_eq!(c["gateway"], "GWAAAAAA");

    // Paired again (in the table now): its next report clears the flag.
    let (a2, _) = gateways(vec![entry(S, S_SHORT), entry("77A8C793", 0x0007)], vec![]);
    w.disconnect(&a).await;
    w.connect(&a2).await;
    a2.inject_report("77A8C793", SensorType::ContactV2, 0, 4, 60);
    w.next_event().await;
    assert!(w.roaming.status_json()["address_conflicts"].get("77A8C793").is_none());
}

#[tokio::test]
async fn sensor_heard_records_all_roaming_gateways_and_preserves_roaming_owner() {
    let (a, b) = gateways(vec![entry(S, S_SHORT)], vec![]);
    let mut w = World::new(fast()).await;
    w.connect(&a).await;
    w.connect(&b).await;

    // 1. Overheard copy from B arrives before owner A has any link reading:
    // B's signal is recorded under B in `heard`, not under A.
    b.inject_overheard(S_SHORT, S, SensorType::ContactV2, 1, 1, 64);
    let e = w.next_event().await.expect("first event");
    w.sensors.lock().unwrap().dispatch_event(&e);
    {
        let mgr = w.sensors.lock().unwrap();
        let s = mgr.get_sensors().get(S).unwrap();
        assert_eq!(s.heard.get("GWBBBBBB").map(|(r, _)| *r), Some(-64));
        assert_eq!(
            s.heard.get("GWAAAAAA"),
            None,
            "owner A has not heard the sensor yet; B's RSSI must not be stored under A"
        );
        assert_eq!(s.dongle_mac.as_deref(), Some("GWAAAAAA"));
    }

    // 2. Owner A hears S at -70 dBm and B overhears at -64 dBm (6 dB better,
    // under the 8 dB hysteresis): both gateways appear in `heard`, and `dongle_mac`
    // stays with roaming owner A (not overridden by `best_recent`).
    a.inject_report(S, SensorType::ContactV2, 0, 2, 70);
    b.inject_overheard(S_SHORT, S, SensorType::ContactV2, 0, 2, 64);
    let e = w.next_event().await.expect("second event");
    tokio::time::sleep(Duration::from_millis(50)).await;
    w.sensors.lock().unwrap().dispatch_event(&e);
    {
        let mgr = w.sensors.lock().unwrap();
        let s = mgr.get_sensors().get(S).unwrap();
        assert_eq!(s.heard.get("GWAAAAAA").map(|(r, _)| *r), Some(-70));
        assert_eq!(s.heard.get("GWBBBBBB").map(|(r, _)| *r), Some(-64));
        assert_eq!(
            s.dongle_mac.as_deref(),
            Some("GWAAAAAA"),
            "best_recent must not override the roaming owner when signal difference is within hysteresis"
        );
    }

    // 3. A hears S strongly at -50 dBm, then misses 3 reports that B overhears at -75 dBm.
    // Roaming hands S over to B; subsequent dispatch_event must keep B as owner
    // despite A having a stronger recent RSSI (-50 vs -75) in `heard`.
    a.inject_report(S, SensorType::ContactV2, 1, 3, 50);
    let e = w.next_event().await.expect("third event");
    w.sensors.lock().unwrap().dispatch_event(&e);

    for seq in 4..=6 {
        b.inject_overheard(S_SHORT, S, SensorType::ContactV2, (seq % 2) as u8, seq, 75);
        let e = w.next_event().await.expect("overheard during miss streak");
        w.sensors.lock().unwrap().dispatch_event(&e);
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    wait_for("handover to B", || b.ows().table.iter().any(|s| s.mac == S)).await;
    wait_for("owner is B", || w.owner(S).as_deref() == Some("GWBBBBBB")).await;

    b.inject_report(S, SensorType::ContactV2, 1, 7, 75);
    let e = w.next_event().await.expect("report from new owner B");
    w.sensors.lock().unwrap().dispatch_event(&e);
    assert_eq!(
        w.owner(S).as_deref(),
        Some("GWBBBBBB"),
        "dispatch_event must not flip dongle_mac back to old owner A via best_recent"
    );
}

#[tokio::test]
async fn removing_a_sensor_cleans_up_roaming_tables_and_conflicts() {
    let (a, b) = gateways(vec![entry(S, S_SHORT)], vec![]);
    let mut w = World::new(roam()).await;
    w.connect(&a).await;
    w.connect(&b).await;

    // Trigger an address conflict involving S and another sensor, and record link state for S.
    a.inject_report(S, SensorType::ContactV2, 1, 1, 60);
    let _ = w.next_event().await;
    a.inject_report("77A8C793", SensorType::ContactV2, 1, 2, 60);
    let _ = w.next_event().await;
    assert_eq!(w.roaming.roaming_owner("GWAAAAAA", S).as_deref(), Some("GWAAAAAA"));
    assert!(w.roaming.status_json()["heard"].get(S).is_some());
    assert!(w.roaming.status_json()["address_conflicts"].get("77A8C793").is_some());

    w.roaming.remove_sensor(S);
    w.roaming.remove_sensor("77A8C793");

    assert_eq!(
        w.roaming.roaming_owner("GWAAAAAA", S),
        None,
        "deleted sensor must be removed from gateway's cached roaming table"
    );
    assert!(
        w.roaming.status_json()["heard"].get(S).is_none(),
        "deleted sensor must be removed from roaming link tracker"
    );
    assert!(
        w.roaming.status_json()["address_conflicts"].get("77A8C793").is_none(),
        "deleted sensor must be removed from roaming address conflicts"
    );
}

#[tokio::test]
async fn joining_empty_gateway_copies_primary_network_and_enables_roaming() {
    let net_a = NetworkIdentity { pan: 0x65FE, short: 0xD425, ext: 0x0012_4B00_204F_48FD };
    let net_b = NetworkIdentity { pan: 0xC451, short: 0x4B12, ext: 0x0012_4B00_1DD2_D983 };
    let a = VirtualDongle::new("GWAAAAAA", "0.0.0.47").with_ows(net_a, vec![entry(S, S_SHORT)]);
    let b = VirtualDongle::new("GWBBBBBB", "0.0.0.47").with_ows(net_b, vec![]);

    let mut w = World::new(RoamingConfig::default()).await;
    w.connect(&a).await;
    w.connect(&b).await;

    assert_eq!(w.roaming.gateway_json("GWAAAAAA").unwrap()["roaming_status"], "joined");
    assert_eq!(w.roaming.gateway_json("GWBBBBBB").unwrap()["roaming_status"], "needs_join");
    assert_eq!((a.ows().flags, b.ows().flags), (0, 0), "different PANs: not roaming yet");

    let res = w.roaming.join_primary_network("GWBBBBBB", false).await.expect("empty gateway joins without wipe");
    assert_eq!(res["ok"], true);
    assert_eq!(b.ows().network, net_a);
    assert_eq!(w.roaming.gateway_json("GWBBBBBB").unwrap()["roaming_status"], "joined");
    assert_eq!(
        (a.ows().flags, b.ows().flags),
        (ows::FLAG_ROAM, ows::FLAG_ROAM),
        "auto_roam turns FLAG_ROAM on for both once they share the primary network"
    );
}

#[tokio::test]
async fn joining_non_empty_gateway_requires_confirm_wipe_and_avoids_short_collision() {
    let net_a = NetworkIdentity { pan: 0x65FE, short: 0x1234, ext: 0x0012_4B00_204F_48FD };
    let net_b = NetworkIdentity { pan: 0xC451, short: 0x4B12, ext: 0x0012_4B00_1DD2_D983 };
    let a = VirtualDongle::new("GWAAAAAA", "0.0.0.47").with_ows(net_a, vec![entry(S, S_SHORT)]);
    // Old sensor on B deliberately uses short address 0x1234 (colliding with net_a.short!)
    // so apply_network would refuse if CLEAR did not run first.
    let old_mac = "77C68193";
    let b = VirtualDongle::new("GWBBBBBB", "0.0.0.47").with_ows(net_b, vec![entry(old_mac, 0x1234)]);

    let mut w = World::new(RoamingConfig::default()).await;
    w.connect(&a).await;
    w.connect(&b).await;
    w.sensors.lock().unwrap().assign_dongle("GWBBBBBB", &[old_mac.to_string()]);

    match w.roaming.join_primary_network("GWBBBBBB", false).await {
        Err(wyzesense2mqtt_rs::roaming::JoinError::NeedsConfirmation { sensors, .. }) => {
            assert_eq!(sensors.len(), 1);
            assert_eq!(sensors[0].mac, old_mac);
        }
        other => panic!("expected NeedsConfirmation, got {:?}", other),
    }

    let res = w.roaming.join_primary_network("GWBBBBBB", true).await.expect("confirmed wipe+join succeeds");
    assert_eq!(res["cleared_sensors"], 1);
    assert_eq!(b.ows().network, net_a);
    assert!(b.ows().table.is_empty());
    assert_eq!(w.owner(old_mac), None, "old sensor unassigned after wipe");
    assert_eq!((a.ows().flags, b.ows().flags), (ows::FLAG_ROAM, ows::FLAG_ROAM));
}

#[tokio::test]
async fn primary_network_persists_across_restart_and_can_be_switched() {
    let dir = std::env::temp_dir().join(format!("wyze-roam-primary-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let owners_path = dir.join("owners.yaml");

    let net_a = NetworkIdentity { pan: 0x65FE, short: 0xD425, ext: 0x0012_4B00_204F_48FD };
    let net_b = NetworkIdentity { pan: 0xC451, short: 0x4B12, ext: 0x0012_4B00_1DD2_D983 };
    let a = VirtualDongle::new("GWAAAAAA", "0.0.0.47").with_ows(net_a, vec![entry(S, S_SHORT)]);
    let b = VirtualDongle::new("GWBBBBBB", "0.0.0.47").with_ows(net_b, vec![]);

    {
        let cfg = RoamingConfig { owners_path: Some(owners_path.clone()), ..Default::default() };
        let mut w = World::new(cfg).await;
        w.connect(&b).await; // empty connects first
        w.connect(&a).await; // has 1 sensor -> takes over primary before lock
        assert_eq!(w.roaming.status_json()["primary_network"]["origin_gateway"], "GWAAAAAA");

        // Switch primary explicitly to B
        w.roaming.set_primary_network("GWBBBBBB").await.unwrap();
        assert_eq!(w.roaming.status_json()["primary_network"]["origin_gateway"], "GWBBBBBB");
    }

    // Restart: persisted primary_network (net_b / GWBBBBBB) is loaded from roaming.yaml and locked.
    let a2 = VirtualDongle::new("GWAAAAAA", "0.0.0.47").with_ows(net_a, vec![entry(S, S_SHORT)]);
    let cfg2 = RoamingConfig { owners_path: Some(owners_path.clone()), ..Default::default() };
    let mut w2 = World::new(cfg2).await;
    w2.connect(&a2).await;
    assert_eq!(w2.roaming.status_json()["primary_network"]["origin_gateway"], "GWBBBBBB");
    assert_eq!(w2.roaming.gateway_json("GWAAAAAA").unwrap()["roaming_status"], "needs_join");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn seclink_e2e_invalid_passphrase_mismatch_and_gw_boot_repush() {
    use wyzesense2mqtt_rs::roaming::NetworkKeyAction;

    let id = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("wyze-seclink-e2e-{}", id));
    std::fs::create_dir_all(&dir).unwrap();
    let net_a = NetworkIdentity { pan: 0x65FE, short: 0xD425, ext: 0x0012_4B00_204F_48FD };

    // 1. Invalid key in config: warns loudly, enters invalid_config, and NEVER pushes key.
    {
        let gw = VirtualDongle::new("GWAAAAAA", "OWS").with_ows(net_a, vec![entry(S, S_SHORT)]);
        let cfg = RoamingConfig {
            state_dir: Some(dir.clone()),
            config_network_key_raw: Some("not-valid-hex".into()),
            ..Default::default()
        };
        let mut w = World::new(cfg).await;
        w.connect(&gw).await;
        assert_eq!(w.roaming.status_json()["security"]["state"], "invalid_config");
        assert!(gw.ows().net_key.is_none(), "invalid key must not be pushed");
        assert_eq!(w.roaming.gateway_json("GWAAAAAA").unwrap()["net_key_loaded"], false);
    }

    // 2. First-run unconfigured -> passphrase setup hot-pushes key and persists state/network_key + .fp.
    let expected_key = wyzesense2mqtt_rs::roaming::seclink::derive_key_from_passphrase("my-lab-secret").unwrap();
    {
        let gw = VirtualDongle::new("GWAAAAAA", "OWS").with_ows(net_a, vec![entry(S, S_SHORT)]);
        let cfg = RoamingConfig { state_dir: Some(dir.clone()), ..Default::default() };
        let mut w = World::new(cfg).await;
        w.connect(&gw).await;
        let sec = w.roaming.status_json()["security"].clone();
        assert_eq!(sec["state"], "unconfigured");
        assert_eq!(sec["needs_setup"], true);
        assert!(gw.ows().net_key.is_none());

        let res = w
            .roaming
            .configure_network_key(NetworkKeyAction::Passphrase {
                passphrase: "my-lab-secret".into(),
                confirm_overwrite: false,
            })
            .await
            .unwrap();
        assert_eq!(res["gateways_pushed"], 1);
        assert_eq!(gw.ows().net_key, Some(expected_key));
        assert_eq!(w.roaming.gateway_json("GWAAAAAA").unwrap()["net_key_loaded"], true);
        assert!(dir.join("network_key").exists());
        assert!(dir.join("network_key.fp").exists());

        // 3. GW_BOOT wipes gateway RAM key -> Roaming immediately re-pushes K_net without waiting 45s.
        gw.inject_gw_boot(0x02, true);
        for _ in 0..40 {
            if gw.ows().net_key == Some(expected_key) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(gw.ows().net_key, Some(expected_key), "GW_BOOT must immediately re-push K_net");
    }

    // 4. Restart with a DIFFERENT key -> fingerprint_mismatch, key NOT pushed until confirm_overwrite.
    let other_hex = "0123456789abcdef0123456789abcdef";
    let other_key = wyzesense2mqtt_rs::roaming::seclink::parse_hex_key(other_hex).unwrap();
    {
        let gw = VirtualDongle::new("GWAAAAAA", "OWS").with_ows(net_a, vec![entry(S, S_SHORT)]);
        let cfg = RoamingConfig {
            state_dir: Some(dir.clone()),
            config_network_key_raw: Some(other_hex.into()),
            ..Default::default()
        };
        let mut w = World::new(cfg).await;
        w.connect(&gw).await;
        assert_eq!(w.roaming.status_json()["security"]["state"], "fingerprint_mismatch");
        assert!(gw.ows().net_key.is_none(), "mismatched key must NOT be pushed automatically");
        assert_eq!(w.roaming.gateway_json("GWAAAAAA").unwrap()["net_key_loaded"], false);

        w.roaming
            .configure_network_key(NetworkKeyAction::ConfirmOverwrite)
            .await
            .unwrap();
        assert_eq!(w.roaming.status_json()["security"]["state"], "active");
        assert_eq!(gw.ows().net_key, Some(other_key));
        assert_eq!(w.roaming.gateway_json("GWAAAAAA").unwrap()["net_key_loaded"], true);
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn overheard_sealed_records_rssi_and_hands_over_secured_sensor() {
    let (a, b) = gateways(vec![entry(S, S_SHORT)], vec![]);
    let mut w = World::new(roam()).await;
    w.connect(&a).await;
    w.connect(&b).await;

    // Unknown short address is dropped cleanly without emitting downstream events.
    b.inject_overheard_sealed(0x0999, 65, &[0xC0, 0x03, 0x04, 0xAA, 0xBB, 0xCC, 0xDD]);
    assert!(w.next_event().await.is_none());

    // Single sealed overheard frame records B's RSSI without emitting a spurious sensor event.
    b.inject_overheard_sealed(S_SHORT, 62, &[0xC0, 0x03, 0x04, 0x11, 0x22, 0x33, 0x44]);
    assert!(w.next_event().await.is_none());
    wait_for("B's sealed RSSI recorded", || {
        w.roaming.status_json()["heard"][S]["GWBBBBBB"]["rssi"].as_f64() == Some(-62.0)
    })
    .await;

    // Repeated stronger sealed overheard reports at B trigger StrongerSignal handover from A to B.
    for seq in 1..=6 {
        a.inject_report(S, SensorType::ContactV2, 1, seq, 85); // -85 dBm at owner A
        b.inject_overheard_sealed(S_SHORT, 60, &[0xC0, 0x03, 0x04, seq as u8, 0x22, 0x33, 0x44]); // -60 dBm at B
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    wait_for("sealed sensor handed over to B", || b.ows().table.iter().any(|s| s.mac == S)).await;
    assert!(a.ows().table.is_empty(), "dropped at the old owner");
    assert_eq!(a.ows().log, vec![format!("delete {}", S)]);
    assert_eq!(b.ows().log, vec![format!("add {} {:04X}", S, S_SHORT)], "same short address");
    wait_for("owner updated to B", || w.owner(S).as_deref() == Some("GWBBBBBB")).await;
}

#[tokio::test]
async fn overheard_sealed_hands_over_when_owner_cannot_hear_sensor() {
    let (a, b) = gateways(vec![entry(S, S_SHORT)], vec![]);
    let mut cfg = roam();
    cfg.settle = Duration::from_millis(80);
    cfg.missed_reports = 3;
    let mut w = World::new(cfg).await;
    w.connect(&a).await;
    w.connect(&b).await;

    let sl_frame = |ctr: u32| {
        let mut f = vec![0x4F, 0x04, 0x08];
        f.extend_from_slice(&ctr.to_be_bytes());
        f.extend_from_slice(&[0xAA; 16]);
        f
    };

    // First verify: when owner A *does* hear the sensor (at equal RSSI), B's
    // overheard 0x21 frames must NOT falsely increment missed_in_a_row.
    for seq in 1..=4u16 {
        b.inject_overheard_sealed(S_SHORT, 70, &sl_frame(seq as u32));
        a.inject_report(S, SensorType::ContactV2, 1, seq, 70);
        let _ = w.next_event().await;
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
    assert!(a.ows().log.is_empty() && b.ows().log.is_empty(), "no false handover while owner hears sensor");

    // Now the sensor moves out of range of owner A completely: A hears nothing,
    // only B overhears sealed frames (ctr 10..=13). After missed_reports=3
    // settles, roaming hands S over to B via OwnerMissing.
    for ctr in 10..=13u32 {
        b.inject_overheard_sealed(S_SHORT, 78, &sl_frame(ctr));
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
    wait_for("out-of-range secured sensor handed over to B", || {
        b.ows().table.iter().any(|s| s.mac == S)
    })
    .await;
    assert!(a.ows().table.is_empty(), "dropped at unreachable owner A");
    assert_eq!(a.ows().log, vec![format!("delete {}", S)]);
    assert_eq!(b.ows().log, vec![format!("add {} {:04X}", S, S_SHORT)]);
    wait_for("owner updated to B", || w.owner(S).as_deref() == Some("GWBBBBBB")).await;
}

#[tokio::test]
async fn overheard_sl_hello_hands_over_on_owner_power_loss_without_learned_copies_inflation() {
    let (a, b) = gateways(vec![entry(S, S_SHORT)], vec![]);
    let mut cfg = fast();
    cfg.settle = Duration::from_millis(80);
    cfg.burst_reports = 3;
    cfg.burst_window = 5;
    cfg.burst_copies = 4;
    let mut w = World::new(cfg).await;
    w.connect(&a).await;
    w.connect(&b).await;

    let sl_frame = |ctr: u32| {
        let mut f = vec![0x4F, 0x04, 0x08];
        f.extend_from_slice(&ctr.to_be_bytes());
        f.extend_from_slice(&[0xAA; 16]);
        f
    };
    let sl_hello = |snonce: u64| {
        let mut f = vec![0x4F, 0x02];
        f.extend_from_slice(S.as_bytes());
        f.extend_from_slice(&snonce.to_be_bytes());
        f.extend_from_slice(&[0xEE; 8]);
        f
    };

    // 1. Simulate a session re-handshake on owner A: sensor retries old-session
    // SL_FRAME 8 times (MAX_TRIES=8), then sends SL_HELLO + delivers a decrypted
    // report on A within the settle window. This must NOT inflate learned_copies
    // to 8 (which would raise the burst bar to 9 > MAX_TRIES and break NotAcked).
    for _ in 0..8 {
        b.inject_overheard_sealed(S_SHORT, 70, &sl_frame(4));
    }
    b.inject_overheard_sealed(S_SHORT, 70, &sl_hello(0x1111_2222_3333_4444));
    a.inject_report(S, SensorType::ContactV2, 1, 1, 70);
    let _ = w.next_event().await;
    wait_for("the report judged", || w.roaming.status_json()["evidence"][S].is_object()).await;

    let ev = &w.roaming.status_json()["evidence"][S];
    assert_eq!(ev["missed_in_a_row"].as_u64(), Some(0));
    assert!(
        ev["most_copies_when_answered"].as_u64().unwrap_or(0) <= 1,
        "re-handshake retries must not inflate learned_copies: {ev}"
    );

    // 2. Owner A now loses power (disconnects). Sensor sends 1x SL_FRAME burst
    // (8 retries), drops its session, and sends 2x SL_HELLO bursts (8 retries
    // each, fresh snonce). Together these reach burst_reports=3 -> NotAcked handover!
    w.disconnect(&a).await;

    for _ in 0..8 {
        b.inject_overheard_sealed(S_SHORT, 72, &sl_frame(10));
    }
    tokio::time::sleep(Duration::from_millis(120)).await;

    for snonce in [0xAAAA_0000_0000_0001u64, 0xAAAA_0000_0000_0002u64] {
        for _ in 0..8 {
            b.inject_overheard_sealed(S_SHORT, 72, &sl_hello(snonce));
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }

    wait_for("secured sensor handed over to B on owner power-loss via SL_HELLO bursts", || {
        b.ows().table.iter().any(|s| s.mac == S)
    })
    .await;
    assert_eq!(b.ows().log, vec![format!("add {} {:04X}", S, S_SHORT)]);
    wait_for("owner updated to B", || w.owner(S).as_deref() == Some("GWBBBBBB")).await;
}
