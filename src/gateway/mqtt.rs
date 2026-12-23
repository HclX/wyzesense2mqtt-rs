use crate::config::app_config::KeypadConfig;
use crate::engine::EnginesMap;
use crate::gateway::keypad::KeypadController;
use crate::protocol::sensor::SensorManager;
use crate::protocol::telemetry::{DongleEvent, TelemetryData};
use rumqttc::v5::mqttbytes::{QoS, v5::Packet as MqttPacket};
use rumqttc::v5::{AsyncClient, Event, MqttOptions};
use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

#[derive(Debug, Clone, PartialEq)]
pub enum GatewayCommand {
    Scan { enable: bool, dongle_mac: String },
    Delete { sensor_mac: String, dongle_mac: Option<String> },
    Chime { sensor_mac: String },
    SensorCmd { sensor_mac: String, op: String, payload: String },
    Reload,
}

pub fn parse_control_command(topic_root: &str, topic: &str, payload: &str) -> Option<GatewayCommand> {
    let control_topic_scan = format!("{}/scan", topic_root);
    let control_topic_remove = format!("{}/remove", topic_root);
    let control_topic_reload = format!("{}/reload", topic_root);
    let dongle_topic_prefix = format!("{}/dongle/", topic_root);
    let dongle_topic_suffix = "/scan/set";

    if topic == control_topic_scan {
        warn!("Legacy scan topic used without dongle_mac target. Ignoring. Use dongle/{{mac}}/scan instead.");
        None
    } else if topic.starts_with(&dongle_topic_prefix) && topic.ends_with(dongle_topic_suffix) {
        let inner = &topic[dongle_topic_prefix.len()..topic.len() - dongle_topic_suffix.len()];
        let dongle_mac = inner.to_string();
        let enable = payload == "1" || payload.eq_ignore_ascii_case("ON") || payload.eq_ignore_ascii_case("true");
        info!("Per-dongle scan command: dongle={}, enable={}", dongle_mac, enable);
        Some(GatewayCommand::Scan { enable, dongle_mac })
    } else if topic == control_topic_remove {
        info!("Received remove command for MAC: {}", payload);
        Some(GatewayCommand::Delete { sensor_mac: payload.to_string(), dongle_mac: None })
    } else if topic == control_topic_reload {
        info!("Received reload command");
        Some(GatewayCommand::Reload)
    } else if let Some(rest) = topic.strip_prefix(&format!("{}/", topic_root)) {
        if let Some(mac) = rest.strip_suffix("/chime") {
            if crate::protocol::sensor::is_valid_mac(mac) {
                info!("Received chime command for MAC: {}", mac);
                return Some(GatewayCommand::Chime { sensor_mac: mac.to_string() });
            }
        } else if let Some((mac, op)) = rest.split_once("/cmd/") {
            if crate::protocol::sensor::is_valid_mac(mac) && matches!(op, "ping" | "identify" | "reboot" | "req_info") {
                info!("Received OWS sensor cmd '{}' for MAC: {}", op, mac);
                return Some(GatewayCommand::SensorCmd {
                    sensor_mac: mac.to_string(),
                    op: op.to_string(),
                    payload: payload.to_string(),
                });
            }
        }
        None
    } else {
        None
    }
}

pub async fn build_dongle_state_payload(
    dongle_mac: &str,
    dongle_version: &str,
    engines: &EnginesMap,
    sensor_manager: &Arc<Mutex<SensorManager>>,
) -> serde_json::Value {
    let (version, scanning) = {
        let map = engines.lock().await;
        match map.get(dongle_mac) {
            Some(e) => (e.dongle_version().unwrap_or(dongle_version).to_string(), e.is_scanning()),
            None => (dongle_version.to_string(), false),
        }
    };
    let sensor_count = {
        let manager = sensor_manager.lock().unwrap();
        manager.get_sensors().values().filter(|s| s.dongle_mac.as_deref() == Some(dongle_mac)).count()
    };
    serde_json::json!({
        "version": version,
        "sensor_count": sensor_count,
        "scanning": scanning
    })
}

pub async fn handle_gateway_command(
    cmd: GatewayCommand,
    engines: &EnginesMap,
    sensor_manager: &Arc<Mutex<SensorManager>>,
    roaming: &Option<Arc<crate::roaming::Roaming>>,
    broadcast_tx: &tokio::sync::broadcast::Sender<()>,
) {
    match cmd {
        GatewayCommand::Scan { enable, dongle_mac } => {
            if enable {
                let map = engines.lock().await;
                for (mac, e) in map.iter() {
                    if mac != &dongle_mac && e.is_scanning() {
                        warn!("Dongle {} is already scanning; ignoring scan request for {}", mac, dongle_mac);
                        return;
                    }
                }
            }
            let engine = {
                let map = engines.lock().await;
                map.get(&dongle_mac).cloned()
            };
            if let Some(mut engine) = engine {
                if let (true, Some(r)) = (enable, roaming) {
                    if let Err(e) = r.prepare_pairing(&dongle_mac).await {
                        error!("Not pairing on dongle {}: {}", dongle_mac, e);
                        return;
                    }
                }
                if engine.set_scan(enable).await.is_ok() {
                    let _ = broadcast_tx.send(());
                    if enable {
                        let mut engine_timer = engine.clone();
                        let btx = broadcast_tx.clone();
                        tokio::spawn(async move {
                            tokio::time::sleep(tokio::time::Duration::from_secs(60)).await;
                            if engine_timer.is_scanning() && engine_timer.set_scan(false).await.is_ok() {
                                let _ = btx.send(());
                            }
                        });
                    }
                }
            } else {
                warn!("Scan command for unknown dongle: {}", dongle_mac);
            }
        }
        GatewayCommand::Delete { sensor_mac, dongle_mac } => {
            let engine_clones: Vec<crate::engine::Engine> = if let Some(target_mac) = dongle_mac {
                let map = engines.lock().await;
                map.get(&target_mac).cloned().into_iter().collect()
            } else {
                let map = engines.lock().await;
                map.values().cloned().collect()
            };
            for mut engine in engine_clones {
                let _ = engine.delete_sensor(&sensor_mac).await;
            }
            {
                let mut manager = sensor_manager.lock().unwrap();
                let _ = manager.delete_and_persist_sensor(&sensor_mac);
            }
            if let Some(r) = roaming {
                r.remove_sensor(&sensor_mac);
            }
            let _ = broadcast_tx.send(());
        }
        GatewayCommand::Chime { sensor_mac } => {
            let owning_dongle = {
                let manager = sensor_manager.lock().unwrap();
                manager.get_sensors().get(&sensor_mac).and_then(|s| s.dongle_mac.clone())
            };
            let engine_clones: Vec<crate::engine::Engine> = {
                let map = engines.lock().await;
                match owning_dongle.and_then(|d| map.get(&d).cloned()) {
                    Some(e) => vec![e],
                    None => map.values().cloned().collect(),
                }
            };
            for mut engine in engine_clones {
                let _ = engine.play_chime(&sensor_mac).await;
            }
        }
        GatewayCommand::SensorCmd { sensor_mac, op, .. } => {
            debug!("SensorCmd '{}' for {} handled by Firmware supervisor", op, sensor_mac);
        }
        GatewayCommand::Reload => {
            info!("Reload command received via gateway.");
            match sensor_manager.lock().unwrap().reload_config() {
                Ok(n) => info!("Reloaded sensor config ({} sensor(s) updated)", n),
                Err(e) => warn!("Failed to reload sensor config: {}", e),
            }
            let _ = broadcast_tx.send(());
        }
    }
}

/// A dongle came or went at runtime (e.g. a `/ws/bridge` client connected or was
/// dropped). The gateway publishes its discovery and `online`, or `offline`, to
/// the dongle's MQTT status topic.
#[derive(Debug, Clone, PartialEq)]
pub struct DongleStatus {
    pub mac: String,
    pub online: bool,
    pub version: Option<String>,
}

/// True when an MQTT message is Home Assistant's MQTT-integration birth
/// ("online" on the non-retained `homeassistant/status` topic). The gateway
/// re-announces every known sensor on it, so entities heal after an HA restart.
fn is_ha_birth(topic: &str, payload: &str) -> bool {
    topic == "homeassistant/status" && payload.trim() == "online"
}

pub struct MqttGateway {
    client: AsyncClient,
    event_loop: rumqttc::v5::EventLoop,
    event_rx: mpsc::Receiver<DongleEvent>,
    dongle_status_rx: mpsc::Receiver<DongleStatus>,
    cmd_tx: mpsc::Sender<GatewayCommand>,
    topic_root: String,
    published_discovery: Arc<tokio::sync::Mutex<HashSet<String>>>,
    sensor_manager: Arc<Mutex<SensorManager>>,
    broadcast_tx: tokio::sync::broadcast::Sender<()>,
    engines: EnginesMap,
    keypad: Option<Arc<KeypadController>>,
}

/// What one event changed, to be published.
#[derive(Debug, Default)]
struct Update {
    mac: String,
    online: bool,
    /// The sensor's state right after the event.
    state: Option<serde_json::Value>,
    /// Publish the discovery configuration again.
    force_discovery: bool,
    /// Discovery topics that no longer apply.
    stale_topics: Vec<String>,
    /// Answer to a sensor command, for `<root>/<mac>/cmd_result`.
    cmd_result: Option<serde_json::Value>,
}

/// How many updates wait for the broker.
const OUTBOX_LEN: usize = 256;

/// Updates on their way to the broker. Adding one never waits: events are handled
/// at their own pace, whatever the broker does. Without a connection only the
/// latest update of each sensor is kept, so that a reconnect does not play back
/// everything that happened in between.
struct Outbox {
    updates: Mutex<VecDeque<Update>>,
    ready: tokio::sync::Notify,
    connected: tokio::sync::watch::Sender<bool>,
}

impl Outbox {
    fn new() -> Self {
        Outbox {
            updates: Mutex::new(VecDeque::new()),
            ready: tokio::sync::Notify::new(),
            connected: tokio::sync::watch::channel(false).0,
        }
    }

    fn set_connected(&self, connected: bool) {
        self.connected.send_replace(connected);
    }

    fn push(&self, mut update: Update) {
        let mut updates = self.updates.lock().unwrap();
        if !*self.connected.borrow() || updates.len() >= OUTBOX_LEN {
            if let Some(old) = updates.iter().position(|u| u.mac == update.mac).and_then(|i| updates.remove(i)) {
                update.force_discovery |= old.force_discovery;
                update.stale_topics.splice(0..0, old.stale_topics);
                update.cmd_result = update.cmd_result.take().or(old.cmd_result);
            }
            if updates.len() >= OUTBOX_LEN {
                if let Some(old) = updates.pop_front() {
                    warn!("The MQTT broker does not keep up; dropped an update of {}", old.mac);
                }
            }
        }
        updates.push_back(update);
        self.ready.notify_one();
    }

    /// The next update, once there is one and the broker is connected.
    async fn next(&self) -> Update {
        let mut connected = self.connected.subscribe();
        loop {
            let _ = connected.wait_for(|c| *c).await;
            if let Some(u) = self.updates.lock().unwrap().pop_front() {
                return u;
            }
            self.ready.notified().await;
        }
    }
}

impl MqttGateway {
    pub fn new(
        mut mqtt_options: MqttOptions,
        event_rx: mpsc::Receiver<DongleEvent>,
        dongle_status_rx: mpsc::Receiver<DongleStatus>,
        cmd_tx: mpsc::Sender<GatewayCommand>,
        topic_root: String,
        sensor_manager: Arc<Mutex<SensorManager>>,
        broadcast_tx: tokio::sync::broadcast::Sender<()>,
        engines: EnginesMap,
    ) -> Self {
        mqtt_options.set_clean_start(false);
        let mut connect_props = rumqttc::v5::mqttbytes::v5::ConnectProperties::default();
        connect_props.session_expiry_interval = Some(900); // Keep session for 15m (longer than 10m Will Delay)
        mqtt_options.set_connect_properties(connect_props);

        let (client, event_loop) = AsyncClient::new(mqtt_options, 10);

        Self {
            client,
            event_loop,
            event_rx,
            dongle_status_rx,
            cmd_tx,
            topic_root,
            published_discovery: Arc::new(tokio::sync::Mutex::new(HashSet::new())),
            sensor_manager,
            broadcast_tx,
            engines,
            keypad: None,
        }
    }

    /// Enables answering keypad requests with the Home Assistant alarm state.
    pub fn with_keypad(mut self, config: &KeypadConfig) -> Self {
        if config.enabled {
            let controller = KeypadController::new(config, self.client.clone(), &self.topic_root, self.engines.clone());
            info!("Keypad support enabled; alarm state topic: {}", controller.alarm_state_topic());
            self.keypad = Some(controller);
        }
        self
    }

    pub async fn run(self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let client = self.client.clone();
        let topic_root = self.topic_root.clone();
        let cmd_tx = self.cmd_tx.clone();
        let mut event_loop = self.event_loop;
        let engines = self.engines.clone();
        let sensor_manager_conn = self.sensor_manager.clone();
        let published_discovery_conn = self.published_discovery.clone();
        let outbox = Arc::new(Outbox::new());
        let outbox_conn = Arc::clone(&outbox);

        let control_topic_scan = format!("{}/scan", topic_root);
        let control_topic_remove = format!("{}/remove", topic_root);
        let control_topic_reload = format!("{}/reload", topic_root);
        let dongle_scan_wildcard = format!("{}/dongle/+/scan/set", topic_root);
        let chime_wildcard = format!("{}/+/chime", topic_root);
        let sensor_cmd_wildcard = format!("{}/+/cmd/+", topic_root);

        // Home Assistant publishes "online" here, non-retained, when its MQTT
        // integration starts: the birth message. Re-announcing on it heals
        // entities if HA restarted while sensors were asleep and anything in
        // between overwrote their availability or state topics.
        let hass_birth_topic = "homeassistant/status".to_string();
        let keypad_loop = self.keypad.clone();
        let keypad_topics: Vec<String> = self
            .keypad
            .as_ref()
            .map(|k| vec![k.alarm_state_topic().to_string(), k.pin_result_topic(), k.pin_result_wildcard()])
            .unwrap_or_default();

        // DEDICATED EVENT LOOP TASK
        // This task's ONLY job is to keep the MQTT connection alive and process incoming packets.
        // It must never be blocked by queue backpressure, so the on-connect announce burst
        // (below) is spawned off into its own task rather than awaited inline here.
        tokio::spawn(async move {
            loop {
                match event_loop.poll().await {
                    Ok(notification) => {
                        match notification {
                            Event::Incoming(MqttPacket::ConnAck(_)) => {
                                // Fires on the initial connect AND on every reconnect. A
                                // reconnect can mean the broker we're now talking to has lost
                                // everything it was retaining (e.g. it was restarted
                                // independently of this process, or as part of a staggered
                                // "restart all containers" routine) so we always re-announce,
                                // never assuming a previous announce is still visible to it.
                                info!("MQTT connected. Announcing bridge/dongle/sensor state.");
                                outbox_conn.set_connected(true);
                                let client = client.clone();
                                let topic_root = topic_root.clone();
                                let control_topic_scan = control_topic_scan.clone();
                                let control_topic_remove = control_topic_remove.clone();
                                let control_topic_reload = control_topic_reload.clone();
                                let dongle_scan_wildcard = dongle_scan_wildcard.clone();
                                let chime_wildcard = chime_wildcard.clone();
                                let sensor_cmd_wildcard = sensor_cmd_wildcard.clone();
                                let engines = engines.clone();
                                let sensor_manager_conn = sensor_manager_conn.clone();
                                let published_discovery_conn = published_discovery_conn.clone();
                                let keypad_topics = keypad_topics.clone();
                                let hass_birth_topic = hass_birth_topic.clone();
                                tokio::spawn(async move {
                                    // Subscribe to the HA birth topic here too, so a
                                    // later HA restart triggers re-announce below.
                                    if let Err(e) = client.subscribe(&hass_birth_topic, QoS::AtLeastOnce).await {
                                        error!("Failed to subscribe to HA birth topic: {}", e);
                                    }
                                    if let Err(e) = client.subscribe(&chime_wildcard, QoS::AtLeastOnce).await {
                                        error!("Failed to subscribe to chime wildcard topic: {}", e);
                                    }
                                    if let Err(e) = client.subscribe(&sensor_cmd_wildcard, QoS::AtLeastOnce).await {
                                        error!("Failed to subscribe to sensor cmd wildcard topic: {}", e);
                                    }
                                    announce_on_connect(
                                        &client,
                                        &topic_root,
                                        &control_topic_scan,
                                        &control_topic_remove,
                                        &control_topic_reload,
                                        &dongle_scan_wildcard,
                                        &keypad_topics,
                                        &engines,
                                        &sensor_manager_conn,
                                        &published_discovery_conn,
                                    )
                                    .await;
                                });
                            }
                            Event::Incoming(MqttPacket::Publish(publish)) => {
                                let topic = String::from_utf8_lossy(&publish.topic).to_string();
                                let payload = String::from_utf8_lossy(&publish.payload).trim().to_string();
                                debug!("Received MQTT message on {}: {}", topic, payload);

                                if let Some(keypad) = keypad_loop.as_ref().filter(|k| topic == k.alarm_state_topic()) {
                                    keypad.on_alarm_state(&payload);
                                } else if let Some(keypad) =
                                    keypad_loop.as_ref().filter(|k| k.is_pin_result_topic(&topic))
                                {
                                    keypad.on_pin_result(&topic, &payload);
                                } else if is_ha_birth(&topic, &payload) {
                                    // HA MQTT integration birth: everything we published
                                    // before HA restarted may be stale for entities whose
                                    // sensors were asleep; re-announce availability and
                                    // state for every known sensor.
                                    info!("Home Assistant MQTT integration online; re-announcing sensor state.");
                                    let client = client.clone();
                                    let topic_root = topic_root.clone();
                                    let sensor_manager_birth = sensor_manager_conn.clone();
                                    let published_discovery_birth = published_discovery_conn.clone();
                                    tokio::spawn(async move {
                                        let macs: Vec<String> = {
                                            let manager = sensor_manager_birth.lock().unwrap();
                                            manager.get_sensors().keys().cloned().collect()
                                        };
                                        for mac in macs {
                                            let is_online = {
                                                let manager = sensor_manager_birth.lock().unwrap();
                                                manager.get_sensors().get(&mac).map(|s| s.is_online).unwrap_or(false)
                                            };
                                            announce_sensor(
                                                &client,
                                                &topic_root,
                                                &mac,
                                                is_online,
                                                &sensor_manager_birth,
                                                &published_discovery_birth,
                                                false,
                                            )
                                            .await;
                                        }
                                    });
                                } else if let Some(cmd) = parse_control_command(&topic_root, &topic, &payload) {
                                    let is_reload = cmd == GatewayCommand::Reload;
                                    let _ = cmd_tx.send(cmd).await;
                                    if is_reload {
                                        let client = client.clone();
                                        let topic_root = topic_root.clone();
                                        let sensor_manager_reload = sensor_manager_conn.clone();
                                        let published_discovery_reload = published_discovery_conn.clone();
                                        tokio::spawn(async move {
                                            tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
                                            let macs: Vec<String> = {
                                                let manager = sensor_manager_reload.lock().unwrap();
                                                manager.get_sensors().keys().cloned().collect()
                                            };
                                            for mac in macs {
                                                let is_online = {
                                                    let manager = sensor_manager_reload.lock().unwrap();
                                                    manager
                                                        .get_sensors()
                                                        .get(&mac)
                                                        .map(|s| s.is_online)
                                                        .unwrap_or(false)
                                                };
                                                announce_sensor(
                                                    &client,
                                                    &topic_root,
                                                    &mac,
                                                    is_online,
                                                    &sensor_manager_reload,
                                                    &published_discovery_reload,
                                                    true,
                                                )
                                                .await;
                                            }
                                        });
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                    Err(e) => {
                        error!("MQTT event loop error: {}", e);
                        outbox_conn.set_connected(false);
                        tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
                    }
                }
            }
        });

        // Publish runtime dongle connects/disconnects.
        let mut dongle_status_rx = self.dongle_status_rx;
        let client_status = self.client.clone();
        let topic_root_status = self.topic_root.clone();
        let engines_status = self.engines.clone();
        let sensor_manager_status = self.sensor_manager.clone();
        tokio::spawn(async move {
            while let Some(status) = dongle_status_rx.recv().await {
                if status.online {
                    let version = status.version.as_deref().unwrap_or("unknown");
                    if let Err(e) = publish_dongle_discovery(
                        &client_status,
                        &topic_root_status,
                        &status.mac,
                        version,
                        &engines_status,
                        &sensor_manager_status,
                    )
                    .await
                    {
                        error!("Failed to publish dongle discovery for {}: {}", status.mac, e);
                    }
                } else {
                    let status_topic = format!("{}/dongle/{}/status", topic_root_status, status.mac);
                    if let Err(e) = client_status.publish(status_topic, QoS::AtLeastOnce, true, "offline").await {
                        error!("Failed to publish dongle {} offline: {}", status.mac, e);
                    } else {
                        info!("Published dongle {} status: offline", status.mac);
                    }
                }
            }
        });

        // Keep dongle diagnostic state topics ({topic_root}/dongle/{mac}/state) in sync
        // whenever scan state or sensor associations change.
        let mut broadcast_rx = self.broadcast_tx.subscribe();
        let client_bcast = self.client.clone();
        let topic_root_bcast = self.topic_root.clone();
        let engines_bcast = self.engines.clone();
        let sensor_manager_bcast = self.sensor_manager.clone();
        tokio::spawn(async move {
            let mut last_published: std::collections::HashMap<String, serde_json::Value> =
                std::collections::HashMap::new();
            while broadcast_rx.recv().await.is_ok() {
                let macs: Vec<(String, String)> = {
                    let map = engines_bcast.lock().await;
                    map.iter().map(|(m, e)| (m.clone(), e.dongle_version().unwrap_or("unknown").to_string())).collect()
                };
                for (mac, ver) in macs {
                    let state = build_dongle_state_payload(&mac, &ver, &engines_bcast, &sensor_manager_bcast).await;
                    if last_published.get(&mac) != Some(&state) {
                        let state_topic = format!("{}/dongle/{}/state", topic_root_bcast, mac);
                        if client_bcast
                            .publish(state_topic, QoS::AtLeastOnce, true, serde_json::to_vec(&state).unwrap())
                            .await
                            .is_ok()
                        {
                            last_published.insert(mac, state);
                        }
                    }
                }
            }
        });

        // Publishes what the events below changed. On its own, because it waits: for
        // the broker, and for Home Assistant after a sensor's first discovery.
        let outbox_publish = Arc::clone(&outbox);
        let client = self.client.clone();
        let topic_root_publish = self.topic_root.clone();
        let published_discovery = self.published_discovery.clone();
        let sensor_manager_publish = self.sensor_manager.clone();
        tokio::spawn(async move {
            loop {
                let update = outbox_publish.next().await;
                publish_update(&client, &topic_root_publish, update, &sensor_manager_publish, &published_discovery)
                    .await;
            }
        });

        let mut event_rx = self.event_rx;
        let topic_root = self.topic_root.clone();
        let sensor_manager_worker = self.sensor_manager.clone();
        let broadcast_tx = self.broadcast_tx.clone();
        let keypad = self.keypad.clone();

        loop {
            if let Some(event) = event_rx.recv().await {
                debug!("Gateway received event for MAC: {}", event.mac);

                // Reply first: the keypad is waiting.
                if let (Some(keypad), TelemetryData::Keypad { .. }) = (&keypad, &event.data) {
                    tokio::spawn(Arc::clone(keypad).handle(event.clone()));
                }

                let mut is_online = !matches!(event.data, TelemetryData::Offline);

                // Dispatch event to SensorManager, detecting live sensor_type or OWS-capability changes
                let (force_discovery, stale_topics, state) = {
                    let mut manager = sensor_manager_worker.lock().unwrap();
                    let prev = manager.get_sensors().get(&event.mac).map(|s| {
                        let topics: Vec<String> =
                            s.get_discovery_payloads(&topic_root).into_iter().map(|(t, _)| t).collect();
                        (s.sensor_type, s.ows_info.is_some(), topics)
                    });
                    let mut needs_discovery = false;
                    let mut stale_topics = Vec::new();
                    if manager.dispatch_event(&event) {
                        let _ = broadcast_tx.send(());
                        if let Some(sensor) = manager.get_sensors().get(&event.mac) {
                            is_online = sensor.is_online;
                            if let Some((old_type, had_ows, old_topics)) = prev {
                                if old_type != sensor.sensor_type || (!had_ows && sensor.ows_info.is_some()) {
                                    needs_discovery = true;
                                    let new_topics: HashSet<String> = sensor
                                        .get_discovery_payloads(&topic_root)
                                        .into_iter()
                                        .map(|(t, _)| t)
                                        .collect();
                                    stale_topics = old_topics.into_iter().filter(|t| !new_topics.contains(t)).collect();
                                }
                            }
                        }
                    }
                    let state = manager.get_sensors().get(&event.mac).map(|s| s.get_state_payload());
                    (needs_discovery, stale_topics, state)
                };

                // Publish OWS downlink command responses to <root>/<mac>/cmd_result (#78)
                let cmd_result = if let TelemetryData::OwsCmdRsp(ref rsp) = event.data {
                    let op_name = match rsp.op {
                        crate::protocol::ows::CMD_PING => "ping",
                        crate::protocol::ows::CMD_REQ_INFO => "req_info",
                        crate::protocol::ows::CMD_IDENTIFY => "identify",
                        crate::protocol::ows::CMD_REBOOT => "reboot",
                        crate::protocol::ows::CMD_CFG_GET => "cfg_get",
                        crate::protocol::ows::CMD_CFG_SET => "cfg_set",
                        crate::protocol::ows::CMD_CFG_LIST => "cfg_list",
                        _ => "unknown",
                    };
                    let status_name = match rsp.status {
                        crate::protocol::ows::CMD_STATUS_OK => "ok",
                        crate::protocol::ows::CMD_STATUS_UNSUPPORTED => "unsupported",
                        crate::protocol::ows::CMD_STATUS_BAD_ARG => "bad_arg",
                        crate::protocol::ows::CMD_STATUS_REFUSED => "refused",
                        _ => "error",
                    };
                    Some(serde_json::json!({
                        "seq": rsp.seq,
                        "op": op_name,
                        "op_code": rsp.op,
                        "status": status_name,
                        "status_code": rsp.status,
                        "rssi": rsp.rssi,
                    }))
                } else {
                    None
                };

                outbox.push(Update {
                    mac: event.mac,
                    online: is_online,
                    state,
                    force_discovery,
                    stale_topics,
                    cmd_result,
                });
            } else {
                info!("Gateway event channel closed. Stopping gateway.");
                break;
            }
        }

        Ok(())
    }
}

/// Publishes what one event changed.
async fn publish_update(
    client: &AsyncClient,
    topic_root: &str,
    update: Update,
    sensor_manager: &Arc<Mutex<SensorManager>>,
    published_discovery: &Arc<tokio::sync::Mutex<HashSet<String>>>,
) {
    if let Some(result) = update.cmd_result {
        let topic = format!("{}/{}/cmd_result", topic_root, update.mac);
        if let Err(e) = client.publish(&topic, QoS::AtLeastOnce, false, result.to_string()).await {
            error!("Failed to publish cmd_result to {}: {}", topic, e);
        }
    }
    // Clear any old HA discovery entities removed by a live sensor_type change
    for topic in update.stale_topics {
        info!("Clearing stale Home Assistant Discovery topic after sensor_type change: {}", topic);
        if let Err(e) = client.publish(&topic, QoS::AtLeastOnce, true, "").await {
            error!("Failed to clear stale discovery topic {}: {}", topic, e);
        }
    }
    // Publish discovery (if not already published this connection, or forced on type change),
    // availability, and state.
    publish_discovery(client, topic_root, &update.mac, sensor_manager, published_discovery, update.force_discovery)
        .await;
    publish_state(client, topic_root, &update.mac, update.online, update.state).await;
}

/// Publishes (or re-publishes) a single sensor's HA discovery config, availability
/// status, and current state. `force_discovery` re-sends the discovery config even
/// if this process believes it already sent it earlier — used after an MQTT
/// (re)connect, since the broker may no longer be holding what we last gave it.
async fn announce_sensor(
    client: &AsyncClient,
    topic_root: &str,
    mac: &str,
    is_online: bool,
    sensor_manager: &Arc<Mutex<SensorManager>>,
    published_discovery: &Arc<tokio::sync::Mutex<HashSet<String>>>,
    force_discovery: bool,
) {
    publish_discovery(client, topic_root, mac, sensor_manager, published_discovery, force_discovery).await;
    let state = sensor_manager.lock().unwrap().get_sensors().get(mac).map(|sensor| sensor.get_state_payload());
    publish_state(client, topic_root, mac, is_online, state).await;
}

/// Publishes a sensor's HA discovery config if it wasn't yet, or if forced.
async fn publish_discovery(
    client: &AsyncClient,
    topic_root: &str,
    mac: &str,
    sensor_manager: &Arc<Mutex<SensorManager>>,
    published_discovery: &Arc<tokio::sync::Mutex<HashSet<String>>>,
    force_discovery: bool,
) {
    // A MAC that can't name a sensor (8 NUL bytes, say) would make an invalid
    // topic, and the broker drops the whole connection over it.
    if !crate::protocol::sensor::is_valid_mac(mac) {
        return;
    }
    // Publish discovery config if not already published (or if forced)
    {
        let mut published = published_discovery.lock().await;
        if force_discovery {
            published.remove(mac);
        }
        if !published.contains(mac) {
            let discovery_payloads = {
                let manager = sensor_manager.lock().unwrap();
                manager.get_sensors().get(mac).map(|sensor| sensor.get_discovery_payloads(topic_root))
            };

            // A sensor whose type isn't known yet (e.g. discovered only via NVRAM,
            // not yet from a real telemetry packet) yields no payloads here. Don't
            // mark it published in that case, or it will never get a discovery
            // config once its type does become known.
            if let Some(payloads) = discovery_payloads {
                if !payloads.is_empty() {
                    info!("Publishing Home Assistant Discovery for MAC: {}", mac);
                    for (topic, payload) in payloads {
                        let payload_str = serde_json::to_string(&payload).unwrap();
                        debug!("Publishing discovery config to {}: {}", topic, payload_str);
                        if let Err(e) = client.publish(&topic, QoS::AtLeastOnce, true, payload_str).await {
                            error!("Failed to publish discovery to {}: {}", topic, e);
                        }
                    }
                    published.insert(mac.to_string());

                    // Sleep briefly to give Home Assistant time to process the discovery
                    // payload and instantiate the entity before we blast the initial state.
                    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
                }
            }
        }
    }
}

/// Publishes a sensor's availability and state.
async fn publish_state(
    client: &AsyncClient,
    topic_root: &str,
    mac: &str,
    is_online: bool,
    state: Option<serde_json::Value>,
) {
    if !crate::protocol::sensor::is_valid_mac(mac) {
        return;
    }
    // Publish availability topic
    let availability_topic = format!("{}/{}/status", topic_root, mac);
    let availability_payload = if is_online { "online" } else { "offline" };
    if let Err(e) = client.publish(&availability_topic, QoS::AtLeastOnce, true, availability_payload).await {
        error!("Failed to publish availability for {}: {}", mac, e);
    }

    // Publish state topic
    if let Some(payload) = state {
        let state_topic = format!("{}/{}", topic_root, mac);
        let state_str = serde_json::to_string(&payload).unwrap();
        debug!("Publishing state to {}: {}", state_topic, state_str);
        // Retained so a client that (re)subscribes -- e.g. Home Assistant
        // restarting without the gateway or broker also restarting -- gets
        // the last known reading immediately instead of "unknown" until this
        // sensor's next real transmission. Staleness is what the separate
        // availability topic is for, not omitting retain here.
        if let Err(e) = client.publish(&state_topic, QoS::AtLeastOnce, true, state_str).await {
            error!("Failed to publish state: {}", e);
        }
    }
}

/// Runs on every MQTT connect (initial and reconnect): publishes the bridge's own
/// "online" status, (re)subscribes to control topics, (re)publishes discovery for
/// every known dongle, and force-re-announces every known sensor. This is what
/// closes the gap where a container-restart order outside our control leaves this
/// process talking to a broker that never received (or has since lost) our state.
#[allow(clippy::too_many_arguments)]
async fn announce_on_connect(
    client: &AsyncClient,
    topic_root: &str,
    control_topic_scan: &str,
    control_topic_remove: &str,
    control_topic_reload: &str,
    dongle_scan_wildcard: &str,
    keypad_topics: &[String],
    engines: &EnginesMap,
    sensor_manager: &Arc<Mutex<SensorManager>>,
    published_discovery: &Arc<tokio::sync::Mutex<HashSet<String>>>,
) {
    let status_topic = format!("{}/status", topic_root);
    if let Err(e) = client.publish(&status_topic, QoS::AtLeastOnce, true, "online").await {
        error!("Failed to publish main bridge status online: {}", e);
    } else {
        info!("Published main bridge status: online");
    }

    if let Err(e) = client.subscribe(control_topic_scan, QoS::AtLeastOnce).await {
        error!("Failed to subscribe to scan topic: {}", e);
    }
    if let Err(e) = client.subscribe(control_topic_remove, QoS::AtLeastOnce).await {
        error!("Failed to subscribe to remove topic: {}", e);
    }
    if let Err(e) = client.subscribe(control_topic_reload, QoS::AtLeastOnce).await {
        error!("Failed to subscribe to reload topic: {}", e);
    }
    // Subscribe to per-dongle scan command topics (Phase 4)
    if let Err(e) = client.subscribe(dongle_scan_wildcard, QoS::AtLeastOnce).await {
        error!("Failed to subscribe to dongle scan wildcard topic: {}", e);
    }
    for topic in keypad_topics {
        if let Err(e) = client.subscribe(topic, QoS::AtLeastOnce).await {
            error!("Failed to subscribe to keypad topic {}: {}", topic, e);
        }
    }
    info!("Subscribed to MQTT control topics.");

    // Publish dongle discovery for all registered engines. The list is copied
    // first: a publish can wait for a long time while the broker connection is
    // down, and holding the engines lock that long stalls the dashboard and
    // every dongle command.
    let dongles: Vec<(String, String)> = {
        let map = engines.lock().await;
        map.iter().map(|(mac, e)| (mac.clone(), e.dongle_version().unwrap_or("unknown").to_string())).collect()
    };
    for (mac, version) in dongles {
        if let Err(e) = publish_dongle_discovery(client, topic_root, &mac, &version, engines, sensor_manager).await {
            error!("Failed to publish dongle discovery for {}: {}", mac, e);
        } else {
            info!("Published HA dongle discovery for {}", mac);
        }
    }

    // Force-re-announce every known sensor: discovery config + availability + state.
    let sensor_macs: Vec<String> = {
        let manager = sensor_manager.lock().unwrap();
        manager.get_sensors().keys().cloned().collect()
    };
    let count = sensor_macs.len();
    for mac in sensor_macs {
        let is_online = {
            let manager = sensor_manager.lock().unwrap();
            manager.get_sensors().get(&mac).map(|s| s.is_online).unwrap_or(false)
        };
        announce_sensor(client, topic_root, &mac, is_online, sensor_manager, published_discovery, true).await;
    }
    info!("Re-announced {} known sensor(s) after MQTT connect.", count);
}

/// Publishes MQTT auto-discovery config payloads for a dongle device in Home Assistant.
async fn publish_dongle_discovery(
    client: &AsyncClient,
    topic_root: &str,
    dongle_mac: &str,
    dongle_version: &str,
    engines: &EnginesMap,
    sensor_manager: &Arc<Mutex<SensorManager>>,
) -> Result<(), rumqttc::v5::ClientError> {
    let device_id = format!("wyzesense_dongle_{}", dongle_mac.to_lowercase());
    let device = serde_json::json!({
        "identifiers": [&device_id],
        "name": format!("Wyze Dongle {}", dongle_mac),
        "manufacturer": "Wyze",
        "model": "WLPP1 USB Dongle",
        "sw_version": dongle_version,
        "via_device": "wyzesense2mqtt_bridge"
    });

    // 1. Binary sensor: connectivity (online/offline)
    let status_config = serde_json::json!({
        "name": "Status",
        "unique_id": format!("{}_status", device_id),
        "device_class": "connectivity",
        "state_topic": format!("{}/dongle/{}/status", topic_root, dongle_mac),
        "payload_on": "online",
        "payload_off": "offline",
        "device": device,
        "entity_category": "diagnostic"
    });
    let config_topic = format!("homeassistant/binary_sensor/{}/status/config", device_id);
    client.publish(config_topic, QoS::AtLeastOnce, true, serde_json::to_vec(&status_config).unwrap()).await?;

    // 2. Sensor: firmware version (diagnostic)
    let version_config = serde_json::json!({
        "name": "Firmware Version",
        "unique_id": format!("{}_firmware", device_id),
        "state_topic": format!("{}/dongle/{}/state", topic_root, dongle_mac),
        "value_template": "{{ value_json.version }}",
        "icon": "mdi:chip",
        "device": device,
        "entity_category": "diagnostic"
    });
    let config_topic = format!("homeassistant/sensor/{}/firmware/config", device_id);
    client.publish(config_topic, QoS::AtLeastOnce, true, serde_json::to_vec(&version_config).unwrap()).await?;

    // 3. Sensor: connected sensors count (diagnostic)
    let count_config = serde_json::json!({
        "name": "Connected Sensors",
        "unique_id": format!("{}_sensor_count", device_id),
        "state_topic": format!("{}/dongle/{}/state", topic_root, dongle_mac),
        "value_template": "{{ value_json.sensor_count }}",
        "icon": "mdi:counter",
        "device": device,
        "entity_category": "diagnostic"
    });
    let config_topic = format!("homeassistant/sensor/{}/sensor_count/config", device_id);
    client.publish(config_topic, QoS::AtLeastOnce, true, serde_json::to_vec(&count_config).unwrap()).await?;

    // 4. Switch: scan mode
    let scan_config = serde_json::json!({
        "name": "Scan Mode",
        "unique_id": format!("{}_scan", device_id),
        "state_topic": format!("{}/dongle/{}/state", topic_root, dongle_mac),
        "value_template": "{{ value_json.scanning }}",
        "command_topic": format!("{}/dongle/{}/scan/set", topic_root, dongle_mac),
        "payload_on": "ON",
        "payload_off": "OFF",
        "state_on": "true",
        "state_off": "false",
        "icon": "mdi:magnify-scan",
        "device": device,
    });
    let config_topic = format!("homeassistant/switch/{}/scan/config", device_id);
    client.publish(config_topic, QoS::AtLeastOnce, true, serde_json::to_vec(&scan_config).unwrap()).await?;

    // 5. Publish initial status and state
    let status_topic = format!("{}/dongle/{}/status", topic_root, dongle_mac);
    client.publish(status_topic, QoS::AtLeastOnce, true, "online".as_bytes().to_vec()).await?;

    let state_topic = format!("{}/dongle/{}/state", topic_root, dongle_mac);
    let state = build_dongle_state_payload(dongle_mac, dongle_version, engines, sensor_manager).await;
    client.publish(state_topic, QoS::AtLeastOnce, true, serde_json::to_vec(&state).unwrap()).await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::sensor::WyzeSensor;
    use crate::protocol::telemetry::{SensorType, TelemetryData};
    use std::time::SystemTime;

    fn update(mac: &str, state: &str) -> Update {
        Update { mac: mac.into(), online: true, state: Some(serde_json::json!(state)), ..Default::default() }
    }

    fn waiting(o: &Outbox) -> Vec<(String, String)> {
        let updates = o.updates.lock().unwrap();
        updates.iter().map(|u| (u.mac.clone(), u.state.as_ref().unwrap().as_str().unwrap().to_string())).collect()
    }

    #[tokio::test]
    async fn the_outbox_keeps_every_update_while_connected() {
        let o = Outbox::new();
        o.set_connected(true);
        o.push(update("A", "open"));
        o.push(update("A", "closed"));
        assert_eq!(o.next().await.state.unwrap(), "open", "a door opened for a moment is seen");
        assert_eq!(o.next().await.state.unwrap(), "closed");
    }

    #[tokio::test]
    async fn the_outbox_keeps_the_latest_per_sensor_without_a_connection() {
        let o = Outbox::new();
        o.push(Update { force_discovery: true, stale_topics: vec!["t".into()], ..update("A", "open") });
        o.push(update("B", "dry"));
        o.push(update("A", "closed"));
        assert_eq!(waiting(&o), [("B".into(), "dry".into()), ("A".into(), "closed".into())]);
        assert!(tokio::time::timeout(std::time::Duration::from_millis(20), o.next()).await.is_err(), "held back");
        o.set_connected(true);
        o.next().await;
        let a = o.next().await;
        assert!(a.force_discovery && a.stale_topics == ["t"], "what an older update asked for still happens");
    }

    #[tokio::test]
    async fn a_full_outbox_drops_the_oldest() {
        let o = Outbox::new();
        o.set_connected(true);
        for i in 0..OUTBOX_LEN + 5 {
            o.push(update(&format!("S{}", i), "x"));
        }
        let w = waiting(&o);
        assert_eq!((w.len(), w[0].0.as_str()), (OUTBOX_LEN, "S5"));
    }

    #[tokio::test]
    async fn events_are_handled_while_the_broker_is_away() {
        let dir = std::env::temp_dir().join(format!("w2m_no_broker_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = |f: &str| dir.join(f).to_string_lossy().to_string();
        let sensors = Arc::new(Mutex::new(SensorManager::new(path("sensors.yaml"), path("state.yaml"))));
        // A port where nothing listens
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let (event_tx, event_rx) = mpsc::channel(8);
        let (_status_tx, status_rx) = mpsc::channel(8);
        let (cmd_tx, _cmd_rx) = mpsc::channel(8);
        let gateway = MqttGateway::new(
            MqttOptions::new("test", "127.0.0.1", port),
            event_rx,
            status_rx,
            cmd_tx,
            "wyzesense".into(),
            Arc::clone(&sensors),
            tokio::sync::broadcast::channel(16).0,
            Default::default(),
        );
        tokio::spawn(gateway.run());

        let send = async {
            for seq in 1..=200u16 {
                let event = DongleEvent {
                    mac: "77BD514D".into(),
                    timestamp: SystemTime::now(),
                    sensor_type: SensorType::ContactV2,
                    event_type: DongleEvent::EVENT_TYPE_ALARM,
                    data: TelemetryData::Alarm {
                        battery: 90,
                        rssi: -40,
                        state: (seq % 2) as u8,
                        die_temperature_c: 22,
                        event_sequence: seq,
                    },
                    dongle_mac: None,
                    overheard_short: None,
                };
                event_tx.send(event).await.unwrap();
            }
            while sensors.lock().unwrap().get_sensors().get("77BD514D").and_then(|s| s.event_sequence) != Some(200) {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(20), send).await.expect("events wait for the broker");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_contact_discovery() {
        let sensor = WyzeSensor::new("ABC12345".to_string(), SensorType::ContactV1, "Wyze Sense ABC12345".to_string());
        let payloads = sensor.get_discovery_payloads("wyzesense");
        assert_eq!(payloads.len(), 5); // battery + battery_voltage + die_temperature + signal + state

        let contact_topic = "homeassistant/binary_sensor/wyzesense_ABC12345/state/config";
        let contact_payload = payloads.iter().find(|(t, _)| t == contact_topic).unwrap().1.clone();

        assert_eq!(contact_payload["device_class"], "opening");
        assert_eq!(contact_payload["unique_id"], "wyzesense_ABC12345_state");
        assert_eq!(contact_payload["state_topic"], "wyzesense/ABC12345");
        assert_eq!(contact_payload["json_attributes_topic"], "wyzesense/ABC12345");

        // Verify battery voltage diagnostic entity
        let voltage_topic = "homeassistant/sensor/wyzesense_ABC12345/battery_voltage/config";
        let voltage_payload = payloads.iter().find(|(t, _)| t == voltage_topic).unwrap().1.clone();
        assert_eq!(voltage_payload["device_class"], "voltage");
        assert_eq!(voltage_payload["unit_of_measurement"], "V");
        assert_eq!(voltage_payload["entity_category"], "diagnostic");
    }

    #[test]
    fn test_climate_discovery() {
        let sensor = WyzeSensor::new("ABC12345".to_string(), SensorType::ClimateV2, "Wyze Sense ABC12345".to_string());
        let payloads = sensor.get_discovery_payloads("wyzesense");
        assert_eq!(payloads.len(), 6); // battery + battery_voltage + die_temperature + signal + temp + humidity

        let temp_topic = "homeassistant/sensor/wyzesense_ABC12345/temperature/config";
        let temp_payload = payloads.iter().find(|(t, _)| t == temp_topic).unwrap().1.clone();
        assert_eq!(temp_payload["device_class"], "temperature");
        assert_eq!(temp_payload["state_class"], "measurement");
        assert_eq!(temp_payload["unit_of_measurement"], "°C");
        assert_eq!(temp_payload["json_attributes_topic"], "wyzesense/ABC12345");

        let hum_topic = "homeassistant/sensor/wyzesense_ABC12345/humidity/config";
        let hum_payload = payloads.iter().find(|(t, _)| t == hum_topic).unwrap().1.clone();
        assert_eq!(hum_payload["device_class"], "humidity");
        assert_eq!(hum_payload["state_class"], "measurement");
        assert_eq!(hum_payload["unit_of_measurement"], "%");
        assert_eq!(hum_payload["json_attributes_topic"], "wyzesense/ABC12345");
    }

    #[test]
    fn test_leak_discovery() {
        let sensor = WyzeSensor::new("ABC12345".to_string(), SensorType::LeakV2, "Wyze Sense ABC12345".to_string());
        let payloads = sensor.get_discovery_payloads("wyzesense");
        assert_eq!(payloads.len(), 7); // battery + battery_voltage + die_temperature + signal + main moisture + probe available + probe moisture

        let leak_topic = "homeassistant/binary_sensor/wyzesense_ABC12345/state/config";
        let leak_payload = payloads.iter().find(|(t, _)| t == leak_topic).unwrap().1.clone();
        assert_eq!(leak_payload["device_class"], "moisture");

        let probe_avail_topic = "homeassistant/binary_sensor/wyzesense_ABC12345/probe_available/config";
        let probe_avail_payload = payloads.iter().find(|(t, _)| t == probe_avail_topic).unwrap().1.clone();
        assert_eq!(probe_avail_payload["device_class"], "connectivity");

        let probe_state_topic = "homeassistant/binary_sensor/wyzesense_ABC12345/probe_state/config";
        let probe_state_payload = payloads.iter().find(|(t, _)| t == probe_state_topic).unwrap().1.clone();
        assert_eq!(probe_state_payload["device_class"], "moisture");
        // Probe moisture entity uses availability_template to go unavailable when probe disconnected
        assert_eq!(
            probe_state_payload["availability_template"],
            "{{ 'online' if value_json.probe_available else 'offline' }}"
        );
        assert_eq!(probe_state_payload["payload_available"], "online");
        assert_eq!(probe_state_payload["payload_not_available"], "offline");
    }

    #[test]
    fn test_keypad_discovery() {
        let sensor = WyzeSensor::new("77C066C0".to_string(), SensorType::Keypad, "Wyze Sense 77C066C0".to_string());
        let payloads = sensor.get_discovery_payloads("wyzesense");
        assert_eq!(payloads.len(), 5); // battery + battery_voltage + signal + motion + button event

        let motion =
            payloads.iter().find(|(t, _)| t == "homeassistant/binary_sensor/wyzesense_77C066C0/state/config").unwrap();
        assert_eq!(motion.1["device_class"], "motion");

        let button =
            payloads.iter().find(|(t, _)| t == "homeassistant/event/wyzesense_77C066C0/button/config").unwrap();
        assert_eq!(button.1["state_topic"], "wyzesense/77C066C0/keypad/event");
        assert_eq!(button.1["event_types"], serde_json::json!(["disarm", "arm_home", "arm_away", "panic"]));

        // The keypad has no die temperature byte: no entity advertised for it
        assert!(payloads.iter().all(|(t, _)| !t.contains("die_temperature")));

        let battery =
            payloads.iter().find(|(t, _)| t == "homeassistant/sensor/wyzesense_77C066C0/battery/config").unwrap();
        assert_eq!(battery.1["device_class"], "battery");
    }

    #[test]
    fn test_keypad_state_payload() {
        use crate::protocol::keypad::{KeypadEvent, KeypadPin};
        let mut sensor = WyzeSensor::new("77C066C0".to_string(), SensorType::Keypad, "Wyze Sense 77C066C0".to_string());
        let event = |event| DongleEvent {
            mac: "77C066C0".to_string(),
            timestamp: SystemTime::now(),
            sensor_type: SensorType::Keypad,
            event_type: 0xEA,
            data: TelemetryData::Keypad { event, rssi: -19, battery: 0x8B, sequence: 1 },
            dongle_mac: None,
            overheard_short: None,
        };
        sensor.update_from_event(&event(KeypadEvent::Motion(true))).unwrap();
        let payload = sensor.get_state_payload();
        assert_eq!(payload["state"], "active");
        assert_eq!(payload["signal_strength"], -19);
        // raw 0x8B = 139 on the keypad's 0-155 scale -> 90%
        assert_eq!(payload["battery"], 90);
        assert_eq!(payload["battery_voltage"], serde_json::json!(4.34375f32));

        // A PIN never reaches the (retained) state payload
        sensor.update_from_event(&event(KeypadEvent::Pin(KeypadPin::new(vec![1, 2, 3, 4])))).unwrap();
        let payload = sensor.get_state_payload().to_string();
        assert!(!payload.contains("1234"), "{}", payload);
        assert!(payload.contains("\"state\":\"active\""));
    }

    #[test]
    fn test_contact_state_payload() {
        let mut sensor =
            WyzeSensor::new("ABC12345".to_string(), SensorType::ContactV1, "Wyze Sense ABC12345".to_string());
        let event = DongleEvent {
            mac: "ABC12345".to_string(),
            timestamp: SystemTime::now(),
            sensor_type: SensorType::ContactV1,
            event_type: 0xA1,
            data: TelemetryData::Alarm { battery: 90, rssi: -60, state: 1, die_temperature_c: 22, event_sequence: 0 },
            dongle_mac: None,
            overheard_short: None,
        };
        sensor.update_from_event(&event).unwrap();
        let payload = sensor.get_state_payload();
        assert_eq!(payload["state"], "open");
        // raw battery=90 on a 3V coin cell curve → 50% capacity (2.81V, plateau ending)
        assert_eq!(payload["battery"], 50);
        assert_eq!(payload["signal_strength"], -60);
    }

    #[test]
    fn test_leak_state_payload() {
        let mut sensor = WyzeSensor::new("ABC12345".to_string(), SensorType::LeakV2, "Wyze Sense ABC12345".to_string());
        let event = DongleEvent {
            mac: "ABC12345".to_string(),
            timestamp: SystemTime::now(),
            sensor_type: SensorType::LeakV2,
            event_type: 0xEA,
            data: TelemetryData::Leak { battery: 85, rssi: -55, state: 1, probe_state: 1, probe_available: true },
            dongle_mac: None,
            overheard_short: None,
        };
        sensor.update_from_event(&event).unwrap();
        let payload = sensor.get_state_payload();
        assert_eq!(payload["state"], "wet");
        assert_eq!(payload["probe_state"], "wet");
        assert_eq!(payload["probe_available"], true);
    }

    #[test]
    fn test_leak_state_payload_no_probe() {
        let mut sensor = WyzeSensor::new("ABC12345".to_string(), SensorType::LeakV2, "Wyze Sense ABC12345".to_string());
        let event = DongleEvent {
            mac: "ABC12345".to_string(),
            timestamp: SystemTime::now(),
            sensor_type: SensorType::LeakV2,
            event_type: 0xEA,
            data: TelemetryData::Leak { battery: 85, rssi: -55, state: 0, probe_state: 0, probe_available: false },
            dongle_mac: None,
            overheard_short: None,
        };
        sensor.update_from_event(&event).unwrap();
        let payload = sensor.get_state_payload();
        assert_eq!(payload["state"], "dry");
        assert_eq!(payload["probe_available"], false);
        // probe_state should always be present (defaults to "dry" when probe disconnected)
        assert_eq!(payload["probe_state"], "dry");
    }

    #[test]
    fn test_ha_birth_predicate() {
        assert!(is_ha_birth("homeassistant/status", "online"));
        assert!(is_ha_birth("homeassistant/status", " online "));
        assert!(!is_ha_birth("homeassistant/status", "offline"));
        assert!(!is_ha_birth("homeassistant/status", "busy"));
        assert!(!is_ha_birth("wyzesense2mqtt/status", "online"));
        assert!(!is_ha_birth("homeassistant/status/other", "online"));
    }

    #[tokio::test]
    async fn mqtt_chime_button_topic_triggers_play_chime() {
        use crate::engine::Engine;
        use crate::protocol::packet::{Packet, PacketPayload, commands};
        use crate::transport::virtual_dongle::VirtualDongle;

        let cmd = parse_control_command("wyzesense2mqtt", "wyzesense2mqtt/CHIME001/chime", "PRESS")
            .expect("expected {topic_root}/{mac}/chime to parse as GatewayCommand::Chime");
        assert_eq!(cmd, GatewayCommand::Chime { sensor_mac: "CHIME001".to_string() });

        let d1 = VirtualDongle::new("DONGLE01", "V1.0");
        let (tx1, _) = mpsc::channel(16);
        let mut e1 = Engine::new(d1.transport(), tx1);
        let _exit1 = e1.start();
        e1.initialize_handshake().await.unwrap();
        d1.replay_transport().clear_written();

        let engines: EnginesMap = Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new()));
        engines.lock().await.insert("DONGLE01".into(), e1);
        let sensor_manager = Arc::new(Mutex::new(SensorManager::new(
            "/nonexistent/sensors.yaml".into(),
            "/nonexistent/state.yaml".into(),
        )));
        let (broadcast_tx, _) = tokio::sync::broadcast::channel(16);

        handle_gateway_command(cmd, &engines, &sensor_manager, &None, &broadcast_tx).await;

        let written = d1.replay_transport().get_written();
        let mut chime_sent = false;
        let mut slice = written.as_slice();
        while let Ok((pkt, n)) = Packet::parse(slice) {
            if !matches!(pkt.payload, PacketPayload::Ack(_)) && pkt.cmd() == commands::CMD_PLAY_CHIME {
                chime_sent = true;
            }
            slice = &slice[n..];
        }
        assert!(chime_sent, "expected CMD_PLAY_CHIME to be sent on DONGLE01");
    }

    #[tokio::test]
    async fn dongle_state_payload_reflects_live_sensor_count_and_scan_mode() {
        use crate::engine::Engine;
        use crate::transport::virtual_dongle::VirtualDongle;

        let d1 = VirtualDongle::new("DONGLE01", "V2.3.9");
        let (tx1, _) = mpsc::channel(16);
        let mut e1 = Engine::new(d1.transport(), tx1);
        let _exit1 = e1.start();
        e1.initialize_handshake().await.unwrap();
        e1.set_scan(true).await.unwrap();

        let engines: EnginesMap = Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new()));
        engines.lock().await.insert("DONGLE01".into(), e1);

        let sensor_manager = Arc::new(Mutex::new(SensorManager::new(
            "/nonexistent/sensors.yaml".into(),
            "/nonexistent/state.yaml".into(),
        )));
        {
            let mut mgr = sensor_manager.lock().unwrap();
            mgr.assign_dongle("DONGLE01", &["SENSOR01".into(), "SENSOR02".into()]);
        }

        let payload = build_dongle_state_payload("DONGLE01", "V2.3.9", &engines, &sensor_manager).await;
        assert_eq!(payload["version"], "V2.3.9");
        assert_eq!(payload["sensor_count"], 2, "expected sensor_count to reflect 2 assigned sensors");
        assert_eq!(payload["scanning"], true, "expected scanning to reflect active scan mode");
    }

    #[tokio::test]
    async fn gateway_commands_enforce_exclusive_scan_broadcast_updates_and_reload_config() {
        use crate::engine::Engine;
        use crate::transport::virtual_dongle::VirtualDongle;

        let d1 = VirtualDongle::new("DONGLE01", "V1.0");
        let d2 = VirtualDongle::new("DONGLE02", "V1.0");

        let (tx1, _) = mpsc::channel(16);
        let mut e1 = Engine::new(d1.transport(), tx1);
        let _exit1 = e1.start();
        e1.initialize_handshake().await.unwrap();

        let (tx2, _) = mpsc::channel(16);
        let mut e2 = Engine::new(d2.transport(), tx2);
        let _exit2 = e2.start();
        e2.initialize_handshake().await.unwrap();

        let engines: EnginesMap = Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new()));
        engines.lock().await.insert("DONGLE01".into(), e1.clone());
        engines.lock().await.insert("DONGLE02".into(), e2.clone());

        let tmp = std::env::temp_dir().join(format!("wyze_mqtt_test_{}", std::process::id()));
        let _ = std::fs::create_dir_all(&tmp);
        let sensors_path = tmp.join("sensors.yaml");
        let state_path = tmp.join("state.yaml");
        std::fs::write(&sensors_path, "sensors:\n  SENSOR01:\n    name: Old Name\n    timeout_sec: 120\n").unwrap();

        let sensor_manager = Arc::new(Mutex::new(SensorManager::new(
            sensors_path.to_str().unwrap().to_string(),
            state_path.to_str().unwrap().to_string(),
        )));
        sensor_manager.lock().unwrap().load_sensors(&["SENSOR01".into()]).unwrap();

        let (broadcast_tx, mut broadcast_rx) = tokio::sync::broadcast::channel(16);

        // 1. Scan on DONGLE01 succeeds and notifies broadcast_tx
        handle_gateway_command(
            GatewayCommand::Scan { enable: true, dongle_mac: "DONGLE01".into() },
            &engines,
            &sensor_manager,
            &None,
            &broadcast_tx,
        )
        .await;
        assert!(e1.is_scanning());
        assert!(broadcast_rx.try_recv().is_ok(), "Scan should notify broadcast_tx");

        // 2. Exclusive scan: attempting to scan on DONGLE02 while DONGLE01 is scanning must be rejected
        handle_gateway_command(
            GatewayCommand::Scan { enable: true, dongle_mac: "DONGLE02".into() },
            &engines,
            &sensor_manager,
            &None,
            &broadcast_tx,
        )
        .await;
        assert!(!e2.is_scanning(), "DONGLE02 must not enter scan mode while DONGLE01 is scanning");

        // 3. Reload re-reads sensors.yaml and updates friendly_name + timeout_sec
        std::fs::write(&sensors_path, "sensors:\n  SENSOR01:\n    name: Updated Front Door\n    timeout_sec: 300\n")
            .unwrap();
        while broadcast_rx.try_recv().is_ok() {}
        handle_gateway_command(GatewayCommand::Reload, &engines, &sensor_manager, &None, &broadcast_tx).await;
        {
            let mgr = sensor_manager.lock().unwrap();
            let s = mgr.get_sensors().get("SENSOR01").unwrap();
            assert_eq!(s.friendly_name, "Updated Front Door");
            assert_eq!(s.timeout_sec, 300);
        }
        assert!(broadcast_rx.try_recv().is_ok(), "Reload should notify broadcast_tx");

        // 4. Delete notifies broadcast_tx
        while broadcast_rx.try_recv().is_ok() {}
        handle_gateway_command(
            GatewayCommand::Delete { sensor_mac: "SENSOR01".into(), dongle_mac: Some("DONGLE01".into()) },
            &engines,
            &sensor_manager,
            &None,
            &broadcast_tx,
        )
        .await;
        assert!(broadcast_rx.try_recv().is_ok(), "Delete should notify broadcast_tx");
    }

    #[test]
    fn test_sensor_cmd_parsing_and_ows_identify_discovery() {
        let cmd = parse_control_command("wyzesense", "wyzesense/777B42DF/cmd/identify", "PRESS");
        assert_eq!(
            cmd,
            Some(GatewayCommand::SensorCmd {
                sensor_mac: "777B42DF".into(),
                op: "identify".into(),
                payload: "PRESS".into(),
            })
        );
        assert!(parse_control_command("wyzesense", "wyzesense/777B42DF/cmd/reboot", "").is_some());
        assert!(parse_control_command("wyzesense", "wyzesense/777B42DF/cmd/ping", "").is_some());
        assert!(parse_control_command("wyzesense", "wyzesense/777B42DF/cmd/req_info", "").is_some());
        assert!(parse_control_command("wyzesense", "wyzesense/777B42DF/cmd/unknown", "").is_none());

        let mut sensor = WyzeSensor::new("777B42DF".into(), SensorType::ContactV1, "Front Door".into());
        assert!(
            !sensor.get_discovery_payloads("wyzesense").iter().any(|(t, _)| t.ends_with("/identify/config")),
            "Stock sensor without ows_info must not publish Identify button"
        );

        sensor.ows_info = Some(crate::protocol::ows::SensorInfo {
            mac: "777B42DF".into(),
            schema: 1,
            slot: Some(0),
            confirmed: true,
            gw_ours: true,
            ota_window: false,
            secured: false,
            sensor_type: 0x01,
            version_u32: 0x0002_1100,
            board_id: 0x5759_4331,
            rssi: -50,
            reported_at: 1_700_000_000,
        });
        let payloads = sensor.get_discovery_payloads("wyzesense");
        let (_, identify) = payloads
            .iter()
            .find(|(t, _)| t == "homeassistant/button/wyzesense_777B42DF/identify/config")
            .expect("OWS sensor must publish Identify button discovery");
        assert_eq!(identify["command_topic"], "wyzesense/777B42DF/cmd/identify");
        assert_eq!(identify["payload_press"], "PRESS");
    }
}
