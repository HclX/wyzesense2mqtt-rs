//! The parts of a gateway's session that don't depend on how it is connected:
//! the handshake, its paired sensors, and its place in the registry.
//!
//! The session itself is run by `local_dongle.rs` (USB) and `web/bridge.rs`
//! (WebSocket). They differ in how they notice that the gateway is gone, and
//! in how they tell the other side.

use crate::engine::{Engine, EnginesMap};
use crate::gateway::mqtt::DongleStatus;
use crate::protocol::sensor::SensorManager;
use crate::protocol::telemetry::{DongleEvent, TelemetryData};
use crate::roaming::Roaming;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, broadcast, mpsc};

/// What a gateway session needs from the daemon.
#[derive(Clone)]
pub struct SessionContext {
    pub engines: EnginesMap,
    pub sensor_manager: Arc<Mutex<SensorManager>>,
    pub event_tx: mpsc::Sender<DongleEvent>,
    pub dongle_status_tx: mpsc::Sender<DongleStatus>,
    pub broadcast_tx: broadcast::Sender<()>,
    /// OpenWyzeSense detection, feature flags and roaming, told about each
    /// gateway that comes and goes.
    pub roaming: Option<Arc<Roaming>>,
}

/// A gateway in the registry, as this session put it there.
pub struct Registered {
    pub mac: String,
    /// Fires when the transport fails.
    pub disconnected: Arc<Notify>,
}

/// The whole handshake within `timeout`; `Err` says why it failed.
pub async fn handshake(engine: &mut Engine, timeout: Duration) -> Result<(), String> {
    match tokio::time::timeout(timeout, engine.initialize_handshake()).await {
        Ok(Ok(())) => {
            engine.set_auto_verify(true);
            Ok(())
        }
        Ok(Err(e)) => Err(e.to_string()),
        Err(_) => Err("timed out".to_string()),
    }
}

impl SessionContext {
    /// The sensors paired with the gateway, without those that moved to
    /// another gateway that is online (they are deleted from this one).
    pub async fn paired_sensors(&self, mac: &str, engine: &mut Engine) -> Result<Vec<String>, String> {
        let mut sensors = engine.get_sensor_list().await.map_err(|e| e.to_string())?;
        crate::engine::purge_sensors_claimed_by_online_dongles(
            &self.engines,
            &self.sensor_manager,
            mac,
            engine,
            &mut sensors,
        )
        .await;
        Ok(sensors)
    }

    /// Triggers MQTT discovery and a state update for each known sensor.
    pub fn announce_sensors(&self, manager: &SensorManager, sensors: &[String]) {
        for mac in sensors {
            if let Some(sensor) = manager.get_sensors().get(mac) {
                let _ = self.event_tx.try_send(DongleEvent {
                    mac: sensor.mac.clone(),
                    timestamp: std::time::SystemTime::now(),
                    sensor_type: sensor.sensor_type,
                    event_type: 0xFF,
                    data: TelemetryData::UnknownEvent(Vec::new()),
                    dongle_mac: None,
                    overheard_short: None,
                });
            }
        }
    }

    /// Puts the gateway in the registry. It takes the place of an older
    /// session of the same gateway, if there is one.
    pub async fn register(&self, mac: &str, engine: Engine) -> Registered {
        let disconnected = Arc::clone(&engine.disconnect_notify);
        self.engines.lock().await.insert(mac.to_string(), engine);
        Registered { mac: mac.to_string(), disconnected }
    }

    /// Tells MQTT and the dashboard that the gateway is there.
    pub fn announce_online(&self, mac: &str, version: Option<String>) {
        let _ = self.dongle_status_tx.try_send(DongleStatus { mac: mac.to_string(), online: true, version });
        let _ = self.broadcast_tx.send(());
    }

    /// Takes the gateway out of the registry and tells everyone. Does nothing
    /// and returns false if a newer session has registered the same gateway
    /// meanwhile.
    pub async fn unregister(&self, session: &Registered) -> bool {
        let mac = &session.mac;
        {
            let mut map = self.engines.lock().await;
            if !map.get(mac).is_some_and(|e| Arc::ptr_eq(&e.disconnect_notify, &session.disconnected)) {
                return false;
            }
            map.remove(mac);
        }
        if let Some(r) = &self.roaming {
            r.gateway_disconnected(mac);
        }
        self.sensor_manager.lock().unwrap().unassign_dongle(mac);
        let _ = self.dongle_status_tx.try_send(DongleStatus { mac: mac.clone(), online: false, version: None });
        let _ = self.broadcast_tx.send(());
        true
    }
}
