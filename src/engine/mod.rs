use crate::protocol::packet::{Packet, CommandType, PacketPayload, commands};
use crate::protocol::ows;
use crate::protocol::keypad::KeypadReply;
use crate::protocol::sensor::SensorManager;
use crate::protocol::telemetry::{DongleEvent, SensorType, TelemetryData};
use crate::transport::GatewayTransport;
use crate::transport::AsyncTransport;

use std::collections::HashMap;
use std::io::{Result, Error, ErrorKind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, error, info, warn};

/// Central registry of all connected dongle engines, keyed by dongle MAC address.
/// Shared across the web server, gateway command router, and event router.
pub type EnginesMap = std::sync::Arc<tokio::sync::Mutex<std::collections::HashMap<String, Engine>>>;

/// Overall time allowed for `initialize_handshake`, Inquiry retries included.
pub const HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

/// How long a byte-identical async packet counts as the dongle's resend of
/// one already received. The OpenWyzeSense gateway re-sends after 160 ms;
/// distinct packets (sensor retries, new replies) differ or come later.
pub const RESEND_WINDOW: std::time::Duration = std::time::Duration::from_millis(300);

/// How many times the handshake sends the Inquiry before giving up. One lost
/// packet on a serial line should not cost the whole handshake.
const INQUIRY_ATTEMPTS: u32 = 3;

/// How long an OpenWyzeSense command waits for its 0x53F1 reply.
const OWS_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

type PendingRequests = Arc<Mutex<HashMap<u16, oneshot::Sender<Packet>>>>;

pub struct Engine {
    transport: GatewayTransport,
    pending_requests: PendingRequests,
    // Serializes do_command() calls on this dongle. The protocol correlates a
    // response to a request only by response *command type*, not a per-request
    // ID, so two do_command calls racing for the same expected_response_cmd
    // would otherwise clobber each other's slot in `pending_requests` (the
    // loser's oneshot gets dropped, and the winner may receive a response
    // meant for the loser's request). Holding this lock for the full
    // send-then-await-response round trip makes that impossible.
    cmd_lock: Arc<tokio::sync::Mutex<()>>,
    event_tx: mpsc::Sender<DongleEvent>,
    dongle_mac: Option<String>,
    dongle_version: Option<String>,
    exit_tx: Option<oneshot::Sender<()>>,
    auto_verify: Arc<AtomicBool>,
    sensor_list_tx: Arc<Mutex<Option<mpsc::Sender<String>>>>,
    is_scanning: Arc<AtomicBool>,
    // Transport metadata for dashboard display
    pub transport_label: String,     // "local" or "bridge"
    pub device_path: Option<String>, // e.g. /dev/hidraw0
    pub remote_addr: Option<String>, // e.g. 192.168.1.5:43210
    /// How long each handshake Inquiry waits for its response before retrying.
    pub inquiry_timeout: std::time::Duration,
    /// Notified when the engine's transport encounters a fatal error.
    pub disconnect_notify: Arc<tokio::sync::Notify>,
    /// Shared dongle MAC for the reader loop to stamp onto DongleEvents.
    shared_dongle_mac: Arc<Mutex<Option<String>>>,
    /// Where the reader loop passes OpenWyzeSense sensor-update packets
    /// (0x53F1 subs 0x10, 0x11, 0x13), while a sensor update runs.
    ota_listener: OtaListener,
    /// When the dongle's radio chip last sent anything (an async `0x53xx`
    /// packet: report, ACK, reply, even a resend). The USB chip of a Wyze
    /// dongle answers the sync `0x43xx` commands on its own, so those prove
    /// nothing about the radio chip.
    last_radio_rx: Arc<Mutex<std::time::Instant>>,
}

type OtaListener = Arc<Mutex<Option<mpsc::UnboundedSender<Packet>>>>;

impl Engine {
    pub fn new(transport: GatewayTransport, event_tx: mpsc::Sender<DongleEvent>) -> Self {
        let pending_requests = Arc::new(Mutex::new(HashMap::new()));
        let cmd_lock = Arc::new(tokio::sync::Mutex::new(()));
        let auto_verify = Arc::new(AtomicBool::new(false));
        let sensor_list_tx = Arc::new(Mutex::new(None));
        let is_scanning = Arc::new(AtomicBool::new(false));
        let disconnect_notify = Arc::new(tokio::sync::Notify::new());
        let ota_listener: OtaListener = Arc::new(Mutex::new(None));
        let shared_dongle_mac = Arc::new(Mutex::new(None));
        let last_radio_rx = Arc::new(Mutex::new(std::time::Instant::now()));

        Self {
            transport,
            pending_requests,
            cmd_lock,
            event_tx,
            dongle_mac: None,
            dongle_version: None,
            exit_tx: None,
            auto_verify,
            sensor_list_tx,
            is_scanning,
            transport_label: "local".to_string(),
            device_path: None,
            remote_addr: None,
            inquiry_timeout: std::time::Duration::from_secs(2),
            disconnect_notify,
            shared_dongle_mac,
            ota_listener,
            last_radio_rx,
        }
    }

    /// How long since the dongle's radio chip last sent anything.
    pub fn radio_quiet_for(&self) -> std::time::Duration {
        self.last_radio_rx.lock().unwrap().elapsed()
    }

    /// Whether a sensor update is using this gateway right now.
    pub fn ota_active(&self) -> bool {
        self.ota_listener.lock().unwrap().is_some()
    }

    /// Asks the radio chip for its version (0x5316), which stock and
    /// OpenWyzeSense firmware both answer. True if it answered, or sent
    /// anything else (an ACK, a report) while we waited.
    pub async fn probe_radio(&mut self, timeout: std::time::Duration) -> bool {
        let start = std::time::Instant::now();
        let pkt = Packet::new_async((commands::CMD_GET_VERSION & 0xFF) as u8, vec![]);
        let answered = self.do_command_with_timeout(pkt, commands::CMD_GET_VERSION + 1, timeout).await.is_ok();
        answered || self.radio_quiet_for() < start.elapsed()
    }

    pub fn dongle_mac(&self) -> Option<&str> {
        self.dongle_mac.as_deref()
    }

    pub fn dongle_version(&self) -> Option<&str> {
        self.dongle_version.as_deref()
    }

    /// Enables or disables automatic verification for scanned sensors in the background.
    pub fn set_auto_verify(&self, enable: bool) {
        self.auto_verify.store(enable, Ordering::SeqCst);
    }

    /// Starts the background packet listener loop and returns an exit controller.
    pub fn start(&mut self) -> oneshot::Sender<()> {
        let (exit_tx, mut exit_rx) = oneshot::channel();
        self.exit_tx = Some(exit_tx);

        let (auto_verify_tx, mut auto_verify_rx) = mpsc::channel::<(String, SensorType, u8)>(32);
        let mut engine_clone = self.clone();
        engine_clone.transport_label = "worker".to_string();

        tokio::spawn(async move {
            while let Some((mac, s_type, version)) = auto_verify_rx.recv().await {
                if !engine_clone.auto_verify.load(Ordering::SeqCst) {
                    continue;
                }
                // Only the gateway the user put into pairing mode pairs: gateways
                // sharing a network identity also report the join.
                if !engine_clone.is_scanning() {
                    info!("Auto-Pairing: {} joined, but this gateway isn't pairing; ignored", mac);
                    continue;
                }
                info!("Auto-Pairing: Scanned sensor {} detected (type={:?}, version={}). Exchanging R1 token...", mac, s_type, version);

                // Step 1: Exchange crypto token (R1) with the sensor
                match engine_clone.get_sensor_r1(&mac).await {
                    Ok(r1) => {
                        debug!("Auto-Pairing: GetSensorR1 returned {} bytes for {}", r1.len(), mac);
                    }
                    Err(e) => {
                        error!("Auto-Pairing: Failed R1 exchange for sensor {}: {}", mac, e);
                        continue;
                    }
                }

                // Step 2: Disable scan mode
                info!("Auto-Pairing: Turning off scan mode...");
                let _ = engine_clone.set_scan(false).await;
                tokio::time::sleep(std::time::Duration::from_millis(150)).await;

                // Step 3: Verify and bind sensor to NVRAM
                info!("Auto-Pairing: Committing verification for sensor {} to NVRAM...", mac);
                if let Err(e) = engine_clone.verify_sensor(&mac, s_type).await {
                    error!("Auto-Pairing: Failed to verify sensor {}: {}", mac, e);
                } else {
                    info!("Auto-Pairing: Sensor {} successfully paired & committed to NVRAM!", mac);
                    // Emit a synthetic Paired event so SensorManager auto-discovers
                    // and associates this sensor with the correct dongle.
                    let paired_evt = DongleEvent {
                        mac: mac.clone(),
                        timestamp: std::time::SystemTime::now(),
                        sensor_type: s_type,
                        event_type: 0xFE, // synthetic
                        data: TelemetryData::Paired { version },
                        dongle_mac: engine_clone.shared_dongle_mac.lock().unwrap().clone(), overheard_short: None,
                    };
                    let _ = engine_clone.event_tx.send(paired_evt).await;
                }
            }
        });

        let mut transport = self.transport.clone();
        let pending_requests = Arc::clone(&self.pending_requests);
        let event_tx = self.event_tx.clone();
        let sensor_list_tx = Arc::clone(&self.sensor_list_tx);
        let shared_dongle_mac = Arc::clone(&self.shared_dongle_mac);
        let ota_listener = Arc::clone(&self.ota_listener);
        let last_radio_rx = Arc::clone(&self.last_radio_rx);
 
        // Duplicate self references for local callbacks
        let mut tx_transport = self.transport.clone();
        let disconnect_notify_clone = Arc::clone(&self.disconnect_notify);
 
        // Spawn read worker loop
        tokio::spawn(async move {
            let mut buffer = Vec::new();
            let mut read_buf = [0u8; 1024];
            let mut recent: std::collections::VecDeque<(Vec<u8>, std::time::Instant)> = Default::default();

            loop {
                tokio::select! {
                    _ = &mut exit_rx => {
                        info!("Engine worker loop received exit signal. Stopping...");
                        break;
                    }
                    res = transport.read(&mut read_buf) => {
                        match res {
                            Ok(0) => {
                                // No data currently available; avoid tight loop
                                tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
                            }
                            Ok(n) => {
                                buffer.extend_from_slice(&read_buf[..n]);

                                // Process buffer, extracting as many packets as possible
                                while let Some(start_idx) = Self::find_magic_prefix(&buffer) {
                                    if start_idx > 0 {
                                        // Discard junk data before the magic prefix
                                        buffer.drain(..start_idx);
                                    }

                                    match Packet::parse(&buffer) {
                                        Ok((pkt, consumed)) => {
                                            buffer.drain(..consumed);
                                            if pkt.cmd() >> 8 == 0x53 {
                                                *last_radio_rx.lock().unwrap() = std::time::Instant::now();
                                            }
                                            if Self::is_resend(&mut recent, &pkt, &pending_requests) {
                                                debug!("Dropping a resend of {} (already handled and ACKed)", pkt);
                                                continue;
                                            }
                                            Self::handle_packet(
                                                pkt,
                                                &pending_requests,
                                                &event_tx,
                                                &mut tx_transport,
                                                &auto_verify_tx,
                                                &sensor_list_tx,
                                                &shared_dongle_mac,
                                                &ota_listener,
                                            ).await;
                                        }
                                        Err(e) => {
                                            if e.contains("too short") {
                                                // Need more bytes to complete the packet, wait for next read
                                                break;
                                            } else {
                                                // Corrupted packet/checksum, discard header prefix and search next
                                                debug!("Discarding invalid packet parsing fragment: {}", e);
                                                if buffer.len() >= 2 {
                                                    buffer.drain(..2); // discard magic prefix
                                                } else {
                                                    buffer.clear();
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                            Err(e) => {
                                warn!("Transport read error, signaling disconnect: {}", e);
                                disconnect_notify_clone.notify_one();
                                break;
                            }
                        }
                    }
                }
            }
        });



        self.exit_tx.take().unwrap()
    }

    /// The pending-request key a packet completes, if any.
    fn pending_key(pkt: &Packet) -> Option<u16> {
        let cmd = match &pkt.payload {
            PacketPayload::Ack(ack_cmd) => *ack_cmd,
            _ => pkt.cmd(),
        };
        // OpenWyzeSense replies all share 0x53F1 and are told apart by sub-ID.
        // An overheard report (sub 0x20) is unsolicited and completes nothing.
        match (cmd, pkt.payload_bytes().and_then(|b| b.first())) {
            (ows::CMD_OWS_RESPONSE, Some(&ows::SUB_OVERHEARD | &ows::SUB_SENSOR_INFO | &ows::SUB_SENSOR_DEBUG | &ows::SUB_GW_BOOT)) => None,
            (ows::CMD_OWS_RESPONSE, Some(&sub)) => Some(ows::response_key(sub)),
            _ => Some(cmd),
        }
    }

    /// Whether `pkt` is the dongle re-sending a reply it already sent, because
    /// it hadn't seen our ACK yet: a byte-identical copy of a reply received in
    /// the last [`RESEND_WINDOW`], with no request waiting for it. The first
    /// copy was handled and ACKed. ACKing the copy too would be harmful: an
    /// ACK names only the command, so the dongle takes the second ACK for its
    /// next packet of that command (a newer reply) and stops re-sending it.
    ///
    /// Sensor reports are never dropped here: their copies are the sensor's
    /// own retries, which roaming counts.
    fn is_resend(
        recent: &mut std::collections::VecDeque<(Vec<u8>, std::time::Instant)>,
        pkt: &Packet,
        pending: &PendingRequests,
    ) -> bool {
        if pkt.cmd_type != CommandType::Async || pkt.command_id == (commands::CMD_ASYNC_ACK & 0xFF) as u8 {
            return false;
        }
        let Some(key) = Self::pending_key(pkt) else { return false };
        if matches!(pkt.cmd(), commands::CMD_ALARM1 | commands::CMD_ALARM2) {
            return false;
        }
        let now = std::time::Instant::now();
        while recent.front().is_some_and(|(_, t)| now.duration_since(*t) > RESEND_WINDOW) {
            recent.pop_front();
        }
        let bytes = pkt.to_bytes();
        if recent.iter().any(|(b, _)| *b == bytes) && !pending.lock().unwrap().contains_key(&key) {
            return true;
        }
        recent.push_back((bytes, now));
        false
    }

    fn find_magic_prefix(buf: &[u8]) -> Option<usize> {
        for i in 0..buf.len().saturating_sub(1) {
            let val = ((buf[i] as u16) << 8) | (buf[i+1] as u16);
            if val == 0x55AA || val == 0xAA55 {
                return Some(i);
            }
        }
        None
    }

    async fn handle_packet(
        pkt: Packet,
        pending: &PendingRequests,
        event_tx: &mpsc::Sender<DongleEvent>,
        transport: &mut GatewayTransport,
        auto_verify_tx: &mpsc::Sender<(String, SensorType, u8)>,
        sensor_list_tx: &Arc<Mutex<Option<mpsc::Sender<String>>>>,
        shared_dongle_mac: &Arc<Mutex<Option<String>>>,
        ota_listener: &OtaListener,
    ) {
        debug!("<=== Received packet: {}", pkt);

        // 1. Check if this completes a pending request
        let pkt_cmd = match &pkt.payload {
            PacketPayload::Ack(ack_cmd) => *ack_cmd,
            _ => pkt.cmd(),
        };
        if let Some(key) = Self::pending_key(&pkt) {
            let mut pending_map = pending.lock().unwrap();
            if let Some(tx) = pending_map.remove(&key) {
                let _ = tx.send(pkt.clone());
            }
        }
        if pkt_cmd == ows::CMD_OWS_RESPONSE
            && matches!(pkt.payload_bytes().and_then(|b| b.first()), Some(&(ows::SUB_OTA_OFFER | ows::SUB_OTA_NEED | ows::SUB_OTA_DONE)))
        {
            if let Some(tx) = ota_listener.lock().unwrap().as_ref() {
                let _ = tx.send(pkt.clone());
            }
        }

        // 2. Auto-acknowledge ALL async packets (type is Async) except ASYNC_ACK itself.
        // The Python reference ACKs every async packet including responses to host-initiated
        // commands (GetVersion response, FinishAuth response, etc.), not just unsolicited notifications.
        if pkt.cmd_type == CommandType::Async && pkt.command_id != (commands::CMD_ASYNC_ACK & 0xFF) as u8 {
            debug!("Sending ACK packet for async command {:04X}", pkt_cmd);
            let ack_pkt = Packet::new_ack(pkt_cmd);
            if let Err(e) = transport.write(&ack_pkt.to_bytes()).await {
                error!("Failed to write ACK packet to transport: {}", e);
            }
        }

        // 3. Route async notification codes
        match pkt.cmd() {
            commands::CMD_TIME_SYNC => {
                // Time Sync Notification. Send SyncTimeAck
                debug!("Received time sync request (0x5332). Replying with timestamp.");
                let timestamp_ms = SystemTime::now()
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;

                // Reply payload: NOTIFY_SYNC_TIME + 1 = 0x5333
                let ack_payload = timestamp_ms.to_be_bytes().to_vec();
                let reply_pkt = Packet::new_async((commands::CMD_TIME_SYNC_RESPONSE & 0xFF) as u8, ack_payload);
                if let Err(e) = transport.write(&reply_pkt.to_bytes()).await {
                    error!("Failed to write time sync reply: {}", e);
                }
            }
            commands::CMD_ALARM1 => {
                // Telemetry packet Alarm1
                if let PacketPayload::Bytes(bytes) = pkt.payload {
                    match DongleEvent::parse_alarm1(&bytes) {
                        Ok(mut evt) => {
                            evt.dongle_mac = shared_dongle_mac.lock().unwrap().clone();
                            let _ = event_tx.send(evt).await;
                        }
                        Err(e) => warn!("Failed to parse alarm1 telemetry event: {}", e),
                    }
                }
            }
            commands::CMD_ALARM2 => {
                // Telemetry packet Alarm2
                if let PacketPayload::Bytes(bytes) = pkt.payload {
                    match DongleEvent::parse_alarm2(&bytes) {
                        Ok(mut evt) => {
                            evt.dongle_mac = shared_dongle_mac.lock().unwrap().clone();
                            let _ = event_tx.send(evt).await;
                        }
                        Err(e) => warn!("Failed to parse alarm2 telemetry event: {}", e),
                    }
                }
            }
            ows::CMD_OWS_RESPONSE => {
                // Unsolicited OpenWyzeSense gateway reports (overheard roaming traffic or sensor info).
                if let Some(bytes) = pkt.payload_bytes() {
                    match bytes.first().copied() {
                        Some(ows::SUB_OVERHEARD) => {
                            match ows::parse_overheard(bytes)
                                .and_then(|(short, alarm)| Ok((short, DongleEvent::parse_alarm1(alarm).map_err(|e| e.to_string())?)))
                            {
                                Ok((short, mut evt)) => {
                                    evt.dongle_mac = shared_dongle_mac.lock().unwrap().clone();
                                    evt.overheard_short = Some(short);
                                    let _ = event_tx.send(evt).await;
                                }
                                Err(e) => warn!("Failed to parse overheard report: {}", e),
                            }
                        }
                        Some(ows::SUB_SENSOR_INFO) => {
                            match ows::parse_sensor_info(bytes) {
                                Ok(info) => {
                                    let mut evt = DongleEvent::from_ows_sensor_info(info);
                                    evt.dongle_mac = shared_dongle_mac.lock().unwrap().clone();
                                    let _ = event_tx.send(evt).await;
                                }
                                Err(e) => warn!("Failed to parse OWS sensor info: {}", e),
                            }
                        }
                        Some(ows::SUB_SENSOR_DEBUG) => {
                            match ows::parse_sensor_debug(bytes) {
                                Ok(dbg) => {
                                    let mut evt = DongleEvent::from_ows_sensor_debug(dbg);
                                    evt.dongle_mac = shared_dongle_mac.lock().unwrap().clone();
                                    let _ = event_tx.send(evt).await;
                                }
                                Err(e) => warn!("Failed to parse OWS sensor debug: {}", e),
                            }
                        }
                        Some(ows::SUB_GW_BOOT) => {
                            match ows::parse_gw_boot(bytes) {
                                Ok((src, radio_ok)) => {
                                    let mac = shared_dongle_mac.lock().unwrap().clone().unwrap_or_else(|| "?".into());
                                    warn!(
                                        "Gateway {} booted/reset: source={} ({}), radio_ok={}",
                                        mac,
                                        src,
                                        ows::reset_source_name(src),
                                        radio_ok
                                    );
                                }
                                Err(e) => warn!("Failed to parse OWS gw boot: {}", e),
                            }
                        }
                        _ => {}
                    }
                }
            }
            commands::CMD_SENSOR_SCAN => {
                // Sensor Scan Notification
                if let PacketPayload::Bytes(bytes) = pkt.payload {
                    match DongleEvent::parse_scan(&bytes) {
                        Ok(mut evt) => {
                            evt.dongle_mac = shared_dongle_mac.lock().unwrap().clone();
                            let mac = evt.mac.clone();
                            let s_type = evt.sensor_type;
                            let version = if let TelemetryData::Scanned { version } = &evt.data { *version } else { 0 };
                            let _ = event_tx.send(evt).await;
                            let _ = auto_verify_tx.send((mac, s_type, version)).await;
                        }
                        Err(e) => warn!("Failed to parse scan telemetry event: {}", e),
                    }
                }
            }
            commands::CMD_SENSOR_LIST_ITEM => {
                // Paired sensor item streamed asynchronously
                if let PacketPayload::Bytes(bytes) = pkt.payload {
                    if let Ok(mac) = String::from_utf8(bytes) {
                        let list_tx_guard = sensor_list_tx.lock().unwrap();
                        if let Some(tx) = &*list_tx_guard {
                            let _ = tx.try_send(mac);
                        }
                    }
                }
            }
            commands::CMD_EVENT_LOG => {
                // Event Log Notification — informational, log and move on.
                if let PacketPayload::Bytes(bytes) = pkt.payload {
                    if bytes.len() >= 9 {
                        let timestamp_ms = u64::from_be_bytes(bytes[0..8].try_into().unwrap_or([0u8; 8]));
                        let msg_len = bytes[8] as usize;
                        let msg = &bytes[9..];
                        let hex_str = msg.iter().map(|b| format!("{:02x}", b)).collect::<Vec<String>>().join(",");
                        info!("EVENT LOG: ts={}, msg_len={}, data=[{}]", timestamp_ms, msg_len, hex_str);
                    } else {
                        debug!("Short event log payload: {} bytes", bytes.len());
                    }
                }
            }
            _ => {
                // Unknown or unhandled async events
            }
        }
    }

    /// Sends a command and awaits the expected response packet asynchronously.
    pub async fn do_command(&mut self, pkt: Packet, expected_response_cmd: u16) -> Result<Packet> {
        self.do_command_with_timeout(pkt, expected_response_cmd, tokio::time::Duration::from_secs(5)).await
    }

    /// Like `do_command`, but waits at most `timeout` for the response.
    pub async fn do_command_with_timeout(
        &mut self,
        pkt: Packet,
        expected_response_cmd: u16,
        timeout: std::time::Duration,
    ) -> Result<Packet> {
        // Held for the whole round trip: see the comment on `cmd_lock`.
        let _cmd_guard = self.cmd_lock.lock().await;

        let (tx, rx) = oneshot::channel();
        
        {
            let mut pending = self.pending_requests.lock().unwrap();
            pending.insert(expected_response_cmd, tx);
        }

        debug!("===> Sending command packet: {}", pkt);
        self.transport.write(&pkt.to_bytes()).await?;

        // Wait for the worker thread to resolve the response
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(resp)) => Ok(resp),
            Ok(Err(_)) => Err(Error::new(ErrorKind::ConnectionAborted, "Oneshot channel closed")),
            Err(_) => {
                // Remove pending request on timeout
                let mut pending = self.pending_requests.lock().unwrap();
                pending.remove(&expected_response_cmd);
                Err(Error::new(ErrorKind::TimedOut, format!("Command {:04X} timed out waiting for response {:04X}", pkt.cmd(), expected_response_cmd)))
            }
        }
    }

    /// Executes the startup handshake sequence to unlock the dongle.
    pub async fn initialize_handshake(&mut self) -> Result<()> {
        info!("Starting dongle initialization handshake...");

        // 1. Inquiry (0x4327) -> expect InquiryResponse (0x4328)
        // Retried on timeout: a lost Inquiry or response is the common failure on
        // a serial link, and the dongle answers a repeated Inquiry the same way.
        let mut attempt = 1;
        let resp = loop {
            let inquiry = Packet::new_sync((commands::CMD_INQUIRY & 0xFF) as u8, vec![]);
            match self.do_command_with_timeout(inquiry, commands::CMD_INQUIRY_RESPONSE, self.inquiry_timeout).await {
                Err(e) if e.kind() == ErrorKind::TimedOut && attempt < INQUIRY_ATTEMPTS => {
                    warn!("Handshake Inquiry attempt {}/{} timed out, retrying", attempt, INQUIRY_ATTEMPTS);
                    attempt += 1;
                }
                res => break res?,
            }
        };
        if let PacketPayload::Bytes(bytes) = resp.payload {
            if bytes.get(0) != Some(&0x01) {
                return Err(Error::new(ErrorKind::InvalidData, "Inquiry verification failed"));
            }
        } else {
            return Err(Error::new(ErrorKind::InvalidData, "Inquiry response payload mismatch"));
        }
        debug!("Handshake 1/5: Inquiry verified");

        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

        // 2. Get ENR (0x4302) -> expect GetEnrResponse (0x4303)
        // Python passes 16 ASCII zeroes '0' as token
        let enr_token = vec![0x30; 16]; 
        let enr_cmd = Packet::new_sync((commands::CMD_GET_ENR & 0xFF) as u8, enr_token);
        let resp = self.do_command(enr_cmd, commands::CMD_ENR_RESPONSE).await?;
        debug!("Handshake 2/5: ENR Token retrieved: {}", resp);

        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

        // 3. Get MAC (0x4304) -> expect GetMacResponse (0x4305)
        let mac_cmd = Packet::new_sync((commands::CMD_GET_MAC & 0xFF) as u8, vec![]);
        let resp = self.do_command(mac_cmd, commands::CMD_MAC_RESPONSE).await?;
        if let PacketPayload::Bytes(bytes) = resp.payload {
            let mac = String::from_utf8(bytes)
                .map_err(|_| Error::new(ErrorKind::InvalidData, "MAC has non-UTF8 bytes"))?;
            info!("Dongle MAC address: {}", mac);
            self.dongle_mac = Some(mac.clone());
            *self.shared_dongle_mac.lock().unwrap() = Some(mac);
        } else {
            return Err(Error::new(ErrorKind::InvalidData, "MAC response payload mismatch"));
        }
        debug!("Handshake 3/5: MAC Address retrieved");

        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

        // 4. Get Version (0x5316) -> expect GetVersionResponse (0x5317)
        let ver_cmd = Packet::new_async((commands::CMD_GET_VERSION & 0xFF) as u8, vec![]);
        let resp = self.do_command(ver_cmd, commands::CMD_VERSION_RESPONSE).await?;
        if let PacketPayload::Bytes(bytes) = resp.payload {
            let version = String::from_utf8(bytes)
                .map_err(|_| Error::new(ErrorKind::InvalidData, "Version string has non-UTF8 bytes"))?;
            info!("Dongle version: {}", version);
            self.dongle_version = Some(version);
        } else {
            return Err(Error::new(ErrorKind::InvalidData, "Version response payload mismatch"));
        }
        debug!("Handshake 4/5: Version string retrieved");

        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

        // 5. Finish Auth (0x5314) -> expect FinishAuthResponse (0x5315)
        let auth_cmd = Packet::new_async((commands::CMD_FINISH_AUTH & 0xFF) as u8, vec![0xFF]);
        let _resp = self.do_command(auth_cmd, commands::CMD_FINISH_AUTH_RESPONSE).await?;
        debug!("Handshake 5/5: Authentication completed");

        info!("Dongle handshake completed successfully! Dongle is unlocked.");
        Ok(())
    }

    /// Enables or disables sensor pairing/scanning mode.
    pub async fn set_scan(&mut self, enable: bool) -> Result<()> {
        info!("Setting scan mode to: {}", enable);
        let payload = vec![if enable { 0x01 } else { 0x00 }];
        let pkt = Packet::new_async((commands::CMD_SET_SCAN & 0xFF) as u8, payload);
        // Expect 0x531D response
        let _resp = self.do_command(pkt, commands::CMD_SET_SCAN_RESPONSE).await?;
        
        // Commit to local atomic status
        self.is_scanning.store(enable, Ordering::SeqCst);
        
        Ok(())
    }

    /// Exposes the thread-safe local scan state tracker.
    pub fn is_scanning(&self) -> bool {
        self.is_scanning.load(Ordering::SeqCst)
    }

    /// Exchanges a crypto token (R1) with a sensor during the pairing handshake.
    /// This must be called after scan detection and before verify_sensor.
    pub async fn get_sensor_r1(&mut self, mac: &str) -> Result<Vec<u8>> {
        info!("Exchanging R1 crypto token with sensor {}...", mac);
        if mac.len() != 8 {
            return Err(Error::new(ErrorKind::InvalidInput, "MAC address must be 8 characters"));
        }
        let mut payload = mac.as_bytes().to_vec();
        // Hardcoded R1 token from the Python reference implementation
        payload.extend_from_slice(b"Ok5HPNQ4lf77u754");
        let pkt = Packet::new_async((commands::CMD_GET_R1 & 0xFF) as u8, payload);
        // Expect 0x5322 response
        let resp = self.do_command(pkt, commands::CMD_R1_RESPONSE).await?;
        if let PacketPayload::Bytes(bytes) = resp.payload {
            debug!("GetSensorR1 returned {} bytes", bytes.len());
            Ok(bytes)
        } else {
            Err(Error::new(ErrorKind::InvalidData, "Unexpected R1 response type"))
        }
    }

    /// Verifies and binds a scanned sensor.
    pub async fn verify_sensor(&mut self, mac: &str, _sensor_type: crate::protocol::telemetry::SensorType) -> Result<()> {
        info!("Verifying sensor {}...", mac);
        if mac.len() != 8 {
            return Err(Error::new(ErrorKind::InvalidInput, "MAC address must be 8 characters"));
        }
        let mut payload = mac.as_bytes().to_vec();
        payload.push(0xFF);
        payload.push(0x04);
        
        let pkt = Packet::new_async((commands::CMD_VERIFY_SENSOR & 0xFF) as u8, payload);
        // Expect 0x5324 response
        let _resp = self.do_command(pkt, commands::CMD_VERIFY_SENSOR_RESPONSE).await?;
        Ok(())
    }

    /// Deletes/unpairs a sensor by MAC address.
    pub async fn delete_sensor(&mut self, mac: &str) -> Result<()> {
        info!("Deleting sensor: {}", mac);
        if mac.len() != 8 {
            return Err(Error::new(ErrorKind::InvalidInput, "MAC address must be 8 characters"));
        }
        let payload = mac.as_bytes().to_vec();
        let pkt = Packet::new_async((commands::CMD_DELETE_SENSOR & 0xFF) as u8, payload);
        // Expect 0x5326 response
        let _resp = self.do_command(pkt, commands::CMD_DELETE_SENSOR_RESPONSE).await?;

        // Note: SensorManager (the single source of truth for persisted sensor
        // state) is updated and saved by the caller via delete_and_persist_sensor.
        Ok(())
    }

    /// Retrieves the number of paired sensors.
    pub async fn get_sensor_count(&mut self) -> Result<u8> {
        info!("Retrieving sensor count...");
        let pkt = Packet::new_async((commands::CMD_GET_SENSOR_COUNT & 0xFF) as u8, vec![]);
        // Expect 0x532F response
        let resp = self.do_command(pkt, commands::CMD_SENSOR_COUNT_RESPONSE).await?;
        if let PacketPayload::Bytes(bytes) = resp.payload {
            if bytes.is_empty() {
                return Err(Error::new(ErrorKind::InvalidData, "Empty sensor count response"));
            }
            Ok(bytes[0])
        } else {
            Err(Error::new(ErrorKind::InvalidData, "Invalid sensor count response payload"))
        }
    }

    /// Retrieves the list of paired sensor MAC addresses.
    /// Uses the two-phase protocol from the Python reference:
    ///   1. Get sensor count (0x532E → 0x532F)
    ///   2. Request sensor list with count as payload (0x5330 → individual 0x5331 responses)
    pub async fn get_sensor_list(&mut self) -> Result<Vec<String>> {
        info!("Retrieving sensor list...");

        // Phase 1: Get sensor count
        let count = self.get_sensor_count().await?;
        info!("{} sensors reported by dongle", count);

        if count == 0 {
            info!("No sensors paired to dongle.");
            return Ok(Vec::new());
        }
        
        // Phase 2: Register receiver channel for streamed 0x5331 responses
        let (tx, mut rx) = mpsc::channel::<String>(32);
        {
            let mut list_tx = self.sensor_list_tx.lock().unwrap();
            *list_tx = Some(tx);
        }

        // Dispatch CMD_GET_SENSOR_LIST (0x5330) with count as payload
        let pkt = Packet::new_async((commands::CMD_GET_SENSOR_LIST & 0xFF) as u8, vec![count]);
        // The dongle first ACKs 0x5330, then streams individual 0x5331 responses.
        // We wait for the ACK to complete the do_command, then collect from the channel.
        let _resp = self.do_command(pkt, commands::CMD_GET_SENSOR_LIST).await?;

        // Collect MAC addresses from the channel until we have all of them or timeout
        let mut sensors = Vec::new();
        let timeout_per_sensor = tokio::time::Duration::from_millis(1500);
        loop {
            match tokio::time::timeout(timeout_per_sensor, rx.recv()).await {
                Ok(Some(mac)) => {
                    if !sensors.contains(&mac) {
                        sensors.push(mac.clone());
                        info!("Sensor {}/{}: MAC={}", sensors.len(), count, mac);
                    }
                    // If we've collected all expected sensors, stop waiting
                    if sensors.len() >= count as usize {
                        break;
                    }
                }
                Ok(None) => {
                    break; // Channel closed
                }
                Err(_) => {
                    // Stream settled, no more sensors returned within timeout
                    if sensors.len() < count as usize {
                        warn!("Sensor list retrieval timed out: got {} of {} expected sensors",
                              sensors.len(), count);
                    }
                    break;
                }
            }
        }

        // Clean up
        {
            let mut list_tx = self.sensor_list_tx.lock().unwrap();
            *list_tx = None;
        }

        info!("Successfully retrieved {} paired sensors", sensors.len());
        Ok(sensors)
    }

    // --- OpenWyzeSense extensions (0x53F0 / 0x53F1) ---

    /// Sends `0x53F0 [sub, payload...]` and returns the `0x53F1` reply payload
    /// (sub-ID included). A stock dongle never answers, so this times out.
    pub async fn ows_command(&mut self, payload: Vec<u8>, timeout: std::time::Duration) -> Result<Vec<u8>> {
        let sub = *payload.first().ok_or_else(|| Error::new(ErrorKind::InvalidInput, "empty 0x53F0 payload"))?;
        let pkt = Packet::new_async((ows::CMD_OWS & 0xFF) as u8, payload);
        let resp = self.do_command_with_timeout(pkt, ows::response_key(sub), timeout).await?;
        match resp.payload {
            PacketPayload::Bytes(bytes) => Ok(bytes),
            PacketPayload::Ack(_) => Err(Error::new(ErrorKind::InvalidData, "0x53F1 reply without payload")),
        }
    }

    /// Reads the gateway's feature flags. `None` means the gateway did not
    /// answer in time: a stock dongle, which ignores 0x53F0.
    pub async fn ows_probe(&mut self, timeout: std::time::Duration) -> Result<Option<ows::Flags>> {
        match self.ows_command(vec![ows::SUB_FLAGS], timeout).await {
            Ok(p) => ows::parse_flags(&p).map(Some).map_err(|e| Error::new(ErrorKind::InvalidData, e)),
            Err(e) if e.kind() == ErrorKind::TimedOut => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Reads what the gateway says about its firmware.
    pub async fn ows_build_info(&mut self) -> Result<ows::BuildInfo> {
        let p0 = self.ows_command(vec![ows::SUB_BUILD_INFO, 0], OWS_TIMEOUT).await?;
        let p1 = self.ows_command(vec![ows::SUB_BUILD_INFO, 1], OWS_TIMEOUT).await?;
        // Older builds have no page 2.
        let p2 = self.ows_command(vec![ows::SUB_BUILD_INFO, 2], OWS_TIMEOUT).await.ok();
        ows::parse_build_info(&p0, &p1, p2.as_deref()).map_err(|e| Error::new(ErrorKind::InvalidData, e))
    }

    /// Sets the gateway's feature flags; returns what it reports back.
    /// Receives the gateway's sensor-update packets until dropped or replaced.
    pub fn subscribe_ota(&self) -> mpsc::UnboundedReceiver<Packet> {
        let (tx, rx) = mpsc::unbounded_channel();
        *self.ota_listener.lock().unwrap() = Some(tx);
        rx
    }

    /// Stops passing sensor-update packets on.
    pub fn unsubscribe_ota(&self) {
        self.ota_listener.lock().unwrap().take();
    }

    /// Writes a complete host packet as it is (e.g. built by `ows-host`).
    pub async fn write_raw(&self, bytes: &[u8]) -> Result<()> {
        let mut t = self.transport.clone();
        t.write(bytes).await
    }

    pub async fn ows_set_flags(&mut self, flags: u32) -> Result<ows::Flags> {
        let mut payload = vec![ows::SUB_FLAGS];
        payload.extend_from_slice(&flags.to_be_bytes());
        let p = self.ows_command(payload, OWS_TIMEOUT).await?;
        ows::parse_flags(&p).map_err(|e| Error::new(ErrorKind::InvalidData, e))
    }

    /// Reads the network identity the gateway presents to sensors.
    pub async fn ows_network(&mut self) -> Result<ows::NetworkIdentity> {
        let p = self.ows_command(vec![ows::SUB_NETWORK], OWS_TIMEOUT).await?;
        ows::parse_network(&p).map_err(|e| Error::new(ErrorKind::InvalidData, e))
    }

    /// Reads the gateway's whole sensor table (MAC, short address, type).
    pub async fn ows_sensor_table(&mut self) -> Result<Vec<ows::NvSensor>> {
        let mut table = Vec::new();
        let mut index: u8 = 0;
        loop {
            // A late resend of the previous reply would carry the wrong index:
            // ask again rather than take it.
            let mut reply = None;
            for _ in 0..2 {
                let p = self.ows_command(ows::build_get_sensor(index), OWS_TIMEOUT).await?;
                let parsed = ows::parse_get_sensor(&p).map_err(|e| Error::new(ErrorKind::InvalidData, e))?;
                if parsed.1 == index {
                    reply = Some(parsed);
                    break;
                }
            }
            let (count, _, entry) = reply
                .ok_or_else(|| Error::new(ErrorKind::InvalidData, format!("sensor table index {} kept mismatching", index)))?;
            match entry {
                Some(s) => table.push(s),
                None => break,
            }
            if table.len() >= count as usize || index == u8::MAX {
                break;
            }
            index += 1;
        }
        Ok(table)
    }

    /// Adds a sensor to the gateway's table under a given short address (a
    /// roaming handover: the sensor keeps its address and notices nothing).
    pub async fn ows_add_sensor(&mut self, mac: &str, short: u16, sensor_type: u8) -> Result<()> {
        let payload = ows::build_add_sensor(mac, short, sensor_type).map_err(|e| Error::new(ErrorKind::InvalidInput, e))?;
        let p = self.ows_command(payload, OWS_TIMEOUT).await?;
        match ows::parse_add_sensor(&p).map_err(|e| Error::new(ErrorKind::InvalidData, e))? {
            ows::STATUS_OK => Ok(()),
            status => Err(Error::new(ErrorKind::Other, format!("gateway refused to add {} at {:04X} (status {:02X})", mac, short, status))),
        }
    }

    /// Sets the range the gateway hands new sensors' short addresses from.
    pub async fn ows_set_addr_range(&mut self, first: u16, last: u16) -> Result<()> {
        let p = self.ows_command(ows::build_addr_range(first, last), OWS_TIMEOUT).await?;
        match ows::parse_addr_range(&p).map_err(|e| Error::new(ErrorKind::InvalidData, e))? {
            (ows::STATUS_OK, f, l) if (f, l) == (first, last) => Ok(()),
            (status, f, l) => Err(Error::new(
                ErrorKind::Other,
                format!("gateway refused address range {:04X}-{:04X} (status {:02X}, has {:04X}-{:04X})", first, last, status, f, l),
            )),
        }
    }

    /// Requests chime/alarm execution on a device.
    pub async fn play_chime(&mut self, mac: &str) -> Result<()> {
        info!("Playing chime on: {}", mac);
        if mac.len() != 8 {
            return Err(Error::new(ErrorKind::InvalidInput, "MAC address must be 8 characters"));
        }
        let mut payload = mac.as_bytes().to_vec();
        payload.push(0x01); // Default Ring ID: 1
        payload.push(0x01); // Default Repeat Count: 1
        payload.push(0x09); // Default Volume: 9 (Max)
        let pkt = Packet::new_async((commands::CMD_PLAY_CHIME & 0xFF) as u8, payload);
        // Expect 0x5371 response
        let _resp = self.do_command(pkt, commands::CMD_PLAY_CHIME_RESPONSE).await?;
        Ok(())
    }

    /// Sends a reply to a keypad request (`0x5353`) and waits for the dongle's ACK.
    pub async fn send_keypad_reply(&mut self, keypad_mac: &str, reply: KeypadReply) -> Result<()> {
        let pkt = reply.to_packet(keypad_mac)
            .map_err(|e| Error::new(ErrorKind::InvalidInput, e))?;
        debug!("Keypad {}: sending reply {:?}", keypad_mac, reply);
        // The dongle answers 0x5353 with an ACK only, keyed by the acked command.
        self.do_command(pkt, commands::CMD_SEND_KEYPAD).await?;
        Ok(())
    }
}

impl Clone for Engine {
    fn clone(&self) -> Self {
        Self {
            transport: self.transport.clone(),
            pending_requests: Arc::clone(&self.pending_requests),
            cmd_lock: Arc::clone(&self.cmd_lock),
            event_tx: self.event_tx.clone(),
            dongle_mac: self.dongle_mac.clone(),
            dongle_version: self.dongle_version.clone(),
            exit_tx: None,
            auto_verify: Arc::clone(&self.auto_verify),
            sensor_list_tx: Arc::clone(&self.sensor_list_tx),
            is_scanning: Arc::clone(&self.is_scanning),
            transport_label: self.transport_label.clone(),
            device_path: self.device_path.clone(),
            remote_addr: self.remote_addr.clone(),
            inquiry_timeout: self.inquiry_timeout,
            disconnect_notify: Arc::clone(&self.disconnect_notify),
            shared_dongle_mac: Arc::clone(&self.shared_dongle_mac),
            ota_listener: Arc::clone(&self.ota_listener),
            last_radio_rx: Arc::clone(&self.last_radio_rx),
        }
    }
}

/// Removes a sensor from the dongle it was previously paired with, if any.
///
/// When a sensor finishes pairing with `new_dongle_mac` while it is still
/// paired with a different dongle, the old dongle keeps the sensor in its
/// NVRAM and the sensor ends up paired in two places — the next warm-up can
/// even re-assign it back to the old dongle. Call this when pairing
/// finishes, after the new dongle has verified the sensor but before the
/// SensorManager re-associates it (i.e. before dispatching the Paired
/// event), so the previous dongle is still readable here.
///
/// Best-effort: a previous dongle that is no longer connected, or a failed
/// delete, is logged and never fails the pairing itself. Returns the
/// previous dongle MAC when the sensor was paired elsewhere.
pub async fn detach_sensor_from_previous_dongle(
    engines: &EnginesMap,
    sensor_manager: &Arc<Mutex<SensorManager>>,
    mac: &str,
    new_dongle_mac: &str,
) -> Option<String> {
    let previous = {
        let manager = sensor_manager.lock().unwrap();
        manager
            .get_sensors()
            .get(mac)
            .and_then(|s| s.dongle_mac.clone())
            .filter(|prev| prev != new_dongle_mac)
    };
    let Some(previous) = previous else {
        return None;
    };
    let mut previous_engine = {
        let map = engines.lock().await;
        map.get(&previous).cloned()
    };
    match previous_engine.as_mut() {
        Some(engine) => match engine.delete_sensor(mac).await {
            Ok(()) => info!(
                "Removed sensor {} from previous dongle {} (now paired with {})",
                mac, previous, new_dongle_mac
            ),
            Err(e) => warn!(
                "Failed to remove sensor {} from previous dongle {}: {}; \
                 sensor is now also paired with {}",
                mac, previous, e, new_dongle_mac
            ),
        },
        None => warn!(
            "Sensor {} was paired with dongle {} which is no longer connected; \
             nothing to remove it from (now paired with {})",
            mac, previous, new_dongle_mac
        ),
    }
    Some(previous)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::replay::ReplayTransport;
    use std::time::Duration;

    #[tokio::test]
    async fn engine_releases_transport_and_tasks_when_stopped_or_disconnected() {
        let (event_tx, _event_rx) = mpsc::channel(16);

        // Case 1: stopping via exit_tx drop
        let replay = ReplayTransport::new();
        let mut engine = Engine::new(GatewayTransport::Replay(replay.clone()), event_tx.clone());
        let exit_tx = engine.start();
        drop(exit_tx);
        drop(engine);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            replay.clone_count(),
            1,
            "stopping the engine must release all internal transport handles (no leaked auto_verify task)"
        );

        // Case 2: transport disconnect
        let replay2 = ReplayTransport::new();
        let mut engine2 = Engine::new(GatewayTransport::Replay(replay2.clone()), event_tx);
        let _exit_tx2 = engine2.start();
        let notified = engine2.disconnect_notify.notified();
        replay2.disconnect();
        notified.await;
        drop(engine2);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            replay2.clone_count(),
            1,
            "transport disconnect must release all internal transport handles (no leaked auto_verify task)"
        );
    }

    #[tokio::test]
    async fn detach_removes_sensor_from_previous_dongle_only() {
        use crate::protocol::sensor::{SensorManager, WyzeSensor};
        use crate::transport::virtual_dongle::VirtualDongle;

        let (event_tx, _event_rx) = mpsc::channel(16);
        let dongle_a = VirtualDongle::new("DONGLE_A", "V2.3.9");
        dongle_a.register_extra_delete_responses(1);
        let mut engine_a = Engine::new(dongle_a.transport(), event_tx.clone());
        let exit_a = engine_a.start();
        let dongle_b = VirtualDongle::new("DONGLE_B", "V2.3.9");
        let mut engine_b = Engine::new(dongle_b.transport(), event_tx.clone());
        let exit_b = engine_b.start();

        let engines: EnginesMap = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        {
            let mut map = engines.lock().await;
            map.insert("DONGLE_A".to_string(), engine_a);
            map.insert("DONGLE_B".to_string(), engine_b);
        }

        let manager = Arc::new(Mutex::new(SensorManager::new(
            "/nonexistent/sensors.yaml".to_string(),
            "/nonexistent/state.yaml".to_string(),
        )));
        let mut sensor = WyzeSensor::new(
            "SHARED01".to_string(),
            SensorType::ContactV2,
            "Shared".to_string(),
        );
        sensor.dongle_mac = Some("DONGLE_A".to_string());
        manager
            .lock()
            .unwrap()
            .get_sensors_mut()
            .insert("SHARED01".to_string(), sensor);

        let previous =
            detach_sensor_from_previous_dongle(&engines, &manager, "SHARED01", "DONGLE_B")
                .await;
        assert_eq!(previous.as_deref(), Some("DONGLE_A"));

        // The old dongle must have received a delete for SHARED01...
        let written = dongle_a.replay_transport().get_written();
        let mut slice = written.as_slice();
        let mut deleted = false;
        while let Ok((pkt, n)) = Packet::parse(slice) {
            if !matches!(pkt.payload, PacketPayload::Ack(_))
                && pkt.cmd() == commands::CMD_DELETE_SENSOR
            {
                deleted = matches!(&pkt.payload, PacketPayload::Bytes(b) if b == b"SHARED01");
            }
            slice = &slice[n..];
        }
        assert!(deleted, "DONGLE_A should have received CMD_DELETE_SENSOR for SHARED01");

        // ...and the new dongle must not have received one.
        let written_b = dongle_b.replay_transport().get_written();
        let mut slice = written_b.as_slice();
        while let Ok((pkt, n)) = Packet::parse(slice) {
            assert!(
                pkt.cmd() != commands::CMD_DELETE_SENSOR,
                "DONGLE_B must not receive a delete for a sensor pairing onto it"
            );
            slice = &slice[n..];
        }

        // Re-pairing onto the same dongle, and pairing a brand-new sensor,
        // must be no-ops (nothing to detach from).
        let same =
            detach_sensor_from_previous_dongle(&engines, &manager, "SHARED01", "DONGLE_A")
                .await;
        assert_eq!(same, None);
        let fresh =
            detach_sensor_from_previous_dongle(&engines, &manager, "NEWSENS1", "DONGLE_B")
                .await;
        assert_eq!(fresh, None);

        drop(exit_a);
        drop(exit_b);
    }
}
