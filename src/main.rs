use std::sync::Mutex;
use wyzesense2mqtt_rs::config::app_config::AppConfig;
use wyzesense2mqtt_rs::config::monitor::AvailabilityMonitor;
use wyzesense2mqtt_rs::engine::Engine;
use wyzesense2mqtt_rs::firmware::Firmware;
use wyzesense2mqtt_rs::gateway::mqtt::{DongleStatus, GatewayCommand, MqttGateway};
use wyzesense2mqtt_rs::local_dongle::{self, DongleSource, LocalDongles};
use wyzesense2mqtt_rs::protocol::sensor::SensorManager;
use wyzesense2mqtt_rs::protocol::telemetry::{DongleEvent, SensorType, TelemetryData};
use wyzesense2mqtt_rs::roaming::{Roaming, RoamingConfig};
use wyzesense2mqtt_rs::transport::hidraw::HidrawTransport;
use wyzesense2mqtt_rs::transport::{AsyncTransport, GatewayTransport};
use wyzesense2mqtt_rs::web::start_web_server;

use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::{Level, error, info, warn};
use tracing_subscriber::fmt;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // 1. Strip CLI arguments dynamically using a helper function
    let mut args: Vec<String> = std::env::args().collect();

    // Intercept help request immediately
    if args.iter().any(|x| x == "--help" || x == "-h" || x == "help") {
        print_help_manual();
        return Ok(());
    }

    // Intercept version request immediately
    if args.iter().any(|x| x == "--version" || x == "-V" || x == "version") {
        println!("Wyze Sense to MQTT Bridge (Rust) v{}", env!("CARGO_PKG_VERSION"));
        return Ok(());
    }

    let config_path = strip_arg_string(&mut args, "--config", "-c");
    let usb_dongle = strip_arg_string(&mut args, "--usb-dongle", "-d");
    let log_level = strip_arg_string(&mut args, "--log-level", "-l");
    let no_ansi = strip_arg_bool(&mut args, "--no-ansi");

    let web_enabled =
        strip_arg_string(&mut args, "--web-enabled", "--web-enabled").and_then(|s| s.parse::<bool>().ok());
    let web_port = strip_arg_string(&mut args, "--web-port", "-p").and_then(|s| s.parse::<u16>().ok());

    let mqtt_enabled =
        strip_arg_string(&mut args, "--mqtt-enabled", "--mqtt-enabled").and_then(|s| s.parse::<bool>().ok());
    let mqtt_host = strip_arg_string(&mut args, "--mqtt-host", "--mqtt-host");
    let mqtt_port = strip_arg_string(&mut args, "--mqtt-port", "--mqtt-port").and_then(|s| s.parse::<u16>().ok());
    let mqtt_username = strip_arg_string(&mut args, "--mqtt-user", "--mqtt-user");
    let mqtt_password = strip_arg_string(&mut args, "--mqtt-password", "--mqtt-password");
    let mqtt_self_topic = strip_arg_string(&mut args, "--mqtt-self-topic", "--mqtt-self-topic");
    let mqtt_hass_topic = strip_arg_string(&mut args, "--mqtt-hass-topic", "--mqtt-hass-topic");

    // 2. Load Application Configuration
    let mut config = AppConfig::load(config_path.as_deref());

    // 3. Apply CLI Precedence Overrides
    if let Some(val) = usb_dongle {
        config.usb.dongle = val;
    }
    if let Some(val) = log_level {
        config.logging.level = val;
    }
    if no_ansi {
        config.logging.no_ansi = true;
    }
    if let Some(val) = web_enabled {
        config.web.enabled = val;
    }
    if let Some(val) = web_port {
        config.web.port = val;
    }
    if let Some(val) = mqtt_enabled {
        config.mqtt.enabled = val;
    }
    if let Some(val) = mqtt_host {
        config.mqtt.host = Some(val);
    }
    if let Some(val) = mqtt_port {
        config.mqtt.port = val;
    }
    if let Some(val) = mqtt_username {
        config.mqtt.username = Some(val);
    }
    if let Some(val) = mqtt_password {
        config.mqtt.password = Some(val);
    }
    if let Some(val) = mqtt_self_topic {
        config.mqtt.self_topic_root = val;
    }
    if let Some(val) = mqtt_hass_topic {
        config.mqtt.hass_topic_root = val;
    }

    // Ensure that if host is overridden, MQTT is enabled
    if config.mqtt.host.is_some() {
        config.mqtt.enabled = true;
    }

    // 4. Initialize Logger Tracing dynamically with the resolved level
    let tracing_level = match config.logging.level.to_lowercase().as_str() {
        "trace" => Level::TRACE,
        "debug" => Level::DEBUG,
        "info" => Level::INFO,
        "warn" => Level::WARN,
        "error" => Level::ERROR,
        _ => Level::INFO,
    };

    // Set up logging: file-based with rotation, or stdout
    // The _guard must be held for the lifetime of the program to ensure logs are flushed.
    let _log_guard: Box<dyn std::any::Any> = if let Some(ref log_file) = config.logging.log_file {
        // Resolve relative paths against the config file's directory,
        // not CWD, so behavior is predictable regardless of launch method.
        let log_path = std::path::PathBuf::from(log_file);
        let log_path = if log_path.is_relative() {
            let config_dir = config_path
                .as_deref()
                .map(|p| std::path::Path::new(p).parent().unwrap_or(std::path::Path::new(".")))
                .unwrap_or(std::path::Path::new("."));
            config_dir.join(&log_path)
        } else {
            log_path
        };

        let log_dir = log_path.parent().unwrap_or(std::path::Path::new("."));
        let log_prefix = log_path.file_stem().and_then(|f| f.to_str()).unwrap_or("wyzesense2mqtt-rs");
        let log_suffix = log_path.extension().and_then(|f| f.to_str()).unwrap_or("log");

        // Create log directory if needed
        if let Err(e) = std::fs::create_dir_all(log_dir) {
            eprintln!("WARNING: Failed to create log directory {:?}: {}", log_dir, e);
        }

        let file_appender = tracing_appender::rolling::RollingFileAppender::builder()
            .rotation(tracing_appender::rolling::Rotation::DAILY)
            .filename_prefix(log_prefix)
            .filename_suffix(log_suffix)
            .build(log_dir)
            .expect("Failed to create log file appender");
        let (non_blocking, guard) = tracing_appender::non_blocking(file_appender);

        let subscriber = fmt::Subscriber::builder()
            .with_max_level(tracing_level)
            .with_ansi(false) // No color codes in files
            .with_writer(non_blocking)
            .finish();
        let _ = tracing::subscriber::set_global_default(subscriber);

        info!(
            "File logging enabled: dir={:?}, prefix={}, suffix={}, rotation=daily, max_files={}",
            log_dir, log_prefix, log_suffix, config.logging.max_log_files
        );

        // Clean up old rotated log files
        cleanup_old_logs(log_dir, log_prefix, log_suffix, config.logging.max_log_files);

        Box::new(guard)
    } else {
        let subscriber =
            fmt::Subscriber::builder().with_max_level(tracing_level).with_ansi(!config.logging.no_ansi).finish();
        let _ = tracing::subscriber::set_global_default(subscriber);
        Box::new(()) // No guard needed for stdout
    };

    info!("===============================================================");
    info!("        wyzesense2mqtt-rs v{} Starting up... ", env!("CARGO_PKG_VERSION"));
    info!("===============================================================");
    info!("Configuration loaded successfully. Log Level set to: {}", config.logging.level);

    // 5. Where local USB dongles come from
    let dongle_setting = config.usb.dongle.to_lowercase();
    let dongle_source = if dongle_setting == "none" {
        None
    } else if dongle_setting == "auto" {
        Some(DongleSource::Auto)
    } else {
        Some(DongleSource::Path(config.usb.dongle.clone()))
    };

    if args.len() > 1 {
        // A subcommand was passed! Run CLI Subcommand Client mode
        // For CLI mode, use the first available dongle path
        let device_paths: Vec<String> = match &dongle_source {
            None => Vec::new(),
            Some(DongleSource::Auto) => {
                wyzesense2mqtt_rs::transport::hidraw::discover_all_dongle_devices().unwrap_or_default()
            }
            Some(DongleSource::Path(p)) => vec![p.clone()],
        };
        let cli_dongle = device_paths.first().cloned().unwrap_or_else(|| "none".to_string());
        if cli_dongle != "none" {
            config.usb.dongle = cli_dongle;
        }
        let cmd = args[1].to_lowercase();
        let daemon_url = format!("http://127.0.0.1:{}", config.web.port);

        info!("CLI Mode: Checking if local daemon is running on {}...", daemon_url);
        let client = reqwest::Client::new();

        let is_daemon_active = match tokio::time::timeout(
            Duration::from_millis(350),
            client.get(&format!("{}/api/dongle", daemon_url)).send(),
        )
        .await
        {
            Ok(Ok(res)) => res.status() == 200,
            _ => false,
        };

        if is_daemon_active {
            info!("Daemon is active! Executing command via REST APIs...");
            return run_cli_via_rest(&client, &daemon_url, &cmd, &args[2..]).await;
        } else {
            info!("Daemon is offline. Executing local direct HID fallback on {}...", config.usb.dongle);
            return run_cli_via_hid(&config.usb.dongle, &cmd, &args[2..]).await;
        }
    }

    // 5. Default Mode: Start the Unified Daemon
    info!("Initializing Wyze Sense to MQTT Bridge (Rust) Daemon mode...");

    match &dongle_source {
        None => info!("  USB Device: DISABLED (bridge-only mode)"),
        Some(DongleSource::Auto) => info!("  USB Device: auto (attached as they are plugged in)"),
        Some(DongleSource::Path(p)) => info!("  USB Device: {} (attached whenever present)", p),
    }
    info!("  Web Console: http://localhost:{}", config.web.port);

    run_daemon(dongle_source, config).await?;
    drop(_log_guard); // writes out the log file
    // Not by returning: that waits for reads from a USB dongle, which may never end.
    std::process::exit(0)
}

async fn run_daemon(
    dongle_source: Option<DongleSource>,
    config: AppConfig,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Setup central events channel (shared across all engines)
    let (event_tx, event_rx) = mpsc::channel::<DongleEvent>(128);

    // Bridge dongle connects/disconnects, published to MQTT by the gateway
    let (dongle_status_tx, dongle_status_rx) = mpsc::channel::<DongleStatus>(32);

    // Setup mpsc channels for MQTT gateway command callbacks
    let (gateway_cmd_tx, mut gateway_cmd_rx) = mpsc::channel::<GatewayCommand>(32);

    // Setup broadcast channel for Web UI SSE (Server-Sent Events)
    let (broadcast_tx, _broadcast_rx) = tokio::sync::broadcast::channel::<()>(16);

    // Central engines registry — keyed by dongle MAC address
    let engines: wyzesense2mqtt_rs::engine::EnginesMap =
        Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new()));

    // Instantiate the SensorManager
    let state_path = "state/state.yaml";
    let config_path = "config/sensors.yaml";
    let sensor_manager = Arc::new(Mutex::new(SensorManager::new(config_path.to_string(), state_path.to_string())));

    // Pre-load ALL sensors from state.yaml — the single source of truth
    {
        let mut mgr = sensor_manager.lock().unwrap();
        match mgr.load_all_from_state() {
            Ok(n) => info!("Loaded {} sensors from state.yaml", n),
            Err(e) => {
                // Going on would overwrite the file with an empty state.
                error!("Cannot use the saved sensor states: {}. Move or correct the file, then start again.", e);
                std::process::exit(1);
            }
        }
    }

    // OpenWyzeSense gateways: detected on connect, configured feature flags
    // applied, and roaming between them. Engines report into it, and it
    // forwards the merged stream (one copy of each report) to `event_tx`.
    let ows = &config.openwyzesense;
    let roaming = Some(Roaming::new(
        RoamingConfig {
            hysteresis_db: ows.roam_hysteresis_db,
            default_flags: ows.defaults.flags(),
            gateway_flags: ows.gateways.keys().map(|mac| (mac.to_ascii_uppercase(), ows.flags_for(mac))).collect(),
            owners_path: Some(std::path::PathBuf::from("state/roaming_owners.yaml")),
            roam_default: ows.defaults.roam,
            roam_gateways: ows
                .gateways
                .iter()
                .filter_map(|(mac, f)| f.roam.map(|r| (mac.to_ascii_uppercase(), r)))
                .collect(),
            config_network_key_raw: ows.network_key.clone(),
            config_network_key_from_env: std::env::var("OWS_NETWORK_KEY").ok().is_some_and(|v| !v.is_empty()),
            state_dir: Some(std::path::PathBuf::from("state")),
            ..RoamingConfig::default()
        },
        Arc::clone(&engines),
        Arc::clone(&sensor_manager),
        broadcast_tx.clone(),
    ));
    let engine_tx = match &roaming {
        Some(r) => {
            let (raw_tx, raw_rx) = mpsc::channel::<DongleEvent>(128);
            r.spawn(raw_rx, event_tx.clone());
            raw_tx
        }
        None => event_tx.clone(),
    };

    // --- Local USB dongles: attached as they appear, detached when unplugged ---
    // Local dongles come and go through a supervisor (unless usb.dongle is none);
    // firmware jobs (USB flashing, relay updates) work either way.
    let local = LocalDongles::new(
        Arc::clone(&engines),
        Arc::clone(&sensor_manager),
        engine_tx.clone(),
        dongle_status_tx.clone(),
        broadcast_tx.clone(),
    )
    .with_roaming(roaming.clone());
    let firmware = {
        let fw = Firmware::new(
            local.clone(),
            Arc::clone(&engines),
            roaming.clone(),
            broadcast_tx.clone(),
            std::path::Path::new("state"),
            config.openwyzesense.firmware_source.clone(),
        )
        .with_ota_config(
            &config.openwyzesense.ota,
            config.openwyzesense.firmware_source.clone(),
            std::path::Path::new("state"),
        )
        .with_bridge_token(config.bridge.auth_token.clone());
        fw.spawn_background();
        Some(fw)
    };
    match dongle_source {
        None => {
            info!("No local USB dongle configured. Running in bridge-only mode.");
            info!("Waiting for remote dongles to connect via WebSocket at /ws/bridge");
        }
        Some(source) => {
            tokio::spawn(local.supervise(source, local_dongle::POLL_INTERVAL, local_dongle::RETRY_AFTER));
        }
    }

    // Start dynamic Availability Monitor in the background
    let (offline_tx, mut offline_rx) = mpsc::channel::<String>(32);
    let monitor = AvailabilityMonitor::new(
        Arc::clone(&sensor_manager),
        Duration::from_secs(30), // Run sweep check every 30 seconds
        offline_tx,
    );
    let (_monitor_shutdown_tx, monitor_shutdown_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        monitor.start(monitor_shutdown_rx).await;
    });

    // Forward offline events from AvailabilityMonitor to the central Event queue
    let event_tx_timeout = event_tx.clone();
    let sensor_manager_timeout = Arc::clone(&sensor_manager);
    tokio::spawn(async move {
        while let Some(mac) = offline_rx.recv().await {
            warn!("AvailabilityMonitor: Sensor {} timed out! Emitting offline telemetry event.", mac);
            let s_type = {
                let manager = sensor_manager_timeout.lock().unwrap();
                manager.get_sensors().get(&mac).map(|s| s.sensor_type).unwrap_or(SensorType::Unknown(0))
            };
            let offline_evt = DongleEvent {
                mac,
                timestamp: std::time::SystemTime::now(),
                sensor_type: s_type,
                event_type: 0x00,
                data: TelemetryData::Offline,
                dongle_mac: None,
                overheard_short: None,
            };
            let _ = event_tx_timeout.send(offline_evt).await;
        }
    });

    // Setup Output Gateways Concurrently

    // Route A: MQTT Broker Gateway (if enabled)
    let mut mqtt_gateway_handle = None;
    if config.mqtt.enabled {
        if let Some(ref host) = config.mqtt.host {
            info!("MQTT Gateway is enabled. Connecting to broker at {}:{}...", host, config.mqtt.port);
            let mut mqtt_options = rumqttc::v5::MqttOptions::new("wyzesensers_daemon", host, config.mqtt.port);
            if let (Some(user), Some(pass)) = (&config.mqtt.username, &config.mqtt.password) {
                mqtt_options.set_credentials(user, pass);
            }

            // Set Last Will and Testament for bridge status with a 10 minute Will Delay
            let status_topic = format!("{}/status", config.mqtt.self_topic_root);

            let last_will_props = rumqttc::v5::mqttbytes::v5::LastWillProperties {
                delay_interval: Some(600), // 10 minutes delay!
                payload_format_indicator: None,
                message_expiry_interval: None,
                content_type: None,
                response_topic: None,
                correlation_data: None,
                user_properties: Vec::new(),
            };

            let last_will = rumqttc::v5::mqttbytes::v5::LastWill::new(
                status_topic,
                "offline",
                rumqttc::v5::mqttbytes::QoS::AtLeastOnce,
                true, // retain
                Some(last_will_props),
            );

            mqtt_options.set_last_will(last_will);

            let gateway = MqttGateway::new(
                mqtt_options,
                event_rx, // Consumes event receiver
                dongle_status_rx,
                gateway_cmd_tx,
                config.mqtt.self_topic_root.clone(),
                Arc::clone(&sensor_manager),
                broadcast_tx.clone(),
                Arc::clone(&engines),
            )
            .with_keypad(&config.keypad);

            // Spawn MQTT bridge in background
            let handle = tokio::spawn(async move {
                if let Err(e) = gateway.run().await {
                    error!("MQTT Gateway encountered an error: {}", e);
                }
            });
            mqtt_gateway_handle = Some(handle);
        }
    } else {
        info!("MQTT Gateway is disabled. Serving Web Control Panel only.");
        // Drain the event receiver task and dispatch events to the sensor manager
        let mut drain_rx = event_rx;
        let sensor_manager_drain = Arc::clone(&sensor_manager);
        let broadcast_tx_drain = broadcast_tx.clone();
        tokio::spawn(async move {
            while let Some(evt) = drain_rx.recv().await {
                info!("STATE EVENT: MAC={}, Data={:?}", evt.mac, evt.data);
                let changed = {
                    let mut manager = sensor_manager_drain.lock().unwrap();
                    manager.dispatch_event(&evt)
                };
                if changed {
                    let _ = broadcast_tx_drain.send(());
                }
            }
        });
    }

    // Spawn gateway callback command listener task (multi-engine aware)
    let engines_cmd = Arc::clone(&engines);
    let sensor_manager_cmd_clone = Arc::clone(&sensor_manager);
    let roaming_cmd = roaming.clone();
    let firmware_cmd = firmware.clone();
    let broadcast_tx_cmd = broadcast_tx.clone();
    tokio::spawn(async move {
        while let Some(cmd) = gateway_cmd_rx.recv().await {
            if let wyzesense2mqtt_rs::gateway::mqtt::GatewayCommand::SensorCmd { ref sensor_mac, ref op, ref payload } =
                cmd
            {
                if let Some(ref fw) = firmware_cmd {
                    let res = match op.as_str() {
                        "ping" => {
                            fw.send_sensor_action(sensor_mac, wyzesense2mqtt_rs::protocol::ows::CMD_PING, &[]).await
                        }
                        "identify" => {
                            let secs: u8 = payload.trim().parse().unwrap_or(5).clamp(1, 30);
                            fw.send_sensor_action(sensor_mac, wyzesense2mqtt_rs::protocol::ows::CMD_IDENTIFY, &[secs])
                                .await
                        }
                        "reboot" => {
                            fw.send_sensor_action(sensor_mac, wyzesense2mqtt_rs::protocol::ows::CMD_REBOOT, &[]).await
                        }
                        "req_info" => fw.request_sensor_info(sensor_mac).await,
                        _ => Err(format!("unsupported sensor cmd '{}'", op)),
                    };
                    if let Err(e) = res {
                        warn!("MQTT sensor cmd '{}' for {} failed: {}", op, sensor_mac, e);
                    }
                } else {
                    warn!("MQTT sensor cmd '{}' for {} ignored: firmware manager disabled", op, sensor_mac);
                }
                continue;
            }
            wyzesense2mqtt_rs::gateway::mqtt::handle_gateway_command(
                cmd,
                &engines_cmd,
                &sensor_manager_cmd_clone,
                &roaming_cmd,
                &broadcast_tx_cmd,
            )
            .await;
        }
    });

    // Periodic sweep: automatically forget offline gateways & prune stale `heard` entries
    // after `openwyzesense.offline_gateway_forget_days` (default 7 days; 0 = disabled).
    let forget_days = config.openwyzesense.offline_gateway_forget_days;
    if forget_days > 0 {
        let max_age_secs = forget_days.saturating_mul(86_400);
        let engines_prune = Arc::clone(&engines);
        let sm_prune = Arc::clone(&sensor_manager);
        let roaming_prune = roaming.clone();
        let bcast_prune = broadcast_tx.clone();
        tokio::spawn(async move {
            // Wait 60s after startup so local/bridge gateways have a chance to reconnect first.
            tokio::time::sleep(Duration::from_secs(60)).await;
            let mut interval = tokio::time::interval(Duration::from_secs(3600));
            loop {
                interval.tick().await;
                let online: std::collections::HashSet<String> =
                    { engines_prune.lock().await.keys().cloned().collect() };
                let now =
                    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs();
                let forgotten = {
                    let mut mgr = sm_prune.lock().unwrap();
                    mgr.prune_stale_offline_gateways(&online, max_age_secs, now)
                };
                if !forgotten.is_empty() {
                    info!(
                        "Auto-forgot {} stale offline gateway(s) older than {}d: {:?}",
                        forgotten.len(),
                        forget_days,
                        forgotten
                    );
                    if let Some(ref r) = roaming_prune {
                        for mac in &forgotten {
                            r.forget_gateway(mac);
                        }
                    }
                    let _ = bcast_prune.send(());
                }
            }
        });
    }

    // Route B: Web REST Control Server (if enabled)
    let serve = async {
        if config.web.enabled {
            start_web_server(
                Arc::clone(&engines),
                Arc::clone(&sensor_manager),
                broadcast_tx.clone(),
                engine_tx.clone(),
                config.web.port,
                config.bridge.auth_token.clone(),
                dongle_status_tx.clone(),
                roaming.clone(),
                firmware.clone(),
                "config/dongles.yaml".to_string(),
            )
            .await?;
        } else {
            info!("Web Panel is disabled. Running in headless daemon mode.");
            if let Some(handle) = mqtt_gateway_handle {
                let _ = handle.await;
            } else {
                warn!("Both Web Panel and MQTT are disabled! Nothing to run. Stopping.");
            }
        }
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    };
    tokio::select! {
        ended = serve => return ended,
        signal = stop_signal() => info!("Received {}. Stopping.", signal),
    }

    // Stopping while a gateway's flash is being written would leave it without firmware.
    if let Some(fw) = firmware.as_ref().filter(|fw| fw.is_writing()) {
        warn!("A gateway is being flashed. Waiting for it to finish; a second signal stops at once.");
        tokio::select! {
            _ = async { while fw.is_writing() { tokio::time::sleep(Duration::from_millis(200)).await; } } => {}
            signal = stop_signal() => warn!("Received {} again. Stopping during the flash.", signal),
        }
    }
    if let Err(e) = sensor_manager.lock().unwrap().save_state_to_disk() {
        error!("Could not save the sensor states: {}", e);
    }
    // The broker publishes our last will ("offline") only if we are not back within
    // 10 minutes, so that a restart does not make every sensor unavailable.
    info!("Stopped.");
    Ok(())
}

/// Waits for SIGTERM or SIGINT (`docker stop`, systemd, Ctrl-C). Without a handler
/// a process that is PID 1 in its container ignores both, and is killed after 10 s.
async fn stop_signal() -> &'static str {
    use tokio::signal::unix::{SignalKind, signal};
    match (signal(SignalKind::terminate()), signal(SignalKind::interrupt())) {
        (Ok(mut term), Ok(mut int)) => tokio::select! {
            _ = term.recv() => "SIGTERM",
            _ = int.recv() => "SIGINT",
        },
        (Err(e), _) | (_, Err(e)) => {
            error!("Cannot listen for stop signals: {}", e);
            std::future::pending().await
        }
    }
}

/// Strips a specific flag-key and its trailing string value from the args list if present.
fn strip_arg_string(args: &mut Vec<String>, flag1: &str, flag2: &str) -> Option<String> {
    if let Some(idx) = args.iter().position(|x| x == flag1 || x == flag2) {
        if idx + 1 < args.len() {
            let val = args[idx + 1].clone();
            args.remove(idx + 1);
            args.remove(idx);
            Some(val)
        } else {
            None
        }
    } else {
        None
    }
}

/// Strips a specific parameter-less boolean flag from the args list if present.
fn strip_arg_bool(args: &mut Vec<String>, flag: &str) -> bool {
    if let Some(idx) = args.iter().position(|x| x == flag) {
        args.remove(idx);
        true
    } else {
        false
    }
}

fn parse_sensor_list_response(body: &serde_json::Value) -> Result<Vec<String>, String> {
    let arr = body["sensors"].as_array().ok_or_else(|| "missing or invalid 'sensors' array in response".to_string())?;
    let mut macs = Vec::with_capacity(arr.len());
    for item in arr {
        if let Some(mac) = item.as_str() {
            macs.push(mac.to_string());
        } else if let Some(mac) = item.get("mac").and_then(|m| m.as_str()) {
            macs.push(mac.to_string());
        } else {
            return Err(format!("unexpected sensor entry in response: {}", item));
        }
    }
    Ok(macs)
}

fn parse_hex_bytes(input: &str) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    for raw_token in input.split(',') {
        let token = raw_token.trim();
        if token.is_empty() {
            continue;
        }
        let hex = token.strip_prefix("0x").or_else(|| token.strip_prefix("0X")).unwrap_or(token);
        let b = u8::from_str_radix(hex, 16).map_err(|e| format!("Invalid hex byte {:?}: {}", token, e))?;
        bytes.push(b);
    }
    if bytes.is_empty() {
        return Err("No hex bytes provided".to_string());
    }
    Ok(bytes)
}

// --- REST CLIENT CLI MODE ---
async fn run_cli_via_rest(
    client: &reqwest::Client,
    base_url: &str,
    cmd: &str,
    args: &[String],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    match cmd {
        "list" => {
            let res = client.get(&format!("{}/api/sensors", base_url)).send().await?;
            let body: serde_json::Value = res.json().await?;
            let sensors = parse_sensor_list_response(&body)?;
            println!("{} sensors paired to bridge:", sensors.len());
            for mac in sensors {
                println!("\tSensor: {}", mac);
            }
        }
        "pair" => {
            println!("Enabling pair scan mode... Trigger reset on your sensor.");
            // Fetch first available dongle MAC from the daemon
            let dongles_res = client.get(&format!("{}/api/dongles", base_url)).send().await?;
            let dongles_body: serde_json::Value = dongles_res.json().await?;
            let dongle_mac = dongles_body["dongles"]
                .as_array()
                .and_then(|a| a.first())
                .and_then(|d| d["mac"].as_str())
                .ok_or("No dongles connected to daemon")?;
            client
                .post(&format!("{}/api/scan", base_url))
                .json(&json!({ "enable": true, "dongle_mac": dongle_mac }))
                .send()
                .await?;
            println!("Scan enabled on dongle {}! Pair via the Web Console dashboard.", dongle_mac);
        }
        "unpair" => {
            if args.is_empty() {
                return Err("Missing sensor MAC address argument".into());
            }
            let mac = &args[0];
            let res = client.delete(&format!("{}/api/sensors/{}", base_url, mac)).send().await?;
            let body: serde_json::Value = res.json().await?;
            println!("Result: {}", body["message"]);
        }
        "chime" => {
            if args.is_empty() {
                return Err("Missing sensor MAC address argument".into());
            }
            let mac = &args[0];
            let res = client.post(&format!("{}/api/chime/{}", base_url, mac)).send().await?;
            let body: serde_json::Value = res.json().await?;
            println!("Result: {}", body["message"]);
        }
        "fix" => {
            println!("Fixing ghost sensors...");
            let res = client.post(&format!("{}/api/fix", base_url)).send().await?;
            let body: serde_json::Value = res.json().await?;
            println!("Purged {} ghost sensors: {:?}", body["purged_count"], body["purged_macs"]);
        }
        "raw" => {
            if args.is_empty() {
                return Err("Missing comma-separated hex bytes string argument".into());
            }
            let bytes = parse_hex_bytes(&args[0])?;
            // Fetch first available dongle MAC from the daemon
            let dongles_res = client.get(&format!("{}/api/dongles", base_url)).send().await?;
            let dongles_body: serde_json::Value = dongles_res.json().await?;
            let dongle_mac = dongles_body["dongles"]
                .as_array()
                .and_then(|a| a.first())
                .and_then(|d| d["mac"].as_str())
                .ok_or("No dongles connected to daemon")?;
            let res = client
                .post(&format!("{}/api/raw", base_url))
                .json(&json!({ "bytes": bytes, "dongle_mac": dongle_mac }))
                .send()
                .await?;
            let body: serde_json::Value = res.json().await?;
            let resp_bytes: Vec<u8> = serde_json::from_value(body["response_bytes"].clone())?;
            let hex_str = resp_bytes.iter().map(|b| format!("{:02X}", b)).collect::<Vec<String>>().join(",");
            println!("Raw response bytes: [{}]", hex_str);
        }
        _ => {
            println!("Unknown command: {}", cmd);
            println!("Available commands: list, pair, unpair <mac>, chime <mac>, fix, raw <hex_bytes>");
        }
    }
    Ok(())
}

// --- OFFLINE DIRECT HID FALLBACK CLI MODE ---
async fn run_cli_via_hid(
    device_path: &str,
    cmd: &str,
    args: &[String],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Special case: RAW command bypasses the Engine loop completely
    if cmd == "raw" {
        if args.is_empty() {
            return Err("Missing comma-separated hex bytes argument".into());
        }
        let raw_bytes = parse_hex_bytes(&args[0])?;
        println!("Opening device {} for raw transmission...", device_path);
        let mut transport = HidrawTransport::open(device_path).await?;
        println!("===> Writing {} bytes...", raw_bytes.len());
        transport.write(&raw_bytes).await?;
        println!("<=== Reading response (waiting up to 1s)...");
        let mut read_buf = [0u8; 1024];
        match tokio::time::timeout(Duration::from_secs(1), transport.read(&mut read_buf)).await {
            Ok(Ok(n)) if n > 0 => {
                let hex_str: String = read_buf[..n].iter().map(|b| format!("{:02X}", b)).collect::<Vec<_>>().join(",");
                println!("Received {} bytes: [{}]", n, hex_str);
            }
            Ok(Ok(_)) => println!("No data returned (0 bytes read)"),
            Ok(Err(e)) => eprintln!("Read error: {}", e),
            Err(_) => println!("Timeout. No response received within 1s."),
        }
        return Ok(());
    }

    // Open transport and run engine command
    let transport = HidrawTransport::open(device_path).await?;
    run_hid_command(GatewayTransport::Hidraw(transport), cmd, args).await
}

async fn run_hid_command(
    transport: GatewayTransport,
    cmd: &str,
    args: &[String],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (event_tx, mut event_rx) = mpsc::channel(32);
    let mut engine = Engine::new(transport, event_tx);
    let _exit_tx = engine.start();

    engine.initialize_handshake().await?;
    let dongle_mac = engine.dongle_mac().unwrap_or("Unknown").to_string();
    let dongle_ver = engine.dongle_version().unwrap_or("Unknown").to_string();
    info!("Dongle unlocked: MAC={}, Version={}", dongle_mac, dongle_ver);

    match cmd {
        "list" => {
            let sensors = engine.get_sensor_list().await?;
            println!("{} sensors paired to bridge:", sensors.len());
            for mac in sensors {
                println!("\tSensor: {}", mac);
            }
        }
        "pair" => {
            println!("Entering pairing mode. Press reset pin on your Wyze sensor...");
            println!("Waiting for sensor scan events (timeout in 30 seconds)...");
            engine.set_scan(true).await?;

            let pair_future = async {
                while let Some(evt) = event_rx.recv().await {
                    if let TelemetryData::Scanned { .. } = evt.data {
                        return Some(evt);
                    }
                }
                None
            };

            match tokio::time::timeout(Duration::from_secs(30), pair_future).await {
                Ok(Some(evt)) => {
                    println!("Found sensor! MAC: {}, Type: {:?}", evt.mac, evt.sensor_type);

                    // Exchange R1 crypto token
                    println!("Exchanging R1 crypto token...");
                    match engine.get_sensor_r1(&evt.mac).await {
                        Ok(r1) => println!("R1 exchange successful ({} bytes)", r1.len()),
                        Err(e) => eprintln!("R1 exchange failed: {}. Continuing...", e),
                    }

                    // Verify and bind sensor
                    println!("Verifying and binding sensor...");
                    match engine.verify_sensor(&evt.mac, evt.sensor_type).await {
                        Ok(_) => println!("SUCCESS! Sensor {} paired and verified!", evt.mac),
                        Err(e) => eprintln!("Failed to verify sensor {}: {}", evt.mac, e),
                    }
                }
                Ok(None) => println!("Event channel closed unexpectedly."),
                Err(_) => println!("Timeout: No sensor scanned within 30 seconds."),
            }

            println!("Disabling scanning mode...");
            let _ = engine.set_scan(false).await;
        }
        "unpair" => {
            if args.is_empty() {
                return Err("Missing MAC address".into());
            }
            let mac = &args[0];
            engine.delete_sensor(mac).await?;
            println!("Successfully deleted sensor {}", mac);
        }
        "chime" => {
            if args.is_empty() {
                return Err("Missing MAC address".into());
            }
            let mac = &args[0];
            engine.play_chime(mac).await?;
            println!("Chime triggered on {}", mac);
        }
        "fix" => {
            println!("Fixing invalid MAC sensors...");
            let sensors = engine.get_sensor_list().await?;
            let mut purged = 0;
            let invalid_ghosts = ["00000000", "\0\0\0\0\0\0\0\0"];
            for mac in sensors {
                let is_invalid = mac.chars().any(|c| !c.is_alphanumeric()) || invalid_ghosts.contains(&mac.as_str());
                if is_invalid {
                    if let Ok(_) = engine.delete_sensor(&mac).await {
                        println!("\tPurged invalid sensor: {}", mac);
                        purged += 1;
                    }
                }
            }
            println!("Ghost purge completed. Purged {} sensors.", purged);
        }
        _ => {
            println!("Unknown subcommand: {}", cmd);
            println!("Available commands: list, pair, unpair <mac>, chime <mac>, fix, raw <hex>");
        }
    }
    Ok(())
}
/// Remove old rotated log files beyond the configured max.
/// tracing-appender names files as `{prefix}.YYYY-MM-DD.{suffix}`, so sorting
/// by name gives chronological order.
fn cleanup_old_logs(log_dir: &std::path::Path, prefix: &str, suffix: &str, max_files: usize) {
    let entries = match std::fs::read_dir(log_dir) {
        Ok(e) => e,
        Err(_) => return,
    };

    let mut log_files: Vec<std::path::PathBuf> = entries
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .and_then(|f| f.to_str())
                .map(|f| f.starts_with(prefix) && f.ends_with(suffix) && f != format!("{}.{}", prefix, suffix).as_str())
                .unwrap_or(false)
        })
        .collect();

    log_files.sort();

    if log_files.len() > max_files {
        let to_remove = log_files.len() - max_files;
        for old_file in &log_files[..to_remove] {
            if let Err(e) = std::fs::remove_file(old_file) {
                warn!("Failed to remove old log file {:?}: {}", old_file, e);
            } else {
                info!("Removed old log file: {:?}", old_file);
            }
        }
    }
}

fn print_help_manual() {
    println!(
        r#"Wyze Sense to MQTT Bridge (Rust): High-Performance Asynchronous USB Gateway Controller

USAGE:
    wyzesense2mqtt-rs [SUBCOMMAND] [OPTIONS]

DAEMON OPTIONS (Default Mode):
    -c, --config <PATH>          Optional path to config.yaml configuration profile
    -d, --usb-dongle <PATH>      Override USB hidraw device path (e.g. /dev/hidraw0)
    --web-enabled <true/false>   Override Web dashboard panel execution
    -p, --web-port <PORT>        Override Web server binding port (defaults to 8080)
    --mqtt-enabled <true/false>  Override background Home Assistant MQTT bridge
    --mqtt-host <HOST>           Override MQTT broker IP/Hostname
    --mqtt-port <PORT>           Override MQTT broker port (defaults to 1883)
    --mqtt-user <USER>           Override MQTT connection username
    --mqtt-password <PASS>       Override MQTT connection password
    --mqtt-self-topic <ROOT>     Override telemetry payload state topic path
    --mqtt-hass-topic <ROOT>     Override Home Assistant Auto-Discovery topic path

SUBCOMMANDS:
    list                         Queries and lists all paired sensor MACs from the dongle
    pair                         Enters pair scan mode to dynamically scanned and bind new sensors
    unpair <MAC>                 Deletes/unpairs a sensor MAC address from the dongle
    chime <MAC>                  Triggers chime alarms on chime-compatible sensors
    fix                          Sweeps paired sensor list and purges invalid/ghost sensors
    raw <HEX_BYTES>              Direct diagnostic raw packet write/read bypass (comma separated)
                                 (e.g. raw AA,55,43,03,04,01,49)
    help, -h, --help             Prints this CLI help manual and exits
    -V, --version                Prints the version number and exits

GLOBAL OPTIONS:
    -l, --log-level <LEVEL>      Set log verbosity (trace, debug, info, warn, error)
    --no-ansi                    Disable colorized ANSI escape codes in stdout/stderr logging

DEBUGGING:
    Run with --log-level trace to capture raw USB wire data.
    Use tools/extract_packets.py to extract packets from trace logs for test replay.
"#
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use wyzesense2mqtt_rs::config::state::PersistedSensorState;
    use wyzesense2mqtt_rs::protocol::sensor::SensorState;
    use wyzesense2mqtt_rs::web::server::SensorsListResponse;

    #[test]
    fn cli_list_deserializes_api_sensors_response() {
        let resp = SensorsListResponse {
            sensors: vec![PersistedSensorState {
                mac: "77BD514D".to_string(),
                sensor_type: "switchv2".to_string(),
                last_seen: 1700000000,
                battery: Some(95),
                battery_raw: Some(98),
                signal: -62,
                die_temperature_c: None,
                event_sequence: Some(3),
                state: SensorState::Contact { is_open: false },
                dongle_mac: Some("GWAAAAAA".to_string()),
                heard: Default::default(),
                ows_info: None,
            }],
        };
        let body = serde_json::to_value(resp).unwrap();
        let macs = parse_sensor_list_response(&body).expect("must deserialize /api/sensors response");
        assert_eq!(macs, vec!["77BD514D".to_string()]);
    }

    #[test]
    fn parse_hex_bytes_handles_prefixes_and_rejects_invalid_input() {
        assert_eq!(parse_hex_bytes("0xAA, 0X55, 43, 04").unwrap(), vec![0xAA, 0x55, 0x43, 0x04]);
        assert!(parse_hex_bytes("AA, ZZ").is_err(), "invalid hex must return Err without panicking");
        assert!(parse_hex_bytes(" , ").is_err(), "empty byte list must return Err");
    }
}
