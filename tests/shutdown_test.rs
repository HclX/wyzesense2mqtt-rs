//! The daemon binary ends by itself on SIGTERM and SIGINT, with its state saved.

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Daemon(Child, std::path::PathBuf);

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
        let _ = std::fs::remove_dir_all(&self.1);
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn start(tag: &str) -> Daemon {
    let dir = std::env::temp_dir().join(format!("w2m_stop_{}_{}", tag, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("state")).unwrap();
    std::fs::write(
        dir.join("state/state.yaml"),
        "sensors:\n  77BD514D:\n    mac: 77BD514D\n    sensor_type: switch\n    last_seen: 1\n    signal: -60\n",
    )
    .unwrap();
    let port = free_port();
    let child = Command::new(env!("CARGO_BIN_EXE_wyzesense2mqtt-rs"))
        .current_dir(&dir)
        .env("USB_DONGLE", "none")
        .env("WEB_PORT", port.to_string())
        .env("OWS_OTA_ENABLED", "false")
        // Nothing listens there: stopping must not wait for the broker.
        .env("MQTT_HOST", "127.0.0.1")
        .env("MQTT_PORT", free_port().to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let daemon = Daemon(child, dir);
    let deadline = Instant::now() + Duration::from_secs(20);
    while std::net::TcpStream::connect(("127.0.0.1", port)).is_err() {
        assert!(Instant::now() < deadline, "the daemon did not start");
        std::thread::sleep(Duration::from_millis(50));
    }
    daemon
}

fn stops_on(signal: &str) {
    let mut d = start(signal);
    let sent = Instant::now();
    assert!(Command::new("kill").args([&format!("-{}", signal), &d.0.id().to_string()]).status().unwrap().success());
    let status = loop {
        if let Some(s) = d.0.try_wait().unwrap() {
            break s;
        }
        assert!(sent.elapsed() < Duration::from_secs(3), "still running 3 s after SIG{}", signal);
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(status.code(), Some(0), "ended by itself, not by the signal: {:?}", status);
    let state = std::fs::read_to_string(d.1.join("state/state.yaml")).unwrap();
    assert!(state.contains("77BD514D"), "{}", state);
}

#[test]
fn sigterm_stops_the_daemon() {
    stops_on("TERM");
}

#[test]
fn sigint_stops_the_daemon() {
    stops_on("INT");
}
