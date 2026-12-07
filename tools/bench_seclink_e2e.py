#!/usr/bin/env python3
"""Live bench hardware E2E test for Secured Link (#77, #93, #94).

Exercises wyzesense2mqtt-rs against a real OpenWyzeSense USB gateway and a
LaunchPad bench sensor over RF:
  1. Unconfigured startup -> needs_setup=True, sensor 0xC4 secured=False
  2. First-run Passphrase PBKDF2 setup -> state/network_key (0600) + hot-push
  3. Live RF re-pair (`join`) -> AES-CCM SL_FRAME + 0xC4 flags bit 5 secured=True
  4. Invalid OWS_NETWORK_KEY -> state=invalid_config, no key pushed
  5. Changed OWS_NETWORK_KEY -> state=fingerprint_mismatch, no key pushed until confirm_overwrite

Usage:
  python3 tools/bench_seclink_e2e.py --gw-mac 77A85A36 --sensor-mac 77FED830 --serial /dev/ttyACM0
"""
import argparse
import json
import os
import shutil
import stat
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

import serial


def http_json(base, method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(f"{base}{path}", data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        raw = e.read().decode()
        return e.code, (json.loads(raw) if raw.strip() else {})


def wait_server(base, gw_mac, timeout=20):
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        try:
            code, data = http_json(base, "GET", "/api/roaming")
            st = data.get("status", {})
            last = (code, data)
            if code == 200 and any(g["mac"] == gw_mac and g["online"] for g in st.get("gateways", [])):
                return st
        except Exception as e:
            last = repr(e)
        time.sleep(0.5)
    raise RuntimeError(f"Timed out waiting for wyzesense2mqtt-rs + gateway {gw_mac}; last={last}")


def send_sensor_cmd(serial_port, cmd, wait_s=0.6):
    with serial.Serial(serial_port, 115200, timeout=0.5) as s:
        s.reset_input_buffer()
        s.write(f"\r\n{cmd}\r\n".encode())
        time.sleep(wait_s)
        return s.read(4096).decode("utf-8", "replace")


def start_w2m(w2m_bin, workdir, extra_env=None):
    env = os.environ.copy()
    env.pop("OWS_NETWORK_KEY", None)
    if extra_env:
        env.update(extra_env)
    log_f = open(os.path.join(workdir, "w2m.log"), "ab")
    proc = subprocess.Popen(
        [w2m_bin, "--config", os.path.join(workdir, "config.yaml")],
        cwd=workdir,
        env=env,
        stdout=log_f,
        stderr=subprocess.STDOUT,
    )
    return proc, log_f


def stop_w2m(proc, log_f):
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
    log_f.close()


def find_sensor(dongles_json, mac):
    for d in dongles_json.get("dongles", []):
        for s in d.get("sensors", []):
            if s["mac"] == mac:
                return s
    for s in dongles_json.get("unassociated_sensors", []):
        if s["mac"] == mac:
            return s
    return None


def main():
    p = argparse.ArgumentParser(description="Live bench hardware E2E test for Secured Link")
    p.add_argument("--bin", dest="w2m_bin", default="./target/debug/wyzesense2mqtt-rs")
    p.add_argument("--port", type=int, default=18089)
    p.add_argument("--gw-mac", required=True, help="OpenWyzeSense USB gateway MAC (e.g. 77A85A36)")
    p.add_argument("--sensor-mac", required=True, help="LaunchPad bench sensor MAC (e.g. 77FED830)")
    p.add_argument("--serial", default="/dev/ttyACM0", help="LaunchPad sensor UART console")
    args = p.parse_args()

    w2m_bin = os.path.abspath(args.w2m_bin)
    base = f"http://127.0.0.1:{args.port}"
    gw_mac = args.gw_mac.upper()
    sensor_mac = args.sensor_mac.upper()

    workdir = tempfile.mkdtemp(prefix="w2m_seclink_bench_")
    print(f"[setup] workdir = {workdir}")
    os.makedirs(os.path.join(workdir, "state"), exist_ok=True)
    os.makedirs(os.path.join(workdir, "config"), exist_ok=True)
    with open(os.path.join(workdir, "config.yaml"), "w") as f:
        f.write(f"""usb:
  dongle: "auto"
bridge:
  enabled: false
web:
  enabled: true
  port: {args.port}
mqtt:
  enabled: false
openwyzesense:
  ota:
    enabled: true
    channel: "stable"
    auto_download: false
logging:
  level: "debug"
  no_ansi: true
""")

    proc = None
    log_f = None
    try:
        # ---- Scenario 1: Unconfigured + Unsecured bench sensor ----
        print("\n=== Scenario 1: Unconfigured + Unsecured bench sensor ===")
        proc, log_f = start_w2m(w2m_bin, workdir)
        roam = wait_server(base, gw_mac)
        sec = roam["security"]
        gw = next(g for g in roam["gateways"] if g["mac"] == gw_mac)
        assert sec["state"] == "unconfigured", f"expected unconfigured, got {sec}"
        assert sec["needs_setup"] is True, f"expected needs_setup=True, got {sec}"
        assert gw["net_key_loaded"] is False, f"expected net_key_loaded=False, got {gw}"
        print(f"  OK: state={sec['state']}, needs_setup={sec['needs_setup']}, gw.net_key_loaded={gw['net_key_loaded']}")

        # Ensure bench sensor starts freshly paired in plaintext (no K_net on gateway yet)
        code, _ = http_json(base, "POST", "/api/scan", {"enable": True, "dongle_mac": gw_mac})
        assert code == 200, f"scan enable failed: {code}"
        time.sleep(0.5)
        send_sensor_cmd(args.serial, "leave", 1.0)
        send_sensor_cmd(args.serial, "join", 6.0)
        time.sleep(1.5)
        http_json(base, "POST", "/api/scan", {"enable": False, "dongle_mac": gw_mac})
        time.sleep(1.0)

        http_json(base, "POST", f"/api/firmware/sensors/{sensor_mac}/refresh-info", {})
        time.sleep(0.5)
        send_sensor_cmd(args.serial, "status", 1.5)
        time.sleep(2.0)
        _, dongles = http_json(base, "GET", "/api/dongles")
        s = find_sensor(dongles, sensor_mac)
        assert s is not None and s.get("ows_info") is not None, f"expected ows_info on {sensor_mac}, got {s}"
        assert s["ows_info"]["secured"] is False, f"expected secured=False before key, got {s['ows_info']}"
        print(f"  OK: {sensor_mac} ows_info.secured=False (v={s['ows_info']['version']})")

        # ---- Scenario 2: First-run Passphrase KDF + Hot-apply ----
        print("\n=== Scenario 2: Passphrase KDF setup + Hot-apply ===")
        code, res = http_json(base, "POST", "/api/roaming/network-key", {"passphrase": "bench-e2e-passphrase"})
        assert code == 200 and res.get("ok") is True and res.get("gateways_pushed", 0) >= 1, f"failed: {code} {res}"
        key_file = os.path.join(workdir, "state", "network_key")
        mode = stat.S_IMODE(os.stat(key_file).st_mode)
        assert mode == 0o600, f"expected mode 0600 on state/network_key, got {oct(mode)}"
        _, roam2_raw = http_json(base, "GET", "/api/roaming")
        roam2 = roam2_raw["status"]
        gw2 = next(g for g in roam2["gateways"] if g["mac"] == gw_mac)
        assert roam2["security"]["state"] == "active"
        assert gw2["net_key_loaded"] is True
        print(f"  OK: state=active, fp={res['fingerprint']}, file_mode={oct(mode)}, gw.net_key_loaded=True")

        # ---- Scenario 3: Zero-touch remote Secured Link enrollment (0x2A, NO join/button press!) ----
        print(f"\n=== Scenario 3: Zero-touch remote Secured Link enrollment for {sensor_mac} (0x2A) ===")
        code, eres = http_json(base, "POST", "/api/roaming/enroll-secured", {"mac": sensor_mac})
        assert code == 200 and eres.get("ok") is True and eres.get("staged", 0) == 1, f"enroll failed: {code} {eres}"
        assert sensor_mac in eres.get("enrolling", []), f"expected {sensor_mac} in enrolling: {eres}"
        print(f"  OK: POST /api/roaming/enroll-secured queued & staged 0x2A on {gw_mac}")

        # Trigger ONLY a normal status heartbeat — NO join / button press!
        out = send_sensor_cmd(args.serial, "status", 3.0)
        print(f"  bench status output (zero-touch): {out.strip()!r}")
        secured_ok = False
        for _ in range(12):
            _, dongles = http_json(base, "GET", "/api/dongles")
            s = find_sensor(dongles, sensor_mac)
            if s and s.get("ows_info") and s["ows_info"].get("secured") is True:
                secured_ok = True
                break
            time.sleep(1.0)
        assert secured_ok, f"expected {sensor_mac} ows_info.secured=True after zero-touch 0x2A enrollment, got {s}"
        print(f"  OK: {sensor_mac} transitioned to AES-CCM & reported 0xC4 bit 5 secured=True with ZERO button press!")

        # Re-enrolling an already-secured sensor must be rejected
        code_dup, dup_res = http_json(base, "POST", "/api/roaming/enroll-secured", {"mac": sensor_mac})
        assert code_dup == 400 and "already enrolled" in dup_res.get("error", ""), f"expected 400 already enrolled: {code_dup} {dup_res}"
        print(f"  OK: duplicate enroll rejected cleanly ({dup_res.get('error')})")

        _, fw = http_json(base, "GET", "/api/firmware")
        plan = fw.get("plans", {}).get("sensors", {}).get(sensor_mac)
        if plan:
            warns = plan.get("warnings", [])
            assert not any("Plaintext" in w or "not yet enrolled" in w for w in warns), f"unexpected link warning: {warns}"
            print(f"  OK: OTA plan warnings clean: {warns}")

        stop_w2m(proc, log_f)
        proc = None

        # ---- Scenario 4: Invalid OWS_NETWORK_KEY (warn + no push) ----
        print("\n=== Scenario 4: Invalid OWS_NETWORK_KEY (warn + no push) ===")
        proc, log_f = start_w2m(w2m_bin, workdir, extra_env={"OWS_NETWORK_KEY": "not-valid-hex"})
        roam4 = wait_server(base, gw_mac)
        gw4 = next(g for g in roam4["gateways"] if g["mac"] == gw_mac)
        assert roam4["security"]["state"] == "invalid_config", f"got {roam4['security']}"
        assert gw4["net_key_loaded"] is False, f"invalid key must not push: {gw4}"
        print(f"  OK: state=invalid_config, gw.net_key_loaded=False")
        stop_w2m(proc, log_f)
        proc = None

        # ---- Scenario 5: Changed OWS_NETWORK_KEY fingerprint mismatch (warn + confirm overwrite) ----
        print("\n=== Scenario 5: Changed OWS_NETWORK_KEY fingerprint mismatch (warn + confirm overwrite) ===")
        proc, log_f = start_w2m(w2m_bin, workdir, extra_env={"OWS_NETWORK_KEY": "0123456789abcdef0123456789abcdef"})
        roam5 = wait_server(base, gw_mac)
        gw5 = next(g for g in roam5["gateways"] if g["mac"] == gw_mac)
        assert roam5["security"]["state"] == "fingerprint_mismatch", f"got {roam5['security']}"
        assert roam5["security"]["can_confirm_overwrite"] is True
        assert gw5["net_key_loaded"] is False, f"mismatched key must not push: {gw5}"
        print(f"  OK: state=fingerprint_mismatch, gw.net_key_loaded=False")

        code, res5 = http_json(base, "POST", "/api/roaming/network-key", {"confirm_overwrite": True})
        assert code == 200 and res5.get("ok") is True and res5.get("gateways_pushed", 0) >= 1, f"confirm failed: {code} {res5}"
        _, roam5b_raw = http_json(base, "GET", "/api/roaming")
        roam5b = roam5b_raw["status"]
        gw5b = next(g for g in roam5b["gateways"] if g["mac"] == gw_mac)
        assert roam5b["security"]["state"] == "active"
        assert gw5b["net_key_loaded"] is True
        print(f"  OK: after confirm_overwrite -> state=active, gw.net_key_loaded=True")

        print("\nALL 5 LIVE BENCH E2E SCENARIOS PASSED!")
    except Exception:
        log_path = os.path.join(workdir, "w2m.log")
        if os.path.exists(log_path):
            print("\n--- w2m.log (tail) ---")
            with open(log_path, "r", errors="replace") as lf:
                print(lf.read()[-4000:])
        raise
    finally:
        if proc is not None:
            stop_w2m(proc, log_f)
        shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    main()
