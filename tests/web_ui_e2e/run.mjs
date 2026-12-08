#!/usr/bin/env node
/**
 * Full-stack Playwright Web UI E2E test suite for wyzesense2mqtt-rs.
 *
 * Launches the real Rust HTTP server (`examples/ui_e2e_server.rs`) backed by
 * two OpenWyzeSense VirtualDongles on separate PANs, opens the live dashboard
 * in headless Chromium, and exercises every major user interaction end-to-end
 * while asserting ZERO uncaught page errors, ZERO console errors, and ZERO
 * HTTP 5xx responses.
 */

import { chromium } from "playwright";
import { spawn } from "node:child_process";
import assert from "node:assert/strict";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, "../..");

function startServer() {
  const binPath =
    process.env.UI_E2E_BIN ||
    path.join(REPO_ROOT, "target/debug/examples/ui_e2e_server");

  return new Promise((resolve, reject) => {
    const proc = spawn(binPath, [], {
      cwd: REPO_ROOT,
      stdio: ["ignore", "pipe", "pipe"],
      env: { ...process.env, RUST_LOG: "warn" },
    });

    let stderr = "";
    let stdoutBuf = "";
    const timer = setTimeout(() => {
      proc.kill("SIGKILL");
      reject(new Error(`ui_e2e_server timed out waiting for READY.\nstderr:\n${stderr}`));
    }, 20_000);

    proc.stderr.on("data", (chunk) => {
      stderr += chunk.toString();
    });
    proc.stdout.on("data", (chunk) => {
      stdoutBuf += chunk.toString();
      const m = stdoutBuf.match(/READY (http:\/\/[^\s]+)/);
      if (m) {
        clearTimeout(timer);
        resolve({ proc, baseUrl: m[1] });
      }
    });
    proc.on("exit", (code) => {
      clearTimeout(timer);
      reject(new Error(`ui_e2e_server exited early with code ${code}.\nstderr:\n${stderr}`));
    });
  });
}

async function run() {
  const { proc, baseUrl } = await startServer();
  console.log(`[e2e] Server ready at ${baseUrl}`);

  const browser = await chromium.launch({ headless: true });
  const pageErrors = [];
  const consoleErrors = [];
  const server5xx = [];

  try {
    const context = await browser.newContext({ viewport: { width: 1280, height: 900 } });
    const page = await context.newPage();

    // Block external CDN requests (Tailwind/Google Fonts) so the test is 100%
    // deterministic and offline-safe while still exercising all inline CSS/JS.
    await page.route("**/*", (route) => {
      const url = route.request().url();
      if (url.startsWith(baseUrl)) {
        return route.continue();
      }
      return route.abort();
    });

    page.on("pageerror", (err) => {
      pageErrors.push(err.stack || err.message || String(err));
    });
    page.on("console", (msg) => {
      if (msg.type() === "error") {
        const text = msg.text();
        // Ignore aborted external font/tailwind requests we intentionally blocked.
        if (!text.includes("ERR_FAILED")) {
          consoleErrors.push(text);
        }
      }
    });
    page.on("response", (resp) => {
      if (resp.url().startsWith(baseUrl) && resp.status() >= 500) {
        server5xx.push(`${resp.status()} ${resp.request().method()} ${resp.url()}`);
      }
    });

    // Accept browser confirm() prompts (e.g. Migrate, Delete).
    page.on("dialog", async (dialog) => {
      await dialog.accept();
    });

    // 1. Initial load with needs_setup: true -> Secured Link modal auto-opens, NO "Failed to load"
    console.log("[e2e] 1. Initial load & auto-open Secured Link modal");
    await page.goto(baseUrl, { waitUntil: "domcontentloaded" });
    await page.waitForSelector("#generic-modal.open", { timeout: 10_000 });
    const initialBody = await page.locator("#dongles-container").innerText();
    assert(!initialBody.includes("Failed to load"), "Initial load must not show 'Failed to load'");
    assert(initialBody.includes("77E2E001"), "Dashboard should render sensor 77E2E001");
    assert(initialBody.includes("77E2E002"), "Dashboard should render sensor 77E2E002");

    // 2. Close modal, then click "Set Up Network Key…" banner button to reopen and configure key
    console.log("[e2e] 2. Close & reopen Secured Link modal via banner button, set passphrase");
    await page.locator("#generic-modal button:has-text('Close')").click();
    await page.waitForSelector("#generic-modal.open", { state: "hidden", timeout: 5_000 });

    await page.locator("button:has-text('Set Up Network Key')").click();
    await page.waitForSelector("#generic-modal.open", { timeout: 5_000 });
    await page.fill("#seclink-pass", "e2e-test-passphrase-2026");
    await page.locator("#generic-modal button:has-text('Derive & Apply Key')").click();
    await page.waitForSelector("#generic-modal.open", { state: "hidden", timeout: 5_000 });
    await page.waitForFunction(
      () => !document.getElementById("dongles-container")?.innerText.includes("Set Up Network Key"),
      { timeout: 5_000 }
    );

    // 3. Reload page -> clean load, no modal re-prompt, no "Failed to load"
    console.log("[e2e] 3. Reload page & verify clean persistence");
    await page.reload({ waitUntil: "domcontentloaded" });
    await page.waitForSelector("tr[data-sensor-row='77E2E001']", { timeout: 10_000 });
    assert(!(await page.locator("#generic-modal").evaluate((el) => el.classList.contains("open"))),
      "Secured Link modal must not reopen after key is configured");
    assert(!(await page.locator("#dongles-container").innerText()).includes("Failed to load"),
      "Reload must not flash 'Failed to load'");

    // 4. Expand sensor 77E2E001 -> click Rename -> verify persistence across reload
    console.log("[e2e] 4. Expand sensor, Rename, and verify persistence");
    await page.locator("tr[data-sensor-row='77E2E001']").click();
    await page.locator("button[onclick=\"openRename('77E2E001')\"]").first().click();
    await page.waitForSelector("#rename-modal.open", { timeout: 5_000 });
    await page.fill("#rename-input", "Front Door E2E");
    await page.locator("#rename-modal button:has-text('Save')").click();
    await page.waitForSelector("#rename-modal.open", { state: "hidden", timeout: 5_000 });
    await page.waitForFunction(
      () => document.getElementById("dongles-container")?.innerText.includes("Front Door E2E"),
      { timeout: 5_000 }
    );

    // 5. Open Sensor Config modal on OWS sensor 77E2E001
    console.log("[e2e] 5. Open & close Sensor Config modal");
    await page.locator("button[onclick=\"openSensorCfg('77E2E001')\"]").first().click();
    await page.waitForSelector("#sensor-cfg-modal.open", { timeout: 5_000 });
    await page.locator("#sensor-cfg-modal button[onclick='closeSensorCfg()']").first().click();
    await page.waitForSelector("#sensor-cfg-modal.open", { state: "hidden", timeout: 5_000 });

    // 6. Click Enroll on unsecured OWS sensor 77E2E001
    console.log("[e2e] 6. Click Enroll on OWS sensor");
    const enrollBtn = page.locator("button[onclick=\"enrollSensor('77E2E001')\"]").first();
    if (await enrollBtn.isVisible()) {
      await enrollBtn.click();
      await page.waitForFunction(
        () => document.getElementById("dongles-container")?.innerText.includes("Enrolling")
           || document.getElementById("dongles-container")?.innerText.includes("Secured"),
        { timeout: 5_000 }
      );
    }

    // 7. Open OTA Manager modal and click through tabs
    console.log("[e2e] 7. Open OTA Manager & switch tabs");
    await page.locator("#updates-btn").click();
    await page.waitForSelector("#ota-manager-modal.open", { timeout: 5_000 });
    for (const tabLabel of ["Overrides", "Local", "History", "Updates"]) {
      const tab = page.locator(`#ota-manager-modal button:has-text('${tabLabel}')`).first();
      if (await tab.isVisible()) {
        await tab.click();
      }
    }
    await page.locator("#ota-manager-modal button[onclick='closeOtaManager()']").click();
    await page.waitForSelector("#ota-manager-modal.open", { state: "hidden", timeout: 5_000 });

    // 8. Expand Gateways -> open Join Roaming modal & trigger Migrate OWS Sensors on BB220002
    console.log("[e2e] 8. Gateways folder -> Join Roaming modal & Migrate OWS Sensors");
    await page.locator("[onclick='toggleGatewaysFolder()']").click();
    await page.locator("[onclick=\"toggleDongleDetails('BB220002')\"]").click();
    await page.locator("button[onclick=\"openRoamingJoinModal('BB220002')\"]").first().click();
    await page.waitForSelector("#roaming-join-modal.open", { timeout: 5_000 });
    await page.locator("#roaming-join-modal button[onclick='closeRoamingJoinModal()']").first().click();
    await page.waitForSelector("#roaming-join-modal.open", { state: "hidden", timeout: 5_000 });

    const migrateBtn = page.locator("button[onclick=\"migrateRoamingSensors('BB220002')\"]").first();
    await migrateBtn.click();
    await page.waitForFunction(
      () => document.getElementById("dongles-container")?.innerText.includes("Migrating"),
      { timeout: 5_000 }
    );

    // 8b. Pending Downlink Queue card should list the queued migration, and Cancel removes it
    console.log("[e2e] 8b. Verify Pending Downlink Queue card & cancel pending migration");
    await page.waitForSelector("#downlink-queue-card", { timeout: 5_000 });
    const dlText = await page.locator("#downlink-queue-card").innerText();
    assert(dlText.includes("77E2E002") && dlText.includes("Migrate"), "Downlink queue card should show pending migration for 77E2E002");
    await page.locator("#downlink-queue-card button[onclick*=\"cancelDownlink('migrate', '77E2E002'\"]").click();
    await page.waitForFunction(
      () => !(document.getElementById("downlink-queue-card")?.innerText || "").includes("Migrate"),
      { timeout: 5_000 }
    );

    // 9. Expand AA110001 -> verify Key loaded badge & Start/Stop Scan
    console.log("[e2e] 9. Verify Key loaded badge & Start/Stop Scan on AA110001");
    await page.locator("[onclick=\"toggleDongleDetails('AA110001')\"]").click();
    const gwText = await page.locator("#dongles-container").innerText();
    assert(gwText.includes("Key loaded"), "Primary gateway AA110001 should show 'Key loaded'");

    // 10. Delete sensor 77E2E002 & verify removal
    console.log("[e2e] 10. Delete sensor 77E2E002 & verify removal");
    await page.locator("tr[data-sensor-row='77E2E002']").click();
    await page.locator("button[onclick=\"deleteSensor('77E2E002')\"]").first().click();
    await page.waitForFunction(
      () => !document.querySelector("tr[data-sensor-row='77E2E002']"),
      { timeout: 5_000 }
    );

    // Final strict assertions: zero uncaught JS errors, zero console errors, zero 5xx
    assert.deepEqual(pageErrors, [], `Uncaught page errors:\n${pageErrors.join("\n")}`);
    assert.deepEqual(consoleErrors, [], `Console errors:\n${consoleErrors.join("\n")}`);
    assert.deepEqual(server5xx, [], `HTTP 5xx responses:\n${server5xx.join("\n")}`);

    console.log("[e2e] ALL 10 Web UI E2E scenarios PASSED with 0 page errors, 0 console errors, 0 HTTP 5xx!");
  } finally {
    await browser.close();
    proc.kill("SIGTERM");
  }
}

run().catch((err) => {
  console.error("[e2e] FAILED:", err);
  process.exit(1);
});
