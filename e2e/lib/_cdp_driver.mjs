#!/usr/bin/env node
import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

const args = process.argv.slice(2);
if (args.length < 1) {
  console.error("Usage: _cdp_driver.mjs <url> [--interactive]");
  process.exit(2);
}

const targetUrl = args[0];
const interactive = args.includes("--interactive");
const profileDir = fs.mkdtempSync(path.join(os.tmpdir(), "au-fuel-cdp-"));

const CAPITAL_CITIES = [
  "Sydney",
  "Melbourne",
  "Brisbane",
  "Perth",
  "Adelaide",
  "Hobart",
  "Darwin",
];
const FUELS = ["U91", "E10", "DL"];

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function launchChromium() {
  const proc = spawn(
    "chromium",
    [
      "--headless",
      "--no-sandbox",
      "--disable-gpu",
      "--disable-software-rasterizer",
      "--remote-debugging-port=0",
      `--user-data-dir=${profileDir}`,
      "--no-first-run",
      "--no-default-browser-check",
      "about:blank",
    ],
    { stdio: ["ignore", "pipe", "pipe"] }
  );

  const port = await new Promise((resolve, reject) => {
    let stderrBuf = "";
    const timer = setTimeout(() => {
      reject(new Error(`Timed out waiting for Chromium DevTools port. stderr=${stderrBuf}`));
    }, 15000);

    proc.stderr.on("data", (chunk) => {
      stderrBuf += chunk.toString("utf8");
      const m = stderrBuf.match(/DevTools listening on ws:\/\/127\.0\.0\.1:(\d+)\//);
      if (m) {
        clearTimeout(timer);
        resolve(Number(m[1]));
      }
    });

    proc.on("exit", (code) => {
      clearTimeout(timer);
      reject(new Error(`Chromium exited early with code ${code}: ${stderrBuf}`));
    });
  });

  return { proc, port };
}

class CdpClient {
  constructor(wsUrl) {
    this.ws = new WebSocket(wsUrl);
    this.nextId = 1;
    this.pending = new Map();
    this.listeners = new Map();
  }

  async connect() {
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("WebSocket connect timeout")), 10000);
      this.ws.addEventListener("open", () => {
        clearTimeout(timer);
        resolve();
      });
      this.ws.addEventListener("error", (err) => {
        clearTimeout(timer);
        reject(new Error(`WebSocket error: ${err.message || err}`));
      });
    });

    this.ws.addEventListener("message", (ev) => {
      const msg = JSON.parse(ev.data.toString());
      if (msg.id !== undefined) {
        const entry = this.pending.get(msg.id);
        if (entry) {
          this.pending.delete(msg.id);
          if (msg.error) {
            entry.reject(new Error(`CDP error ${msg.error.code}: ${msg.error.message}`));
          } else {
            entry.resolve(msg.result || {});
          }
        }
      } else if (msg.method) {
        const cbs = this.listeners.get(msg.method) || [];
        for (const cb of cbs) cb(msg.params || {});
      }
    });
  }

  on(method, cb) {
    if (!this.listeners.has(method)) this.listeners.set(method, []);
    this.listeners.get(method).push(cb);
  }

  send(method, params = {}) {
    const id = this.nextId++;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.ws.send(JSON.stringify({ id, method, params }));
    });
  }

  async evaluate(expression) {
    const res = await this.send("Runtime.evaluate", {
      expression,
      awaitPromise: true,
      returnByValue: true,
    });
    if (res.exceptionDetails) {
      throw new Error(
        `Evaluate exception: ${res.exceptionDetails.text || JSON.stringify(res.exceptionDetails)}`
      );
    }
    return res.result ? res.result.value : undefined;
  }

  close() {
    try {
      this.ws.close();
    } catch {
      // ignore
    }
  }
}

async function run() {
  let proc = null;
  let client = null;
  try {
    const launched = await launchChromium();
    proc = launched.proc;
    const port = launched.port;

    let pageTarget = null;
    for (let i = 0; i < 20; i++) {
      const resp = await fetch(`http://127.0.0.1:${port}/json/list`);
      const targets = await resp.json();
      pageTarget = targets.find((t) => t.type === "page" && t.webSocketDebuggerUrl);
      if (pageTarget) break;
      await sleep(100);
    }
    if (!pageTarget) throw new Error("No Chromium page target found");

    client = new CdpClient(pageTarget.webSocketDebuggerUrl);
    await client.connect();

    const consoleErrors = [];
    const pageErrors = [];
    const failedRequests = [];
    let inflight = 0;

    client.on("Runtime.consoleAPICalled", (params) => {
      if (params.type === "error" || params.type === "assert") {
        const txt = (params.args || [])
          .map((a) => (a.value !== undefined ? String(a.value) : a.description || ""))
          .join(" ");
        consoleErrors.push(txt || params.type);
      }
    });

    client.on("Runtime.exceptionThrown", (params) => {
      const det = params.exceptionDetails || {};
      const desc =
        (det.exception && det.exception.description) || det.text || "Uncaught exception";
      pageErrors.push(desc);
    });

    client.on("Network.requestWillBeSent", () => {
      inflight += 1;
    });
    client.on("Network.loadingFinished", () => {
      inflight = Math.max(0, inflight - 1);
    });
    client.on("Network.loadingFailed", (params) => {
      inflight = Math.max(0, inflight - 1);
      failedRequests.push({
        type: "loadingFailed",
        errorText: params.errorText || "loadingFailed",
        requestId: params.requestId,
      });
    });
    client.on("Network.responseReceived", (params) => {
      const resp = params.response || {};
      if (resp.status >= 400) {
        failedRequests.push({
          type: "httpError",
          status: resp.status,
          url: resp.url,
        });
      }
    });

    await client.send("Runtime.enable");
    await client.send("Page.enable");
    await client.send("Network.enable");

    const loadPromise = new Promise((resolve) => {
      const timer = setTimeout(resolve, 10000);
      client.on("Page.loadEventFired", () => {
        clearTimeout(timer);
        resolve();
      });
    });

    await client.send("Page.navigate", { url: targetUrl });
    await loadPromise;

    // Wait for async fetch/render calls to settle
    for (let i = 0; i < 40; i++) {
      await sleep(75);
      const ready = await client.evaluate(
        "Boolean(document.body && (document.documentElement.dataset.ready === 'true' || document.querySelector('svg, canvas, [data-chart]')))"
      );
      if (inflight === 0 && ready && i >= 3) break;
    }
    await sleep(150);

    const extracted = await client.evaluate(`(() => {
      const hfLinks = Array.from(document.querySelectorAll('a[href]'))
        .map(a => a.href)
        .filter(h => h.includes('huggingface.co/datasets'));

      const citySelect = document.querySelector('#city, select[name="city"], [data-city-select]');
      const fuelSelect = document.querySelector('#fuel, select[name="fuel"], [data-fuel-select]');

      const cityOptions = citySelect
        ? Array.from(citySelect.options).map(o => ({ value: o.value, text: o.textContent.trim() }))
        : Array.from(document.querySelectorAll('[data-city]')).map(el => ({
            value: el.getAttribute('data-city'),
            text: el.textContent.trim()
          }));

      const fuelOptions = fuelSelect
        ? Array.from(fuelSelect.options).map(o => ({ value: o.value, text: o.textContent.trim() }))
        : Array.from(document.querySelectorAll('[data-fuel]')).map(el => ({
            value: el.getAttribute('data-fuel'),
            text: el.textContent.trim()
          }));

      const chartEl = document.querySelector('svg, canvas, [data-chart]');
      return {
        title: document.title,
        hf_links: hfLinks,
        city_options: cityOptions,
        fuel_options: fuelOptions,
        has_chart: Boolean(chartEl),
        dom_html: document.documentElement.outerHTML,
      };
    })()`);

    const matrixChecks = [];
    if (interactive) {
      for (const city of CAPITAL_CITIES) {
        for (const fuel of FUELS) {
          await client.evaluate(`(() => {
            const targetCity = ${JSON.stringify(city)};
            const targetFuel = ${JSON.stringify(fuel)};

            const citySelect = document.querySelector('#city, select[name="city"], [data-city-select]');
            if (citySelect) {
              const opt = Array.from(citySelect.options).find(
                o => o.value.toLowerCase() === targetCity.toLowerCase() ||
                     o.textContent.trim().toLowerCase() === targetCity.toLowerCase()
              );
              if (opt) {
                citySelect.value = opt.value;
                citySelect.dispatchEvent(new Event('change', { bubbles: true }));
              }
            } else {
              const btn = Array.from(document.querySelectorAll('[data-city]')).find(
                el => (el.getAttribute('data-city') || '').toLowerCase() === targetCity.toLowerCase() ||
                      el.textContent.trim().toLowerCase() === targetCity.toLowerCase()
              );
              if (btn) btn.click();
            }

            const fuelSelect = document.querySelector('#fuel, select[name="fuel"], [data-fuel-select]');
            if (fuelSelect) {
              const opt = Array.from(fuelSelect.options).find(
                o => o.value.toUpperCase() === targetFuel.toUpperCase() ||
                     o.textContent.trim().toUpperCase().includes(targetFuel.toUpperCase())
              );
              if (opt) {
                fuelSelect.value = opt.value;
                fuelSelect.dispatchEvent(new Event('change', { bubbles: true }));
              }
            } else {
              const btn = Array.from(document.querySelectorAll('[data-fuel]')).find(
                el => (el.getAttribute('data-fuel') || '').toUpperCase() === targetFuel.toUpperCase() ||
                      el.textContent.trim().toUpperCase().includes(targetFuel.toUpperCase())
              );
              if (btn) btn.click();
            }
          })()`);

          await sleep(10);
          for (let w = 0; w < 200; w++) {
            if (inflight === 0) break;
            await sleep(10);
          }
          await sleep(25);

          const check = await client.evaluate(`(() => {
            const targetCity = ${JSON.stringify(city)};
            const targetFuel = ${JSON.stringify(fuel)};
            const chartEl = document.querySelector('svg, canvas, [data-chart]');
            const summaryEl = document.querySelector('#summary, [data-summary], main');
            return {
              city: targetCity,
              fuel: targetFuel,
              chart_present: Boolean(chartEl && chartEl.innerHTML !== undefined),
              summary_text: summaryEl ? summaryEl.textContent.trim().slice(0, 300) : document.body.textContent.trim().slice(0, 300),
            };
          })()`);
          matrixChecks.push(check);
        }
      }
    }

    const domHtml = extracted.dom_html || "";
    delete extracted.dom_html;
    extracted.matrix_checks = matrixChecks;

    process.stdout.write(
      JSON.stringify({
        console_errors: consoleErrors,
        page_errors: pageErrors,
        failed_requests: failedRequests,
        dom_html: domHtml,
        extracted_data: extracted,
      })
    );
  } finally {
    if (client) client.close();
    if (proc) {
      try {
        proc.kill("SIGKILL");
      } catch {
        // ignore
      }
    }
    try {
      fs.rmSync(profileDir, { recursive: true, force: true });
    } catch {
      // ignore
    }
  }
}

run().catch((err) => {
  console.error(err.stack || err.message || String(err));
  process.exit(1);
});
