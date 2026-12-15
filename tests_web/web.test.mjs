import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { computeChartModel } from "../web/chart.js";
import {
  buildHfArtifactLinks,
  formatCpl,
  formatMargin,
  resolveInitialSelection,
  summarizeCityFuel,
} from "../web/app.js";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const REPO_ROOT = path.resolve(__dirname, "..");
const WEB_DIR = path.join(REPO_ROOT, "web");

const CAPITAL_CITIES = [
  { city: "Sydney", slug: "sydney", state: "NSW" },
  { city: "Melbourne", slug: "melbourne", state: "VIC" },
  { city: "Brisbane", slug: "brisbane", state: "QLD" },
  { city: "Perth", slug: "perth", state: "WA" },
  { city: "Adelaide", slug: "adelaide", state: "SA" },
  { city: "Hobart", slug: "hobart", state: "TAS" },
  { city: "Darwin", slug: "darwin", state: "NT" },
];
const FUELS = ["U91", "E10", "DL"];
const RFC3339_SECS_RE = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/;
const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function findChromiumBinary() {
  const candidates = [
    process.env.CHROMIUM_BIN,
    "chromium",
    "chromium-browser",
    "google-chrome",
  ].filter(Boolean);
  for (const bin of candidates) {
    try {
      const resolved = execFileSync("which", [bin], { encoding: "utf8" }).trim();
      if (resolved) return resolved;
    } catch {
      // try next candidate
    }
  }
  throw new Error("No Chromium/Chrome binary found in PATH or CHROMIUM_BIN");
}

function mimeTypeFor(filePath) {
  const ext = path.extname(filePath).toLowerCase();
  if (ext === ".html") return "text/html; charset=utf-8";
  if (ext === ".css") return "text/css; charset=utf-8";
  if (ext === ".js" || ext === ".mjs") return "application/javascript; charset=utf-8";
  if (ext === ".json") return "application/json; charset=utf-8";
  return "application/octet-stream";
}

function startStaticServer(rootDir) {
  const resolvedRoot = path.resolve(rootDir);
  const server = http.createServer((req, res) => {
    const reqUrl = new URL(req.url || "/", "http://127.0.0.1");
    let relPath = decodeURIComponent(reqUrl.pathname).replace(/^\/+/, "");
    if (!relPath) relPath = "index.html";
    const candidate = path.resolve(resolvedRoot, relPath);
    if (candidate !== resolvedRoot && !candidate.startsWith(resolvedRoot + path.sep)) {
      res.writeHead(403, { "Content-Type": "text/plain; charset=utf-8" });
      res.end("Forbidden");
      return;
    }
    if (!fs.existsSync(candidate) || !fs.statSync(candidate).isFile()) {
      res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" });
      res.end("Not Found");
      return;
    }
    const body = fs.readFileSync(candidate);
    res.writeHead(200, {
      "Content-Type": mimeTypeFor(candidate),
      "Content-Length": body.length,
      "Cache-Control": "no-store",
    });
    res.end(body);
  });

  return new Promise((resolve, reject) => {
    server.on("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address();
      resolve({ server, port: addr.port });
    });
  });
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
      const timer = setTimeout(() => reject(new Error("CDP WebSocket connect timeout")), 10000);
      this.ws.addEventListener("open", () => {
        clearTimeout(timer);
        resolve();
      });
      this.ws.addEventListener("error", (err) => {
        clearTimeout(timer);
        reject(new Error(`CDP WebSocket error: ${err.message || err}`));
      });
    });

    this.ws.addEventListener("message", (ev) => {
      const msg = JSON.parse(ev.data.toString());
      if (msg.id !== undefined) {
        const entry = this.pending.get(msg.id);
        if (entry) {
          this.pending.delete(msg.id);
          if (msg.error) {
            entry.reject(new Error(`CDP ${msg.error.code}: ${msg.error.message}`));
          } else {
            entry.resolve(msg.result || {});
          }
        }
      } else if (msg.method) {
        const handlers = this.listeners.get(msg.method) || [];
        for (const fn of handlers) fn(msg.params || {});
      }
    });
  }

  on(method, fn) {
    if (!this.listeners.has(method)) this.listeners.set(method, []);
    this.listeners.get(method).push(fn);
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
      throw new Error(`Evaluate failed: ${res.exceptionDetails.text}`);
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

async function launchChromium(profileDir) {
  const bin = findChromiumBinary();
  const proc = spawn(
    bin,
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
      reject(new Error(`Chromium DevTools timeout: ${stderrBuf}`));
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
      reject(new Error(`Chromium exited early (${code}): ${stderrBuf}`));
    });
  });

  return { proc, port };
}

async function runBrowserSession(url, callback) {
  const profileDir = fs.mkdtempSync(path.join(os.tmpdir(), "au-fuel-web-test-"));
  let proc = null;
  let client = null;
  try {
    const launched = await launchChromium(profileDir);
    proc = launched.proc;

    let pageTarget = null;
    for (let i = 0; i < 20; i++) {
      const resp = await fetch(`http://127.0.0.1:${launched.port}/json/list`);
      const targets = await resp.json();
      pageTarget = targets.find((t) => t.type === "page" && t.webSocketDebuggerUrl);
      if (pageTarget) break;
      await sleep(100);
    }
    assert.ok(pageTarget, "Expected Chromium page target");

    client = new CdpClient(pageTarget.webSocketDebuggerUrl);
    await client.connect();

    const consoleErrors = [];
    const pageErrors = [];
    const failedRequests = [];
    let inflight = 0;

    client.on("Runtime.consoleAPICalled", (params) => {
      if (params.type === "error" || params.type === "assert") {
        const msg = (params.args || [])
          .map((a) => (a.value !== undefined ? String(a.value) : a.description || ""))
          .join(" ");
        consoleErrors.push(msg || params.type);
      }
    });
    client.on("Runtime.exceptionThrown", (params) => {
      const det = params.exceptionDetails || {};
      pageErrors.push((det.exception && det.exception.description) || det.text || "Uncaught error");
    });
    client.on("Network.requestWillBeSent", () => {
      inflight += 1;
    });
    client.on("Network.loadingFinished", () => {
      inflight = Math.max(0, inflight - 1);
    });
    client.on("Network.loadingFailed", (params) => {
      inflight = Math.max(0, inflight - 1);
      failedRequests.push({ type: "loadingFailed", errorText: params.errorText });
    });
    client.on("Network.responseReceived", (params) => {
      if (params.response && params.response.status >= 400) {
        failedRequests.push({
          type: "httpError",
          status: params.response.status,
          url: params.response.url,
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

    await client.send("Page.navigate", { url });
    await loadPromise;

    for (let i = 0; i < 60; i++) {
      await sleep(50);
      const ready = await client.evaluate("document.documentElement.dataset.ready === 'true'");
      if (ready && inflight === 0) break;
    }

    const waitIdle = async () => {
      await sleep(10);
      for (let i = 0; i < 100; i++) {
        if (inflight === 0) break;
        await sleep(10);
      }
      await sleep(20);
    };

    await callback({ client, consoleErrors, pageErrors, failedRequests, waitIdle });
  } finally {
    if (client) client.close();
    if (proc) {
      try {
        proc.kill("SIGKILL");
      } catch {
        // ignore
      }
    }
    fs.rmSync(profileDir, { recursive: true, force: true });
  }
}

describe("Suite 1: Rollup & status JSON fixture contracts", () => {
  test("rollups/index.json, cities/*.json, and daily.json satisfy src/model.rs contracts", () => {
    const indexPath = path.join(WEB_DIR, "rollups", "index.json");
    const dailyPath = path.join(WEB_DIR, "rollups", "daily.json");
    const index = JSON.parse(fs.readFileSync(indexPath, "utf8"));
    const daily = JSON.parse(fs.readFileSync(dailyPath, "utf8"));

    assert.match(index.generated_at_utc, RFC3339_SECS_RE);
    assert.match(index.dataset_url, /^https:\/\/huggingface\.co\/datasets\//);
    assert.deepEqual(index.fuels, FUELS);
    assert.equal(index.cities.length, 7);

    let totalRows = 0;
    for (const expectedCity of CAPITAL_CITIES) {
      const entry = index.cities.find((c) => c.city === expectedCity.city);
      assert.ok(entry, `Missing city ${expectedCity.city} in index.json`);
      assert.equal(entry.slug, expectedCity.slug);
      assert.equal(entry.state, expectedCity.state);
      assert.equal(entry.file, `cities/${expectedCity.slug}.json`);
      assert.match(entry.latest_date, DATE_RE);
      assert.ok(entry.days_count >= 14);

      const cityPath = path.join(WEB_DIR, "rollups", entry.file);
      assert.ok(fs.existsSync(cityPath), `Missing ${cityPath}`);
      const cityJson = JSON.parse(fs.readFileSync(cityPath, "utf8"));
      assert.equal(cityJson.city, expectedCity.city);
      assert.equal(cityJson.slug, expectedCity.slug);
      assert.equal(cityJson.state, expectedCity.state);
      assert.match(cityJson.generated_at_utc, RFC3339_SECS_RE);
      assert.equal(cityJson.days.length, entry.days_count * 3);
      totalRows += cityJson.days.length;

      for (const row of cityJson.days) {
        assert.match(row.date, DATE_RE);
        assert.ok(FUELS.includes(row.fuel_type));
        assert.ok(row.min_cpl <= row.median_cpl && row.median_cpl <= row.max_cpl);
        assert.ok(Number.isInteger(row.station_count) && row.station_count > 0);
        assert.ok(Object.hasOwn(row, "tgp_cpl"), "tgp_cpl key must exist explicitly");
        assert.ok(Object.hasOwn(row, "margin_median_cpl"), "margin_median_cpl key must exist explicitly");

        if (row.fuel_type === "E10") {
          assert.equal(row.tgp_cpl, null);
          assert.equal(row.margin_median_cpl, null);
        } else if (row.tgp_cpl !== null) {
          assert.equal(typeof row.tgp_cpl, "number");
          assert.equal(typeof row.margin_median_cpl, "number");
          assert.ok(Math.abs(row.margin_median_cpl - (row.median_cpl - row.tgp_cpl)) <= 0.05);
        } else {
          assert.equal(row.margin_median_cpl, null);
        }
      }
    }

    assert.match(daily.generated_at_utc, RFC3339_SECS_RE);
    assert.equal(daily.series.length, totalRows);
  });

  test("web/status.json satisfies RunStatus contract", () => {
    const status = JSON.parse(fs.readFileSync(path.join(WEB_DIR, "status.json"), "utf8"));
    assert.match(status.generated_at_utc, RFC3339_SECS_RE);
    assert.equal(status.overall_status, "ok");

    const requiredAdapters = ["NSW", "TAS", "VIC", "QLD", "WA", "SA", "NT", "TGP"];
    for (const key of requiredAdapters) {
      const a = status.adapters[key];
      assert.ok(a, `Missing adapter ${key}`);
      assert.equal(a.state, key);
      assert.equal(a.status, "ok");
      assert.equal(typeof a.station_count, "number");
      assert.equal(typeof a.price_count, "number");
      assert.equal(typeof a.changed_events, "number");
      assert.equal(a.consecutive_failures, 0);
      assert.match(a.last_success_utc, RFC3339_SECS_RE);
      assert.equal(a.last_error, null);
    }
  });
});

describe("Suite 2: Pure ES6 unit tests (chart.js & app.js)", () => {
  test("computeChartModel splits weekend null TGP gaps cleanly", () => {
    const sydney = JSON.parse(
      fs.readFileSync(path.join(WEB_DIR, "rollups", "cities", "sydney.json"), "utf8")
    );
    const model = computeChartModel(sydney.days, "U91");
    assert.equal(model.empty, false);
    assert.equal(model.points.length, 14);
    assert.ok(model.tgpSegments.length >= 2, "Expected weekend TGP gaps to split segments");
    assert.ok(!model.medianPath.includes("NaN"));
    assert.ok(!model.bandPolygon.includes("NaN"));
  });

  test("computeChartModel handles E10 all-null TGP without segments or NaN", () => {
    const sydney = JSON.parse(
      fs.readFileSync(path.join(WEB_DIR, "rollups", "cities", "sydney.json"), "utf8")
    );
    const model = computeChartModel(sydney.days, "E10");
    assert.equal(model.empty, false);
    assert.equal(model.points.length, 14);
    assert.equal(model.tgpSegments.length, 0);
    assert.ok(!model.medianPath.includes("NaN"));
  });

  test("computeChartModel handles single-day and empty series safely", () => {
    const oneDay = computeChartModel(
      [
        {
          date: "2026-12-15",
          fuel_type: "DL",
          median_cpl: 199.5,
          min_cpl: 189.9,
          max_cpl: 212.9,
          station_count: 50,
          tgp_cpl: 187.2,
          margin_median_cpl: 12.3,
        },
      ],
      "DL"
    );
    assert.equal(oneDay.empty, false);
    assert.equal(oneDay.points.length, 1);
    assert.ok(Number.isFinite(oneDay.points[0].x));
    assert.ok(Number.isFinite(oneDay.points[0].yMed));
    assert.ok(oneDay.singleDayBand && Number.isFinite(oneDay.singleDayBand.x));

    const empty = computeChartModel([], "U91");
    assert.equal(empty.empty, true);
    assert.equal(empty.points.length, 0);
  });

  test("app.js formatting, HF links, selection, and summary helpers", () => {
    assert.equal(formatCpl(195.44), "195.4 cpl");
    assert.equal(formatCpl(null), "N/A");
    assert.equal(formatMargin(6.7), "+6.7 cpl");
    assert.equal(formatMargin(-1.2), "-1.2 cpl");
    assert.equal(formatMargin(null), "N/A");

    const links = buildHfArtifactLinks("https://huggingface.co/datasets/org/repo/");
    assert.equal(links.root, "https://huggingface.co/datasets/org/repo");
    assert.equal(links.stations, "https://huggingface.co/datasets/org/repo/blob/main/stations.parquet");
    assert.equal(links.priceEvents, "https://huggingface.co/datasets/org/repo/tree/main/price_events");
    assert.equal(links.tgpDaily, "https://huggingface.co/datasets/org/repo/blob/main/tgp_daily.parquet");
    assert.equal(links.latestState, "https://huggingface.co/datasets/org/repo/blob/main/latest_state.parquet");

    const sel = resolveInitialSelection(CAPITAL_CITIES, FUELS, "?city=perth&fuel=dl");
    assert.deepEqual(sel, { citySlug: "perth", fuel: "DL" });

    const sydney = JSON.parse(
      fs.readFileSync(path.join(WEB_DIR, "rollups", "cities", "sydney.json"), "utf8")
    );
    const sum = summarizeCityFuel(sydney, "U91");
    assert.ok(sum && sum.latest.date === "2026-12-15");
    assert.equal(sum.rowsDesc.length, 14);
  });
});

describe("Suite 3: Local HTTP server + Headless Chromium CDP E2E", () => {
  test("renders dashboard with 0 errors, HF links, status table, deep-link, and 7x3 interactive switching", async () => {
    const { server, port } = await startStaticServer(WEB_DIR);
    try {
      await runBrowserSession(`http://127.0.0.1:${port}/`, async ({
        client,
        consoleErrors,
        pageErrors,
        failedRequests,
        waitIdle,
      }) => {
        const initial = await client.evaluate(`(() => {
          const links = Array.from(document.querySelectorAll('#hf-links a')).map(a => a.href);
          const banner = document.getElementById('status-banner')?.textContent || '';
          const adapterRows = document.querySelectorAll('#adapter-tbody tr').length;
          return {
            ready: document.documentElement.dataset.ready,
            links,
            banner,
            adapterRows,
          };
        })()`);

        assert.equal(initial.ready, "true");
        assert.ok(initial.links.some((h) => h.includes("huggingface.co/datasets/")));
        assert.ok(initial.links.some((h) => h.endsWith("/stations.parquet")));
        assert.ok(initial.links.some((h) => h.endsWith("/price_events")));
        assert.ok(initial.links.some((h) => h.endsWith("/tgp_daily.parquet")));
        assert.ok(initial.links.some((h) => h.endsWith("/latest_state.parquet")));
        assert.match(initial.banner, /Overall:\s*OK/i);
        assert.equal(initial.adapterRows, 8);

        // Switch through all 7 capital cities x 3 fuels
        for (const cap of CAPITAL_CITIES) {
          for (const fuel of FUELS) {
            await client.evaluate(`(() => {
              const cityEl = document.getElementById('city');
              const fuelEl = document.getElementById('fuel');
              cityEl.value = ${JSON.stringify(cap.slug)};
              cityEl.dispatchEvent(new Event('change', { bubbles: true }));
              fuelEl.value = ${JSON.stringify(fuel)};
              fuelEl.dispatchEvent(new Event('change', { bubbles: true }));
            })()`);
            await waitIdle();

            const view = await client.evaluate(`(() => {
              const svg = document.getElementById('chart');
              const svgHtml = svg ? svg.innerHTML : '';
              const summaryText = document.getElementById('summary')?.textContent || '';
              const tgpText = document.getElementById('kpi-tgp')?.textContent || '';
              const tableRows = document.querySelectorAll('#daily-tbody tr').length;
              return { svgHtml, summaryText, tgpText, tableRows };
            })()`);

            assert.ok(view.svgHtml.includes("<circle"), `Missing SVG markers for ${cap.city} ${fuel}`);
            assert.ok(!view.svgHtml.includes("NaN"), `NaN in SVG for ${cap.city} ${fuel}`);
            assert.ok(view.summaryText.includes(cap.city), `Missing ${cap.city} in #summary`);
            assert.ok(view.summaryText.includes(fuel), `Missing ${fuel} in #summary`);
            assert.equal(view.tableRows, 14, `Expected 14 rows for ${cap.city} ${fuel}`);
            if (fuel === "E10") {
              assert.equal(view.tgpText, "N/A");
            }
          }
        }

        assert.deepEqual(consoleErrors, [], `Console errors: ${consoleErrors.join("; ")}`);
        assert.deepEqual(pageErrors, [], `Page errors: ${pageErrors.join("; ")}`);
        assert.deepEqual(failedRequests, [], `Failed requests: ${JSON.stringify(failedRequests)}`);
      });

      // Query-parameter deep link check
      await runBrowserSession(`http://127.0.0.1:${port}/?city=perth&fuel=DL`, async ({
        client,
        consoleErrors,
        pageErrors,
        failedRequests,
      }) => {
        const state = await client.evaluate(`(() => ({
          city: document.getElementById('city')?.value,
          fuel: document.getElementById('fuel')?.value,
          selText: document.getElementById('kpi-selection')?.textContent,
        }))()`);

        assert.equal(state.city, "perth");
        assert.equal(state.fuel, "DL");
        assert.ok(state.selText.includes("Perth") && state.selText.includes("DL"));
        assert.deepEqual(consoleErrors, []);
        assert.deepEqual(pageErrors, []);
        assert.deepEqual(failedRequests, []);
      });
    } finally {
      await new Promise((resolve) => server.close(resolve));
    }
  });
});
