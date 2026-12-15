import { renderFuelChart } from "./chart.js";

const DEFAULT_DATASET_URL = "https://huggingface.co/datasets/au-fuel-archive/au-fuel-prices";
const ADAPTER_ORDER = ["NSW", "TAS", "VIC", "QLD", "WA", "SA", "NT", "TGP"];

export function formatCpl(val) {
  if (val === null || val === undefined || !Number.isFinite(val)) {
    return "N/A";
  }
  return `${val.toFixed(1)} cpl`;
}

export function formatMargin(val) {
  if (val === null || val === undefined || !Number.isFinite(val)) {
    return "N/A";
  }
  const prefix = val >= 0 ? "+" : "";
  return `${prefix}${val.toFixed(1)} cpl`;
}

export function buildHfArtifactLinks(datasetUrl) {
  const raw = typeof datasetUrl === "string" && datasetUrl.trim() ? datasetUrl.trim() : DEFAULT_DATASET_URL;
  const root = raw.replace(/\/+$/, "");
  return {
    root,
    stations: `${root}/blob/main/stations.parquet`,
    priceEvents: `${root}/tree/main/price_events`,
    tgpDaily: `${root}/blob/main/tgp_daily.parquet`,
    latestState: `${root}/blob/main/latest_state.parquet`,
  };
}

export function resolveInitialSelection(cities, fuels, searchString = "") {
  const params = new URLSearchParams(searchString);
  const reqCity = (params.get("city") || "").trim().toLowerCase();
  const reqFuel = (params.get("fuel") || "").trim().toUpperCase();

  const cityList = Array.isArray(cities) ? cities : [];
  const fuelList = Array.isArray(fuels) && fuels.length > 0 ? fuels : ["U91", "E10", "DL"];

  const matchedCity =
    cityList.find(
      (c) =>
        String(c.slug || "").toLowerCase() === reqCity ||
        String(c.city || "").toLowerCase() === reqCity
    ) || cityList[0];

  const matchedFuel =
    fuelList.find((f) => String(f).toUpperCase() === reqFuel) ||
    (fuelList.includes("U91") ? "U91" : fuelList[0]);

  return {
    citySlug: matchedCity ? matchedCity.slug : "sydney",
    fuel: matchedFuel || "U91",
  };
}

export function summarizeCityFuel(cityData, fuelType) {
  const rows = (cityData && Array.isArray(cityData.days) ? cityData.days : [])
    .filter((d) => d && d.fuel_type === fuelType)
    .slice()
    .sort((a, b) => String(a.date).localeCompare(String(b.date)));

  if (rows.length === 0) return null;
  return {
    latest: rows[rows.length - 1],
    rowsDesc: rows.slice().reverse(),
  };
}

export function sortAdapterEntries(adaptersMap) {
  const entries = Object.entries(adaptersMap || {});
  entries.sort(([aKey], [bKey]) => {
    const aIdx = ADAPTER_ORDER.indexOf(aKey);
    const bIdx = ADAPTER_ORDER.indexOf(bKey);
    if (aIdx !== -1 && bIdx !== -1) return aIdx - bIdx;
    if (aIdx !== -1) return -1;
    if (bIdx !== -1) return 1;
    return aKey.localeCompare(bKey);
  });
  return entries;
}

async function fetchJson(url) {
  const res = await fetch(url, { cache: "no-store" });
  if (!res.ok) {
    throw new Error(`HTTP ${res.status} loading ${url}`);
  }
  return res.json();
}

function statusBadgeClass(status) {
  if (status === "ok") return "badge badge-ok";
  if (status === "error") return "badge badge-error";
  return "badge badge-skipped";
}

function renderStatusSection(statusData) {
  const banner = document.getElementById("status-banner");
  const tbody = document.getElementById("adapter-tbody");
  if (!banner || !tbody) return;

  const overall = String((statusData && statusData.overall_status) || "unknown").toLowerCase();
  banner.className = `status-banner badge-${overall === "ok" ? "ok" : overall === "error" ? "error" : "degraded"}`;
  banner.textContent = `Overall: ${overall.toUpperCase()} (${(statusData && statusData.generated_at_utc) || "—"})`;

  tbody.replaceChildren();
  for (const [key, info] of sortAdapterEntries(statusData && statusData.adapters)) {
    const tr = document.createElement("tr");

    const tdState = document.createElement("td");
    tdState.textContent = info.state || key;
    tr.appendChild(tdState);

    const tdStatus = document.createElement("td");
    const badge = document.createElement("span");
    const st = String(info.status || "skipped").toLowerCase();
    badge.className = statusBadgeClass(st);
    badge.textContent = st;
    tdStatus.appendChild(badge);
    tr.appendChild(tdStatus);

    for (const val of [
      info.station_count ?? 0,
      info.price_count ?? 0,
      info.changed_events ?? 0,
      info.consecutive_failures ?? 0,
      info.last_success_utc || "—",
      info.last_error || "—",
    ]) {
      const td = document.createElement("td");
      td.textContent = String(val);
      tr.appendChild(td);
    }

    tbody.appendChild(tr);
  }
}

function updateSummaryAndTable(cityMeta, cityData, fuelType) {
  const kpiSel = document.getElementById("kpi-selection");
  const kpiDate = document.getElementById("kpi-date");
  const kpiMed = document.getElementById("kpi-median");
  const kpiStations = document.getElementById("kpi-stations");
  const kpiRange = document.getElementById("kpi-range");
  const kpiTgp = document.getElementById("kpi-tgp");
  const kpiTgpNote = document.getElementById("kpi-tgp-note");
  const kpiMargin = document.getElementById("kpi-margin");
  const cityMetaPill = document.getElementById("city-meta");
  const chartTitle = document.getElementById("chart-title");
  const tbody = document.getElementById("daily-tbody");

  const cityName = (cityData && cityData.city) || (cityMeta && cityMeta.city) || "Unknown";
  const stateCode = (cityData && cityData.state) || (cityMeta && cityMeta.state) || "—";
  const summary = summarizeCityFuel(cityData, fuelType);

  if (cityMetaPill) {
    const count = summary ? summary.rowsDesc.length : 0;
    cityMetaPill.textContent = `Jurisdiction: ${stateCode} · ${count} days`;
  }
  if (chartTitle) {
    chartTitle.textContent = `${cityName} (${stateCode}) — ${fuelType} Price Cycle & TGP Overlay`;
  }

  if (!summary) {
    if (kpiSel) kpiSel.textContent = `${cityName} · ${fuelType}`;
    if (kpiDate) kpiDate.textContent = "Latest date: No data";
    if (kpiMed) kpiMed.textContent = "N/A";
    if (kpiStations) kpiStations.textContent = "Stations: 0";
    if (kpiRange) kpiRange.textContent = "N/A";
    if (kpiTgp) kpiTgp.textContent = "N/A";
    if (kpiMargin) kpiMargin.textContent = "N/A";
    if (tbody) tbody.replaceChildren();
    return;
  }

  const latest = summary.latest;
  if (kpiSel) kpiSel.textContent = `${cityName} · ${fuelType}`;
  if (kpiDate) kpiDate.textContent = `Latest date: ${latest.date}`;
  if (kpiMed) kpiMed.textContent = formatCpl(latest.median_cpl);
  if (kpiStations) kpiStations.textContent = `Stations: ${latest.station_count}`;
  if (kpiRange) kpiRange.textContent = `${latest.min_cpl.toFixed(1)} – ${latest.max_cpl.toFixed(1)} cpl`;
  if (kpiTgp) kpiTgp.textContent = formatCpl(latest.tgp_cpl);
  if (kpiTgpNote) {
    kpiTgpNote.textContent =
      fuelType === "E10"
        ? "AIP publishes U91 & DL only"
        : latest.tgp_cpl === null
          ? "Weekend/holiday TGP not published"
          : "AIP weekday terminal benchmark";
  }
  if (kpiMargin) kpiMargin.textContent = formatMargin(latest.margin_median_cpl);

  if (tbody) {
    tbody.replaceChildren();
    for (const row of summary.rowsDesc) {
      const tr = document.createElement("tr");
      const cells = [
        row.date,
        formatCpl(row.median_cpl),
        formatCpl(row.min_cpl),
        formatCpl(row.max_cpl),
        formatCpl(row.tgp_cpl),
        formatMargin(row.margin_median_cpl),
        String(row.station_count),
      ];
      for (const txt of cells) {
        const td = document.createElement("td");
        td.textContent = txt;
        tr.appendChild(td);
      }
      tbody.appendChild(tr);
    }
  }
}

export async function initDashboard() {
  const [indexData, statusData] = await Promise.all([
    fetchJson("./rollups/index.json"),
    fetchJson("./status.json"),
  ]);

  const genEl = document.getElementById("generated-at");
  if (genEl) {
    genEl.textContent = `Updated: ${indexData.generated_at_utc || "—"}`;
  }

  const hf = buildHfArtifactLinks(indexData.dataset_url);
  const linkMap = {
    "hf-link": hf.root,
    "hf-stations": hf.stations,
    "hf-price-events": hf.priceEvents,
    "hf-tgp-daily": hf.tgpDaily,
    "hf-latest-state": hf.latestState,
  };
  for (const [id, href] of Object.entries(linkMap)) {
    const el = document.getElementById(id);
    if (el) el.setAttribute("href", href);
  }

  const citySelect = document.getElementById("city");
  const fuelSelect = document.getElementById("fuel");
  const chartSvg = document.getElementById("chart");
  const tooltip = document.getElementById("chart-tooltip");

  const cities = Array.isArray(indexData.cities) ? indexData.cities : [];
  const fuels = Array.isArray(indexData.fuels) && indexData.fuels.length > 0 ? indexData.fuels : ["U91", "E10", "DL"];

  if (citySelect) {
    citySelect.replaceChildren();
    for (const c of cities) {
      const opt = document.createElement("option");
      opt.value = c.slug;
      opt.textContent = c.city;
      citySelect.appendChild(opt);
    }
  }

  if (fuelSelect) {
    const fuelLabels = {
      U91: "U91 — Unleaded 91",
      E10: "E10 — Ethanol 10",
      DL: "DL — Diesel",
    };
    fuelSelect.replaceChildren();
    for (const f of fuels) {
      const opt = document.createElement("option");
      opt.value = f;
      opt.textContent = fuelLabels[f] || f;
      fuelSelect.appendChild(opt);
    }
  }

  const initial = resolveInitialSelection(cities, fuels, window.location.search);
  if (citySelect) citySelect.value = initial.citySlug;
  if (fuelSelect) fuelSelect.value = initial.fuel;

  renderStatusSection(statusData);

  const cityCache = new Map();
  let renderSeq = 0;

  function loadCityJson(cityMeta) {
    const slug = cityMeta.slug;
    if (!cityCache.has(slug)) {
      const rel = cityMeta.file ? `./rollups/${cityMeta.file}` : `./rollups/cities/${slug}.json`;
      cityCache.set(
        slug,
        fetchJson(rel).catch((err) => {
          cityCache.delete(slug);
          throw err;
        })
      );
    }
    return cityCache.get(slug);
  }

  function handleHover(pt) {
    if (!tooltip) return;
    if (!pt) {
      tooltip.hidden = true;
      return;
    }
    tooltip.replaceChildren();
    const lines = [
      `${pt.date} (${pt.fuel_type})`,
      `Median: ${formatCpl(pt.median_cpl)}`,
      `Range: ${pt.min_cpl.toFixed(1)} – ${pt.max_cpl.toFixed(1)} cpl`,
      `TGP: ${formatCpl(pt.tgp_cpl)} | Margin: ${formatMargin(pt.margin_median_cpl)}`,
    ];
    for (const line of lines) {
      const div = document.createElement("div");
      div.textContent = line;
      tooltip.appendChild(div);
    }
    tooltip.hidden = false;
    tooltip.style.left = `${Math.min(720, Math.max(12, pt.x - 70))}px`;
    tooltip.style.top = `${Math.max(8, pt.yMed - 72)}px`;
  }

  async function loadAndRender() {
    const seq = ++renderSeq;
    const selectedSlug = citySelect ? citySelect.value : initial.citySlug;
    const selectedFuel = fuelSelect ? fuelSelect.value : initial.fuel;
    const cityMeta = cities.find((c) => c.slug === selectedSlug) || cities[0];
    if (!cityMeta) return;

    const cityData = await loadCityJson(cityMeta);
    if (seq !== renderSeq) return;

    const currentFuel = fuelSelect ? fuelSelect.value : selectedFuel;
    updateSummaryAndTable(cityMeta, cityData, currentFuel);
    if (chartSvg) {
      renderFuelChart(chartSvg, cityData.days || [], currentFuel, handleHover);
    }

    try {
      const nextUrl = new URL(window.location.href);
      nextUrl.searchParams.set("city", cityMeta.slug);
      nextUrl.searchParams.set("fuel", currentFuel);
      window.history.replaceState(null, "", nextUrl.toString());
    } catch {
      // ignore history errors in restricted origins
    }
  }

  if (citySelect) {
    citySelect.addEventListener("change", () => {
      loadAndRender().catch((err) => console.error(err));
    });
  }
  if (fuelSelect) {
    fuelSelect.addEventListener("change", () => {
      loadAndRender().catch((err) => console.error(err));
    });
  }

  await loadAndRender();
  document.documentElement.dataset.ready = "true";
}

if (typeof window !== "undefined" && typeof document !== "undefined") {
  initDashboard().catch((err) => {
    console.error("Dashboard initialization failed:", err);
    const main = document.querySelector("main");
    if (main) {
      const div = document.createElement("div");
      div.className = "error-banner";
      div.textContent = `Unable to load fuel archive rollups: ${err.message || err}`;
      main.prepend(div);
    }
  });
}
