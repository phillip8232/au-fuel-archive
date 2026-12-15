(async function initDashboard() {
  const citySel = document.getElementById("city");
  const fuelSel = document.getElementById("fuel");
  const summaryEl = document.getElementById("summary");
  const chartEl = document.getElementById("chart");
  const statusEl = document.getElementById("adapter-status");
  const hfLink = document.getElementById("hf-link");

  const [indexRes, statusRes] = await Promise.all([
    fetch("/rollups/index.json"),
    fetch("/status.json"),
  ]);
  if (!indexRes.ok) throw new Error(`Failed index.json: ${indexRes.status}`);
  if (!statusRes.ok) throw new Error(`Failed status.json: ${statusRes.status}`);

  const indexData = await indexRes.json();
  const statusData = await statusRes.json();

  if (indexData.dataset_url) {
    hfLink.href = indexData.dataset_url;
  }

  citySel.innerHTML = "";
  for (const c of indexData.cities || []) {
    const opt = document.createElement("option");
    opt.value = c.slug;
    opt.textContent = c.city;
    citySel.appendChild(opt);
  }

  const cityCache = new Map();
  async function loadAndRender() {
    const slug = citySel.value;
    const fuel = fuelSel.value;
    if (!cityCache.has(slug)) {
      const r = await fetch(`/rollups/cities/${slug}.json`);
      if (!r.ok) throw new Error(`Failed city rollup ${slug}: ${r.status}`);
      cityCache.set(slug, await r.json());
    }
    const cityData = cityCache.get(slug);
    const matching = (cityData.days || []).filter((d) => d.fuel_type === fuel);
    const latest = matching[matching.length - 1];
    summaryEl.textContent = latest
      ? `${cityData.city} ${fuel}: median ${latest.median_cpl} cpl (min ${latest.min_cpl}, max ${latest.max_cpl}, TGP ${latest.tgp_cpl})`
      : `${cityData.city} ${fuel}: no observations`;
    window.renderFuelChart(chartEl, cityData.days || [], fuel);
  }

  statusEl.textContent = `Overall collector status: ${statusData.overall_status}`;
  citySel.addEventListener("change", () => {
    loadAndRender();
  });
  fuelSel.addEventListener("change", () => {
    loadAndRender();
  });

  const params = new URLSearchParams(window.location.search);
  const qCity = params.get("city");
  const qFuel = params.get("fuel");
  if (qCity) {
    const found = Array.from(citySel.options).find(
      (o) => o.value === qCity.toLowerCase() || o.textContent.toLowerCase() === qCity.toLowerCase()
    );
    if (found) citySel.value = found.value;
  }
  if (qFuel) {
    fuelSel.value = qFuel.toUpperCase();
  }

  await loadAndRender();
  document.documentElement.dataset.ready = "true";
})();
