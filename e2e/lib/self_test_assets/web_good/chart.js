window.renderFuelChart = function renderFuelChart(svgEl, days, fuelType) {
  const filtered = (days || []).filter((d) => d.fuel_type === fuelType);
  while (svgEl.firstChild) svgEl.removeChild(svgEl.firstChild);

  const ns = "http://www.w3.org/2000/svg";
  const bg = document.createElementNS(ns, "rect");
  bg.setAttribute("x", "0");
  bg.setAttribute("y", "0");
  bg.setAttribute("width", "640");
  bg.setAttribute("height", "240");
  bg.setAttribute("fill", "#ffffff");
  svgEl.appendChild(bg);

  if (filtered.length === 0) {
    const txt = document.createElementNS(ns, "text");
    txt.setAttribute("x", "20");
    txt.setAttribute("y", "120");
    txt.textContent = `No data for ${fuelType}`;
    svgEl.appendChild(txt);
    return;
  }

  filtered.forEach((d, idx) => {
    const bar = document.createElementNS(ns, "rect");
    const h = Math.max(20, Math.min(180, Math.round(d.median_cpl - 100)));
    bar.setAttribute("x", String(30 + idx * 45));
    bar.setAttribute("y", String(210 - h));
    bar.setAttribute("width", "30");
    bar.setAttribute("height", String(h));
    bar.setAttribute("fill", "#2563eb");
    svgEl.appendChild(bar);
  });
};
