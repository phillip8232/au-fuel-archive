const SVG_NS = "http://www.w3.org/2000/svg";

export const DEFAULT_DIMS = {
  width: 880,
  height: 360,
  padTop: 24,
  padRight: 28,
  padBottom: 44,
  padLeft: 56,
};

function isFiniteNum(v) {
  return typeof v === "number" && Number.isFinite(v);
}

function niceStep(range, targetTicks = 5) {
  if (!Number.isFinite(range) || range <= 0) return 5;
  const rough = range / targetTicks;
  const candidates = [1, 2, 5, 10, 20, 25, 50, 100];
  for (const c of candidates) {
    if (c >= rough) return c;
  }
  return Math.ceil(rough / 50) * 50;
}

/**
 * Pure data/geometry calculation for the SVG price-cycle chart.
 * Safe for single-day series, empty series, and weekend/E10 null TGP values.
 */
export function computeChartModel(days, fuelType, dims = DEFAULT_DIMS) {
  const { width, height, padTop, padRight, padBottom, padLeft } = {
    ...DEFAULT_DIMS,
    ...dims,
  };
  const plotLeft = padLeft;
  const plotTop = padTop;
  const plotWidth = Math.max(1, width - padLeft - padRight);
  const plotHeight = Math.max(1, height - padTop - padBottom);

  const filtered = (Array.isArray(days) ? days : [])
    .filter((d) => d && d.fuel_type === fuelType && isFiniteNum(d.median_cpl))
    .slice()
    .sort((a, b) => String(a.date).localeCompare(String(b.date)));

  if (filtered.length === 0) {
    return {
      empty: true,
      width,
      height,
      plotLeft,
      plotTop,
      plotWidth,
      plotHeight,
      points: [],
      bandPolygon: "",
      singleDayBand: null,
      medianPath: "",
      tgpSegments: [],
      yTicks: [],
      xTicks: [],
      yMin: 0,
      yMax: 0,
    };
  }

  let rawMin = Infinity;
  let rawMax = -Infinity;
  for (const d of filtered) {
    for (const val of [d.min_cpl, d.median_cpl, d.max_cpl, d.tgp_cpl]) {
      if (isFiniteNum(val)) {
        if (val < rawMin) rawMin = val;
        if (val > rawMax) rawMax = val;
      }
    }
  }

  const span = Math.max(4, rawMax - rawMin);
  const pad = Math.max(2, span * 0.08);
  const step = niceStep(span + pad * 2, 5);
  const yMin = Math.floor((rawMin - pad) / step) * step;
  const yMax = Math.ceil((rawMax + pad) / step) * step;
  const ySpan = Math.max(1, yMax - yMin);

  const yFor = (val) => plotTop + plotHeight - ((val - yMin) / ySpan) * plotHeight;
  const n = filtered.length;
  const xFor = (idx) =>
    n === 1 ? plotLeft + plotWidth / 2 : plotLeft + (idx / (n - 1)) * plotWidth;

  const points = filtered.map((d, idx) => {
    const x = Number(xFor(idx).toFixed(2));
    const yMed = Number(yFor(d.median_cpl).toFixed(2));
    const minVal = isFiniteNum(d.min_cpl) ? d.min_cpl : d.median_cpl;
    const maxVal = isFiniteNum(d.max_cpl) ? d.max_cpl : d.median_cpl;
    const yMinPx = Number(yFor(minVal).toFixed(2));
    const yMaxPx = Number(yFor(maxVal).toFixed(2));
    const hasTgp = isFiniteNum(d.tgp_cpl);
    const yTgp = hasTgp ? Number(yFor(d.tgp_cpl).toFixed(2)) : null;

    return {
      date: String(d.date),
      fuel_type: d.fuel_type,
      median_cpl: d.median_cpl,
      min_cpl: minVal,
      max_cpl: maxVal,
      station_count: d.station_count ?? 0,
      tgp_cpl: hasTgp ? d.tgp_cpl : null,
      margin_median_cpl: isFiniteNum(d.margin_median_cpl) ? d.margin_median_cpl : null,
      x,
      yMed,
      yMinPx,
      yMaxPx,
      yTgp,
    };
  });

  let bandPolygon = "";
  let singleDayBand = null;
  if (points.length === 1) {
    const p = points[0];
    const top = Math.min(p.yMaxPx, p.yMinPx);
    const bottom = Math.max(p.yMaxPx, p.yMinPx);
    singleDayBand = {
      x: Number((p.x - 10).toFixed(2)),
      y: Number(top.toFixed(2)),
      width: 20,
      height: Number(Math.max(4, bottom - top).toFixed(2)),
    };
  } else {
    const upper = points.map((p) => `${p.x},${p.yMaxPx}`);
    const lower = points
      .slice()
      .reverse()
      .map((p) => `${p.x},${p.yMinPx}`);
    bandPolygon = [...upper, ...lower].join(" ");
  }

  const medianPath = points
    .map((p, idx) => `${idx === 0 ? "M" : "L"} ${p.x} ${p.yMed}`)
    .join(" ");

  // Build contiguous TGP polyline segments split wherever tgp_cpl is null
  const tgpSegments = [];
  let activeSeg = [];
  for (const p of points) {
    if (p.yTgp !== null) {
      activeSeg.push(p);
    } else if (activeSeg.length > 0) {
      tgpSegments.push(activeSeg);
      activeSeg = [];
    }
  }
  if (activeSeg.length > 0) {
    tgpSegments.push(activeSeg);
  }

  const tgpPaths = tgpSegments.map((seg) => ({
    points: seg,
    path: seg.map((p, idx) => `${idx === 0 ? "M" : "L"} ${p.x} ${p.yTgp}`).join(" "),
  }));

  const yTicks = [];
  for (let v = yMin; v <= yMax + 1e-6; v += step) {
    yTicks.push({
      value: Number(v.toFixed(1)),
      y: Number(yFor(v).toFixed(2)),
    });
  }

  const maxXTicks = 8;
  const xStep = Math.max(1, Math.ceil(points.length / maxXTicks));
  const xTicks = [];
  for (let i = 0; i < points.length; i += xStep) {
    xTicks.push({ date: points[i].date, x: points[i].x });
  }
  const lastPt = points[points.length - 1];
  if (xTicks.length === 0 || xTicks[xTicks.length - 1].date !== lastPt.date) {
    xTicks.push({ date: lastPt.date, x: lastPt.x });
  }

  return {
    empty: false,
    width,
    height,
    plotLeft,
    plotTop,
    plotWidth,
    plotHeight,
    points,
    bandPolygon,
    singleDayBand,
    medianPath,
    tgpSegments: tgpPaths,
    yTicks,
    xTicks,
    yMin,
    yMax,
  };
}

function svgEl(tag, attrs = {}, textContent = null) {
  const el = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (v !== null && v !== undefined) {
      el.setAttribute(k, String(v));
    }
  }
  if (textContent !== null) {
    el.textContent = textContent;
  }
  return el;
}

/**
 * Render fuel price cycle chart into an <svg> element.
 */
export function renderFuelChart(svgNode, days, fuelType, onHover = null) {
  const model = computeChartModel(days, fuelType);
  svgNode.replaceChildren();
  svgNode.setAttribute("viewBox", `0 0 ${model.width} ${model.height}`);

  // Frame background
  svgNode.appendChild(
    svgEl("rect", {
      x: 0,
      y: 0,
      width: model.width,
      height: model.height,
      fill: "#ffffff",
      rx: 6,
    })
  );

  if (model.empty) {
    svgNode.appendChild(
      svgEl("rect", {
        x: model.plotLeft,
        y: model.plotTop,
        width: model.plotWidth,
        height: model.plotHeight,
        fill: "#f8fafc",
        stroke: "#cbd5e1",
        "stroke-dasharray": "4 4",
      })
    );
    svgNode.appendChild(
      svgEl(
        "text",
        {
          x: model.width / 2,
          y: model.height / 2,
          "text-anchor": "middle",
          fill: "#64748b",
          "font-size": 14,
        },
        `No observations for ${fuelType}`
      )
    );
    return model;
  }

  // Horizontal Y-axis gridlines & labels
  for (const tick of model.yTicks) {
    svgNode.appendChild(
      svgEl("line", {
        x1: model.plotLeft,
        y1: tick.y,
        x2: model.plotLeft + model.plotWidth,
        y2: tick.y,
        stroke: "#e2e8f0",
        "stroke-width": 1,
      })
    );
    svgNode.appendChild(
      svgEl(
        "text",
        {
          x: model.plotLeft - 8,
          y: tick.y + 4,
          "text-anchor": "end",
          fill: "#64748b",
          "font-size": 11,
        },
        tick.value.toFixed(0)
      )
    );
  }

  // X-axis baseline & labels
  const baselineY = model.plotTop + model.plotHeight;
  svgNode.appendChild(
    svgEl("line", {
      x1: model.plotLeft,
      y1: baselineY,
      x2: model.plotLeft + model.plotWidth,
      y2: baselineY,
      stroke: "#94a3b8",
      "stroke-width": 1,
    })
  );

  for (const tick of model.xTicks) {
    svgNode.appendChild(
      svgEl("line", {
        x1: tick.x,
        y1: baselineY,
        x2: tick.x,
        y2: baselineY + 5,
        stroke: "#94a3b8",
        "stroke-width": 1,
      })
    );
    svgNode.appendChild(
      svgEl(
        "text",
        {
          x: tick.x,
          y: baselineY + 20,
          "text-anchor": "middle",
          fill: "#64748b",
          "font-size": 11,
        },
        tick.date.slice(5)
      )
    );
  }

  // Min-Max shaded band
  if (model.bandPolygon) {
    svgNode.appendChild(
      svgEl("polygon", {
        points: model.bandPolygon,
        fill: "rgba(37, 99, 235, 0.14)",
        stroke: "none",
      })
    );
  } else if (model.singleDayBand) {
    svgNode.appendChild(
      svgEl("rect", {
        ...model.singleDayBand,
        fill: "rgba(37, 99, 235, 0.18)",
        stroke: "rgba(37, 99, 235, 0.4)",
        rx: 3,
      })
    );
  }

  // Wholesale TGP dashed segments
  for (const seg of model.tgpSegments) {
    if (seg.points.length > 1) {
      svgNode.appendChild(
        svgEl("path", {
          d: seg.path,
          fill: "none",
          stroke: "#d97706",
          "stroke-width": 2.2,
          "stroke-dasharray": "6 4",
        })
      );
    }
    for (const pt of seg.points) {
      svgNode.appendChild(
        svgEl("circle", {
          cx: pt.x,
          cy: pt.yTgp,
          r: 3.2,
          fill: "#d97706",
        })
      );
    }
  }

  // Retail Median polyline
  if (model.points.length > 1) {
    svgNode.appendChild(
      svgEl("path", {
        d: model.medianPath,
        fill: "none",
        stroke: "#1d4ed8",
        "stroke-width": 2.6,
        "stroke-linejoin": "round",
        "stroke-linecap": "round",
      })
    );
  }

  // Data markers + hover targets
  for (const pt of model.points) {
    const dot = svgEl("circle", {
      cx: pt.x,
      cy: pt.yMed,
      r: 4,
      fill: "#1d4ed8",
      stroke: "#ffffff",
      "stroke-width": 1.5,
      "data-date": pt.date,
      "data-median": pt.median_cpl,
      "data-tgp": pt.tgp_cpl === null ? "null" : pt.tgp_cpl,
      "data-margin": pt.margin_median_cpl === null ? "null" : pt.margin_median_cpl,
    });
    if (typeof onHover === "function") {
      dot.addEventListener("mouseenter", () => onHover(pt));
      dot.addEventListener("mouseleave", () => onHover(null));
    }
    svgNode.appendChild(dot);
  }

  return model;
}
