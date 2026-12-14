/* DigiPlus NOC — Night Shift Handover Console */

const STATE_COLORS = {
  ok: "#16a34a",
  degraded: "#f59e0b",
  outage: "#ef4444",
  missing: "#4b5563",
  decommissioned: "#7c3aed",
};

const STATE_LABELS = {
  ok: "Up (avail=300s)",
  degraded: "Degraded (0<avail<300s)",
  outage: "Outage / Down (avail=0s)",
  missing: "Missing Telemetry (NOT outage)",
  decommissioned: "Decommissioned",
};

const appState = {
  summary: null,
  gridData: null,
  incidentsData: null,
  sleepingData: null,
  activeView: "all",
  incidentFilter: "all",
  incidentSearch: "",
  incidentSort: { key: "start_epoch", dir: "asc" },
  sleepMetric: "dl_mb",
  mapLayout: { slotW: 2, rowH: 2, numCells: 0, numSlots: 576 },
  maintBySite: new Map(),
};

function esc(value) {
  if (value === null || value === undefined) return "";
  return String(value)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function fmtNum(n, decimals = 0) {
  if (n === null || n === undefined || Number.isNaN(Number(n))) return "--";
  return Number(n).toLocaleString("en-US", {
    minimumFractionDigits: decimals,
    maximumFractionDigits: decimals,
  });
}

async function fetchJson(url) {
  const res = await fetch(url);
  if (!res.ok) {
    throw new Error(`HTTP ${res.status} for ${url}`);
  }
  return res.json();
}

/* ==================== Boot & Navigation ==================== */

document.addEventListener("DOMContentLoaded", () => {
  bindEvents();
  loadAllData();
});

function bindEvents() {
  // Top view tabs
  document.querySelectorAll(".tab-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll(".tab-btn").forEach((b) => b.classList.remove("active"));
      btn.classList.add("active");
      appState.activeView = btn.dataset.view;
      applyViewFilter();
    });
  });

  // Map filters
  const reloadMap = () => loadFilteredGrid();
  document.getElementById("filterCluster").addEventListener("change", reloadMap);
  document.getElementById("filterVendor").addEventListener("change", reloadMap);
  document.getElementById("filterStatus").addEventListener("change", reloadMap);
  document.getElementById("toggleIssuesOnly").addEventListener("change", reloadMap);
  document.getElementById("toggleMaintOverlay").addEventListener("change", () => renderHeatmap());

  let searchTimer = null;
  document.getElementById("filterSearch").addEventListener("input", () => {
    clearTimeout(searchTimer);
    searchTimer = setTimeout(reloadMap, 160);
  });

  document.getElementById("btnResetMapFilters").addEventListener("click", () => {
    document.getElementById("filterCluster").value = "";
    document.getElementById("filterVendor").value = "";
    document.getElementById("filterStatus").value = "";
    document.getElementById("filterSearch").value = "";
    document.getElementById("toggleIssuesOnly").checked = false;
    document.getElementById("toggleMaintOverlay").checked = true;
    loadFilteredGrid();
  });

  // Heatmap hover & click
  const canvas = document.getElementById("heatmapCanvas");
  canvas.addEventListener("mousemove", handleHeatmapHover);
  canvas.addEventListener("mouseleave", hideTooltip);
  canvas.addEventListener("click", handleHeatmapClick);

  const labelsCanvas = document.getElementById("heatmapLabelsCanvas");
  labelsCanvas.addEventListener("click", handleLabelsClick);

  // Incident filters & sorting
  document.querySelectorAll("[data-cls]").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll("[data-cls]").forEach((b) => b.classList.remove("active"));
      btn.classList.add("active");
      appState.incidentFilter = btn.dataset.cls;
      renderIncidentsTable();
    });
  });

  document.getElementById("incidentSearch").addEventListener("input", (e) => {
    appState.incidentSearch = e.target.value.trim().toLowerCase();
    renderIncidentsTable();
  });

  document.getElementById("toggleMaintTable").addEventListener("change", (e) => {
    document.getElementById("maintenanceSubpanel").classList.toggle("hidden", !e.target.checked);
  });

  document.querySelectorAll("#incidentsTable th[data-sort]").forEach((th) => {
    th.addEventListener("click", () => {
      const key = th.dataset.sort;
      if (appState.incidentSort.key === key) {
        appState.incidentSort.dir = appState.incidentSort.dir === "asc" ? "desc" : "asc";
      } else {
        appState.incidentSort = { key, dir: "asc" };
      }
      renderIncidentsTable();
    });
  });

  // Sleeping metric toggle
  document.querySelectorAll("[data-metric]").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll("[data-metric]").forEach((b) => b.classList.remove("active"));
      btn.classList.add("active");
      appState.sleepMetric = btn.dataset.metric;
      renderSleepingCells();
    });
  });

  // Modal close
  document.getElementById("btnCloseModal").addEventListener("click", closeCellModal);
  document.getElementById("cellModalBackdrop").addEventListener("click", (e) => {
    if (e.target.id === "cellModalBackdrop") closeCellModal();
  });
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape") closeCellModal();
  });
}

function applyViewFilter() {
  const view = appState.activeView;
  document.querySelectorAll("[data-section]").forEach((sec) => {
    const name = sec.dataset.section;
    const show = view === "all" || view === name;
    sec.classList.toggle("hidden", !show);
  });
  if (view === "all" || view === "map") {
    renderHeatmap();
  }
}

async function loadAllData() {
  try {
    const [summary, grid, incidents, sleeping] = await Promise.all([
      fetchJson("/api/summary"),
      fetchJson("/api/grid"),
      fetchJson("/api/incidents"),
      fetchJson("/api/sleeping-cells"),
    ]);
    appState.summary = summary;
    appState.gridData = grid;
    appState.incidentsData = incidents;
    appState.sleepingData = sleeping;

    populateFilterFacets(summary);
    renderSummary(summary);
    renderXAxis(grid.timestamps);
    renderHeatmap();
    renderIncidentsTable();
    renderMaintenanceTable();
    renderSleepingCells();
  } catch (err) {
    console.error("Failed to load NOC data:", err);
    document.getElementById("windowSubtitle").textContent = `Error loading telemetry: ${err.message}`;
  }
}

/* ==================== Section 1: Summary & KPIs ==================== */

function populateFilterFacets(summary) {
  const facets = summary.facets || {};
  const clusterSel = document.getElementById("filterCluster");
  (facets.clusters || []).forEach((cl) => {
    const opt = document.createElement("option");
    opt.value = cl;
    opt.textContent = cl;
    clusterSel.appendChild(opt);
  });

  const vendorSel = document.getElementById("filterVendor");
  (facets.vendors || []).forEach((v) => {
    const opt = document.createElement("option");
    opt.value = v;
    opt.textContent = v;
    vendorSel.appendChild(opt);
  });
}

function renderSummary(s) {
  document.getElementById("handoverRefBadge").textContent = s.handover_ref || "NOC-8852";
  document.getElementById("windowSubtitle").textContent =
    `${s.start_utc} → ${s.end_utc} | ${s.num_cells} cells • ${s.num_sites} sites • ${s.num_slots} × 5m intervals`;

  document.getElementById("tpThroughput").textContent = fmtNum(s.throughput_rows_per_sec, 0);
  document.getElementById("tpElapsed").textContent = fmtNum(s.elapsed_sec, 2);
  document.getElementById("tpWorkers").textContent = s.workers;
  document.getElementById("tpRawRows").textContent = fmtNum(s.raw_rows);

  document.getElementById("kpiCleanReadings").textContent = fmtNum(s.a1_clean_readings);
  document.getElementById("kpiCleanSub").textContent =
    `${fmtNum(s.duplicates_dropped)} dupes dropped • ${fmtNum(s.late_dropped)} late • ${fmtNum(s.counter_restarts)} resets`;

  document.getElementById("kpiTotalTraffic").textContent = `${fmtNum(s.a2_total_traffic_gb, 2)} GB`;
  document.getElementById("kpiTrafficSub").textContent =
    `${fmtNum((s.a2_total_traffic_gb || 0) / 1000, 2)} TB across ${s.num_cells} cells`;

  document.getElementById("kpiUnplanned").textContent = fmtNum(s.a3_unplanned_incidents);
  const singleIgnored = (s.metrics && s.metrics.single_interval_down_excluded) || 0;
  document.getElementById("kpiIncidentsSub").textContent =
    `${s.a3_planned_incidents} planned • ${s.a3_total_incidents} total • ${singleIgnored} single-slot ignored`;

  document.getElementById("kpiMeanPrb").textContent = `${fmtNum(s.a4_mean_prb_pct, 2)}%`;
  document.getElementById("kpiPrbSub").textContent = `${fmtNum(s.prb_samples)} valid PRB samples`;

  document.getElementById("kpiSleeping").textContent = fmtNum(s.a5_sleeping_cells);
  document.getElementById("kpiSleepingSub").textContent =
    (s.a5_sleeping_cell_ids || []).join(", ") || "None";

  document.getElementById("cntAllInc").textContent = s.a3_total_incidents;
  document.getElementById("cntUnplannedInc").textContent = s.a3_unplanned_incidents;
  document.getElementById("cntPlannedInc").textContent = s.a3_planned_incidents;

  const sc = s.grid_state_counts || {};
  const totalSlots = Object.values(sc).reduce((a, b) => a + b, 0) || 1;
  const chips = [
    { key: "ok", label: "Up", cls: "sw-ok" },
    { key: "degraded", label: "Degraded", cls: "sw-degraded" },
    { key: "outage", label: "Outage", cls: "sw-outage" },
    { key: "missing", label: "Missing", cls: "sw-missing" },
    { key: "decommissioned", label: "Decomm", cls: "sw-decomm" },
  ];
  document.getElementById("stateSummaryBar").innerHTML =
    `<span style="font-weight:600;color:var(--text);">480&times;576 Slot Breakdown:</span>` +
    chips
      .map((c) => {
        const val = sc[c.key] || 0;
        const pct = ((val / totalSlots) * 100).toFixed(2);
        return `<span class="state-chip"><i class="swatch ${c.cls}"></i>${c.label}: <strong>${fmtNum(val)}</strong> (${pct}%)</span>`;
      })
      .join("");
}

/* ==================== Section 2: 480x576 Timeline Map ==================== */

async function loadFilteredGrid() {
  const params = new URLSearchParams();
  const cluster = document.getElementById("filterCluster").value;
  const vendor = document.getElementById("filterVendor").value;
  const status = document.getElementById("filterStatus").value;
  const search = document.getElementById("filterSearch").value.trim();
  const issuesOnly = document.getElementById("toggleIssuesOnly").checked;

  if (cluster) params.set("cluster", cluster);
  if (vendor) params.set("vendor", vendor);
  if (status) params.set("status", status);
  if (search) params.set("search", search);
  if (issuesOnly) params.set("issues_only", "true");

  const qs = params.toString();
  const grid = await fetchJson(`/api/grid${qs ? "?" + qs : ""}`);
  appState.gridData = grid;
  renderHeatmap();
}

function renderXAxis(timestamps) {
  const axis = document.getElementById("heatmapXAxis");
  if (!timestamps || !timestamps.length) return;
  const total = timestamps.length;
  const ticks = [
    { slot: 0, label: "Dec 07 00:00Z" },
    { slot: 72, label: "06:00Z" },
    { slot: 144, label: "12:00Z" },
    { slot: 216, label: "18:00Z" },
    { slot: 288, label: "Dec 08 00:00Z", split: true },
    { slot: 360, label: "06:00Z" },
    { slot: 432, label: "12:00Z" },
    { slot: 504, label: "18:00Z" },
    { slot: total - 1, label: "23:55Z" },
  ];
  axis.innerHTML = ticks
    .map((t) => {
      const pct = (t.slot / total) * 100;
      const align = t.slot === 0 ? "translateX(2px)" : t.slot === total - 1 ? "translateX(-100%)" : "translateX(-50%)";
      return `<span class="xaxis-tick ${t.split ? "day-split" : ""}" style="left:${pct.toFixed(2)}%;transform:${align}">${t.label}</span>`;
    })
    .join("");
}

function renderHeatmap() {
  const g = appState.gridData;
  if (!g) return;

  const numCells = g.num_cells || 0;
  const numSlots = g.num_slots || 576;
  document.getElementById("mapCountBadge").textContent = `${numCells} / ${g.total_cells || 480} cells`;

  const slotW = 2;
  const rowH = numCells === 0 ? 40 : numCells <= 25 ? 16 : numCells <= 80 ? 8 : numCells <= 180 ? 4 : 2;
  appState.mapLayout = { slotW, rowH, numCells, numSlots };

  // Build quick lookup for maintenance windows by site
  appState.maintBySite = new Map();
  (g.maintenance_overlays || []).forEach((mw) => {
    if (!appState.maintBySite.has(mw.site_id)) appState.maintBySite.set(mw.site_id, []);
    appState.maintBySite.get(mw.site_id).push(mw);
  });

  const canvas = document.getElementById("heatmapCanvas");
  const labelsCanvas = document.getElementById("heatmapLabelsCanvas");
  const w = numSlots * slotW;
  const h = Math.max(40, numCells * rowH);

  canvas.width = w;
  canvas.height = h;
  canvas.style.height = `${h}px`;

  labelsCanvas.width = 112;
  labelsCanvas.height = h;
  labelsCanvas.style.height = `${h}px`;

  const ctx = canvas.getContext("2d");
  const lctx = labelsCanvas.getContext("2d");

  ctx.fillStyle = "#060a12";
  ctx.fillRect(0, 0, w, h);
  lctx.fillStyle = "#0b1322";
  lctx.fillRect(0, 0, 112, h);

  if (numCells === 0) {
    ctx.fillStyle = "#93a6c8";
    ctx.font = "14px sans-serif";
    ctx.fillText("No cells match current filters.", 24, 25);
    return;
  }

  // Draw grid cells
  const grid = g.grid;
  const cells = g.cells;
  for (let r = 0; r < numCells; r++) {
    const row = grid[r];
    const y = r * rowH;
    // Group contiguous same-state horizontal runs for fast canvas fillRect
    let runStart = 0;
    let runState = row[0];
    for (let c = 1; c <= numSlots; c++) {
      if (c === numSlots || row[c] !== runState) {
        ctx.fillStyle = STATE_COLORS[runState] || "#4b5563";
        ctx.fillRect(runStart * slotW, y, (c - runStart) * slotW, rowH);
        if (c < numSlots) {
          runStart = c;
          runState = row[c];
        }
      }
    }

    // Subtle row separator when zoomed in
    if (rowH >= 6) {
      ctx.fillStyle = "rgba(6, 10, 18, 0.45)";
      ctx.fillRect(0, y + rowH - 1, w, 1);
    }

    // Left gutter labels & sleeping cell indicator
    const cell = cells[r];
    if (cell.is_sleeping) {
      lctx.fillStyle = "#facc15";
      lctx.fillRect(2, y, 4, Math.max(2, rowH - (rowH >= 6 ? 1 : 0)));
    }
    if (rowH >= 12 || (rowH >= 4 && r % 3 === 0) || (rowH === 2 && r % 12 === 0)) {
      lctx.fillStyle = cell.is_sleeping ? "#fde047" : "#93a6c8";
      lctx.font = rowH >= 12 ? "11px monospace" : "10px monospace";
      lctx.textBaseline = "middle";
      const labelText = rowH >= 12 ? cell.cell_id : cell.site_id;
      lctx.fillText(labelText, 10, y + rowH / 2);
    }
  }

  // Day-1 / Day-2 vertical midnight divider at slot 288
  ctx.fillStyle = "rgba(56, 189, 248, 0.55)";
  ctx.fillRect(288 * slotW, 0, 1, h);

  // Maintenance window overlays
  if (document.getElementById("toggleMaintOverlay").checked) {
    (g.maintenance_overlays || []).forEach((mw) => {
      const x = mw.start_slot * slotW;
      const boxW = Math.max(slotW, (mw.end_slot - mw.start_slot) * slotW);
      const rows = mw.row_indices || [];
      if (!rows.length) return;
      const minR = Math.min(...rows);
      const maxR = Math.max(...rows);
      const y = minR * rowH;
      const boxH = (maxR - minR + 1) * rowH;

      ctx.fillStyle = "rgba(34, 211, 238, 0.16)";
      ctx.fillRect(x, y, boxW, boxH);
      ctx.strokeStyle = "rgba(34, 211, 238, 0.92)";
      ctx.lineWidth = 1.5;
      ctx.strokeRect(x + 0.5, y + 0.5, Math.max(1, boxW - 1), Math.max(2, boxH - 1));
    });
  }
}

function getHeatmapCoords(evt) {
  const g = appState.gridData;
  if (!g || !g.num_cells) return null;
  const canvas = document.getElementById("heatmapCanvas");
  const rect = canvas.getBoundingClientRect();
  if (rect.width <= 0 || rect.height <= 0) return null;

  const relX = (evt.clientX - rect.left) / rect.width;
  const relY = (evt.clientY - rect.top) / rect.height;
  const slot = Math.max(0, Math.min(g.num_slots - 1, Math.floor(relX * g.num_slots)));
  const rowIdx = Math.max(0, Math.min(g.num_cells - 1, Math.floor(relY * g.num_cells)));
  return { rowIdx, slot, cell: g.cells[rowIdx], state: g.grid[rowIdx][slot] };
}

function handleHeatmapHover(evt) {
  const hit = getHeatmapCoords(evt);
  if (!hit) {
    hideTooltip();
    return;
  }
  const g = appState.gridData;
  const tsUtc = g.timestamps[hit.slot] || "";
  const mwList = appState.maintBySite.get(hit.cell.site_id) || [];
  const activeMw = mwList.find((m) => hit.slot >= m.start_slot && hit.slot < m.end_slot);

  const tt = document.getElementById("mapTooltip");
  tt.innerHTML = `
    <div class="tt-title">${esc(hit.cell.cell_id)} &bull; ${esc(hit.cell.cluster)} / ${esc(hit.cell.vendor)} / ${hit.cell.band_mhz}MHz</div>
    <div class="tt-row">Slot #${hit.slot} &bull; <span class="mono">${esc(tsUtc)}</span></div>
    <div class="tt-row">State: <strong style="color:${STATE_COLORS[hit.state] || "#fff"}">${esc(STATE_LABELS[hit.state] || hit.state)}</strong></div>
    ${hit.cell.is_sleeping ? `<div class="tt-row" style="color:#fde047;">Flagged: Day 2 Sleeping-Cell Suspect</div>` : ""}
    ${activeMw ? `<div class="tt-row" style="color:#67e8f9;">Maint: ${esc(activeMw.ticket)} (${esc(activeMw.activity)})</div>` : ""}
    <div class="tt-row" style="margin-top:3px;color:#93a6c8;">Click to open 48h 5-min KPI drilldown</div>
  `;
  tt.classList.remove("hidden");

  const pad = 14;
  const left = Math.min(window.innerWidth - 320, evt.clientX + pad);
  const top = Math.min(window.innerHeight - 130, evt.clientY + pad);
  tt.style.left = `${Math.max(8, left)}px`;
  tt.style.top = `${Math.max(8, top)}px`;
}

function hideTooltip() {
  document.getElementById("mapTooltip").classList.add("hidden");
}

function handleHeatmapClick(evt) {
  const hit = getHeatmapCoords(evt);
  if (hit) openCellModal(hit.cell.cell_id);
}

function handleLabelsClick(evt) {
  const g = appState.gridData;
  if (!g || !g.num_cells) return;
  const rect = evt.currentTarget.getBoundingClientRect();
  const relY = (evt.clientY - rect.top) / rect.height;
  const rowIdx = Math.max(0, Math.min(g.num_cells - 1, Math.floor(relY * g.num_cells)));
  openCellModal(g.cells[rowIdx].cell_id);
}

function focusSiteOnMap(siteId) {
  document.getElementById("filterCluster").value = "";
  document.getElementById("filterVendor").value = "";
  document.getElementById("filterStatus").value = "";
  document.getElementById("toggleIssuesOnly").checked = false;
  document.getElementById("filterSearch").value = siteId;
  loadFilteredGrid();
  document.getElementById("section-map").scrollIntoView({ behavior: "smooth", block: "start" });
}

/* ==================== Section 3: Incidents & Maintenance ==================== */

function renderIncidentsTable() {
  const data = appState.incidentsData;
  if (!data) return;

  let rows = [...(data.incidents || [])];
  if (appState.incidentFilter !== "all") {
    rows = rows.filter((r) => r.classification === appState.incidentFilter);
  }
  if (appState.incidentSearch) {
    const q = appState.incidentSearch;
    rows = rows.filter(
      (r) =>
        r.incident_id.toLowerCase().includes(q) ||
        r.site_id.toLowerCase().includes(q) ||
        (r.cluster || "").toLowerCase().includes(q) ||
        (r.vendor || "").toLowerCase().includes(q) ||
        (r.maintenance_ticket || "").toLowerCase().includes(q) ||
        (r.maintenance_activity || "").toLowerCase().includes(q) ||
        (r.affected_cells || []).some((c) => c.toLowerCase().includes(q))
    );
  }

  const { key, dir } = appState.incidentSort;
  rows.sort((a, b) => {
    const va = a[key] ?? "";
    const vb = b[key] ?? "";
    if (va < vb) return dir === "asc" ? -1 : 1;
    if (va > vb) return dir === "asc" ? 1 : -1;
    return 0;
  });

  const tbody = document.getElementById("incidentsTbody");
  if (!rows.length) {
    tbody.innerHTML = `<tr><td colspan="9" class="empty-cell">No incidents match current filter.</td></tr>`;
    return;
  }

  tbody.innerHTML = rows
    .map((inc) => {
      const clsBadge = inc.planned
        ? `<span class="badge badge-planned">Planned</span>`
        : `<span class="badge badge-unplanned">Unplanned</span>`;
      const cellsHtml = (inc.affected_cells || [])
        .map((cid) => `<button type="button" class="cell-chip" data-open-cell="${esc(cid)}">${esc(cid)}</button>`)
        .join("");
      const ticketHtml = inc.maintenance_ticket
        ? `<strong class="mono" style="color:#67e8f9;">${esc(inc.maintenance_ticket)}</strong><span class="sub-time">${esc(inc.maintenance_activity)}</span>`
        : `<span style="color:var(--text-dim);">None (No active CHG)</span>`;

      return `
        <tr>
          <td class="mono"><strong>${esc(inc.incident_id)}</strong></td>
          <td>${clsBadge}</td>
          <td>
            <strong class="mono">${esc(inc.site_id)}</strong>
            <span class="sub-time">${esc(inc.cluster)} &bull; ${esc(inc.vendor)}</span>
          </td>
          <td>
            <div>${cellsHtml}</div>
            <span class="sub-time">${inc.affected_cell_count} cell(s) &bull; ${inc.interval_count} slots</span>
          </td>
          <td>
            <span class="mono">${esc(inc.start_utc)}</span>
            <span class="sub-time">${esc(inc.start_ist)}</span>
          </td>
          <td>
            <span class="mono">${esc(inc.end_utc)}</span>
            <span class="sub-time">${esc(inc.end_ist)}</span>
          </td>
          <td class="mono"><strong>${inc.duration_min} min</strong></td>
          <td>${ticketHtml}</td>
          <td><button type="button" class="btn-xs" data-locate-site="${esc(inc.site_id)}">Map</button></td>
        </tr>
      `;
    })
    .join("");

  tbody.querySelectorAll("[data-open-cell]").forEach((el) => {
    el.addEventListener("click", () => openCellModal(el.dataset.openCell));
  });
  tbody.querySelectorAll("[data-locate-site]").forEach((el) => {
    el.addEventListener("click", () => focusSiteOnMap(el.dataset.locateSite));
  });
}

function renderMaintenanceTable() {
  const data = appState.incidentsData;
  if (!data) return;
  const tbody = document.getElementById("maintenanceTbody");
  const windows = data.maintenance_windows || [];
  tbody.innerHTML = windows
    .map((mw) => {
      const matched = (mw.matched_incident_ids || []).length
        ? mw.matched_incident_ids.map((id) => `<span class="badge badge-planned">${esc(id)}</span>`).join(" ")
        : `<span style="color:var(--text-dim);">No outage (&ge;2 slots)</span>`;
      return `
        <tr>
          <td class="mono" style="color:#67e8f9;"><strong>${esc(mw.ticket)}</strong></td>
          <td><button type="button" class="cell-chip" data-locate-mw="${esc(mw.site_id)}">${esc(mw.site_id)}</button></td>
          <td class="mono">${esc(mw.cluster)} / ${esc(mw.vendor)}</td>
          <td>${esc(mw.activity)}</td>
          <td class="mono">${esc(mw.start_ist)} &rarr; ${esc(mw.end_ist.slice(11))}</td>
          <td class="mono">${esc(mw.start_utc)} &rarr; ${esc(mw.end_utc.slice(11))}</td>
          <td class="mono">${mw.duration_min} min</td>
          <td>${matched}</td>
        </tr>
      `;
    })
    .join("");

  tbody.querySelectorAll("[data-locate-mw]").forEach((el) => {
    el.addEventListener("click", () => focusSiteOnMap(el.dataset.locateMw));
  });
}

/* ==================== Section 4: Sleeping Cells & Evidence ==================== */

function renderSleepingCells() {
  const data = appState.sleepingData;
  if (!data) return;
  const container = document.getElementById("sleepingGrid");
  const cells = data.sleeping_cells || [];
  if (!cells.length) {
    container.innerHTML = `<div class="empty-cell">No sleeping-cell suspects detected.</div>`;
    return;
  }

  const metric = appState.sleepMetric;
  container.innerHTML = cells
    .map((sc) => {
      const d1w = sc.day1_window;
      const d2w = sc.day2_window;
      const sevClass = sc.severity === "critical" ? "badge-critical" : "badge-warning";
      const svgHtml = buildSleepingEvidenceSvg(sc, metric);

      return `
        <article class="sleep-card">
          <div class="sleep-card-hdr">
            <div>
              <div class="sleep-title">${esc(sc.cell_id)} <span class="badge ${sevClass}">${esc(sc.severity)} &bull; score ${sc.score}</span></div>
              <div class="sleep-meta">${esc(sc.site_id)} &bull; ${esc(sc.cluster)} &bull; ${esc(sc.vendor)} &bull; ${sc.band_mhz} MHz &bull; Confidence: <strong>${esc(sc.confidence)}</strong></div>
            </div>
            <div style="display:flex;gap:6px;">
              <button type="button" class="btn-xs" data-sleep-map="${esc(sc.site_id)}">Map</button>
              <button type="button" class="btn-xs" data-sleep-cell="${esc(sc.cell_id)}">5-min Drilldown</button>
            </div>
          </div>

          <div class="sleep-window-box">
            <div>
              <span style="color:var(--text-muted);">Sleep Window (UTC):</span>
              <strong class="mono">${esc(sc.sleep_start_utc)} &rarr; ${esc(sc.sleep_end_utc.slice(11))}</strong>
            </div>
            <div>
              <span style="color:var(--text-muted);">IST:</span>
              <span class="mono">${esc(sc.sleep_start_ist)}</span>
              <strong>(${sc.sleep_duration_min} min)</strong>
            </div>
          </div>

          <table class="evidence-table">
            <thead>
              <tr>
                <th>Window Metric</th>
                <th>Day 1 Baseline</th>
                <th>Day 2 Sleep</th>
                <th>Delta</th>
              </tr>
            </thead>
            <tbody>
              <tr>
                <td>DL Traffic (MB)</td>
                <td>${fmtNum(d1w.dl_mb, 1)}</td>
                <td class="drop-bad">${fmtNum(d2w.dl_mb, 2)}</td>
                <td class="drop-bad">-${sc.window_dl_drop_pct}%</td>
              </tr>
              <tr>
                <td>Mean PRB (%)</td>
                <td>${fmtNum(d1w.prb_mean, 2)}%</td>
                <td class="drop-bad">${fmtNum(d2w.prb_mean, 2)}%</td>
                <td class="drop-bad">-${sc.window_prb_drop_pct}%</td>
              </tr>
              <tr>
                <td>RRC Connections</td>
                <td>${fmtNum(d1w.rrc_sum)}</td>
                <td class="drop-bad">${fmtNum(d2w.rrc_sum)}</td>
                <td class="drop-bad">${d1w.rrc_sum > 0 ? `-${(((d1w.rrc_sum - d2w.rrc_sum) / d1w.rrc_sum) * 100).toFixed(1)}%` : "--"}</td>
              </tr>
              <tr>
                <td>Cell Avail (min)</td>
                <td class="avail-ok">${d1w.avail_min}s / slot</td>
                <td class="avail-ok">${d2w.avail_min}s / slot</td>
                <td class="avail-ok">100% UP (Silent!)</td>
              </tr>
            </tbody>
          </table>

          <div class="sleep-chart-wrap">
            <div class="sleep-chart-hdr">
              <span>Hourly Day 1 vs Day 2: <strong>${metric === "dl_mb" ? "DL Traffic (MB)" : "PRB Utilization (%)"}</strong></span>
              <span class="chart-legend-inline">
                <span style="color:#38bdf8;">--- Day 1</span>
                <span style="color:#ef4444;">&#8212; Day 2</span>
                <span style="color:#facc15;">&#9632; Sleep Window</span>
              </span>
            </div>
            ${svgHtml}
          </div>
        </article>
      `;
    })
    .join("");

  container.querySelectorAll("[data-sleep-cell]").forEach((el) => {
    el.addEventListener("click", () => openCellModal(el.dataset.sleepCell));
  });
  container.querySelectorAll("[data-sleep-map]").forEach((el) => {
    el.addEventListener("click", () => focusSiteOnMap(el.dataset.sleepMap));
  });
}

function buildSleepingEvidenceSvg(sc, metric) {
  const series = sc.hourly_series || [];
  const W = 440;
  const H = 150;
  const padL = 38;
  const padR = 10;
  const padT = 10;
  const padB = 22;
  const plotW = W - padL - padR;
  const plotH = H - padT - padB;

  const d1Vals = series.map((h) => (metric === "dl_mb" ? h.day1_dl_mb : h.day1_prb) || 0);
  const d2Vals = series.map((h) => (metric === "dl_mb" ? h.day2_dl_mb : h.day2_prb) || 0);
  const maxVal = Math.max(10, ...d1Vals, ...d2Vals) * 1.1;

  const xOf = (hr) => padL + (hr / 23) * plotW;
  const yOf = (val) => padT + plotH - (val / maxVal) * plotH;

  const startDt = new Date(sc.sleep_start_epoch * 1000);
  const endDt = new Date(sc.sleep_end_epoch * 1000);
  const sleepStartHr = startDt.getUTCHours() + startDt.getUTCMinutes() / 60;
  const sleepEndHr = Math.min(23.5, endDt.getUTCHours() + endDt.getUTCMinutes() / 60);
  const sx = padL + (sleepStartHr / 23) * plotW;
  const sw = Math.max(8, ((sleepEndHr - sleepStartHr) / 23) * plotW);

  const d1Pts = d1Vals.map((v, i) => `${xOf(i).toFixed(1)},${yOf(v).toFixed(1)}`).join(" ");
  const d2Pts = d2Vals.map((v, i) => `${xOf(i).toFixed(1)},${yOf(v).toFixed(1)}`).join(" ");

  const yMid = (maxVal / 2).toFixed(0);
  const yTop = maxVal.toFixed(0);

  return `
    <svg viewBox="0 0 ${W} ${H}" class="sleep-svg" preserveAspectRatio="none">
      <rect x="${sx.toFixed(1)}" y="${padT}" width="${sw.toFixed(1)}" height="${plotH}" fill="rgba(250, 204, 21, 0.14)" stroke="rgba(250, 204, 21, 0.5)" stroke-dasharray="3 2" />
      <line x1="${padL}" y1="${padT}" x2="${W - padR}" y2="${padT}" stroke="#1c2942" />
      <line x1="${padL}" y1="${padT + plotH / 2}" x2="${W - padR}" y2="${padT + plotH / 2}" stroke="#1c2942" stroke-dasharray="2 3" />
      <line x1="${padL}" y1="${padT + plotH}" x2="${W - padR}" y2="${padT + plotH}" stroke="#2d3f63" />

      <text x="${padL - 4}" y="${padT + 8}" fill="#6c80a6" font-size="9" text-anchor="end" font-family="monospace">${yTop}</text>
      <text x="${padL - 4}" y="${padT + plotH / 2 + 3}" fill="#6c80a6" font-size="9" text-anchor="end" font-family="monospace">${yMid}</text>
      <text x="${padL - 4}" y="${padT + plotH}" fill="#6c80a6" font-size="9" text-anchor="end" font-family="monospace">0</text>

      <text x="${xOf(0)}" y="${H - 5}" fill="#6c80a6" font-size="9" text-anchor="start" font-family="monospace">00Z</text>
      <text x="${xOf(6)}" y="${H - 5}" fill="#6c80a6" font-size="9" text-anchor="middle" font-family="monospace">06Z</text>
      <text x="${xOf(12)}" y="${H - 5}" fill="#6c80a6" font-size="9" text-anchor="middle" font-family="monospace">12Z</text>
      <text x="${xOf(18)}" y="${H - 5}" fill="#6c80a6" font-size="9" text-anchor="middle" font-family="monospace">18Z</text>
      <text x="${xOf(23)}" y="${H - 5}" fill="#6c80a6" font-size="9" text-anchor="end" font-family="monospace">23Z</text>

      <polyline fill="none" stroke="#38bdf8" stroke-width="1.8" stroke-dasharray="4 3" points="${d1Pts}" />
      <polyline fill="none" stroke="#ef4444" stroke-width="2.1" points="${d2Pts}" />
    </svg>
  `;
}

/* ==================== Cell Drilldown Modal ==================== */

async function openCellModal(cellId) {
  const backdrop = document.getElementById("cellModalBackdrop");
  backdrop.classList.remove("hidden");
  backdrop.setAttribute("aria-hidden", "false");
  document.getElementById("modalCellTitle").textContent = `Loading ${cellId}...`;
  document.getElementById("modalCellMeta").textContent = "";
  document.getElementById("modalCellKpis").innerHTML = "";
  document.getElementById("modalCellContext").innerHTML = "";

  try {
    const data = await fetchJson(`/api/cells/${encodeURIComponent(cellId)}`);
    renderCellModal(data);
  } catch (err) {
    document.getElementById("modalCellTitle").textContent = `Error loading ${cellId}`;
    document.getElementById("modalCellMeta").textContent = err.message;
  }
}

function closeCellModal() {
  const backdrop = document.getElementById("cellModalBackdrop");
  backdrop.classList.add("hidden");
  backdrop.setAttribute("aria-hidden", "true");
}

function renderCellModal(d) {
  const c = d.cell;
  const st = d.stats;
  document.getElementById("modalCellTitle").textContent = `${c.cell_id} — 48h Five-Minute KPI Drilldown`;
  document.getElementById("modalCellMeta").textContent =
    `Site ${c.site_id} • ${c.cluster} • ${c.vendor} • ${c.band_mhz} MHz • Status: ${c.status}` +
    (c.decommissioned_utc ? ` (Decommissioned ${c.decommissioned_utc})` : "") +
    (c.is_sleeping ? " • SLEEPING SUSPECT" : "");

  const kpis = [
    { label: "Clean Intervals", val: `${st.clean_intervals} / 576` },
    { label: "Cell DL Traffic", val: `${fmtNum(st.total_traffic_gb, 2)} GB` },
    { label: "Mean PRB Util", val: st.mean_prb_pct !== null ? `${st.mean_prb_pct}%` : "--" },
    { label: "Outage / Degraded", val: `${st.outage_slots} / ${st.degraded_slots}` },
    { label: "Missing / Decomm", val: `${st.missing_slots} / ${st.decommissioned_slots}` },
  ];
  document.getElementById("modalCellKpis").innerHTML = kpis
    .map((k) => `<div class="modal-kpi-pill"><span>${k.label}</span><strong>${k.val}</strong></div>`)
    .join("");

  drawCellTrafficChart(d);
  drawCellAvailChart(d);

  const incHtml = (d.incidents || []).length
    ? d.incidents
        .map(
          (i) =>
            `<div><span class="badge ${i.planned ? "badge-planned" : "badge-unplanned"}">${esc(i.classification)}</span> <strong class="mono">${esc(i.incident_id)}</strong> (${i.duration_min}m) &bull; ${esc(i.start_utc)}</div>`
        )
        .join("")
    : `<div style="color:var(--text-muted);">No multi-interval outage incidents on this cell.</div>`;

  const mwHtml = (d.maintenance_windows || []).length
    ? d.maintenance_windows
        .map(
          (m) =>
            `<div><strong class="mono" style="color:#67e8f9;">${esc(m.ticket)}</strong> (${esc(m.activity)}) &bull; ${esc(m.start_ist)} &rarr; ${esc(m.end_ist.slice(11))} IST</div>`
        )
        .join("")
    : `<div style="color:var(--text-muted);">No scheduled maintenance windows for site ${esc(c.site_id)}.</div>`;

  const sleepHtml = d.sleeping_info
    ? `<div style="color:#fde047;"><strong>Flagged (${esc(d.sleeping_info.severity)}, score ${d.sleeping_info.score}):</strong> ${esc(d.sleeping_info.sleep_start_utc)} &rarr; ${esc(d.sleeping_info.sleep_end_utc.slice(11))} (${d.sleeping_info.sleep_duration_min}m silent with avail=300s)</div>`
    : `<div style="color:var(--text-muted);">Not flagged as a sleeping-cell suspect.</div>`;

  document.getElementById("modalCellContext").innerHTML = `
    <div class="ctx-box"><h4>Incidents Involving ${esc(c.cell_id)}</h4>${incHtml}</div>
    <div class="ctx-box"><h4>Site Maintenance &amp; Sleeping Status</h4>${mwHtml}<div style="margin-top:8px;">${sleepHtml}</div></div>
  `;
}

function drawCellTrafficChart(d) {
  const canvas = document.getElementById("drilldownTrafficCanvas");
  const ctx = canvas.getContext("2d");
  const W = canvas.width;
  const H = canvas.height;
  const padL = 48, padR = 44, padT = 14, padB = 24;
  const plotW = W - padL - padR;
  const plotH = H - padT - padB;

  ctx.fillStyle = "#070c15";
  ctx.fillRect(0, 0, W, H);

  const startEpoch = d.start_epoch;
  const numSlots = d.grid_states.length || 576;
  const maxDl = Math.max(10, ...d.series.map((r) => r.dl_mb || 0)) * 1.1;

  // Background outage/degraded/sleep shading
  d.grid_states.forEach((st, idx) => {
    if (st === "outage" || st === "degraded" || st === "decommissioned") {
      const x = padL + (idx / numSlots) * plotW;
      const bw = Math.max(2, plotW / numSlots);
      ctx.fillStyle = st === "outage" ? "rgba(239,68,68,0.22)" : st === "degraded" ? "rgba(245,158,11,0.2)" : "rgba(124,58,237,0.18)";
      ctx.fillRect(x, padT, bw, plotH);
    }
  });

  if (d.sleeping_info) {
    const sSlot = (d.sleeping_info.sleep_start_epoch - startEpoch) / d.interval_sec;
    const eSlot = (d.sleeping_info.sleep_end_epoch - startEpoch) / d.interval_sec;
    const x1 = padL + (sSlot / numSlots) * plotW;
    const x2 = padL + (eSlot / numSlots) * plotW;
    ctx.fillStyle = "rgba(250, 204, 21, 0.14)";
    ctx.fillRect(x1, padT, Math.max(4, x2 - x1), plotH);
  }

  // Grid lines & day split
  ctx.strokeStyle = "#1c2942";
  ctx.lineWidth = 1;
  [0, 0.5, 1].forEach((f) => {
    const y = padT + f * plotH;
    ctx.beginPath();
    ctx.moveTo(padL, y);
    ctx.lineTo(W - padR, y);
    ctx.stroke();
  });
  ctx.strokeStyle = "rgba(56, 189, 248, 0.45)";
  ctx.beginPath();
  ctx.moveTo(padL + 0.5 * plotW, padT);
  ctx.lineTo(padL + 0.5 * plotW, padT + plotH);
  ctx.stroke();

  // DL MB line
  ctx.strokeStyle = "#38bdf8";
  ctx.lineWidth = 1.6;
  ctx.beginPath();
  let prevSlot = -10;
  d.series.forEach((r) => {
    const slot = Math.round((r.ts_epoch - startEpoch) / d.interval_sec);
    const x = padL + (slot / numSlots) * plotW;
    const y = padT + plotH - ((r.dl_mb || 0) / maxDl) * plotH;
    if (slot - prevSlot > 2) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
    prevSlot = slot;
  });
  ctx.stroke();

  // PRB % line
  ctx.strokeStyle = "#f59e0b";
  ctx.lineWidth = 1.3;
  ctx.beginPath();
  prevSlot = -10;
  d.series.forEach((r) => {
    if (r.prb_util === null || r.prb_util === undefined) return;
    const slot = Math.round((r.ts_epoch - startEpoch) / d.interval_sec);
    const x = padL + (slot / numSlots) * plotW;
    const y = padT + plotH - (Math.min(100, r.prb_util) / 100) * plotH;
    if (slot - prevSlot > 2) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
    prevSlot = slot;
  });
  ctx.stroke();

  // Axis labels
  ctx.fillStyle = "#93a6c8";
  ctx.font = "11px monospace";
  ctx.textAlign = "right";
  ctx.fillText(`${maxDl.toFixed(0)}MB`, padL - 6, padT + 10);
  ctx.fillText("0MB", padL - 6, padT + plotH);
  ctx.textAlign = "left";
  ctx.fillStyle = "#f59e0b";
  ctx.fillText("100%", W - padR + 6, padT + 10);
  ctx.fillText("0%", W - padR + 6, padT + plotH);

  ctx.fillStyle = "#93a6c8";
  ctx.textAlign = "center";
  ["Dec 7 00Z", "Dec 7 12Z", "Dec 8 00Z", "Dec 8 12Z", "Dec 8 23:55Z"].forEach((lbl, idx) => {
    const x = padL + (idx / 4) * plotW;
    ctx.fillText(lbl, idx === 0 ? x + 22 : idx === 4 ? x - 28 : x, H - 6);
  });
}

function drawCellAvailChart(d) {
  const canvas = document.getElementById("drilldownAvailCanvas");
  const ctx = canvas.getContext("2d");
  const W = canvas.width;
  const H = canvas.height;
  const padL = 48, padR = 44, padT = 12, padB = 22;
  const plotW = W - padL - padR;
  const plotH = H - padT - padB;

  ctx.fillStyle = "#070c15";
  ctx.fillRect(0, 0, W, H);

  const startEpoch = d.start_epoch;
  const numSlots = d.grid_states.length || 576;
  const maxRrc = Math.max(10, ...d.series.map((r) => r.rrc_conn || 0)) * 1.1;

  // Maintenance window overlay
  (d.maintenance_windows || []).forEach((mw) => {
    const x1 = padL + ((mw.start_epoch - startEpoch) / (numSlots * d.interval_sec)) * plotW;
    const x2 = padL + ((mw.end_epoch - startEpoch) / (numSlots * d.interval_sec)) * plotW;
    ctx.fillStyle = "rgba(34, 211, 238, 0.16)";
    ctx.fillRect(x1, padT, Math.max(4, x2 - x1), plotH);
    ctx.strokeStyle = "rgba(34, 211, 238, 0.7)";
    ctx.strokeRect(x1, padT, Math.max(4, x2 - x1), plotH);
  });

  // Avail sec line
  ctx.strokeStyle = "#16a34a";
  ctx.lineWidth = 1.6;
  ctx.beginPath();
  let prevSlot = -10;
  d.series.forEach((r) => {
    const slot = Math.round((r.ts_epoch - startEpoch) / d.interval_sec);
    const x = padL + (slot / numSlots) * plotW;
    const y = padT + plotH - (r.avail_sec / 300) * plotH;
    if (slot - prevSlot > 2) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
    prevSlot = slot;
  });
  ctx.stroke();

  // RRC line
  ctx.strokeStyle = "#c084fc";
  ctx.lineWidth = 1.3;
  ctx.beginPath();
  prevSlot = -10;
  d.series.forEach((r) => {
    const slot = Math.round((r.ts_epoch - startEpoch) / d.interval_sec);
    const x = padL + (slot / numSlots) * plotW;
    const y = padT + plotH - (r.rrc_conn / maxRrc) * plotH;
    if (slot - prevSlot > 2) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
    prevSlot = slot;
  });
  ctx.stroke();

  ctx.fillStyle = "#86efac";
  ctx.font = "11px monospace";
  ctx.textAlign = "right";
  ctx.fillText("300s", padL - 6, padT + 10);
  ctx.fillText("0s", padL - 6, padT + plotH);

  ctx.fillStyle = "#c084fc";
  ctx.textAlign = "left";
  ctx.fillText(`${maxRrc.toFixed(0)}`, W - padR + 6, padT + 10);
  ctx.fillText("0", W - padR + 6, padT + plotH);
}
