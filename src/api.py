"""FastAPI backend and static console server for the DigiPlus NOC Handover Console."""

from __future__ import annotations

import json
import threading
from contextlib import asynccontextmanager
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from starlette.exceptions import HTTPException as StarletteHTTPException

from src.models import (
    GB_DIVISOR,
    HANDOVER_REF,
    INTERVAL_SEC,
    IST_OFFSET_SEC,
    MaintenanceWindow,
    format_utc_iso,
    load_maintenance,
)
from src.pipeline import DEFAULT_DATA_DIR, DEFAULT_OUT_DIR, INTERVAL_FIELDS, apply_late_feed, run_pipeline

BASE_DIR = Path(__file__).resolve().parent.parent
STATIC_DIR = BASE_DIR / "static"


def format_ist_str(epoch: int) -> str:
    """Format UTC epoch seconds as an IST human-readable string (YYYY-MM-DD HH:MM IST)."""
    dt = datetime.fromtimestamp(epoch + IST_OFFSET_SEC, tz=timezone.utc)
    return dt.strftime("%Y-%m-%d %H:%M IST")


class HandoverJSONResponse(JSONResponse):
    """JSONResponse that guarantees top-level handover_ref='NOC-8852' on every payload."""

    _handover_verified = True

    def __init__(self, content: Any, status_code: int = 200, **kwargs: Any) -> None:
        if isinstance(content, dict):
            payload = {"handover_ref": HANDOVER_REF, **{k: v for k, v in content.items() if k != "handover_ref"}}
        else:
            payload = {"handover_ref": HANDOVER_REF, "data": content}
        super().__init__(content=payload, status_code=status_code, **kwargs)


class NOCDataStore:
    """Thread-safe in-memory cache of pipeline outputs and maintenance metadata."""

    def __init__(
        self,
        out_dir: Path = DEFAULT_OUT_DIR,
        data_dir: Path = DEFAULT_DATA_DIR,
    ) -> None:
        self.out_dir = Path(out_dir)
        self.data_dir = Path(data_dir)
        self._lock = threading.RLock()
        self.loaded = False

        self.summary: dict[str, Any] = {}
        self.grid: dict[str, Any] = {}
        self.detection: dict[str, Any] = {}
        self.cell_series_fields: list[str] = list(INTERVAL_FIELDS)
        self.cell_series_by_id: dict[str, list[list[Any]]] = {}
        self.cells_by_id: dict[str, dict[str, Any]] = {}
        self.cell_index_by_id: dict[str, int] = {}
        self.maintenance_by_site: dict[str, list[MaintenanceWindow]] = {}
        self.maintenance_list: list[dict[str, Any]] = []
        self.incidents_enriched: list[dict[str, Any]] = []
        self.sleeping_by_id: dict[str, dict[str, Any]] = {}
        self.incidents_by_cell: dict[str, list[dict[str, Any]]] = {}
        self.grid_state_counts: dict[str, int] = {}
        self.clusters: list[str] = []
        self.vendors: list[str] = []
        self.bands: list[int] = []

    def _outputs_exist(self) -> bool:
        required = ("summary.json", "grid.json", "detection.json", "cell_series.json")
        return all((self.out_dir / name).is_file() for name in required)

    def ensure_loaded(self) -> None:
        if self.loaded:
            return
        with self._lock:
            if not self.loaded:
                self.load(force_recompute=False)

    def load(self, force_recompute: bool = False, workers: int = 4) -> None:
        """Load JSON artifacts from out/ (running pipeline + late merge if missing or forced)."""
        with self._lock:
            if force_recompute or not self._outputs_exist():
                late_file = self.data_dir / "kpi_late.csv"
                run_pipeline(
                    kpi_path=self.data_dir / "kpi_5min.csv",
                    cells_path=self.data_dir / "cells.csv",
                    maintenance_path=self.data_dir / "maintenance.csv",
                    workers=workers,
                    out_dir=self.out_dir,
                    write_outputs=True,
                    min_outage_intervals=3,
                )
                if late_file.is_file():
                    apply_late_feed(
                        late_path=late_file,
                        cells_path=self.data_dir / "cells.csv",
                        maintenance_path=self.data_dir / "maintenance.csv",
                        out_dir=self.out_dir,
                        write_outputs=True,
                        min_outage_intervals=3,
                    )

            with open(self.out_dir / "summary.json", "r", encoding="utf-8") as f:
                self.summary = json.load(f)
            with open(self.out_dir / "grid.json", "r", encoding="utf-8") as f:
                self.grid = json.load(f)
            with open(self.out_dir / "detection.json", "r", encoding="utf-8") as f:
                self.detection = json.load(f)
            with open(self.out_dir / "cell_series.json", "r", encoding="utf-8") as f:
                series_payload = json.load(f)

            self.cell_series_fields = series_payload.get("fields", list(INTERVAL_FIELDS))
            self.cell_series_by_id = series_payload.get("cells", {})

            self.maintenance_by_site = load_maintenance(self.data_dir / "maintenance.csv")
            self._build_indexes()
            self.loaded = True

    def _build_indexes(self) -> None:
        cells = self.grid.get("cells", [])
        self.cells_by_id = {c["cell_id"]: c for c in cells}
        self.cell_index_by_id = {c["cell_id"]: idx for idx, c in enumerate(cells)}

        self.clusters = sorted({c["cluster"] for c in cells})
        self.vendors = sorted({c["vendor"] for c in cells})
        self.bands = sorted({int(c["band_mhz"]) for c in cells})

        # Grid state distribution
        counts = {"ok": 0, "degraded": 0, "outage": 0, "missing": 0, "decommissioned": 0}
        for row in self.grid.get("grid", []):
            for st in row:
                counts[st] = counts.get(st, 0) + 1
        self.grid_state_counts = counts

        # Site -> (cluster, vendor) lookup from cells
        site_meta: dict[str, dict[str, str]] = {}
        for c in cells:
            if c["site_id"] not in site_meta:
                site_meta[c["site_id"]] = {"cluster": c["cluster"], "vendor": c["vendor"]}

        # Enrich incidents with IST timestamps, cluster, vendor, and index by cell
        incidents = self.detection.get("incidents", [])
        ticket_to_incidents: dict[str, list[str]] = {}
        self.incidents_by_cell = {}
        enriched_incidents: list[dict[str, Any]] = []

        for inc in incidents:
            s_meta = site_meta.get(inc["site_id"], {})
            item = {
                **inc,
                "cluster": s_meta.get("cluster", ""),
                "vendor": s_meta.get("vendor", ""),
                "start_ist": format_ist_str(inc["start_epoch"]),
                "end_ist": format_ist_str(inc["end_epoch"]),
            }
            enriched_incidents.append(item)

            if inc.get("maintenance_ticket"):
                ticket_to_incidents.setdefault(inc["maintenance_ticket"], []).append(inc["incident_id"])
            for cid in inc.get("affected_cells", []):
                self.incidents_by_cell.setdefault(cid, []).append(item)

        self.incidents_enriched = enriched_incidents

        # Flatten maintenance windows with UTC/IST metadata and slot indices
        start_epoch = int(self.grid.get("start_epoch", 0))
        num_slots = int(self.grid.get("num_slots", 0))
        mw_list: list[dict[str, Any]] = []
        for site_id, windows in sorted(self.maintenance_by_site.items()):
            s_meta = site_meta.get(site_id, {})
            for win in windows:
                start_slot = max(0, (win.start_epoch - start_epoch) // INTERVAL_SEC)
                end_slot = min(num_slots, (win.end_epoch - start_epoch) // INTERVAL_SEC)
                mw_list.append(
                    {
                        **asdict(win),
                        "cluster": s_meta.get("cluster", ""),
                        "vendor": s_meta.get("vendor", ""),
                        "start_utc": format_utc_iso(win.start_epoch),
                        "end_utc": format_utc_iso(win.end_epoch),
                        "duration_min": (win.end_epoch - win.start_epoch) // 60,
                        "start_slot": start_slot,
                        "end_slot": end_slot,
                        "matched_incident_ids": ticket_to_incidents.get(win.ticket, []),
                    }
                )
        mw_list.sort(key=lambda w: (w["start_epoch"], w["site_id"]))
        self.maintenance_list = mw_list

        # Sleeping cells indexed by cell_id
        self.sleeping_by_id = {}
        for sc in self.detection.get("sleeping_cells", []):
            self.sleeping_by_id[sc["cell_id"]] = sc


store = NOCDataStore()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    store.ensure_loaded()
    yield


app = FastAPI(
    title="DigiPlus NOC — Night Shift Handover Console",
    version="1.0.0",
    default_response_class=HandoverJSONResponse,
    lifespan=lifespan,
)


@app.middleware("http")
async def enforce_handover_ref_middleware(request: Request, call_next):
    """Ensure every JSON response returned by any endpoint contains top-level handover_ref='NOC-8852'."""
    response = await call_next(request)
    if getattr(response, "_handover_verified", False):
        return response

    content_type = response.headers.get("content-type", "")
    if "application/json" not in content_type.lower():
        return response

    body_chunks = []
    async for chunk in response.body_iterator:
        body_chunks.append(chunk)
    raw_body = b"".join(body_chunks)

    try:
        parsed = json.loads(raw_body)
        if isinstance(parsed, dict):
            patched = {"handover_ref": HANDOVER_REF, **{k: v for k, v in parsed.items() if k != "handover_ref"}}
        else:
            patched = {"handover_ref": HANDOVER_REF, "data": parsed}
        headers = {k: v for k, v in response.headers.items() if k.lower() != "content-length"}
        return HandoverJSONResponse(content=patched, status_code=response.status_code, headers=headers)
    except Exception:
        return Response(
            content=raw_body,
            status_code=response.status_code,
            headers=dict(response.headers),
            media_type=response.media_type,
        )


@app.exception_handler(StarletteHTTPException)
async def http_exception_handler(_request: Request, exc: StarletteHTTPException) -> HandoverJSONResponse:
    return HandoverJSONResponse(
        content={"detail": exc.detail, "status_code": exc.status_code},
        status_code=exc.status_code,
    )


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(_request: Request, exc: RequestValidationError) -> HandoverJSONResponse:
    return HandoverJSONResponse(
        content={"detail": "Validation error", "errors": exc.errors()},
        status_code=422,
    )


@app.exception_handler(Exception)
async def unhandled_exception_handler(_request: Request, exc: Exception) -> HandoverJSONResponse:
    return HandoverJSONResponse(
        content={"detail": f"Internal server error: {type(exc).__name__}"},
        status_code=500,
    )


if STATIC_DIR.is_dir():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/", include_in_schema=False)
async def serve_console():
    """Serve the single-page NOC web console (no authentication required)."""
    index_path = STATIC_DIR / "index.html"
    if not index_path.is_file():
        raise HTTPException(status_code=404, detail="Console frontend not found")
    return FileResponse(index_path, media_type="text/html")


@app.get("/api/health")
async def get_health() -> HandoverJSONResponse:
    store.ensure_loaded()
    return HandoverJSONResponse(
        {
            "status": "ok",
            "loaded": store.loaded,
            "num_cells": store.summary.get("num_cells", 0),
            "num_sites": store.summary.get("num_sites", 0),
            "num_slots": store.summary.get("num_slots", 0),
        }
    )


@app.post("/api/recompute")
async def recompute_pipeline(workers: int = Query(default=4, ge=1, le=16)) -> HandoverJSONResponse:
    """Re-run the KPI pipeline and refresh in-memory caches."""
    store.load(force_recompute=True, workers=workers)
    return HandoverJSONResponse(
        {
            "status": "recomputed",
            "workers": workers,
            "summary": store.summary,
        }
    )


@app.post("/api/apply-late")
async def apply_late_endpoint(min_outage_intervals: int = Query(default=3, ge=1, le=12)) -> HandoverJSONResponse:
    """Incrementally merge kpi_late.csv without re-reading kpi_5min.csv and refresh cache."""
    late_file = store.data_dir / "kpi_late.csv"
    if not late_file.is_file():
        raise HTTPException(status_code=404, detail="kpi_late.csv not found in data directory")
    with store._lock:
        apply_late_feed(
            late_path=late_file,
            cells_path=store.data_dir / "cells.csv",
            maintenance_path=store.data_dir / "maintenance.csv",
            out_dir=store.out_dir,
            write_outputs=True,
            min_outage_intervals=min_outage_intervals,
        )
        store.load(force_recompute=False)
    return HandoverJSONResponse(
        {
            "status": "late_applied",
            "summary": store.summary,
            "metrics": store.detection.get("metrics", {}),
        }
    )


@app.get("/api/summary")
async def get_summary() -> HandoverJSONResponse:
    """Return shift KPI summary, pipeline throughput, A1-A7 answers, and filter facets."""
    store.ensure_loaded()
    s = store.summary
    m = store.detection.get("metrics", {})

    answers = {
        "a1_clean_readings": s.get("clean_readings", 0),
        "a2_total_traffic_gb": s.get("total_traffic_gb", 0.0),
        "a3_unplanned_incidents": m.get("unplanned_incidents", 0),
        "a3_planned_incidents": m.get("planned_incidents", 0),
        "a3_total_incidents": m.get("total_incidents", 0),
        "a4_mean_prb_pct": s.get("mean_prb_pct", 0.0),
        "a5_sleeping_cells": m.get("sleeping_cells_count", 0),
        "a5_sleeping_cell_ids": m.get("sleeping_cell_ids", []),
        "a6_total_traffic_gb": s.get("total_traffic_gb", 0.0),
        "a7_unplanned_incidents": m.get("unplanned_incidents", 0),
    }

    return HandoverJSONResponse(
        {
            **s,
            **answers,
            "answers": answers,
            "metrics": m,
            "grid_state_counts": store.grid_state_counts,
            "maintenance_windows_count": len(store.maintenance_list),
            "facets": {
                "clusters": store.clusters,
                "vendors": store.vendors,
                "bands": store.bands,
            },
        }
    )


@app.get("/api/incidents")
async def get_incidents(
    classification: str = Query(default="all", pattern="^(all|planned|unplanned)$"),
    site_id: Optional[str] = Query(default=None),
    search: Optional[str] = Query(default=None),
) -> HandoverJSONResponse:
    """Return planned & unplanned site incidents along with all maintenance windows."""
    store.ensure_loaded()
    items = store.incidents_enriched

    if classification != "all":
        items = [inc for inc in items if inc["classification"] == classification]

    if site_id:
        site_norm = site_id.strip().upper()
        items = [inc for inc in items if inc["site_id"].upper() == site_norm]

    if search:
        q = search.strip().lower()
        items = [
            inc
            for inc in items
            if q in inc["incident_id"].lower()
            or q in inc["site_id"].lower()
            or (inc.get("maintenance_ticket") or "").lower().find(q) != -1
            or (inc.get("maintenance_activity") or "").lower().find(q) != -1
            or any(q in cid.lower() for cid in inc.get("affected_cells", []))
        ]

    return HandoverJSONResponse(
        {
            "total": len(items),
            "planned_count": sum(1 for inc in items if inc["planned"]),
            "unplanned_count": sum(1 for inc in items if not inc["planned"]),
            "incidents": items,
            "maintenance_windows": store.maintenance_list,
        }
    )


@app.get("/api/grid")
async def get_grid(
    cluster: Optional[str] = Query(default=None),
    vendor: Optional[str] = Query(default=None),
    site_id: Optional[str] = Query(default=None),
    status: Optional[str] = Query(default=None),
    search: Optional[str] = Query(default=None),
    issues_only: bool = Query(default=False),
) -> HandoverJSONResponse:
    """Return 480x576 network grid matrix (optionally filtered) and maintenance overlays."""
    store.ensure_loaded()
    all_cells = store.grid.get("cells", [])
    all_grid = store.grid.get("grid", [])
    sleeping_ids = set(store.sleeping_by_id.keys())

    cluster_q = cluster.strip().upper() if cluster else None
    vendor_q = vendor.strip().upper() if vendor else None
    site_q = site_id.strip().upper() if site_id else None
    status_q = status.strip().lower() if status else None
    search_q = search.strip().lower() if search else None

    filtered_cells: list[dict[str, Any]] = []
    filtered_grid: list[list[str]] = []
    filtered_site_to_rows: dict[str, list[int]] = {}

    for idx, cell in enumerate(all_cells):
        if cluster_q and cell["cluster"].upper() != cluster_q:
            continue
        if vendor_q and cell["vendor"].upper() != vendor_q:
            continue
        if site_q and cell["site_id"].upper() != site_q:
            continue
        if search_q and (
            search_q not in cell["cell_id"].lower()
            and search_q not in cell["site_id"].lower()
            and search_q not in cell["cluster"].lower()
        ):
            continue

        row = all_grid[idx]
        if status_q:
            if status_q == "sleeping":
                if cell["cell_id"] not in sleeping_ids:
                    continue
            elif status_q not in row and cell["status"].lower() != status_q:
                continue

        if issues_only:
            has_issue = (
                cell["cell_id"] in sleeping_ids
                or cell["status"] == "decommissioned"
                or any(st in ("outage", "degraded", "decommissioned") for st in row)
            )
            if not has_issue:
                continue

        out_row_idx = len(filtered_cells)
        filtered_cells.append(
            {
                **cell,
                "is_sleeping": cell["cell_id"] in sleeping_ids,
            }
        )
        filtered_grid.append(row)
        filtered_site_to_rows.setdefault(cell["site_id"], []).append(out_row_idx)

    maintenance_overlays = []
    for mw in store.maintenance_list:
        row_indices = filtered_site_to_rows.get(mw["site_id"])
        if row_indices:
            maintenance_overlays.append(
                {
                    **mw,
                    "row_indices": row_indices,
                }
            )

    return HandoverJSONResponse(
        {
            "start_epoch": store.grid.get("start_epoch"),
            "end_epoch": store.grid.get("end_epoch"),
            "interval_sec": store.grid.get("interval_sec", INTERVAL_SEC),
            "num_cells": len(filtered_cells),
            "total_cells": store.grid.get("num_cells", len(all_cells)),
            "num_slots": store.grid.get("num_slots", 0),
            "timestamps": store.grid.get("timestamps", []),
            "cells": filtered_cells,
            "grid": filtered_grid,
            "maintenance_overlays": maintenance_overlays,
            "sleeping_cell_ids": sorted(sleeping_ids),
        }
    )


@app.get("/api/sleeping-cells")
async def get_sleeping_cells() -> HandoverJSONResponse:
    """Return sleeping-cell suspects with Day 1 vs Day 2 evidence and hourly comparison series."""
    store.ensure_loaded()
    enriched: list[dict[str, Any]] = []
    for sc in store.detection.get("sleeping_cells", []):
        d1_dl = sc["day1_window"]["dl_bytes"]
        d2_dl = sc["day2_window"]["dl_bytes"]
        dl_drop_pct = round(((d1_dl - d2_dl) / d1_dl) * 100.0, 2) if d1_dl > 0 else 0.0
        d1_prb = sc["day1_window"]["prb_mean"]
        d2_prb = sc["day2_window"]["prb_mean"]
        prb_drop_pct = round(((d1_prb - d2_prb) / d1_prb) * 100.0, 2) if d1_prb > 0 else 0.0

        enriched.append(
            {
                **sc,
                "sleep_start_ist": format_ist_str(sc["sleep_start_epoch"]),
                "sleep_end_ist": format_ist_str(sc["sleep_end_epoch"]),
                "window_dl_drop_pct": dl_drop_pct,
                "window_prb_drop_pct": prb_drop_pct,
            }
        )

    return HandoverJSONResponse(
        {
            "count": len(enriched),
            "sleeping_cells": enriched,
        }
    )


@app.get("/api/cells/{cell_id}")
async def get_cell_detail(cell_id: str) -> HandoverJSONResponse:
    """Return 5-minute time series, 576-slot grid states, incidents, and sleeping info for a cell."""
    store.ensure_loaded()
    meta = store.cells_by_id.get(cell_id)
    if meta is None:
        raise HTTPException(status_code=404, detail=f"Cell '{cell_id}' not found")

    idx = store.cell_index_by_id[cell_id]
    grid_row = store.grid.get("grid", [])[idx]
    raw_records = store.cell_series_by_id.get(cell_id, [])

    series = []
    total_dl_bytes = 0
    prb_sum = 0.0
    prb_count = 0
    outage_slots = 0
    degraded_slots = 0

    for rec in raw_records:
        ts_epoch = int(rec[0])
        dl_delta = int(rec[3])
        prb_val = float(rec[4]) if rec[4] is not None else None
        avail_sec = int(rec[8])
        total_dl_bytes += dl_delta
        if prb_val is not None:
            prb_sum += prb_val
            prb_count += 1
        if avail_sec == 0:
            outage_slots += 1
        elif avail_sec < INTERVAL_SEC:
            degraded_slots += 1

        series.append(
            {
                "ts_epoch": ts_epoch,
                "ts_utc": format_utc_iso(ts_epoch),
                "ts_ist": format_ist_str(ts_epoch),
                "ingest_seq": int(rec[1]),
                "dl_bytes_total": int(rec[2]),
                "dl_bytes_delta": dl_delta,
                "dl_mb": round(dl_delta / 1_000_000, 3),
                "prb_util": round(prb_val, 3) if prb_val is not None else None,
                "rrc_conn": int(rec[5]),
                "drop_calls": int(rec[6]),
                "call_attempts": int(rec[7]),
                "avail_sec": avail_sec,
                "counter_reset": bool(rec[9]),
            }
        )

    site_mw = []
    for win in store.maintenance_by_site.get(meta["site_id"], []):
        site_mw.append(
            {
                **asdict(win),
                "start_utc": format_utc_iso(win.start_epoch),
                "end_utc": format_utc_iso(win.end_epoch),
            }
        )

    decomm_epoch = meta.get("decommissioned_epoch")
    return HandoverJSONResponse(
        {
            "cell": {
                **meta,
                "decommissioned_utc": format_utc_iso(decomm_epoch) if decomm_epoch else None,
                "is_sleeping": cell_id in store.sleeping_by_id,
            },
            "stats": {
                "clean_intervals": len(raw_records),
                "total_traffic_gb": round(total_dl_bytes / GB_DIVISOR, 4),
                "mean_prb_pct": round(prb_sum / prb_count, 2) if prb_count > 0 else None,
                "outage_slots": outage_slots,
                "degraded_slots": degraded_slots,
                "missing_slots": sum(1 for s in grid_row if s == "missing"),
                "decommissioned_slots": sum(1 for s in grid_row if s == "decommissioned"),
            },
            "start_epoch": store.grid.get("start_epoch"),
            "interval_sec": INTERVAL_SEC,
            "timestamps": store.grid.get("timestamps", []),
            "grid_states": grid_row,
            "fields": store.cell_series_fields,
            "series": series,
            "incidents": store.incidents_by_cell.get(cell_id, []),
            "maintenance_windows": site_mw,
            "sleeping_info": store.sleeping_by_id.get(cell_id),
        }
    )
