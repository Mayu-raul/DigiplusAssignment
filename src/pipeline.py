"""Streaming NOC KPI pipeline with deterministic site sharding and bounded queues.

Implements:
- Row-by-row CSV streaming (never loads kpi_5min.csv into memory)
- Deterministic site_id sharding via zlib.crc32 so all 3 cells of a site
  reside in the same worker (enabling site-level incident correlation)
- Bounded multiprocessing.Queue IPC safe for Windows 'spawn' semantics
- R1: Deduplication by (cell_id, ts_epoch) keeping highest ingest_seq
- R2: 2-hour streaming watermark (7200s) bounded per-cell window + EOF flush
- R3: dl_bytes_total running odometer delta with counter-restart handling
- R7: Vendor CHARLIE prb_util normalization (0..1 -> 0..100), skipping empties
"""

from __future__ import annotations

import argparse
import csv
import json
import multiprocessing as mp
import time
import zlib
from dataclasses import asdict
from pathlib import Path
from typing import Any, Optional

from src.models import (
    GB_DIVISOR,
    HANDOVER_REF,
    INTERVAL_SEC,
    WATERMARK_SEC,
    CellMeta,
    CleanInterval,
    MaintenanceWindow,
    format_utc_iso,
    load_cells,
    load_maintenance,
    parse_utc_iso,
)

DEFAULT_DATA_DIR = Path(__file__).resolve().parent.parent / "data"
DEFAULT_OUT_DIR = Path(__file__).resolve().parent.parent / "out"
DEFAULT_QUEUE_MAXSIZE = 32
DEFAULT_BATCH_SIZE = 512

# Tuple layout for finalized interval records exchanged between worker and parent:
# (ts_epoch, ingest_seq, dl_bytes_total, dl_bytes_delta, prb_util,
#  rrc_conn, drop_calls, call_attempts, avail_sec, counter_reset)
INTERVAL_FIELDS = [
    "ts_epoch",
    "ingest_seq",
    "dl_bytes_total",
    "dl_bytes_delta",
    "prb_util",
    "rrc_conn",
    "drop_calls",
    "call_attempts",
    "avail_sec",
    "counter_reset",
]


def shard_for_site(site_id: str, workers: int) -> int:
    """Deterministically map a site_id to a worker index in [0, workers)."""
    if workers <= 1:
        return 0
    return zlib.crc32(site_id.encode("utf-8")) % workers


def _finalize_cell_interval(
    cell_meta: CellMeta,
    ts_epoch: int,
    raw_row: tuple[int, int, str, int, int, int, int],
    prev_dl_by_cell: dict[str, int],
    stats: dict[str, Any],
) -> tuple:
    """Apply R3 (odometer delta) and R7 (CHARLIE PRB scaling) to one chronological reading."""
    ingest_seq, dl_total, prb_str, rrc_conn, drop_calls, call_attempts, avail_sec = raw_row
    cell_id = cell_meta.cell_id

    # R3: Running dl_bytes_total counter -> interval traffic volume
    prev_dl = prev_dl_by_cell.get(cell_id)
    if prev_dl is None:
        dl_delta = 0
        counter_reset = False
    elif dl_total >= prev_dl:
        dl_delta = dl_total - prev_dl
        counter_reset = False
    else:
        # Counter reset / device restart: current counter value is traffic since restart
        dl_delta = dl_total
        counter_reset = True
        stats["counter_restarts"] += 1

    prev_dl_by_cell[cell_id] = dl_total
    stats["total_traffic_bytes"] += dl_delta
    stats["clean_readings"] += 1

    # R7: prb_util normalization (skip empty strings; CHARLIE reports 0..1 fraction)
    if prb_str == "":
        prb_val: Optional[float] = None
    else:
        prb_val = float(prb_str)
        if cell_meta.vendor == "CHARLIE":
            prb_val *= 100.0
        stats["prb_sum"] += prb_val
        stats["prb_count"] += 1

    return (
        ts_epoch,
        ingest_seq,
        dl_total,
        dl_delta,
        prb_val,
        rrc_conn,
        drop_calls,
        call_attempts,
        avail_sec,
        counter_reset,
    )


def _flush_cell_buffer(
    cell_meta: CellMeta,
    cell_buf: dict[int, tuple[int, int, str, int, int, int, int]],
    cutoff_epoch: Optional[int],
    prev_dl_by_cell: dict[str, int],
    last_finalized_ts: dict[str, int],
    out_records: list[tuple],
    stats: dict[str, Any],
) -> None:
    """Finalize buffered intervals with ts_epoch <= cutoff_epoch (or all if cutoff is None)."""
    if not cell_buf:
        return

    if cutoff_epoch is None:
        ready_ts = sorted(cell_buf.keys())
    else:
        ready_ts = sorted(ts for ts in cell_buf if ts <= cutoff_epoch)

    if not ready_ts:
        return

    for ts_epoch in ready_ts:
        raw_row = cell_buf.pop(ts_epoch)
        rec = _finalize_cell_interval(cell_meta, ts_epoch, raw_row, prev_dl_by_cell, stats)
        out_records.append(rec)
        last_finalized_ts[cell_meta.cell_id] = ts_epoch


def _worker_main(
    worker_id: int,
    in_queue: mp.Queue,
    result_queue: mp.Queue,
    worker_cells: dict[str, CellMeta],
) -> None:
    """Top-level worker process entrypoint (Windows 'spawn' compatible).

    Maintains per-cell bounded buffers, applies R1 dedup, flushes on R2 watermarks,
    and finalizes intervals chronologically with R3 and R7.
    """
    buffers: dict[str, dict[int, tuple[int, int, str, int, int, int, int]]] = {
        cid: {} for cid in worker_cells
    }
    prev_dl_by_cell: dict[str, int] = {}
    last_finalized_ts: dict[str, int] = {}
    finalized: dict[str, list[tuple]] = {cid: [] for cid in worker_cells}

    stats: dict[str, Any] = {
        "clean_readings": 0,
        "duplicates_dropped": 0,
        "late_dropped": 0,
        "counter_restarts": 0,
        "total_traffic_bytes": 0,
        "prb_sum": 0.0,
        "prb_count": 0,
    }

    while True:
        msg_type, payload = in_queue.get()

        if msg_type == "DATA":
            for raw in payload:
                seq_s, ts_epoch, cell_id, dl_s, prb_s, rrc_s, drop_s, att_s, avail_s = raw
                last_ts = last_finalized_ts.get(cell_id)
                if last_ts is not None and ts_epoch <= last_ts:
                    stats["late_dropped"] += 1
                    continue

                ingest_seq = int(seq_s)
                cell_buf = buffers[cell_id]
                existing = cell_buf.get(ts_epoch)
                if existing is not None:
                    stats["duplicates_dropped"] += 1
                    if ingest_seq <= existing[0]:
                        continue

                # R1: Keep highest ingest_seq per (cell_id, ts_epoch)
                cell_buf[ts_epoch] = (
                    ingest_seq,
                    int(dl_s),
                    prb_s,
                    int(rrc_s),
                    int(drop_s),
                    int(att_s),
                    int(avail_s),
                )

        elif msg_type == "WATERMARK":
            watermark_epoch: int = payload
            for cell_id, cell_meta in worker_cells.items():
                _flush_cell_buffer(
                    cell_meta=cell_meta,
                    cell_buf=buffers[cell_id],
                    cutoff_epoch=watermark_epoch,
                    prev_dl_by_cell=prev_dl_by_cell,
                    last_finalized_ts=last_finalized_ts,
                    out_records=finalized[cell_id],
                    stats=stats,
                )

        elif msg_type == "EOF":
            for cell_id, cell_meta in worker_cells.items():
                _flush_cell_buffer(
                    cell_meta=cell_meta,
                    cell_buf=buffers[cell_id],
                    cutoff_epoch=None,
                    prev_dl_by_cell=prev_dl_by_cell,
                    last_finalized_ts=last_finalized_ts,
                    out_records=finalized[cell_id],
                    stats=stats,
                )
            break

    result_queue.put((worker_id, stats, finalized))


def _build_grid_and_site_outages(
    cells: dict[str, CellMeta],
    maintenance: dict[str, list[MaintenanceWindow]],
    cell_records: dict[str, list[tuple]],
    start_epoch: int,
    num_slots: int,
) -> dict[str, Any]:
    """Build 480x576 cell state grid and per-site 3-cell outage arrays."""
    ordered_cells = sorted(cells.values(), key=lambda c: (c.site_id, c.cell_id))
    timestamps = [format_utc_iso(start_epoch + i * INTERVAL_SEC) for i in range(num_slots)]

    grid: list[list[str]] = []
    site_outages: dict[str, dict[str, Any]] = {}

    for cell in ordered_cells:
        row_states = ["missing"] * num_slots
        outage_arr = [0] * num_slots

        if cell.decommissioned_epoch is not None:
            for slot in range(num_slots):
                if start_epoch + slot * INTERVAL_SEC >= cell.decommissioned_epoch:
                    row_states[slot] = "decommissioned"

        for rec in cell_records.get(cell.cell_id, ()):
            ts_epoch = rec[0]
            avail_sec = rec[8]
            slot = (ts_epoch - start_epoch) // INTERVAL_SEC
            if not (0 <= slot < num_slots):
                continue

            if cell.decommissioned_epoch is not None and ts_epoch >= cell.decommissioned_epoch:
                row_states[slot] = "decommissioned"
                continue

            if avail_sec == 0:
                row_states[slot] = "outage"
                outage_arr[slot] = 1
            elif avail_sec < INTERVAL_SEC:
                row_states[slot] = "degraded"
            else:
                row_states[slot] = "ok"

        grid.append(row_states)

        site_entry = site_outages.get(cell.site_id)
        if site_entry is None:
            site_wins = maintenance.get(cell.site_id, [])
            site_entry = {
                "site_id": cell.site_id,
                "cluster": cell.cluster,
                "vendor": cell.vendor,
                "cell_ids": [],
                "outage_arrays": [],
                "maintenance_windows": [asdict(w) for w in site_wins],
            }
            site_outages[cell.site_id] = site_entry

        site_entry["cell_ids"].append(cell.cell_id)
        site_entry["outage_arrays"].append(outage_arr)

    return {
        "handover_ref": HANDOVER_REF,
        "start_epoch": start_epoch,
        "end_epoch": start_epoch + (num_slots - 1) * INTERVAL_SEC,
        "interval_sec": INTERVAL_SEC,
        "num_cells": len(ordered_cells),
        "num_slots": num_slots,
        "timestamps": timestamps,
        "cells": [asdict(c) for c in ordered_cells],
        "grid": grid,
        "site_outages": site_outages,
    }


def _try_run_detection(
    cells: dict[str, CellMeta],
    maintenance: dict[str, list[MaintenanceWindow]],
    cell_records: dict[str, list[tuple]],
    grid_data: dict[str, Any],
    detector: Any = None,
    min_outage_intervals: Optional[int] = None,
) -> Optional[dict[str, Any]]:
    """Invoke src.detection if supplied or importable; return None if unavailable."""
    mod = detector
    if mod is None:
        try:
            from src import detection as mod  # type: ignore
        except ImportError:
            return None

    kwargs: dict[str, Any] = {}
    if min_outage_intervals is not None:
        kwargs["min_outage_intervals"] = min_outage_intervals

    if hasattr(mod, "run_detection"):
        return mod.run_detection(
            cells=cells,
            maintenance=maintenance,
            cell_records=cell_records,
            grid_data=grid_data,
            **kwargs,
        )
    if hasattr(mod, "analyze_pipeline_outputs"):
        return mod.analyze_pipeline_outputs(
            cells=cells,
            maintenance=maintenance,
            cell_records=cell_records,
            grid_data=grid_data,
        )
    return None


def records_to_clean_intervals(
    cells: dict[str, CellMeta],
    cell_records: dict[str, list[tuple]],
) -> dict[str, list[CleanInterval]]:
    """Convert compact finalized tuples into typed CleanInterval objects."""
    typed: dict[str, list[CleanInterval]] = {}
    for cell_id, recs in cell_records.items():
        site_id = cells[cell_id].site_id
        typed[cell_id] = [
            CleanInterval(
                cell_id=cell_id,
                site_id=site_id,
                ts_epoch=r[0],
                ingest_seq=r[1],
                dl_bytes_total=r[2],
                dl_bytes_delta=r[3],
                prb_util=r[4],
                rrc_conn=r[5],
                drop_calls=r[6],
                call_attempts=r[7],
                avail_sec=r[8],
                counter_reset=r[9],
            )
            for r in recs
        ]
    return typed


def run_pipeline(
    kpi_path: str | Path = DEFAULT_DATA_DIR / "kpi_5min.csv",
    cells_path: str | Path = DEFAULT_DATA_DIR / "cells.csv",
    maintenance_path: str | Path = DEFAULT_DATA_DIR / "maintenance.csv",
    workers: int = 4,
    out_dir: str | Path = DEFAULT_OUT_DIR,
    write_outputs: bool = True,
    batch_size: int = DEFAULT_BATCH_SIZE,
    queue_maxsize: int = DEFAULT_QUEUE_MAXSIZE,
    detector: Any = None,
    min_outage_intervals: Optional[int] = None,
) -> dict[str, Any]:
    """Stream kpi_5min.csv row-by-row through site-sharded workers and emit clean metrics."""
    if workers < 1:
        raise ValueError(f"workers must be >= 1, got {workers}")

    t_start = time.perf_counter()

    cells = load_cells(cells_path)
    maintenance = load_maintenance(maintenance_path)

    # Precompute deterministic site -> shard mapping (zlib.crc32(site_id) % workers)
    site_to_shard: dict[str, int] = {}
    worker_cells: list[dict[str, CellMeta]] = [{} for _ in range(workers)]
    for cell in cells.values():
        shard = site_to_shard.get(cell.site_id)
        if shard is None:
            shard = shard_for_site(cell.site_id, workers)
            site_to_shard[cell.site_id] = shard
        worker_cells[shard][cell.cell_id] = cell

    cell_to_shard = {cid: site_to_shard[c.site_id] for cid, c in cells.items()}

    ctx = mp.get_context("spawn")
    in_queues: list[mp.Queue] = [ctx.Queue(maxsize=queue_maxsize) for _ in range(workers)]
    result_queue: mp.Queue = ctx.Queue()

    procs: list[mp.Process] = []
    for wid in range(workers):
        proc = ctx.Process(
            target=_worker_main,
            args=(wid, in_queues[wid], result_queue, worker_cells[wid]),
        )
        proc.start()
        procs.append(proc)

    batches: list[list[tuple]] = [[] for _ in range(workers)]
    raw_rows = 0
    min_ts: Optional[int] = None
    max_ts: Optional[int] = None
    last_watermark: Optional[int] = None

    # Stream kpi_5min.csv strictly row-by-row
    with open(kpi_path, "r", newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        if header is None:
            raise ValueError(f"Empty KPI file: {kpi_path}")

        for row in reader:
            raw_rows += 1
            cell_id = row[2]
            shard = cell_to_shard.get(cell_id)
            if shard is None:
                continue

            ts_epoch = parse_utc_iso(row[1])
            if min_ts is None or ts_epoch < min_ts:
                min_ts = ts_epoch
            if max_ts is None or ts_epoch > max_ts:
                max_ts = ts_epoch

            batch = batches[shard]
            batch.append((
                row[0],
                ts_epoch,
                cell_id,
                row[3],
                row[4],
                row[5],
                row[6],
                row[7],
                row[8],
            ))
            if len(batch) >= batch_size:
                in_queues[shard].put(("DATA", batch))
                batches[shard] = []

            # Advance R2 streaming watermark periodically when max_ts progresses by >= 1 interval.
            # Flush pending per-shard batches first so rows already read precede the watermark.
            watermark = max_ts - WATERMARK_SEC
            if last_watermark is None or watermark >= last_watermark + INTERVAL_SEC:
                last_watermark = watermark
                for s_idx, q in enumerate(in_queues):
                    if batches[s_idx]:
                        q.put(("DATA", batches[s_idx]))
                        batches[s_idx] = []
                    q.put(("WATERMARK", watermark))

    # Flush trailing batches and signal EOF
    for shard, batch in enumerate(batches):
        if batch:
            in_queues[shard].put(("DATA", batch))
        in_queues[shard].put(("EOF", None))

    # Drain result_queue BEFORE joining workers to avoid pipe deadlock on large payloads
    merged_stats = {
        "clean_readings": 0,
        "duplicates_dropped": 0,
        "late_dropped": 0,
        "counter_restarts": 0,
        "total_traffic_bytes": 0,
        "prb_sum": 0.0,
        "prb_count": 0,
    }
    cell_records: dict[str, list[tuple]] = {}

    for _ in range(workers):
        _wid, w_stats, w_records = result_queue.get()
        for k in merged_stats:
            merged_stats[k] += w_stats[k]
        cell_records.update(w_records)

    for proc in procs:
        proc.join()
        if proc.exitcode != 0:
            raise RuntimeError(f"Worker process {proc.pid} exited with code {proc.exitcode}")

    elapsed_sec = time.perf_counter() - t_start
    throughput = raw_rows / elapsed_sec if elapsed_sec > 0 else 0.0

    start_epoch = min_ts if min_ts is not None else 0
    end_epoch = max_ts if max_ts is not None else 0
    num_slots = ((end_epoch - start_epoch) // INTERVAL_SEC + 1) if max_ts is not None else 0

    total_bytes = merged_stats["total_traffic_bytes"]
    prb_count = merged_stats["prb_count"]
    mean_prb_pct = (merged_stats["prb_sum"] / prb_count) if prb_count > 0 else 0.0

    summary: dict[str, Any] = {
        "handover_ref": HANDOVER_REF,
        "workers": workers,
        "raw_rows": raw_rows,
        "clean_readings": merged_stats["clean_readings"],
        "duplicates_dropped": merged_stats["duplicates_dropped"],
        "late_dropped": merged_stats["late_dropped"],
        "counter_restarts": merged_stats["counter_restarts"],
        "total_traffic_bytes": total_bytes,
        "total_traffic_gb": round(total_bytes / GB_DIVISOR, 6),
        "mean_prb_pct": round(mean_prb_pct, 6),
        "prb_samples": prb_count,
        "start_epoch": start_epoch,
        "end_epoch": end_epoch,
        "start_utc": format_utc_iso(start_epoch) if max_ts is not None else None,
        "end_utc": format_utc_iso(end_epoch) if max_ts is not None else None,
        "num_cells": len(cells),
        "num_sites": len(site_to_shard),
        "num_slots": num_slots,
        "elapsed_sec": round(elapsed_sec, 4),
        "throughput_rows_per_sec": round(throughput, 1),
    }

    grid_data = _build_grid_and_site_outages(
        cells=cells,
        maintenance=maintenance,
        cell_records=cell_records,
        start_epoch=start_epoch,
        num_slots=num_slots,
    )

    detection_result = _try_run_detection(
        cells=cells,
        maintenance=maintenance,
        cell_records=cell_records,
        grid_data=grid_data,
        detector=detector,
        min_outage_intervals=min_outage_intervals,
    )

    if write_outputs:
        out_path = Path(out_dir)
        out_path.mkdir(parents=True, exist_ok=True)

        with open(out_path / "summary.json", "w", encoding="utf-8") as f:
            json.dump(summary, f, indent=2)

        with open(out_path / "grid.json", "w", encoding="utf-8") as f:
            json.dump(grid_data, f)

        series_payload = {
            "handover_ref": HANDOVER_REF,
            "fields": INTERVAL_FIELDS,
            "cells": {cid: cell_records.get(cid, []) for cid in sorted(cells)},
        }
        with open(out_path / "cell_series.json", "w", encoding="utf-8") as f:
            json.dump(series_payload, f)

        if detection_result is not None:
            with open(out_path / "detection.json", "w", encoding="utf-8") as f:
                json.dump(detection_result, f, indent=2)

    return {
        "summary": summary,
        "grid": grid_data,
        "cell_records": cell_records,
        "detection": detection_result,
    }


def _parse_prb_value(prb_str: str, vendor: str) -> Optional[float]:
    """Parse prb_util string per R7 (skip empty; scale CHARLIE 0..1 -> 0..100)."""
    s = prb_str.strip()
    if s == "":
        return None
    val = float(s)
    if vendor == "CHARLIE":
        val *= 100.0
    return val


def _recompute_cell_odometer(records: list[tuple]) -> list[tuple]:
    """Sort a cell's intervals chronologically and recompute R3 dl_bytes_delta & counter_reset."""
    ordered = sorted(records, key=lambda r: r[0])
    recomputed: list[tuple] = []
    prev_dl: Optional[int] = None
    for rec in ordered:
        ts_epoch, ingest_seq, dl_total = rec[0], rec[1], rec[2]
        if prev_dl is None:
            dl_delta = 0
            counter_reset = False
        elif dl_total >= prev_dl:
            dl_delta = dl_total - prev_dl
            counter_reset = False
        else:
            dl_delta = dl_total
            counter_reset = True
        prev_dl = dl_total
        recomputed.append((
            ts_epoch,
            ingest_seq,
            dl_total,
            dl_delta,
            rec[4],
            rec[5],
            rec[6],
            rec[7],
            rec[8],
            counter_reset,
        ))
    return recomputed


def apply_late_feed(
    late_path: str | Path = DEFAULT_DATA_DIR / "kpi_late.csv",
    cells_path: str | Path = DEFAULT_DATA_DIR / "cells.csv",
    maintenance_path: str | Path = DEFAULT_DATA_DIR / "maintenance.csv",
    out_dir: str | Path = DEFAULT_OUT_DIR,
    write_outputs: bool = True,
    detector: Any = None,
    min_outage_intervals: int = 3,
) -> dict[str, Any]:
    """Incrementally merge late collector rows into persisted state without re-reading kpi_5min.csv."""
    t_start = time.perf_counter()
    out_path = Path(out_dir)
    summary_file = out_path / "summary.json"
    series_file = out_path / "cell_series.json"
    if not summary_file.is_file() or not series_file.is_file():
        raise FileNotFoundError(
            f"Persisted pipeline outputs missing in {out_path}; run initial pipeline first."
        )

    cells = load_cells(cells_path)
    maintenance = load_maintenance(maintenance_path)

    with open(summary_file, "r", encoding="utf-8") as f:
        prev_summary = json.load(f)
    with open(series_file, "r", encoding="utf-8") as f:
        series_payload = json.load(f)

    cell_records: dict[str, list[tuple]] = {
        cid: [tuple(r) for r in recs]
        for cid, recs in series_payload.get("cells", {}).items()
    }

    # Stream kpi_late.csv row-by-row (bypassing 2h watermark since rows are >2h late)
    late_by_cell: dict[str, dict[int, tuple]] = {}
    late_raw_rows = 0
    late_intra_dups = 0
    with open(late_path, "r", newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        if header is None:
            raise ValueError(f"Empty late KPI file: {late_path}")
        for row in reader:
            late_raw_rows += 1
            cell_id = row[2]
            cell_meta = cells.get(cell_id)
            if cell_meta is None:
                continue
            ts_epoch = parse_utc_iso(row[1])
            ingest_seq = int(row[0])
            dl_total = int(row[3])
            prb_val = _parse_prb_value(row[4], cell_meta.vendor)
            candidate = (
                ts_epoch,
                ingest_seq,
                dl_total,
                0,
                prb_val,
                int(row[5]),
                int(row[6]),
                int(row[7]),
                int(row[8]),
                False,
            )
            cell_bucket = late_by_cell.setdefault(cell_id, {})
            existing_late = cell_bucket.get(ts_epoch)
            if existing_late is None:
                cell_bucket[ts_epoch] = candidate
            else:
                late_intra_dups += 1
                if ingest_seq > existing_late[1]:
                    cell_bucket[ts_epoch] = candidate

    # Merge into persisted intervals only for cells touched by late feed, then recompute R3
    late_inserted = 0
    late_replaced = 0
    late_ignored_stale = 0
    for cell_id, incoming_map in late_by_cell.items():
        merged_map = {rec[0]: rec for rec in cell_records.get(cell_id, ())}
        for ts_epoch, candidate in incoming_map.items():
            cur = merged_map.get(ts_epoch)
            if cur is None:
                merged_map[ts_epoch] = candidate
                late_inserted += 1
            elif candidate[1] > cur[1]:
                merged_map[ts_epoch] = candidate
                late_replaced += 1
            else:
                late_ignored_stale += 1
        cell_records[cell_id] = _recompute_cell_odometer(list(merged_map.values()))

    # Re-aggregate network totals directly from in-memory cell_records
    clean_readings = 0
    counter_restarts = 0
    total_bytes = 0
    prb_sum = 0.0
    prb_count = 0
    min_ts: Optional[int] = None
    max_ts: Optional[int] = None

    for recs in cell_records.values():
        clean_readings += len(recs)
        for rec in recs:
            ts_ep = rec[0]
            if min_ts is None or ts_ep < min_ts:
                min_ts = ts_ep
            if max_ts is None or ts_ep > max_ts:
                max_ts = ts_ep
            total_bytes += rec[3]
            if rec[9]:
                counter_restarts += 1
            if rec[4] is not None:
                prb_sum += rec[4]
                prb_count += 1

    start_epoch = min_ts if min_ts is not None else int(prev_summary.get("start_epoch", 0))
    end_epoch = max_ts if max_ts is not None else int(prev_summary.get("end_epoch", 0))
    num_slots = ((end_epoch - start_epoch) // INTERVAL_SEC + 1) if max_ts is not None else 0
    mean_prb_pct = (prb_sum / prb_count) if prb_count > 0 else 0.0
    elapsed_sec = time.perf_counter() - t_start

    grid_data = _build_grid_and_site_outages(
        cells=cells,
        maintenance=maintenance,
        cell_records=cell_records,
        start_epoch=start_epoch,
        num_slots=num_slots,
    )
    detection_result = _try_run_detection(
        cells=cells,
        maintenance=maintenance,
        cell_records=cell_records,
        grid_data=grid_data,
        detector=detector,
        min_outage_intervals=min_outage_intervals,
    )

    summary: dict[str, Any] = {
        **prev_summary,
        "handover_ref": HANDOVER_REF,
        "clean_readings": clean_readings,
        "counter_restarts": counter_restarts,
        "total_traffic_bytes": total_bytes,
        "total_traffic_gb": round(total_bytes / GB_DIVISOR, 6),
        "mean_prb_pct": round(mean_prb_pct, 6),
        "prb_samples": prb_count,
        "start_epoch": start_epoch,
        "end_epoch": end_epoch,
        "start_utc": format_utc_iso(start_epoch) if max_ts is not None else prev_summary.get("start_utc"),
        "end_utc": format_utc_iso(end_epoch) if max_ts is not None else prev_summary.get("end_utc"),
        "num_slots": num_slots,
        "change_request": {
            "late_file": Path(late_path).name,
            "late_rows_read": late_raw_rows,
            "late_intra_dups": late_intra_dups,
            "late_inserted": late_inserted,
            "late_replaced": late_replaced,
            "late_ignored_stale": late_ignored_stale,
            "cells_touched": len(late_by_cell),
            "min_outage_intervals": min_outage_intervals,
            "merge_elapsed_sec": round(elapsed_sec, 4),
            "reread_full_feed": False,
        },
    }

    if write_outputs:
        out_path.mkdir(parents=True, exist_ok=True)
        with open(out_path / "summary.json", "w", encoding="utf-8") as f:
            json.dump(summary, f, indent=2)
        with open(out_path / "grid.json", "w", encoding="utf-8") as f:
            json.dump(grid_data, f)
        with open(out_path / "cell_series.json", "w", encoding="utf-8") as f:
            json.dump(
                {
                    "handover_ref": HANDOVER_REF,
                    "fields": INTERVAL_FIELDS,
                    "cells": {cid: cell_records.get(cid, []) for cid in sorted(cells)},
                },
                f,
            )
        if detection_result is not None:
            with open(out_path / "detection.json", "w", encoding="utf-8") as f:
                json.dump(detection_result, f, indent=2)

    return {
        "summary": summary,
        "grid": grid_data,
        "cell_records": cell_records,
        "detection": detection_result,
    }


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="DigiPlus NOC streaming KPI pipeline")
    parser.add_argument("--workers", type=int, default=4, help="Number of worker processes (default: 4)")
    parser.add_argument("--kpi", type=Path, default=DEFAULT_DATA_DIR / "kpi_5min.csv", help="Path to kpi_5min.csv")
    parser.add_argument("--cells", type=Path, default=DEFAULT_DATA_DIR / "cells.csv", help="Path to cells.csv")
    parser.add_argument(
        "--maintenance",
        type=Path,
        default=DEFAULT_DATA_DIR / "maintenance.csv",
        help="Path to maintenance.csv",
    )
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR, help="Output directory")
    parser.add_argument("--no-write", action="store_true", help="Skip writing JSON output files")
    parser.add_argument("--benchmark", action="store_true", help="Run 1 vs 4 worker benchmark")
    parser.add_argument("--late", type=Path, default=None, help="Apply incremental late CSV without re-reading full feed")
    parser.add_argument(
        "--min-outage-intervals",
        type=int,
        default=None,
        help="Minimum consecutive down intervals for an incident (default: 3)",
    )
    return parser.parse_args()


def main() -> None:
    args = _parse_args()

    if args.late is not None:
        res = apply_late_feed(
            late_path=args.late,
            cells_path=args.cells,
            maintenance_path=args.maintenance,
            out_dir=args.out_dir,
            write_outputs=not args.no_write,
            min_outage_intervals=args.min_outage_intervals or 3,
        )
        print(json.dumps({"summary": res["summary"], "metrics": res["detection"]["metrics"]}, indent=2))
        return

    if args.benchmark:
        results = []
        for w in (1, 4):
            res = run_pipeline(
                kpi_path=args.kpi,
                cells_path=args.cells,
                maintenance_path=args.maintenance,
                workers=w,
                out_dir=args.out_dir,
                write_outputs=(not args.no_write and w == 4),
                min_outage_intervals=args.min_outage_intervals,
            )
            results.append(res["summary"])

        print("=== Benchmark: 1 vs 4 Workers ===")
        for s in results:
            print(
                f"workers={s['workers']} | raw_rows={s['raw_rows']} | clean={s['clean_readings']} | "
                f"elapsed={s['elapsed_sec']}s | throughput={s['throughput_rows_per_sec']} rows/s"
            )
        speedup = results[0]["elapsed_sec"] / results[1]["elapsed_sec"] if results[1]["elapsed_sec"] > 0 else 0.0
        print(f"Speedup (4w vs 1w): {speedup:.2f}x")
        print(json.dumps(results[1], indent=2))
        return

    res = run_pipeline(
        kpi_path=args.kpi,
        cells_path=args.cells,
        maintenance_path=args.maintenance,
        workers=args.workers,
        out_dir=args.out_dir,
        write_outputs=not args.no_write,
        min_outage_intervals=args.min_outage_intervals,
    )
    print(json.dumps(res["summary"], indent=2))


if __name__ == "__main__":
    main()
