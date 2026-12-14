"""Unit and integration tests for streaming pipeline rules R1-R7 and sleeping-cell detection."""

from __future__ import annotations

import csv
from pathlib import Path

from src.detection import (
    build_cell_daily_profiles,
    detect_site_incidents,
    detect_sleeping_cells,
)
from src.models import (
    INTERVAL_SEC,
    CellMeta,
    MaintenanceWindow,
    format_utc_iso,
    parse_ist_to_utc_epoch,
    parse_utc_iso,
)
from src.pipeline import apply_late_feed, run_pipeline


def _write_csv(path: Path, header: list[str], rows: list[list[object]]) -> None:
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        writer.writerows(rows)


def test_r1_r2_r3_r7_streaming_pipeline_rules(tmp_path: Path) -> None:
    cells_csv = tmp_path / "cells.csv"
    maint_csv = tmp_path / "maintenance.csv"
    kpi_csv = tmp_path / "kpi_5min.csv"

    _write_csv(
        cells_csv,
        ["cell_id", "site_id", "cluster", "vendor", "band_mhz", "status", "decommissioned_at"],
        [
            ["S1-1", "S1", "CL-01", "ALPHA", 700, "active", ""],
            ["S2-1", "S2", "CL-01", "CHARLIE", 1800, "active", ""],
        ],
    )
    _write_csv(
        maint_csv,
        ["ticket", "site_id", "activity", "start_ist", "end_ist"],
        [],
    )

    # Arrival order includes:
    # - duplicate (S1-1, 00:05) where lower ingest_seq arrives AFTER higher ingest_seq (R1)
    # - late row for (S1-1, 00:00) arriving after 00:15 (within 2h R2 window)
    # - counter restart on S1-1 at 00:10 (dl_bytes_total drops from 1500 to 400 -> volume = 400) (R3)
    # - CHARLIE 0..1 PRB scaling (0.5 -> 50.0%) and empty PRB excluded (R7)
    _write_csv(
        kpi_csv,
        [
            "ingest_seq",
            "ts",
            "cell_id",
            "dl_bytes_total",
            "prb_util",
            "rrc_conn",
            "drop_calls",
            "call_attempts",
            "avail_sec",
        ],
        [
            [10, "2026-12-07T00:05:00Z", "S1-1", 1500, "20.0", 5, 0, 10, 300],
            [11, "2026-12-07T00:10:00Z", "S1-1", 400, "", 3, 0, 6, 300],
            [12, "2026-12-07T00:15:00Z", "S1-1", 900, "40.0", 4, 0, 8, 300],
            [9, "2026-12-07T00:05:00Z", "S1-1", 99999, "99.0", 5, 0, 10, 300],  # stale dup
            [8, "2026-12-07T00:00:00Z", "S1-1", 1000, "10.0", 2, 0, 4, 300],  # late arrival
            [20, "2026-12-07T00:00:00Z", "S2-1", 5000, "0.50", 8, 0, 12, 300],
            [21, "2026-12-07T00:05:00Z", "S2-1", 8000, "0.70", 9, 0, 14, 300],
        ],
    )

    res = run_pipeline(
        kpi_path=kpi_csv,
        cells_path=cells_csv,
        maintenance_path=maint_csv,
        workers=2,
        out_dir=tmp_path / "out",
        write_outputs=False,
    )
    summary = res["summary"]
    assert summary["raw_rows"] == 7
    assert summary["clean_readings"] == 6
    assert summary["duplicates_dropped"] == 1
    assert summary["counter_restarts"] == 1

    # S1-1 volumes: 00:00=0 (first), 00:05=500 (1500-1000), 00:10=400 (reset), 00:15=500 (900-400) -> 1400
    # S2-1 volumes: 00:00=0 (first), 00:05=3000 (8000-5000) -> 3000
    assert summary["total_traffic_bytes"] == 4400

    # Non-empty PRBs: 10.0, 20.0, 40.0, 50.0, 70.0 -> mean = 38.0 (empty skipped)
    assert summary["prb_samples"] == 5
    assert round(summary["mean_prb_pct"], 4) == 38.0


def test_r4_r5_r6_incident_merging_and_ist_maintenance() -> None:
    t0 = parse_utc_iso("2026-12-07T21:30:00Z")  # 2026-12-08 03:00 IST

    def slot(k: int, avail: int) -> tuple:
        return (t0 + k * INTERVAL_SEC, k + 1, 1000, 100, 10.0, 1, 0, 1, avail)

    # Cell 1: isolated down at slot 0 (NOT an incident), then down at slots 2, 3 (incident [t0+600, t0+1200))
    # Cell 2: down at slots 3, 4 (incident [t0+900, t0+1500)) -> overlaps Cell 1 at slot 3 -> merges into 1 planned incident
    # Cell 3: missing at slot 6, down at 7, 8 (incident [t0+2100, t0+2700)) -> crosses out of maintenance end (t0+2400) -> unplanned!
    cell_map = {
        "MH1-1": [slot(0, 0), slot(1, 300), slot(2, 0), slot(3, 0), slot(4, 300)],
        "MH1-2": [slot(2, 150), slot(3, 0), slot(4, 0), slot(5, 300)],  # avail=150 is degraded, NOT down
        "MH1-3": [slot(5, 300), slot(7, 0), slot(8, 0)],  # slot 6 missing
    }

    # Maintenance: 2026-12-08 03:00 to 03:40 IST => UTC 21:30 to 22:10 (t0 to t0 + 2400)
    win = MaintenanceWindow(
        ticket="CHG-100",
        site_id="MH1",
        activity="Upgrade",
        start_epoch=parse_ist_to_utc_epoch("2026-12-08 03:00"),
        end_epoch=parse_ist_to_utc_epoch("2026-12-08 03:40"),
        start_ist="2026-12-08 03:00",
        end_ist="2026-12-08 03:40",
    )

    incidents = detect_site_incidents("MH1", cell_map, [win], min_outage_intervals=2)
    assert len(incidents) == 2

    first, second = incidents
    assert first["planned"] is True
    assert first["maintenance_ticket"] == "CHG-100"
    assert first["affected_cells"] == ["MH1-1", "MH1-2"]
    assert first["start_epoch"] == t0 + 2 * INTERVAL_SEC
    assert first["end_epoch"] == t0 + 5 * INTERVAL_SEC

    # Partial overlap with maintenance end is still unplanned per R6
    assert second["planned"] is False
    assert second["partial_maintenance_overlap"] is True
    assert second["affected_cells"] == ["MH1-3"]


def test_sleeping_cell_detection_filters_decoys() -> None:
    day1 = parse_utc_iso("2026-12-07T00:00:00Z")
    day2 = parse_utc_iso("2026-12-08T00:00:00Z")

    cells = {
        "SLEEP-1": CellMeta("SLEEP-1", "S1", "CL-01", "ALPHA", 2300, "active", None),
        "QUIET-1": CellMeta("QUIET-1", "S2", "CL-01", "ALPHA", 2300, "active", None),
        "DECOM-1": CellMeta("DECOM-1", "S3", "CL-01", "ALPHA", 2300, "decommissioned", day2 + 3 * 3600),
        "OUTAGE-1": CellMeta("OUTAGE-1", "S4", "CL-01", "ALPHA", 2300, "active", None),
    }

    records: dict[str, list[tuple]] = {cid: [] for cid in cells}
    for slot_idx in range(288):
        hour = (slot_idx * INTERVAL_SEC) // 3600
        ts1 = day1 + slot_idx * INTERVAL_SEC
        ts2 = day2 + slot_idx * INTERVAL_SEC
        busy = 6 <= hour < 12

        # SLEEP-1: busy on Day 1, zero traffic & avail=300 during hours 6..10 on Day 2
        records["SLEEP-1"].append(
            (ts1, 1, 0, 500_000_000 if busy else 20_000_000, 55.0 if busy else 10.0, 50 if busy else 5, 0, 80, 300)
        )
        sleep_win = 6 <= hour < 10
        records["SLEEP-1"].append(
            (
                ts2,
                2,
                0,
                0 if sleep_win else (500_000_000 if busy else 20_000_000),
                1.5 if sleep_win else (55.0 if busy else 10.0),
                0 if sleep_win else (50 if busy else 5),
                0,
                0 if sleep_win else 80,
                300,
            )
        )

        # QUIET-1: idle at hours 6..10 on BOTH Day 1 and Day 2 (not a sleeping cell)
        records["QUIET-1"].append(
            (ts1, 1, 0, 0 if sleep_win else 200_000_000, 1.5 if sleep_win else 35.0, 0 if sleep_win else 20, 0, 30, 300)
        )
        records["QUIET-1"].append(
            (ts2, 2, 0, 0 if sleep_win else 200_000_000, 1.5 if sleep_win else 35.0, 0 if sleep_win else 20, 0, 30, 300)
        )

        # DECOM-1: decommissioned on Day 2
        records["DECOM-1"].append((ts1, 1, 0, 300_000_000, 45.0, 30, 0, 40, 300))
        if ts2 < day2 + 3 * 3600:
            records["DECOM-1"].append((ts2, 2, 0, 300_000_000, 45.0, 30, 0, 40, 300))

        # OUTAGE-1: zero traffic on Day 2 due to avail_sec == 0 (outage, not sleeping)
        records["OUTAGE-1"].append((ts1, 1, 0, 400_000_000, 50.0, 40, 0, 60, 300))
        records["OUTAGE-1"].append(
            (ts2, 2, 0, 0 if sleep_win else 400_000_000, 0.0 if sleep_win else 50.0, 0 if sleep_win else 40, 0, 0 if sleep_win else 60, 0 if sleep_win else 300)
        )

    profiles = build_cell_daily_profiles(cells, records)
    suspects = detect_sleeping_cells(profiles, cells)
    assert [s["cell_id"] for s in suspects] == ["SLEEP-1"]


def test_real_dataset_single_vs_four_worker_parity() -> None:
    res_1 = run_pipeline(workers=1, write_outputs=False)
    res_4 = run_pipeline(workers=4, write_outputs=False)

    for key in (
        "raw_rows",
        "clean_readings",
        "duplicates_dropped",
        "late_dropped",
        "counter_restarts",
        "total_traffic_bytes",
        "total_traffic_gb",
        "mean_prb_pct",
        "prb_samples",
    ):
        assert res_1["summary"][key] == res_4["summary"][key]

    assert res_1["detection"]["metrics"] == res_4["detection"]["metrics"]


def test_change_request_incremental_late_merge_without_rereading_feed(tmp_path: Path) -> None:
    cells_csv = tmp_path / "cells.csv"
    maint_csv = tmp_path / "maintenance.csv"
    kpi_csv = tmp_path / "kpi_5min.csv"
    late_csv = tmp_path / "kpi_late.csv"
    out_dir = tmp_path / "out"

    _write_csv(
        cells_csv,
        ["cell_id", "site_id", "cluster", "vendor", "band_mhz", "status", "decommissioned_at"],
        [["S1-1", "S1", "CL-01", "CHARLIE", 2300, "active", ""]],
    )
    _write_csv(maint_csv, ["ticket", "site_id", "activity", "start_ist", "end_ist"], [])

    # Initial feed has a 2-slot outage (qualifies under rule=2, disqualified under rule=3)
    # and a missing slot at 00:15 followed by a later restart at 00:20
    _write_csv(
        kpi_csv,
        ["ingest_seq", "ts", "cell_id", "dl_bytes_total", "prb_util", "rrc_conn", "drop_calls", "call_attempts", "avail_sec"],
        [
            [1, "2026-12-07T00:00:00Z", "S1-1", 1000, "0.20", 1, 0, 1, 300],
            [2, "2026-12-07T00:05:00Z", "S1-1", 1000, "0.00", 0, 0, 0, 0],
            [3, "2026-12-07T00:10:00Z", "S1-1", 1000, "0.00", 0, 0, 0, 0],
            [4, "2026-12-07T00:20:00Z", "S1-1", 500, "0.30", 2, 0, 2, 300],
        ],
    )
    init_res = run_pipeline(
        kpi_path=kpi_csv,
        cells_path=cells_csv,
        maintenance_path=maint_csv,
        workers=1,
        out_dir=out_dir,
        write_outputs=True,
        min_outage_intervals=2,
    )
    assert init_res["detection"]["metrics"]["unplanned_incidents"] == 1

    # Remove initial feed so apply_late_feed proves it NEVER re-reads kpi_5min.csv
    kpi_csv.unlink()

    # Late collector fills 00:15 with avail_sec=0 (extending streak to 3 slots!)
    # and replaces 00:20 with a higher ingest_seq reading
    _write_csv(
        late_csv,
        ["ingest_seq", "ts", "cell_id", "dl_bytes_total", "prb_util", "rrc_conn", "drop_calls", "call_attempts", "avail_sec"],
        [
            [99, "2026-12-07T00:15:00Z", "S1-1", 1000, "0.00", 0, 0, 0, 0],
            [100, "2026-12-07T00:20:00Z", "S1-1", 1800, "0.40", 3, 0, 3, 300],
        ],
    )
    late_res = apply_late_feed(
        late_path=late_csv,
        cells_path=cells_csv,
        maintenance_path=maint_csv,
        out_dir=out_dir,
        write_outputs=True,
        min_outage_intervals=3,
    )
    assert late_res["summary"]["clean_readings"] == 5
    assert late_res["summary"]["total_traffic_bytes"] == 800
    assert late_res["summary"]["change_request"]["reread_full_feed"] is False
    assert late_res["summary"]["change_request"]["late_inserted"] == 1
    assert late_res["summary"]["change_request"]["late_replaced"] == 1
    assert late_res["detection"]["metrics"]["unplanned_incidents"] == 1
