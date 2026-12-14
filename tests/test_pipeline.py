"""Unit and integration tests for the streaming NOC KPI pipeline (R1, R2, R3, R7, sharding, parity)."""

from __future__ import annotations

import csv
import json
import zlib
from pathlib import Path

from src.models import INTERVAL_SEC, WATERMARK_SEC, format_utc_iso, parse_utc_iso
from src.pipeline import run_pipeline, shard_for_site


BASE_EPOCH = parse_utc_iso("2026-12-07T00:00:00Z")


def _write_cells_csv(path: Path, rows: list[list[str]]) -> None:
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["cell_id", "site_id", "cluster", "vendor", "band_mhz", "status", "decommissioned_at"])
        writer.writerows(rows)


def _write_maintenance_csv(path: Path, rows: list[list[str]]) -> None:
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["ticket", "site_id", "activity", "start_ist", "end_ist"])
        writer.writerows(rows)


def _write_kpi_csv(path: Path, rows: list[list[str]]) -> None:
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "ingest_seq",
            "ts",
            "cell_id",
            "dl_bytes_total",
            "prb_util",
            "rrc_conn",
            "drop_calls",
            "call_attempts",
            "avail_sec",
        ])
        writer.writerows(rows)


def test_r1_dedup_keeps_highest_ingest_seq_regardless_of_arrival_order(tmp_path: Path):
    cells_csv = tmp_path / "cells.csv"
    maint_csv = tmp_path / "maintenance.csv"
    kpi_csv = tmp_path / "kpi_5min.csv"

    _write_cells_csv(cells_csv, [
        ["S1-1", "S1", "CL-01", "ALPHA", "1800", "active", ""],
    ])
    _write_maintenance_csv(maint_csv, [])

    t0 = format_utc_iso(BASE_EPOCH)
    t1 = format_utc_iso(BASE_EPOCH + INTERVAL_SEC)
    t2 = format_utc_iso(BASE_EPOCH + 2 * INTERVAL_SEC)

    _write_kpi_csv(kpi_csv, [
        # Higher ingest_seq arrives first, lower arrives later -> must keep seq=50
        ["50", t0, "S1-1", "1000", "25.0", "10", "0", "20", "300"],
        ["12", t0, "S1-1", "9999", "99.0", "99", "1", "99", "0"],
        # Lower ingest_seq arrives first, higher arrives later -> must keep seq=80
        ["30", t1, "S1-1", "1100", "10.0", "5", "0", "10", "300"],
        ["80", t1, "S1-1", "2500", "35.0", "15", "0", "30", "300"],
        # Equal ingest_seq tie -> keeps original first-seen row (seq=90)
        ["90", t2, "S1-1", "3000", "45.0", "20", "0", "40", "300"],
        ["90", t2, "S1-1", "8888", "88.0", "88", "2", "88", "0"],
    ])

    res = run_pipeline(
        kpi_path=kpi_csv,
        cells_path=cells_csv,
        maintenance_path=maint_csv,
        workers=1,
        write_outputs=False,
    )

    summary = res["summary"]
    assert summary["raw_rows"] == 6
    assert summary["clean_readings"] == 3
    assert summary["duplicates_dropped"] == 3
    assert summary["late_dropped"] == 0
    # Deltas: t0=0 (first), t1=2500-1000=1500, t2=3000-2500=500 -> total 2000
    assert summary["total_traffic_bytes"] == 2000

    recs = res["cell_records"]["S1-1"]
    assert [r[1] for r in recs] == [50, 80, 90]
    assert [r[2] for r in recs] == [1000, 2500, 3000]
    assert [r[3] for r in recs] == [0, 1500, 500]
    assert [r[4] for r in recs] == [25.0, 35.0, 45.0]
    assert [r[8] for r in recs] == [300, 300, 300]


def test_r2_watermark_accepts_within_2h_and_drops_beyond_2h(tmp_path: Path):
    cells_csv = tmp_path / "cells.csv"
    maint_csv = tmp_path / "maintenance.csv"
    kpi_csv = tmp_path / "kpi_5min.csv"

    _write_cells_csv(cells_csv, [
        ["S1-1", "S1", "CL-01", "ALPHA", "1800", "active", ""],
    ])
    _write_maintenance_csv(maint_csv, [])

    t0 = BASE_EPOCH
    t_within = t0 + INTERVAL_SEC  # +5 min: still within 2h of t0 + 7200
    t_2h = t0 + WATERMARK_SEC  # +7200s -> watermark = t0 (flushes t0)
    t_2h_plus = t0 + WATERMARK_SEC + INTERVAL_SEC  # +7500s -> watermark = t0 + 300 (flushes t_within)

    _write_kpi_csv(kpi_csv, [
        ["1", format_utc_iso(t0), "S1-1", "1000", "20.0", "10", "0", "20", "300"],
        # Advances max_ts to t0 + 7200s -> watermark = t0 (t0 finalized, t_within NOT finalized yet)
        ["2", format_utc_iso(t_2h), "S1-1", "3000", "30.0", "12", "0", "22", "300"],
        # Out-of-order late arrival at t_within (within 2h watermark) -> MUST be accepted and ordered before t_2h
        ["3", format_utc_iso(t_within), "S1-1", "1800", "25.0", "11", "0", "21", "300"],
        # Late arrival at t0 (already finalized at watermark=t0) -> MUST be dropped
        ["99", format_utc_iso(t0), "S1-1", "9999", "99.0", "99", "0", "99", "300"],
        # Advance max_ts to t0 + 7500s -> watermark = t0 + 300 (flushes t_within)
        ["4", format_utc_iso(t_2h_plus), "S1-1", "4500", "40.0", "15", "0", "25", "300"],
        # Late arrival for t_within after watermark passed t_within -> MUST be dropped
        ["100", format_utc_iso(t_within), "S1-1", "8888", "88.0", "88", "0", "88", "300"],
    ])

    res = run_pipeline(
        kpi_path=kpi_csv,
        cells_path=cells_csv,
        maintenance_path=maint_csv,
        workers=1,
        write_outputs=False,
    )

    summary = res["summary"]
    assert summary["raw_rows"] == 6
    assert summary["clean_readings"] == 4
    assert summary["late_dropped"] == 2
    assert summary["duplicates_dropped"] == 0

    recs = res["cell_records"]["S1-1"]
    assert [r[0] for r in recs] == [t0, t_within, t_2h, t_2h_plus]
    # Chronological odometer deltas: 0, 1800-1000=800, 3000-1800=1200, 4500-3000=1500
    assert [r[3] for r in recs] == [0, 800, 1200, 1500]
    assert summary["total_traffic_bytes"] == 3500


def test_r3_odometer_first_reading_increment_and_counter_reset(tmp_path: Path):
    cells_csv = tmp_path / "cells.csv"
    maint_csv = tmp_path / "maintenance.csv"
    kpi_csv = tmp_path / "kpi_5min.csv"

    _write_cells_csv(cells_csv, [
        ["S1-1", "S1", "CL-01", "BRAVO", "700", "active", ""],
    ])
    _write_maintenance_csv(maint_csv, [])

    rows = [
        # First reading -> delta = 0
        ["1", format_utc_iso(BASE_EPOCH), "S1-1", "5000", "10.0", "5", "0", "10", "300"],
        # Normal increment -> 7200 - 5000 = 2200
        ["2", format_utc_iso(BASE_EPOCH + INTERVAL_SEC), "S1-1", "7200", "12.0", "6", "0", "12", "300"],
        # Counter reset (350 < 7200) -> delta = 350, counter_reset = True
        ["3", format_utc_iso(BASE_EPOCH + 2 * INTERVAL_SEC), "S1-1", "350", "8.0", "3", "0", "6", "300"],
        # Equal reading (350 == 350) -> delta = 0, counter_reset = False
        ["4", format_utc_iso(BASE_EPOCH + 3 * INTERVAL_SEC), "S1-1", "350", "8.0", "3", "0", "6", "300"],
        # Normal increment after reset -> 1000 - 350 = 650
        ["5", format_utc_iso(BASE_EPOCH + 4 * INTERVAL_SEC), "S1-1", "1000", "15.0", "8", "0", "14", "300"],
    ]
    _write_kpi_csv(kpi_csv, rows)

    res = run_pipeline(
        kpi_path=kpi_csv,
        cells_path=cells_csv,
        maintenance_path=maint_csv,
        workers=1,
        write_outputs=False,
    )

    summary = res["summary"]
    assert summary["clean_readings"] == 5
    assert summary["counter_restarts"] == 1
    assert summary["total_traffic_bytes"] == 0 + 2200 + 350 + 0 + 650

    recs = res["cell_records"]["S1-1"]
    assert [r[3] for r in recs] == [0, 2200, 350, 0, 650]
    assert [r[9] for r in recs] == [False, False, True, False, False]


def test_r7_charlie_prb_scaling_and_empty_prb_excluded(tmp_path: Path):
    cells_csv = tmp_path / "cells.csv"
    maint_csv = tmp_path / "maintenance.csv"
    kpi_csv = tmp_path / "kpi_5min.csv"

    _write_cells_csv(cells_csv, [
        ["SA-1", "SA", "CL-01", "ALPHA", "1800", "active", ""],
        ["SB-1", "SB", "CL-01", "BRAVO", "1800", "active", ""],
        ["SC-1", "SC", "CL-01", "CHARLIE", "1800", "active", ""],
    ])
    _write_maintenance_csv(maint_csv, [])

    t0 = format_utc_iso(BASE_EPOCH)
    t1 = format_utc_iso(BASE_EPOCH + INTERVAL_SEC)
    _write_kpi_csv(kpi_csv, [
        ["1", t0, "SA-1", "100", "30.0", "5", "0", "10", "300"],
        ["2", t0, "SB-1", "100", "60.0", "5", "0", "10", "300"],
        # CHARLIE 0.45 -> 45.0%
        ["3", t0, "SC-1", "100", "0.45", "5", "0", "10", "300"],
        # Empty PRB strings must be excluded from mean/samples (not treated as 0)
        ["4", t1, "SA-1", "200", "", "5", "0", "10", "300"],
        ["5", t1, "SC-1", "200", "", "5", "0", "10", "300"],
    ])

    res = run_pipeline(
        kpi_path=kpi_csv,
        cells_path=cells_csv,
        maintenance_path=maint_csv,
        workers=2,
        write_outputs=False,
    )

    summary = res["summary"]
    assert summary["prb_samples"] == 3
    # Mean of (30.0, 60.0, 45.0) = 45.0
    assert summary["mean_prb_pct"] == 45.0
    assert res["cell_records"]["SA-1"][0][4] == 30.0
    assert res["cell_records"]["SA-1"][1][4] is None
    assert res["cell_records"]["SB-1"][0][4] == 60.0
    assert res["cell_records"]["SC-1"][0][4] == 45.0
    assert res["cell_records"]["SC-1"][1][4] is None


def test_deterministic_site_id_sharding():
    assert shard_for_site("MH2182", 1) == 0
    assert shard_for_site("MH9999", 1) == 0

    for workers in (2, 3, 4, 8):
        for site in ("MH2182", "MH4651", "MH5189", "MH9351"):
            expected = zlib.crc32(site.encode("utf-8")) % workers
            s1 = shard_for_site(site, workers)
            s2 = shard_for_site(site, workers)
            assert s1 == expected
            assert s1 == s2
            assert 0 <= s1 < workers


def test_streaming_pipeline_workers_1_and_2_identical_outputs(tmp_path: Path):
    cells_csv = tmp_path / "cells.csv"
    maint_csv = tmp_path / "maintenance.csv"
    kpi_csv = tmp_path / "kpi_5min.csv"

    _write_cells_csv(cells_csv, [
        ["MH1001-1", "MH1001", "CL-01", "ALPHA", "700", "active", ""],
        ["MH1001-2", "MH1001", "CL-01", "ALPHA", "1800", "active", ""],
        ["MH1001-3", "MH1001", "CL-01", "ALPHA", "2300", "active", ""],
        ["MH2002-1", "MH2002", "CL-02", "CHARLIE", "700", "active", ""],
        ["MH2002-2", "MH2002", "CL-02", "CHARLIE", "1800", "active", ""],
        ["MH2002-3", "MH2002", "CL-02", "CHARLIE", "2300", "decommissioned", "2026-12-07T00:15:00Z"],
    ])
    # Maintenance on MH1001 covering 00:05-00:20 UTC -> 05:35-05:50 IST
    _write_maintenance_csv(maint_csv, [
        ["CHG-100", "MH1001", "Card swap", "2026-12-07 05:35", "2026-12-07 05:50"],
    ])

    kpi_rows: list[list[str]] = []
    seq = 1
    for slot in range(6):
        ts_str = format_utc_iso(BASE_EPOCH + slot * INTERVAL_SEC)
        # MH1001-1 & MH1001-2 overlapping outage during slots 1..2 (00:05..00:15 UTC), inside maintenance
        avail_1 = "0" if slot in (1, 2) else "300"
        avail_2 = "0" if slot in (2, 3) else "300"
        kpi_rows.append([str(seq), ts_str, "MH1001-1", str(1000 + slot * 500), "20.0", "5", "0", "10", avail_1]); seq += 1
        kpi_rows.append([str(seq), ts_str, "MH1001-2", str(2000 + slot * 400), "30.0", "6", "0", "12", avail_2]); seq += 1
        kpi_rows.append([str(seq), ts_str, "MH1001-3", str(3000 + slot * 300), "", "4", "0", "8", "300"]); seq += 1

        # MH2002: counter reset on slot 3 for cell-1, unplanned outage on cell-2 slots 1..2
        dl_c1 = 10000 + slot * 1000 if slot < 3 else 400 + (slot - 3) * 200
        avail_c2 = "0" if slot in (1, 2) else "300"
        kpi_rows.append([str(seq), ts_str, "MH2002-1", str(dl_c1), "0.50", "8", "0", "15", "300"]); seq += 1
        kpi_rows.append([str(seq), ts_str, "MH2002-2", str(5000 + slot * 100), "0.25", "2", "0", "4", avail_c2]); seq += 1
        if slot < 3:
            kpi_rows.append([str(seq), ts_str, "MH2002-3", str(1000 + slot * 100), "0.10", "1", "0", "2", "300"]); seq += 1

    # Inject one duplicate with lower seq for MH1001-1 at slot 0
    kpi_rows.append(["0", format_utc_iso(BASE_EPOCH), "MH1001-1", "999999", "99.0", "99", "9", "99", "0"])

    _write_kpi_csv(kpi_csv, kpi_rows)

    out1 = tmp_path / "out1"
    out2 = tmp_path / "out2"
    res1 = run_pipeline(kpi_path=kpi_csv, cells_path=cells_csv, maintenance_path=maint_csv, workers=1, out_dir=out1, write_outputs=True)
    res2 = run_pipeline(kpi_path=kpi_csv, cells_path=cells_csv, maintenance_path=maint_csv, workers=2, out_dir=out2, write_outputs=True)

    # Summary fields other than workers/timing must be identical
    s1 = {k: v for k, v in res1["summary"].items() if k not in ("workers", "elapsed_sec", "throughput_rows_per_sec")}
    s2 = {k: v for k, v in res2["summary"].items() if k not in ("workers", "elapsed_sec", "throughput_rows_per_sec")}
    assert s1 == s2
    assert res1["cell_records"] == res2["cell_records"]
    assert res1["grid"] == res2["grid"]
    assert res1["detection"] == res2["detection"]

    # Verify JSON artifacts written cleanly for both runs
    for out_dir in (out1, out2):
        for fname in ("summary.json", "grid.json", "cell_series.json", "detection.json"):
            assert (out_dir / fname).is_file()
            loaded = json.loads((out_dir / fname).read_text(encoding="utf-8"))
            assert loaded["handover_ref"] == "NOC-8852"
