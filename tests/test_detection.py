"""Tests for R4/R5/R6 outage incident correlation and Day 2 sleeping-cell detection."""

from __future__ import annotations

import csv
from pathlib import Path

from src.detection import (
    build_cell_daily_profiles,
    detect_all_incidents,
    detect_site_incidents,
    detect_sleeping_cells,
    run_detection,
)
from src.models import (
    INTERVAL_SEC,
    IST_OFFSET_SEC,
    CellMeta,
    CleanInterval,
    MaintenanceWindow,
    load_maintenance,
    parse_ist_to_utc_epoch,
    parse_utc_iso,
)


DAY1_START = parse_utc_iso("2026-12-07T00:00:00Z")
DAY2_START = parse_utc_iso("2026-12-08T00:00:00Z")


def _rec(
    ts_epoch: int,
    avail_sec: int = 300,
    dl_delta: int = 1_000_000,
    prb_util: float | None = 30.0,
    rrc_conn: int = 20,
    call_attempts: int = 10,
    cell_id: str = "S1-1",
    site_id: str = "S1",
) -> CleanInterval:
    return CleanInterval(
        cell_id=cell_id,
        site_id=site_id,
        ts_epoch=ts_epoch,
        ingest_seq=1,
        dl_bytes_total=dl_delta,
        dl_bytes_delta=dl_delta,
        prb_util=prb_util,
        rrc_conn=rrc_conn,
        drop_calls=0,
        call_attempts=call_attempts,
        avail_sec=avail_sec,
        counter_reset=False,
    )


def _cell(cell_id: str, site_id: str = "S1", status: str = "active", decomm: int | None = None) -> CellMeta:
    return CellMeta(
        cell_id=cell_id,
        site_id=site_id,
        cluster="CL-01",
        vendor="ALPHA",
        band_mhz=1800,
        status=status,
        decommissioned_epoch=decomm,
    )


# ---------------------------------------------------------------------------
# R4: avail_sec == 0 is down; missing row is NOT down; avail_sec > 0 is not down
# ---------------------------------------------------------------------------


def test_r4_only_avail_sec_zero_is_down_missing_and_positive_are_not():
    t0 = DAY1_START
    records = [
        _rec(t0, avail_sec=300),                    # ok
        _rec(t0 + 1 * INTERVAL_SEC, avail_sec=150),  # degraded (avail_sec > 0) -> NOT down
        _rec(t0 + 2 * INTERVAL_SEC, avail_sec=1),    # degraded (avail_sec > 0) -> NOT down
        # slots 3, 4, 5 missing completely -> NOT down
        _rec(t0 + 6 * INTERVAL_SEC, avail_sec=300),  # ok
    ]
    incidents = detect_site_incidents("S1", {"S1-1": records})
    assert incidents == []

    # Now add 2 consecutive avail_sec == 0 intervals -> triggers with min_outage_intervals=2, ignored with 3
    records_with_down = records + [
        _rec(t0 + 7 * INTERVAL_SEC, avail_sec=0),
        _rec(t0 + 8 * INTERVAL_SEC, avail_sec=0),
    ]
    assert detect_site_incidents("S1", {"S1-1": records_with_down}, min_outage_intervals=3) == []
    incidents = detect_site_incidents("S1", {"S1-1": records_with_down}, min_outage_intervals=2)
    assert len(incidents) == 1
    assert incidents[0]["start_epoch"] == t0 + 7 * INTERVAL_SEC
    assert incidents[0]["end_epoch"] == t0 + 9 * INTERVAL_SEC
    assert incidents[0]["interval_count"] == 2
    assert incidents[0]["duration_min"] == 10


# ---------------------------------------------------------------------------
# R5: single down excluded, 2+ consecutive forms incident, missing breaks streak,
#     overlapping site outages merge, non-overlapping streaks stay separate
# ---------------------------------------------------------------------------


def test_r5_single_down_excluded_and_counted():
    t0 = DAY1_START
    cells = {"S1-1": _cell("S1-1", "S1")}
    assert detect_site_incidents(
        "S1",
        {
            "S1-1": [
                _rec(t0, avail_sec=300),
                _rec(t0 + INTERVAL_SEC, avail_sec=0),
                _rec(t0 + 2 * INTERVAL_SEC, avail_sec=300),
            ]
        },
    ) == []

    # Pipeline tuple layout: (ts_epoch, ingest_seq, dl_total, dl_delta, prb_util, rrc, drop, att, avail_sec, reset)
    recs = {
        "S1-1": [
            (t0, 1, 1000, 0, 30.0, 20, 0, 10, 300, False),
            (t0 + INTERVAL_SEC, 2, 1000, 0, 30.0, 0, 0, 0, 0, False),  # isolated single down slot
            (t0 + 2 * INTERVAL_SEC, 3, 2000, 1000, 30.0, 20, 0, 10, 300, False),
        ]
    }
    res = run_detection(cells=cells, maintenance={}, cell_records=recs)
    assert res["incidents"] == []
    assert res["metrics"]["total_incidents"] == 0
    assert res["metrics"]["single_interval_down_excluded"] == 1


def test_r5_missing_row_breaks_streak():
    t0 = DAY1_START
    # Two down slots separated by a missing row -> two 1-slot streaks -> NO incident
    recs_1_gap_1 = [
        _rec(t0, avail_sec=0),
        # t0 + 300 is missing
        _rec(t0 + 2 * INTERVAL_SEC, avail_sec=0),
    ]
    assert detect_site_incidents("S1", {"S1-1": recs_1_gap_1}) == []

    # Two down slots, missing slot, two down slots -> 2 separate incidents
    recs_2_gap_2 = [
        _rec(t0, avail_sec=0),
        _rec(t0 + 1 * INTERVAL_SEC, avail_sec=0),
        # t0 + 2*300 is missing -> breaks streak
        _rec(t0 + 3 * INTERVAL_SEC, avail_sec=0),
        _rec(t0 + 4 * INTERVAL_SEC, avail_sec=0),
    ]
    incidents = detect_site_incidents("S1", {"S1-1": recs_2_gap_2}, min_outage_intervals=2)
    assert len(incidents) == 2
    assert incidents[0]["start_epoch"] == t0
    assert incidents[0]["end_epoch"] == t0 + 2 * INTERVAL_SEC
    assert incidents[1]["start_epoch"] == t0 + 3 * INTERVAL_SEC
    assert incidents[1]["end_epoch"] == t0 + 5 * INTERVAL_SEC


def test_r5_overlapping_cell_outages_merge_and_non_overlapping_stay_separate():
    t0 = DAY1_START
    cell_map = {
        # Streak 1 on S1-1: slots [1, 4) -> 15 min
        "S1-1": [
            _rec(t0 + 1 * INTERVAL_SEC, avail_sec=0, cell_id="S1-1"),
            _rec(t0 + 2 * INTERVAL_SEC, avail_sec=0, cell_id="S1-1"),
            _rec(t0 + 3 * INTERVAL_SEC, avail_sec=0, cell_id="S1-1"),
        ],
        # Streak 2 on S1-2 overlaps S1-1: slots [3, 6) -> merges into [1, 6) (25 min)
        # Plus a non-overlapping streak on S1-2 later: slots [10, 12) -> separate 10 min incident
        "S1-2": [
            _rec(t0 + 3 * INTERVAL_SEC, avail_sec=0, cell_id="S1-2"),
            _rec(t0 + 4 * INTERVAL_SEC, avail_sec=0, cell_id="S1-2"),
            _rec(t0 + 5 * INTERVAL_SEC, avail_sec=0, cell_id="S1-2"),
            _rec(t0 + 10 * INTERVAL_SEC, avail_sec=0, cell_id="S1-2"),
            _rec(t0 + 11 * INTERVAL_SEC, avail_sec=0, cell_id="S1-2"),
        ],
        # Adjacent half-open streak on S1-3: slots [6, 8) -> start == prev end, stays separate
        "S1-3": [
            _rec(t0 + 6 * INTERVAL_SEC, avail_sec=0, cell_id="S1-3"),
            _rec(t0 + 7 * INTERVAL_SEC, avail_sec=0, cell_id="S1-3"),
        ],
    }

    incidents = detect_site_incidents("S1", cell_map, min_outage_intervals=2)
    assert len(incidents) == 3

    assert incidents[0]["start_epoch"] == t0 + 1 * INTERVAL_SEC
    assert incidents[0]["end_epoch"] == t0 + 6 * INTERVAL_SEC
    assert incidents[0]["duration_min"] == 25
    assert incidents[0]["affected_cells"] == ["S1-1", "S1-2"]
    assert incidents[0]["affected_cell_count"] == 2

    assert incidents[1]["start_epoch"] == t0 + 6 * INTERVAL_SEC
    assert incidents[1]["end_epoch"] == t0 + 8 * INTERVAL_SEC
    assert incidents[1]["affected_cells"] == ["S1-3"]

    assert incidents[2]["start_epoch"] == t0 + 10 * INTERVAL_SEC
    assert incidents[2]["end_epoch"] == t0 + 12 * INTERVAL_SEC
    assert incidents[2]["affected_cells"] == ["S1-2"]


# ---------------------------------------------------------------------------
# R6: IST->UTC conversion, full containment = planned, partial/diff site = unplanned
# ---------------------------------------------------------------------------


def test_r6_ist_to_utc_conversion_and_maintenance_classification(tmp_path: Path):
    # 2026-12-08 03:00 IST == 2026-12-07 21:30 UTC
    assert parse_ist_to_utc_epoch("2026-12-08 03:00") == parse_utc_iso("2026-12-07T21:30:00Z")
    assert parse_utc_iso("2026-12-08T03:00:00Z") - parse_ist_to_utc_epoch("2026-12-08 03:00") == IST_OFFSET_SEC

    maint_csv = tmp_path / "maintenance.csv"
    with open(maint_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["ticket", "site_id", "activity", "start_ist", "end_ist"])
        # 03:00..05:00 IST = 21:30..23:30 UTC on 2026-12-07
        w.writerow(["CHG-001", "S1", "Baseband swap", "2026-12-08 03:00", "2026-12-08 05:00"])

    maint = load_maintenance(maint_csv)
    win = maint["S1"][0]
    assert win.start_epoch == parse_utc_iso("2026-12-07T21:30:00Z")
    assert win.end_epoch == parse_utc_iso("2026-12-07T23:30:00Z")

    # 1) Full containment (exact boundaries & strictly inside) -> planned
    inc_full = detect_site_incidents(
        "S1",
        {
            "S1-1": [
                _rec(win.start_epoch, avail_sec=0),
                _rec(win.start_epoch + INTERVAL_SEC, avail_sec=0),
                _rec(win.end_epoch - INTERVAL_SEC, avail_sec=0),
            ]
        },
        maintenance_windows=maint["S1"],
        min_outage_intervals=2,
    )
    # Two streaks: [win_start, win_start+600) is 2 slots -> planned; last single slot excluded
    assert len(inc_full) == 1
    assert inc_full[0]["classification"] == "planned"
    assert inc_full[0]["planned"] is True
    assert inc_full[0]["maintenance_ticket"] == "CHG-001"
    assert inc_full[0]["partial_maintenance_overlap"] is False

    # Exact boundary full match [win_start, win_end)
    exact_slots = [
        _rec(t, avail_sec=0) for t in range(win.start_epoch, win.end_epoch, INTERVAL_SEC)
    ]
    inc_exact = detect_site_incidents("S1", {"S1-1": exact_slots}, maintenance_windows=maint["S1"])
    assert len(inc_exact) == 1
    assert inc_exact[0]["classification"] == "planned"
    assert inc_exact[0]["maintenance_ticket"] == "CHG-001"

    # 2) Partial overlap (starts inside window, spills past win.end_epoch) -> unplanned
    inc_partial = detect_site_incidents(
        "S1",
        {
            "S1-1": [
                _rec(win.end_epoch - INTERVAL_SEC, avail_sec=0),
                _rec(win.end_epoch, avail_sec=0),
            ]
        },
        maintenance_windows=maint["S1"],
        min_outage_intervals=2,
    )
    assert len(inc_partial) == 1
    assert inc_partial[0]["classification"] == "unplanned"
    assert inc_partial[0]["planned"] is False
    assert inc_partial[0]["maintenance_ticket"] is None
    assert inc_partial[0]["partial_maintenance_overlap"] is True

    # 3) Different site inside the same UTC timestamps -> unplanned
    cells = {"S2-1": _cell("S2-1", "S2")}
    all_incidents = detect_all_incidents(
        cells_meta=cells,
        maintenance=maint,
        cell_records={
            "S2-1": [
                _rec(win.start_epoch, avail_sec=0, cell_id="S2-1", site_id="S2"),
                _rec(win.start_epoch + INTERVAL_SEC, avail_sec=0, cell_id="S2-1", site_id="S2"),
            ]
        },
        min_outage_intervals=2,
    )
    assert len(all_incidents) == 1
    assert all_incidents[0]["site_id"] == "S2"
    assert all_incidents[0]["classification"] == "unplanned"
    assert all_incidents[0]["planned"] is False
    assert all_incidents[0]["maintenance_ticket"] is None


# ---------------------------------------------------------------------------
# Sleeping-cell detector (A5)
# ---------------------------------------------------------------------------


def _build_day_slots(
    cell_id: str,
    day_start: int,
    busy_hours: set[int],
    sleep_hours: set[int] = frozenset(),
    outage_hours: set[int] = frozenset(),
) -> list[CleanInterval]:
    slots: list[CleanInterval] = []
    for slot_idx in range(288):
        ts = day_start + slot_idx * INTERVAL_SEC
        hour = (slot_idx * INTERVAL_SEC) // 3600
        if hour in outage_hours:
            slots.append(_rec(ts, avail_sec=0, dl_delta=0, prb_util=0.0, rrc_conn=0, call_attempts=0, cell_id=cell_id))
        elif hour in sleep_hours:
            slots.append(_rec(ts, avail_sec=300, dl_delta=0, prb_util=0.5, rrc_conn=0, call_attempts=0, cell_id=cell_id))
        elif hour in busy_hours:
            slots.append(_rec(ts, avail_sec=300, dl_delta=20_000_000, prb_util=45.0, rrc_conn=25, call_attempts=15, cell_id=cell_id))
        else:
            # Recurring quiet night-idle hour
            slots.append(_rec(ts, avail_sec=300, dl_delta=0, prb_util=1.0, rrc_conn=0, call_attempts=0, cell_id=cell_id))
    return slots


def test_sleeping_cell_detection_positive_and_exclusions():
    busy_all_day = set(range(6, 18))

    cells = {
        # 1) True sleeping cell: active, busy Day 1 hours 6..17, silent+avail=300 Day 2 hours 10..12
        "SLEEP-1": _cell("SLEEP-1", "S1", status="active", decomm=None),
        # 2) Recurring quiet night-idle: quiet at hours 0..5 on BOTH Day 1 and Day 2, busy 6..17 both days -> NOT sleeping
        "QUIET-1": _cell("QUIET-1", "S2", status="active", decomm=None),
        # 3) Decommissioned cell with same sleeping signature -> NOT sleeping
        "DECOMM-1": _cell("DECOMM-1", "S3", status="decommissioned", decomm=DAY2_START),
        # 4) Outage cell (avail_sec=0 during silent Day 2 window) -> NOT sleeping
        "OUTAGE-1": _cell("OUTAGE-1", "S4", status="active", decomm=None),
    }

    records = {
        "SLEEP-1": (
            _build_day_slots("SLEEP-1", DAY1_START, busy_hours=busy_all_day)
            + _build_day_slots("SLEEP-1", DAY2_START, busy_hours={6, 7, 8, 9, 13, 14, 15, 16, 17}, sleep_hours={10, 11, 12})
        ),
        "QUIET-1": (
            _build_day_slots("QUIET-1", DAY1_START, busy_hours=busy_all_day)
            + _build_day_slots("QUIET-1", DAY2_START, busy_hours=busy_all_day)
        ),
        "DECOMM-1": (
            _build_day_slots("DECOMM-1", DAY1_START, busy_hours=busy_all_day)
            + _build_day_slots("DECOMM-1", DAY2_START, busy_hours={6, 7, 8, 9}, sleep_hours={10, 11, 12})
        ),
        "OUTAGE-1": (
            _build_day_slots("OUTAGE-1", DAY1_START, busy_hours=busy_all_day)
            + _build_day_slots("OUTAGE-1", DAY2_START, busy_hours={6, 7, 8, 9, 13, 14, 15, 16, 17}, outage_hours={10, 11, 12})
        ),
    }

    profiles = build_cell_daily_profiles(cells, records)
    suspects = detect_sleeping_cells(profiles, cells)

    assert [s["cell_id"] for s in suspects] == ["SLEEP-1"]
    hit = suspects[0]
    assert hit["sleep_duration_min"] == 180
    assert hit["day2_window"]["avail_300_slots"] == 36
    assert hit["day2_window"]["rrc_sum"] == 0
    assert hit["day1_window"]["rrc_sum"] >= 50
    assert hit["day1_window"]["dl_bytes"] >= 100_000_000
