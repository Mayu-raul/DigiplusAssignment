"""Outage incident correlation (R4/R5/R6) and Day 2 sleeping-cell detection (A5).

Implements:
- R4: A cell interval is down ONLY when avail_sec == 0 (missing rows are NOT down).
- R5: A cell outage streak requires >= 2 consecutive 5-min down intervals;
      overlapping cell streaks on the same site merge into one site incident.
- R6: A site incident is 'planned' ONLY if it falls fully inside a maintenance
      window for that site (IST converted to UTC).
- A5: Day 2 sleeping-cell detection comparing active, available cells against
      their matched Day 1 time-of-day baseline to eliminate night-idle and
      decommissioned/outage false positives.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Mapping, Optional, Sequence

from src.models import (
    GB_DIVISOR,
    HANDOVER_REF,
    INTERVAL_SEC,
    IST_OFFSET_SEC,
    CellMeta,
    CleanInterval,
    MaintenanceWindow,
    format_utc_iso,
)

DAY_SEC = 86400
MIN_OUTAGE_INTERVALS = 3
MIN_SLEEP_SLOTS = 12  # 60 minutes minimum sustained silent-while-available window
MAX_SLEEP_GAP_SLOTS = 1  # Allow bridging a single missing telemetry slot inside a sleep streak
SLEEP_PRB_MAX_PCT = 5.0
MIN_BASELINE_PRB_PCT = 15.0
MIN_BASELINE_RRC = 50
MIN_BASELINE_DL_BYTES = 100_000_000
BUSY_HOURS_UTC = tuple(range(3, 17))  # 03:00-16:59 UTC (08:30-22:29 IST)


def _extract_ts_avail(rec: Any) -> tuple[int, int]:
    """Extract (ts_epoch, avail_sec) from a pipeline tuple, CleanInterval, or dict."""
    if isinstance(rec, tuple):
        return int(rec[0]), int(rec[8])
    if isinstance(rec, CleanInterval):
        return rec.ts_epoch, rec.avail_sec
    if isinstance(rec, Mapping):
        return int(rec["ts_epoch"]), int(rec["avail_sec"])
    return int(rec.ts_epoch), int(rec.avail_sec)


def _extract_slot_dict(rec: Any) -> dict[str, Any]:
    """Normalize a pipeline tuple, CleanInterval, or dict into a standard slot dict."""
    if isinstance(rec, tuple):
        ts_epoch = int(rec[0])
        return {
            "ts_epoch": ts_epoch,
            "dl_bytes_delta": int(rec[3]),
            "prb_util": float(rec[4]) if rec[4] is not None else None,
            "rrc_conn": int(rec[5]),
            "drop_calls": int(rec[6]),
            "call_attempts": int(rec[7]),
            "avail_sec": int(rec[8]),
        }
    if isinstance(rec, CleanInterval):
        return {
            "ts_epoch": rec.ts_epoch,
            "dl_bytes_delta": rec.dl_bytes_delta,
            "prb_util": rec.prb_util,
            "rrc_conn": rec.rrc_conn,
            "drop_calls": rec.drop_calls,
            "call_attempts": rec.call_attempts,
            "avail_sec": rec.avail_sec,
        }
    return {
        "ts_epoch": int(rec["ts_epoch"]),
        "dl_bytes_delta": int(rec.get("dl_bytes_delta", 0)),
        "prb_util": float(rec["prb_util"]) if rec.get("prb_util") is not None else None,
        "rrc_conn": int(rec.get("rrc_conn", 0)),
        "drop_calls": int(rec.get("drop_calls", 0)),
        "call_attempts": int(rec.get("call_attempts", 0)),
        "avail_sec": int(rec.get("avail_sec", INTERVAL_SEC)),
    }


def _extract_window_bounds(win: Any) -> tuple[str, str, int, int]:
    """Extract (ticket, activity, start_epoch, end_epoch) from MaintenanceWindow or dict."""
    if isinstance(win, MaintenanceWindow):
        return win.ticket, win.activity, win.start_epoch, win.end_epoch
    if isinstance(win, Mapping):
        return (
            str(win["ticket"]),
            str(win.get("activity", "")),
            int(win["start_epoch"]),
            int(win["end_epoch"]),
        )
    return str(win.ticket), str(win.activity), int(win.start_epoch), int(win.end_epoch)


def _find_cell_outage_streaks(
    cell_id: str,
    records: Sequence[Any],
    min_outage_intervals: int = MIN_OUTAGE_INTERVALS,
) -> list[dict[str, Any]]:
    """Find R4/R5 outage streaks (>=min_outage_intervals consecutive 5-min slots with avail_sec == 0)."""
    if not records:
        return []

    pairs = sorted((_extract_ts_avail(r) for r in records), key=lambda x: x[0])
    down_epochs = [ts for ts, avail in pairs if avail == 0]
    if not down_epochs:
        return []

    streaks: list[dict[str, Any]] = []
    run_start = down_epochs[0]
    run_prev = down_epochs[0]
    run_count = 1

    for ts in down_epochs[1:]:
        if ts - run_prev == INTERVAL_SEC:
            run_prev = ts
            run_count += 1
            continue
        if run_count >= min_outage_intervals:
            end_epoch = run_prev + INTERVAL_SEC
            streaks.append({
                "cell_id": cell_id,
                "start_epoch": run_start,
                "end_epoch": end_epoch,
                "start_utc": format_utc_iso(run_start),
                "end_utc": format_utc_iso(end_epoch),
                "slots": run_count,
            })
        run_start = ts
        run_prev = ts
        run_count = 1

    if run_count >= min_outage_intervals:
        end_epoch = run_prev + INTERVAL_SEC
        streaks.append({
            "cell_id": cell_id,
            "start_epoch": run_start,
            "end_epoch": end_epoch,
            "start_utc": format_utc_iso(run_start),
            "end_utc": format_utc_iso(end_epoch),
            "slots": run_count,
        })

    return streaks


def detect_site_incidents(
    site_id: str,
    cell_intervals_map: Mapping[str, Sequence[Any]],
    maintenance_windows: Optional[Sequence[Any]] = None,
    min_outage_intervals: int = MIN_OUTAGE_INTERVALS,
) -> list[dict[str, Any]]:
    """Detect and classify site-level outage incidents for one site per R4/R5/R6.

    Args:
        site_id: Target site identifier (e.g. 'MH2182').
        cell_intervals_map: Mapping from cell_id -> sequence of finalized interval records
            (tuples, CleanInterval, or dicts) for cells on this site.
        maintenance_windows: Planned maintenance windows (MaintenanceWindow or dicts)
            for this site, already converted to UTC epoch seconds.

    Returns:
        Sorted list of site-level outage incident dicts with start/end timestamps,
        duration, affected cells, and planned/unplanned classification.
    """
    all_streaks: list[dict[str, Any]] = []
    for cell_id in sorted(cell_intervals_map):
        all_streaks.extend(
            _find_cell_outage_streaks(
                cell_id,
                cell_intervals_map[cell_id],
                min_outage_intervals=min_outage_intervals,
            )
        )

    if not all_streaks:
        return []

    # Sort streaks chronologically and merge strictly overlapping half-open intervals [start, end)
    all_streaks.sort(key=lambda s: (s["start_epoch"], s["end_epoch"], s["cell_id"]))

    merged: list[dict[str, Any]] = []
    for streak in all_streaks:
        if not merged or streak["start_epoch"] >= merged[-1]["end_epoch"]:
            merged.append({
                "start_epoch": streak["start_epoch"],
                "end_epoch": streak["end_epoch"],
                "cell_streaks": [streak],
            })
        else:
            merged[-1]["end_epoch"] = max(merged[-1]["end_epoch"], streak["end_epoch"])
            merged[-1]["cell_streaks"].append(streak)

    windows = [_extract_window_bounds(w) for w in (maintenance_windows or ())]
    incidents: list[dict[str, Any]] = []

    for idx, group in enumerate(merged, start=1):
        inc_start = group["start_epoch"]
        inc_end = group["end_epoch"]
        matched_ticket: Optional[str] = None
        matched_activity: Optional[str] = None
        partial_overlap = False

        for ticket, activity, win_start, win_end in windows:
            if win_start <= inc_start and inc_end <= win_end:
                matched_ticket = ticket
                matched_activity = activity
                break
            if max(inc_start, win_start) < min(inc_end, win_end):
                partial_overlap = True

        planned = matched_ticket is not None
        affected_cells = sorted({s["cell_id"] for s in group["cell_streaks"]})
        duration_sec = inc_end - inc_start

        incidents.append({
            "incident_id": f"{site_id}-{idx:02d}",
            "site_id": site_id,
            "start_epoch": inc_start,
            "end_epoch": inc_end,
            "start_utc": format_utc_iso(inc_start),
            "end_utc": format_utc_iso(inc_end),
            "duration_min": duration_sec // 60,
            "interval_count": duration_sec // INTERVAL_SEC,
            "affected_cells": affected_cells,
            "affected_cell_count": len(affected_cells),
            "classification": "planned" if planned else "unplanned",
            "planned": planned,
            "maintenance_ticket": matched_ticket,
            "maintenance_activity": matched_activity,
            "partial_maintenance_overlap": partial_overlap and not planned,
            "cell_streaks": group["cell_streaks"],
        })

    return incidents


def _utc_day_and_hour(ts_epoch: int) -> tuple[str, int]:
    dt = datetime.fromtimestamp(ts_epoch, tz=timezone.utc)
    return dt.strftime("%Y-%m-%d"), dt.hour


def _format_ist_hm(hour_utc: int) -> str:
    total_min = (hour_utc * 60 + IST_OFFSET_SEC // 60) % (24 * 60)
    return f"{total_min // 60:02d}:{total_min % 60:02d}"


def _aggregate_slots(slots: Sequence[dict[str, Any]]) -> dict[str, Any]:
    """Aggregate KPI totals and averages across a collection of 5-min slots."""
    dl_bytes = sum(s["dl_bytes_delta"] for s in slots)
    prbs = [s["prb_util"] for s in slots if s["prb_util"] is not None]
    rrc_sum = sum(s["rrc_conn"] for s in slots)
    calls_sum = sum(s["call_attempts"] for s in slots)
    avail_300 = sum(1 for s in slots if s["avail_sec"] == INTERVAL_SEC)
    avail_min = min((s["avail_sec"] for s in slots), default=None)
    return {
        "dl_bytes": dl_bytes,
        "dl_mb": round(dl_bytes / 1_000_000, 3),
        "prb_mean": round(sum(prbs) / len(prbs), 3) if prbs else None,
        "rrc_sum": rrc_sum,
        "calls_sum": calls_sum,
        "avail_300_slots": avail_300,
        "avail_min": avail_min,
        "sample_slots": len(slots),
    }


def _build_hourly_buckets(slots: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Group one day's 5-min slots into 24 UTC hourly summaries."""
    by_hour: list[list[dict[str, Any]]] = [[] for _ in range(24)]
    for s in slots:
        by_hour[s["hour"]].append(s)

    hourly: list[dict[str, Any]] = []
    for hour in range(24):
        agg = _aggregate_slots(by_hour[hour])
        agg["hour"] = hour
        hourly.append(agg)
    return hourly


def build_cell_daily_profiles(
    cells_meta: Mapping[str, CellMeta],
    cell_records: Mapping[str, Sequence[Any]],
) -> dict[str, dict[str, Any]]:
    """Build per-cell Day 1 / Day 2 slot and hourly profiles from finalized pipeline records."""
    profiles: dict[str, dict[str, Any]] = {}

    for cell_id in sorted(cells_meta):
        raw_recs = cell_records.get(cell_id, ())
        slots: list[dict[str, Any]] = []
        days_set: set[str] = set()

        for rec in raw_recs:
            slot = _extract_slot_dict(rec)
            day_str, hour = _utc_day_and_hour(slot["ts_epoch"])
            slot["day"] = day_str
            slot["hour"] = hour
            slots.append(slot)
            days_set.add(day_str)

        slots.sort(key=lambda s: s["ts_epoch"])
        days = sorted(days_set)
        slots_by_day: dict[str, list[dict[str, Any]]] = {d: [] for d in days}
        for slot in slots:
            slots_by_day[slot["day"]].append(slot)

        hourly_by_day = {d: _build_hourly_buckets(day_slots) for d, day_slots in slots_by_day.items()}
        day1_date = days[0] if len(days) >= 1 else None
        day2_date = days[1] if len(days) >= 2 else None

        profiles[cell_id] = {
            "cell_id": cell_id,
            "days": days,
            "day1_date": day1_date,
            "day2_date": day2_date,
            "slots": slots,
            "hourly": hourly_by_day,
            "day1_hourly": hourly_by_day.get(day1_date, []) if day1_date else [],
            "day2_hourly": hourly_by_day.get(day2_date, []) if day2_date else [],
        }

    return profiles


def _is_sleep_slot(slot: Mapping[str, Any]) -> bool:
    """Return True if a 5-min slot is fully available yet carries zero user traffic."""
    if slot["avail_sec"] != INTERVAL_SEC:
        return False
    if slot["rrc_conn"] != 0 or slot["call_attempts"] != 0 or slot["dl_bytes_delta"] != 0:
        return False
    prb = slot.get("prb_util")
    if prb is not None and prb >= SLEEP_PRB_MAX_PCT:
        return False
    return True


def _find_day2_sleep_streaks(
    day2_slots: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Find sustained zero-traffic-while-available streaks on Day 2.

    Bridges at most MAX_SLEEP_GAP_SLOTS missing telemetry slots (no present
    normal-traffic slot in between) so a single missing row does not fragment
    a multi-hour sleeping event.
    """
    sleep_slots = [s for s in day2_slots if _is_sleep_slot(s)]
    if not sleep_slots:
        return []

    present_epochs = {s["ts_epoch"] for s in day2_slots}
    max_step = (1 + MAX_SLEEP_GAP_SLOTS) * INTERVAL_SEC

    streaks: list[list[Mapping[str, Any]]] = []
    cur: list[Mapping[str, Any]] = [sleep_slots[0]]

    for slot in sleep_slots[1:]:
        gap = slot["ts_epoch"] - cur[-1]["ts_epoch"]
        if gap <= max_step and not any(
            t in present_epochs
            for t in range(cur[-1]["ts_epoch"] + INTERVAL_SEC, slot["ts_epoch"], INTERVAL_SEC)
        ):
            cur.append(slot)
        else:
            streaks.append(cur)
            cur = [slot]
    streaks.append(cur)

    results: list[dict[str, Any]] = []
    for run in streaks:
        start_epoch = run[0]["ts_epoch"]
        end_epoch = run[-1]["ts_epoch"] + INTERVAL_SEC
        wall_slots = (end_epoch - start_epoch) // INTERVAL_SEC
        if wall_slots >= MIN_SLEEP_SLOTS:
            results.append({
                "start_epoch": start_epoch,
                "end_epoch": end_epoch,
                "sleep_slots": len(run),
                "wall_slots": wall_slots,
                "duration_min": (end_epoch - start_epoch) // 60,
                "slots": run,
            })
    return results


def _build_hourly_series(
    day1_hourly: Sequence[Mapping[str, Any]],
    day2_hourly: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Build 24-hour Day 1 vs Day 2 comparison series for console charts."""
    d1_map = {h["hour"]: h for h in day1_hourly}
    d2_map = {h["hour"]: h for h in day2_hourly}
    series: list[dict[str, Any]] = []

    for hour in range(24):
        b1 = d1_map.get(hour, {})
        b2 = d2_map.get(hour, {})
        series.append({
            "hour_utc": hour,
            "hour_ist": _format_ist_hm(hour),
            "day1_dl_mb": b1.get("dl_mb", 0.0),
            "day2_dl_mb": b2.get("dl_mb", 0.0),
            "day1_prb": b1.get("prb_mean"),
            "day2_prb": b2.get("prb_mean"),
            "day1_rrc": b1.get("rrc_sum", 0),
            "day2_rrc": b2.get("rrc_sum", 0),
            "day1_calls": b1.get("calls_sum", 0),
            "day2_calls": b2.get("calls_sum", 0),
            "day2_avail_min": b2.get("avail_min"),
        })
    return series


def _aggregate_hours(hourly: Sequence[Mapping[str, Any]], hours: Sequence[int]) -> dict[str, Any]:
    """Aggregate precomputed hourly buckets over a selected set of UTC hours."""
    by_hour = {h["hour"]: h for h in hourly}
    selected = [by_hour[h] for h in hours if h in by_hour]
    dl_bytes = sum(int(h.get("dl_bytes", 0)) for h in selected)
    prb_vals = [h["prb_mean"] for h in selected if h.get("prb_mean") is not None]
    rrc_sum = sum(int(h.get("rrc_sum", 0)) for h in selected)
    calls_sum = sum(int(h.get("calls_sum", 0)) for h in selected)
    avail_300 = sum(int(h.get("avail_300_slots", 0)) for h in selected)
    sample_slots = sum(int(h.get("sample_slots", 0)) for h in selected)
    return {
        "dl_bytes": dl_bytes,
        "dl_mb": round(dl_bytes / 1_000_000, 3),
        "prb_mean": round(sum(prb_vals) / len(prb_vals), 3) if prb_vals else None,
        "rrc_sum": rrc_sum,
        "calls_sum": calls_sum,
        "avail_300_slots": avail_300,
        "sample_slots": sample_slots,
    }


def _score_sleeping_candidate(
    duration_min: int,
    d1_prb: Optional[float],
    d2_prb: Optional[float],
    d1_rrc: int,
    d2_rrc: int,
) -> tuple[str, str, float]:
    """Compute confidence, severity, and normalized anomaly score in [0, 1]."""
    prb_drop = ((d1_prb - (d2_prb or 0.0)) / d1_prb) if d1_prb and d1_prb > 0 else 0.0
    rrc_drop = ((d1_rrc - d2_rrc) / d1_rrc) if d1_rrc > 0 else 0.0
    dur_factor = min(1.0, duration_min / 240.0)
    score = round(0.45 * dur_factor + 0.30 * prb_drop + 0.25 * rrc_drop, 4)

    if duration_min >= 180 and (d1_prb or 0.0) >= 40.0 and d1_rrc >= 500:
        severity = "critical"
    elif duration_min >= 120 and (d1_prb or 0.0) >= 25.0:
        severity = "high"
    else:
        severity = "medium"

    confidence = "high" if (d2_rrc == 0 and (d1_prb or 0.0) >= 30.0 and d1_rrc >= 200) else "medium"
    return confidence, severity, score


def _detect_from_slots(
    cell_meta: CellMeta,
    profile: Mapping[str, Any],
) -> Optional[dict[str, Any]]:
    """Detect Day 2 sleeping cell from 5-min slots using matched Day 1 TOD baseline."""
    days = profile.get("days") or []
    day1_date = profile.get("day1_date") or (days[0] if len(days) >= 1 else None)
    day2_date = profile.get("day2_date") or (days[1] if len(days) >= 2 else None)
    if not day1_date or not day2_date:
        return None

    slots = profile["slots"]
    day1_slots = [s for s in slots if s.get("day") == day1_date or _utc_day_and_hour(s["ts_epoch"])[0] == day1_date]
    day2_slots = [s for s in slots if s.get("day") == day2_date or _utc_day_and_hour(s["ts_epoch"])[0] == day2_date]
    if not day1_slots or not day2_slots:
        return None

    # Compute exact Day 1 start epoch offset so Day 2 windows match Day 1 time-of-day
    day1_midnight = datetime.strptime(day1_date, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    day2_midnight = datetime.strptime(day2_date, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    day_shift_sec = int((day2_midnight - day1_midnight).total_seconds())

    candidates = _find_day2_sleep_streaks(day2_slots)
    if not candidates:
        return None

    best_match: Optional[tuple[dict[str, Any], dict[str, Any], dict[str, Any]]] = None
    for streak in candidates:
        w1_start = streak["start_epoch"] - day_shift_sec
        w1_end = streak["end_epoch"] - day_shift_sec
        d1_win_slots = [s for s in day1_slots if w1_start <= s["ts_epoch"] < w1_end]
        if not d1_win_slots:
            continue

        d1_win = _aggregate_slots(d1_win_slots)
        d2_win = _aggregate_slots(streak["slots"])

        # Require healthy Day 1 traffic during the exact same time-of-day window
        if d1_win["rrc_sum"] < MIN_BASELINE_RRC:
            continue
        if d1_win["dl_bytes"] < MIN_BASELINE_DL_BYTES:
            continue
        if (d1_win["prb_mean"] or 0.0) < MIN_BASELINE_PRB_PCT:
            continue
        if d2_win["avail_300_slots"] != d2_win["sample_slots"] or d2_win["sample_slots"] == 0:
            continue

        if best_match is None or streak["duration_min"] > best_match[0]["duration_min"]:
            best_match = (streak, d1_win, d2_win)

    if best_match is None:
        return None

    streak, d1_win, d2_win = best_match
    day1_hourly = profile.get("day1_hourly") or _build_hourly_buckets(day1_slots)
    day2_hourly = profile.get("day2_hourly") or _build_hourly_buckets(day2_slots)

    confidence, severity, score = _score_sleeping_candidate(
        duration_min=streak["duration_min"],
        d1_prb=d1_win["prb_mean"],
        d2_prb=d2_win["prb_mean"],
        d1_rrc=d1_win["rrc_sum"],
        d2_rrc=d2_win["rrc_sum"],
    )

    return {
        "cell_id": cell_meta.cell_id,
        "site_id": cell_meta.site_id,
        "cluster": cell_meta.cluster,
        "vendor": cell_meta.vendor,
        "band_mhz": cell_meta.band_mhz,
        "confidence": confidence,
        "severity": severity,
        "score": score,
        "sleep_start_epoch": streak["start_epoch"],
        "sleep_end_epoch": streak["end_epoch"],
        "sleep_start_utc": format_utc_iso(streak["start_epoch"]),
        "sleep_end_utc": format_utc_iso(streak["end_epoch"]),
        "sleep_duration_min": streak["duration_min"],
        "sleep_slots": streak["sleep_slots"],
        "wall_slots": streak["wall_slots"],
        "day1_window": d1_win,
        "day2_window": d2_win,
        "day1_busy_hours": _aggregate_hours(day1_hourly, BUSY_HOURS_UTC),
        "day2_busy_hours": _aggregate_hours(day2_hourly, BUSY_HOURS_UTC),
        "day1_total": _aggregate_slots(day1_slots),
        "day2_total": _aggregate_slots(day2_slots),
        "hourly_series": _build_hourly_series(day1_hourly, day2_hourly),
    }


def _detect_from_hourly_only(
    cell_meta: CellMeta,
    profile: Mapping[str, Any],
) -> Optional[dict[str, Any]]:
    """Fallback sleeping-cell detector when caller supplies only 24-hour Day 1/Day 2 profiles."""
    hourly_map = profile.get("hourly") or {}
    days = sorted(hourly_map.keys())
    day1_hourly = profile.get("day1_hourly") or (hourly_map[days[0]] if len(days) >= 1 else [])
    day2_hourly = profile.get("day2_hourly") or (hourly_map[days[1]] if len(days) >= 2 else [])
    if not day1_hourly or not day2_hourly:
        return None

    d1_by_h = {h["hour"]: h for h in day1_hourly}
    d2_by_h = {h["hour"]: h for h in day2_hourly}

    sleep_hours: list[int] = []
    for hour in range(24):
        b1 = d1_by_h.get(hour)
        b2 = d2_by_h.get(hour)
        if not b1 or not b2:
            continue
        if b2.get("avail_min") != INTERVAL_SEC:
            continue
        if (
            b2.get("rrc_sum", 0) == 0
            and b2.get("dl_bytes", 0) == 0
            and (b2.get("prb_mean") is None or b2["prb_mean"] < SLEEP_PRB_MAX_PCT)
            and b1.get("rrc_sum", 0) >= MIN_BASELINE_RRC
            and b1.get("dl_bytes", 0) >= MIN_BASELINE_DL_BYTES
            and (b1.get("prb_mean") or 0.0) >= MIN_BASELINE_PRB_PCT
        ):
            sleep_hours.append(hour)

    if not sleep_hours:
        return None

    d1_win = _aggregate_hours(day1_hourly, sleep_hours)
    d2_win = _aggregate_hours(day2_hourly, sleep_hours)
    duration_min = len(sleep_hours) * 60
    confidence, severity, score = _score_sleeping_candidate(
        duration_min=duration_min,
        d1_prb=d1_win["prb_mean"],
        d2_prb=d2_win["prb_mean"],
        d1_rrc=d1_win["rrc_sum"],
        d2_rrc=d2_win["rrc_sum"],
    )

    return {
        "cell_id": cell_meta.cell_id,
        "site_id": cell_meta.site_id,
        "cluster": cell_meta.cluster,
        "vendor": cell_meta.vendor,
        "band_mhz": cell_meta.band_mhz,
        "confidence": confidence,
        "severity": severity,
        "score": score,
        "sleep_start_epoch": None,
        "sleep_end_epoch": None,
        "sleep_start_utc": f"{sleep_hours[0]:02d}:00",
        "sleep_end_utc": f"{(sleep_hours[-1] + 1) % 24:02d}:00",
        "sleep_duration_min": duration_min,
        "sleep_slots": len(sleep_hours) * 12,
        "wall_slots": len(sleep_hours) * 12,
        "day1_window": d1_win,
        "day2_window": d2_win,
        "day1_busy_hours": _aggregate_hours(day1_hourly, BUSY_HOURS_UTC),
        "day2_busy_hours": _aggregate_hours(day2_hourly, BUSY_HOURS_UTC),
        "day1_total": _aggregate_hours(day1_hourly, range(24)),
        "day2_total": _aggregate_hours(day2_hourly, range(24)),
        "hourly_series": _build_hourly_series(day1_hourly, day2_hourly),
    }


def detect_sleeping_cells(
    cell_daily_profiles: Mapping[str, Mapping[str, Any]],
    cells_meta: Mapping[str, CellMeta],
) -> list[dict[str, Any]]:
    """Identify Day 2 sleeping cells while excluding decommissioned, outage, and night-idle cells.

    Args:
        cell_daily_profiles: Mapping from cell_id -> daily/hourly/slot profile dict.
        cells_meta: Mapping from cell_id -> CellMeta inventory metadata.

    Returns:
        List of sleeping-cell detection dicts sorted by cell_id, each including
        confidence/severity, Day 1 vs Day 2 busy-hour and window metrics (traffic,
        PRB, RRC, availability), and 24-hour comparison series for console charts.
    """
    suspects: list[dict[str, Any]] = []

    for cell_id in sorted(cells_meta):
        cell_meta = cells_meta[cell_id]
        if cell_meta.status != "active" or cell_meta.decommissioned_epoch is not None:
            continue

        profile = cell_daily_profiles.get(cell_id)
        if not profile:
            continue

        if profile.get("slots"):
            hit = _detect_from_slots(cell_meta, profile)
        else:
            hit = _detect_from_hourly_only(cell_meta, profile)

        if hit is not None:
            suspects.append(hit)

    suspects.sort(key=lambda item: item["cell_id"])
    return suspects


def detect_all_incidents(
    cells_meta: Mapping[str, CellMeta],
    maintenance: Mapping[str, Sequence[Any]],
    cell_records: Mapping[str, Sequence[Any]],
    min_outage_intervals: int = MIN_OUTAGE_INTERVALS,
) -> list[dict[str, Any]]:
    """Run site-level outage detection (R4/R5/R6) across all sites in the inventory."""
    cells_by_site: dict[str, dict[str, Sequence[Any]]] = {}
    for cell_id, cell_meta in cells_meta.items():
        cells_by_site.setdefault(cell_meta.site_id, {})[cell_id] = cell_records.get(cell_id, ())

    incidents: list[dict[str, Any]] = []
    for site_id in sorted(cells_by_site):
        incidents.extend(
            detect_site_incidents(
                site_id=site_id,
                cell_intervals_map=cells_by_site[site_id],
                maintenance_windows=maintenance.get(site_id, ()),
                min_outage_intervals=min_outage_intervals,
            )
        )

    incidents.sort(key=lambda inc: (inc["start_epoch"], inc["site_id"], inc["incident_id"]))
    return incidents


def run_detection(
    cells: Mapping[str, CellMeta],
    maintenance: Mapping[str, Sequence[Any]],
    cell_records: Mapping[str, Sequence[Any]],
    grid_data: Optional[Mapping[str, Any]] = None,
    min_outage_intervals: int = MIN_OUTAGE_INTERVALS,
) -> dict[str, Any]:
    """Pipeline detection entrypoint invoked by src.pipeline._try_run_detection."""
    del grid_data  # Outage detection uses raw avail_sec==0 per R4, never grid missing indicators.

    incidents = detect_all_incidents(
        cells_meta=cells,
        maintenance=maintenance,
        cell_records=cell_records,
        min_outage_intervals=min_outage_intervals,
    )
    planned_incidents = [inc for inc in incidents if inc["planned"]]
    unplanned_incidents = [inc for inc in incidents if not inc["planned"]]

    # Count short avail_sec == 0 streaks rejected by R5 (< min_outage_intervals)
    short_streaks_excluded = 0
    for cell_id, recs in cell_records.items():
        del cell_id
        pairs = sorted((_extract_ts_avail(r) for r in recs), key=lambda x: x[0])
        down = [ts for ts, avail in pairs if avail == 0]
        if not down:
            continue
        run_len = 1
        prev_ts = down[0]
        for ts in down[1:]:
            if ts - prev_ts == INTERVAL_SEC:
                run_len += 1
            else:
                if run_len < min_outage_intervals:
                    short_streaks_excluded += 1
                run_len = 1
            prev_ts = ts
        if run_len < min_outage_intervals:
            short_streaks_excluded += 1

    profiles = build_cell_daily_profiles(cells_meta=cells, cell_records=cell_records)
    sleeping_cells = detect_sleeping_cells(cell_daily_profiles=profiles, cells_meta=cells)

    total_traffic_bytes = 0
    prb_sum = 0.0
    prb_count = 0
    for recs in cell_records.values():
        for rec in recs:
            if isinstance(rec, tuple):
                total_traffic_bytes += int(rec[3])
                if rec[4] is not None:
                    prb_sum += float(rec[4])
                    prb_count += 1
            else:
                slot = _extract_slot_dict(rec)
                total_traffic_bytes += slot["dl_bytes_delta"]
                if slot["prb_util"] is not None:
                    prb_sum += slot["prb_util"]
                    prb_count += 1
    mean_prb_pct = round(prb_sum / prb_count, 6) if prb_count > 0 else 0.0

    return {
        "handover_ref": HANDOVER_REF,
        "metrics": {
            "total_traffic_bytes": total_traffic_bytes,
            "total_traffic_gb": round(total_traffic_bytes / GB_DIVISOR, 6),
            "mean_prb_pct": mean_prb_pct,
            "total_incidents": len(incidents),
            "planned_incidents": len(planned_incidents),
            "unplanned_incidents": len(unplanned_incidents),
            "min_outage_intervals": min_outage_intervals,
            "single_interval_down_excluded": short_streaks_excluded,
            "sleeping_cells_count": len(sleeping_cells),
            "sleeping_cell_ids": [s["cell_id"] for s in sleeping_cells],
        },
        "incidents": incidents,
        "sleeping_cells": sleeping_cells,
    }
