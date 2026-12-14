"""Shared domain constants, dataclasses, timestamp helpers, and metadata loaders."""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from typing import Optional

HANDOVER_REF = "NOC-8852"
INTERVAL_SEC = 300
WATERMARK_SEC = 7200
GB_DIVISOR = 1_000_000_000
IST_OFFSET_SEC = 19800  # UTC+05:30 = 5h * 3600 + 30m * 60


@dataclass(frozen=True, slots=True)
class CellMeta:
    """Static radio cell inventory metadata."""

    cell_id: str
    site_id: str
    cluster: str
    vendor: str
    band_mhz: int
    status: str
    decommissioned_epoch: Optional[int]


@dataclass(frozen=True, slots=True)
class MaintenanceWindow:
    """Planned maintenance window converted from IST to UTC epoch seconds."""

    ticket: str
    site_id: str
    activity: str
    start_epoch: int
    end_epoch: int
    start_ist: str
    end_ist: str


@dataclass(frozen=True, slots=True)
class CleanInterval:
    """Finalized 5-minute KPI observation for a single cell after R1/R2/R3/R7."""

    cell_id: str
    site_id: str
    ts_epoch: int
    ingest_seq: int
    dl_bytes_total: int
    dl_bytes_delta: int
    prb_util: Optional[float]
    rrc_conn: int
    drop_calls: int
    call_attempts: int
    avail_sec: int
    counter_reset: bool = False

    def to_dict(self) -> dict:
        return {
            "cell_id": self.cell_id,
            "site_id": self.site_id,
            "ts_epoch": self.ts_epoch,
            "ingest_seq": self.ingest_seq,
            "dl_bytes_total": self.dl_bytes_total,
            "dl_bytes_delta": self.dl_bytes_delta,
            "prb_util": self.prb_util,
            "rrc_conn": self.rrc_conn,
            "drop_calls": self.drop_calls,
            "call_attempts": self.call_attempts,
            "avail_sec": self.avail_sec,
            "counter_reset": self.counter_reset,
        }


@lru_cache(maxsize=4096)
def parse_utc_iso(s: str) -> int:
    """Parse a UTC ISO-8601 timestamp ('Z' or '+00:00') into integer epoch seconds."""
    text = s.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


@lru_cache(maxsize=1024)
def parse_ist_to_utc_epoch(s: str) -> int:
    """Parse an IST timestamp ('YYYY-MM-DD HH:MM' or ISO) into UTC epoch seconds."""
    # Parse naive datetime as UTC first to avoid host local-timezone bias, then subtract 05:30.
    dt = datetime.fromisoformat(s.strip())
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp()) - IST_OFFSET_SEC


@lru_cache(maxsize=4096)
def format_utc_iso(epoch: int) -> str:
    """Format UTC epoch seconds as an ISO-8601 'Z' string."""
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_cells(path: str | Path) -> dict[str, CellMeta]:
    """Load cell metadata keyed by cell_id."""
    cells: dict[str, CellMeta] = {}
    with open(path, "r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            decomm_raw = row["decommissioned_at"].strip()
            decomm_epoch = parse_utc_iso(decomm_raw) if decomm_raw else None
            cell = CellMeta(
                cell_id=row["cell_id"].strip(),
                site_id=row["site_id"].strip(),
                cluster=row["cluster"].strip(),
                vendor=row["vendor"].strip(),
                band_mhz=int(row["band_mhz"]),
                status=row["status"].strip(),
                decommissioned_epoch=decomm_epoch,
            )
            cells[cell.cell_id] = cell
    return cells


def load_maintenance(path: str | Path) -> dict[str, list[MaintenanceWindow]]:
    """Load planned maintenance windows grouped by site_id and sorted by start_epoch."""
    windows_by_site: dict[str, list[MaintenanceWindow]] = {}
    with open(path, "r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            start_ist = row["start_ist"].strip()
            end_ist = row["end_ist"].strip()
            win = MaintenanceWindow(
                ticket=row["ticket"].strip(),
                site_id=row["site_id"].strip(),
                activity=row["activity"].strip(),
                start_epoch=parse_ist_to_utc_epoch(start_ist),
                end_epoch=parse_ist_to_utc_epoch(end_ist),
                start_ist=start_ist,
                end_ist=end_ist,
            )
            windows_by_site.setdefault(win.site_id, []).append(win)

    for site_windows in windows_by_site.values():
        site_windows.sort(key=lambda w: w.start_epoch)
    return windows_by_site
