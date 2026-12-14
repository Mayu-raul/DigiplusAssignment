RECEIPT:-
DGP1.eyJ2IjoxLCJyIjoiMjMyMTQxIiwibiI6Ik1BWVVSRVNIIFJBVUwiLCJzIjoxNzk3MjMxNTI1MDk1LCJhIjp7ImExIjoiMjcxNTIzIiwiYTIiOiI2NSwyNjEuNjQgR0IiLCJhMyI6IjI1IiwiYTQiOiI0Mi4wNSUiLCJhNSI6Ik1IMzk2MS0zLCBNSDU1NTYtMywgTUg3MjU0LTMsIE1INzg4Ni0xLCBNSDc4ODYtMiwgTUg4NzUzLTMiLCJhNiI6IjY1LDI2Mi40MSBHQiIsImE3IjoiMjEifSwidCI6eyJhMSI6WzY2NjI1OSw2NjczOTddLCJhMiI6WzY4NjA1Myw2ODYwNTNdLCJhMyI6WzcwMTc1Myw3MDE3NTNdLCJhNCI6WzcxNzAzNyw3MTcwMzddLCJhNSI6WzI2MjU0MDYsMjYyNTQwNl0sImE2IjpbMzI3OTA4MCwzMjc5MDgwXSwiYTciOlszMzAzODIzLDMzMDQwMTFdfSwiY3IiOjkzODA1LCJnIjozMzA3MDI5fQ.17tkj17

# DigiPlus Night Shift Handover Console (`NOC-8852`)

Streaming multi-worker KPI pipeline, outage & sleeping-cell detector, FastAPI backend, and interactive NOC operations console for the 480-cell / 48-hour dataset.

## Quick Start

### 1. Install dependencies
```bash
pip install -r requirements.txt
```

### 2. Run the streaming pipeline & detection (4 workers)
```bash
python -m src.pipeline --workers 4
```
This streams `data/kpi_5min.csv` row-by-row without loading the file into memory and writes processed outputs to `out/`.

### 3. Run the 1-vs-4 worker benchmark
```bash
python -m src.pipeline --benchmark
```

### 4. Start the NOC Web Console & API
```bash
uvicorn src.api:app --host 127.0.0.1 --port 8000
```
Open `http://127.0.0.1:8000` in your browser (no login screen). If `out/` does not exist yet, the FastAPI lifespan startup automatically runs `run_pipeline(workers=4)` first.
Every JSON endpoint and error payload includes the top-level field `"handover_ref": "NOC-8852"`.

### 5. Apply incremental late collector feed (Change Request, without re-reading `kpi_5min.csv`)
```bash
python -m src.pipeline --late data/kpi_late.csv --min-outage-intervals 3
```
This reads the persisted state in `out/`, streams only the `86` rows in `data/kpi_late.csv` (bypassing the 2-hour watermark), applies R1/R3/R7 updates only to the `23` affected cells (`69` inserted, `17` replaced), and re-runs incident detection with a `3`-interval consecutive outage threshold (`0.68s` merge time).

### 6. Run the test suite
```bash
python -m pytest -v
```

---

## Verified Answers (A1–A7)

| Metric | Value | Notes |
| --- | --- | --- |
| **A1 · Clean readings** | `273523` | `278,982` raw rows minus `5,459` duplicates (highest `ingest_seq` wins per R1) |
| **A2 · Total traffic, GB** | `65261.64` | `65,261,638,845,668` bytes ÷ `1,000,000,000` (`65261.638846` GB, `86` counter restarts handled per R3) |
| **A3 · Unplanned incidents** | `25` | `30` total site incidents (`5` planned inside IST→UTC maintenance windows, `25` unplanned; `11` single-slot down events excluded per R5) |
| **A4 · Mean PRB, %** | `42.05` | `42.045155%` across `272,167` non-empty samples (`1,356` empty values skipped per R7; `CHARLIE` normalized `×100`) |
| **A5 · Sleeping cells** | `MH3961-3, MH5556-3, MH7254-3, MH7886-1, MH7886-2, MH8753-3` | `6` active Day-2 cells with `avail_sec = 300`, normal Day-1 busy-hour traffic, and sustained zero-traffic windows on Day 2 |
| **A6 · Total traffic after change, GB** | `65262.41` | `65,262,410,595,643` bytes ÷ `1,000,000,000` (`65262.410596` GB across `273,592` clean readings after merging `kpi_late.csv` incrementally) |
| **A7 · Unplanned incidents after change** | `21` | `26` total site incidents (`5` planned, `21` unplanned) with `min_outage_intervals = 3` and `kpi_late.csv` applied |

---

## What Was Wrong in the Data Dictionary

1. **`CHARLIE` vendor `prb_util` scale (`0–1` instead of `0–100`):**
   The data dictionary / Rule R7 defines `prb_util` as a `0–100` percentage. Inspecting `data/kpi_5min.csv` by vendor showed:
   - `ALPHA`: `0.0` to `99.5` (mean `42.12`)
   - `BRAVO`: `0.0` to `99.5` (mean `42.05`)
   - `CHARLIE`: `0.0` to `0.995` (mean `0.4193`, zero values `> 1`)

   Vendor `CHARLIE` emits `prb_util` as a `0–1` decimal fraction. Our pipeline scales `CHARLIE` `prb_util` by `100.0` during ingestion (bringing its mean to `41.93%`, aligned with `ALPHA` and `BRAVO`).

2. **Timezone alignment in `maintenance.csv`:**
   `kpi_5min.csv` and `cells.csv` timestamps are UTC (`Z`), whereas `maintenance.csv` uses `start_ist` / `end_ist` (`UTC+05:30`). Subtracting `05:30` (`19,800` s) aligns the 5 planned outage sites (`MH2182`, `MH3167`, `MH3781`, `MH3934`, `MH7797`) cleanly inside their maintenance windows.

---

## Pipeline Throughput Benchmark (1 vs 4 Workers)

Measured via `python -m src.pipeline --benchmark` on `data/kpi_5min.csv` (`278,982` rows):

| Workers | Elapsed Time | Throughput | Clean Readings | Speedup |
| --- | --- | --- | --- | --- |
| `1` worker | `6.1201 s` | **`45,584.7 rows/s`** | `273,523` | `1.00x` |
| `4` workers | `3.2294 s` | **`86,388.8 rows/s`** | `273,523` | **`1.90x`** |

---

## Architecture Overview

- **`src/models.py`**: Shared constants (`HANDOVER_REF = "NOC-8852"`, `INTERVAL_SEC = 300`, `WATERMARK_SEC = 7200`), dataclasses, UTC/IST parsers, and CSV metadata loaders.
- **`src/pipeline.py`**: Streams `kpi_5min.csv` row-by-row with `csv.reader`, hashes `site_id` (`zlib.crc32(site_id) % workers`) into bounded `multiprocessing.Queue`s so all 3 cells of a site stay in the same worker, maintains a 2-hour streaming watermark (`max_ts - 7200`) for late rows (R2), deduplicates by max `ingest_seq` (R1), computes running counter deltas + restarts (R3), and normalizes PRB (R7).
- **`src/detection.py`**:
  - **Outage Incidents (R4–R6)**: Detects `>= 2` consecutive `avail_sec == 0` intervals per cell, merges strictly overlapping streaks across cells on the same site, and marks an incident `planned` only when fully contained within an IST→UTC maintenance window for that site.
  - **Sleeping Cells (A5)**: Excludes decommissioned cells, outage intervals (`avail_sec < 300`), and cells quiet at the same hour on both days (e.g., `MH4192-3`, `MH4821-1`, `MH1438-1`), flagging active Day-2 cells that maintain `avail_sec == 300` while dropping to zero traffic during hours that had healthy Day-1 baseline traffic.
- **`src/api.py` & `static/`**: FastAPI server enforcing `"handover_ref": "NOC-8852"` across every JSON route and error handler, paired with an offline-capable HTML5 Canvas/SVG NOC console (KPI summary, 480×576 cell timeline heatmap, incidents + maintenance overlay, and sleeping-cell Day-1 vs Day-2 evidence charts).

---

## What We Cut / Trade-offs

- **No external message broker or DB server**: Used Python `multiprocessing` bounded queues and local `out/*.json` artifacts instead of Kafka/PostgreSQL so setup requires only `pip install -r requirements.txt` and runs in ~3.2 s.
- **Deterministic threshold detector instead of ML**: Sleeping-cell detection uses an explicit, explainable Day-2 vs matched Day-1 time-of-day baseline rule (requiring `>= 12` silent `avail_sec == 300` slots, bridging at most 1 missing telemetry slot, with Day-1 window traffic `>= 100 MB` and PRB `>= 15%`) rather than an opaque statistical/ML model.
- **Single-node state**: Designed for single-host streaming handover analysis rather than distributed multi-node storage; no authentication/login screen per spec.
