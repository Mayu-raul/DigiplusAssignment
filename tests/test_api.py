"""Tests for FastAPI backend, handover_ref contract, and static NOC console."""

from __future__ import annotations

from fastapi.testclient import TestClient

from src.api import app


def test_static_console_and_assets():
    with TestClient(app) as client:
        r_index = client.get("/")
        assert r_index.status_code == 200
        assert "text/html" in r_index.headers["content-type"]
        assert "NOC-8852" in r_index.text
        assert "login" not in r_index.text.lower()

        r_css = client.get("/static/styles.css")
        assert r_css.status_code == 200

        r_js = client.get("/static/app.js")
        assert r_js.status_code == 200


def test_handover_ref_on_all_json_endpoints_and_errors():
    with TestClient(app) as client:
        endpoints = [
            ("/api/health", 200),
            ("/api/summary", 200),
            ("/api/incidents", 200),
            ("/api/incidents?classification=unplanned", 200),
            ("/api/incidents?classification=planned", 200),
            ("/api/grid", 200),
            ("/api/grid?cluster=CL-08&vendor=CHARLIE", 200),
            ("/api/sleeping-cells", 200),
            ("/api/cells/MH3961-3", 200),
            ("/api/cells/DOES-NOT-EXIST", 404),
            ("/api/incidents?classification=bogus", 422),
            ("/api/unknown-route", 404),
        ]
        for path, expected_status in endpoints:
            resp = client.get(path)
            assert resp.status_code == expected_status, f"{path} returned {resp.status_code}"
            body = resp.json()
            assert body.get("handover_ref") == "NOC-8852", f"{path} missing handover_ref"


def test_summary_and_incidents_data():
    with TestClient(app) as client:
        summary = client.get("/api/summary").json()
        assert summary["clean_readings"] == 273592
        assert round(summary["a6_total_traffic_gb"], 2) == 65262.41
        assert summary["a7_unplanned_incidents"] == 21
        assert summary["a3_planned_incidents"] == 5
        assert round(summary["a4_mean_prb_pct"], 2) == 42.05
        assert summary["a5_sleeping_cells"] == 6
        assert summary["change_request"]["reread_full_feed"] is False

        incidents = client.get("/api/incidents").json()
        assert incidents["total"] == 26
        assert incidents["planned_count"] == 5
        assert incidents["unplanned_count"] == 21
        assert len(incidents["maintenance_windows"]) == 10
        assert all("start_ist" in inc and "end_ist" in inc for inc in incidents["incidents"])


def test_grid_and_sleeping_cells_and_cell_drilldown():
    with TestClient(app) as client:
        grid = client.get("/api/grid").json()
        assert grid["num_cells"] == 480
        assert grid["num_slots"] == 576
        assert len(grid["cells"]) == 480
        assert len(grid["grid"]) == 480
        assert len(grid["grid"][0]) == 576
        assert len(grid["maintenance_overlays"]) == 10

        sleeping = client.get("/api/sleeping-cells").json()
        assert sleeping["count"] == 6
        ids = sorted(sc["cell_id"] for sc in sleeping["sleeping_cells"])
        assert ids == ["MH3961-3", "MH5556-3", "MH7254-3", "MH7886-1", "MH7886-2", "MH8753-3"]

        cell_detail = client.get("/api/cells/MH3961-3").json()
        assert cell_detail["cell"]["cell_id"] == "MH3961-3"
        assert cell_detail["cell"]["is_sleeping"] is True
        assert len(cell_detail["grid_states"]) == 576
        assert len(cell_detail["series"]) > 500
