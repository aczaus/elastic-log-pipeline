"""
Creates a Kibana data view and dashboard for the web traffic log pipeline.
Uses the Kibana Saved Objects API to build everything programmatically.

Run after pipeline_setup.py, once Kibana is available.

Usage:
    python kibana/kibana_setup.py
"""

import json
import os
import sys
import time
from pathlib import Path

import requests as req
from dotenv import load_dotenv

load_dotenv(Path(__file__).parent.parent / ".env")

KIBANA_HOST = os.environ.get("KIBANA_HOST", "http://localhost:5601")
ES_USER = os.environ.get("ES_USER", "elastic")
ES_PASSWORD = os.environ["ES_PASSWORD"]

DATA_VIEW_ID = "logs-webtraffic-dv"
DATA_VIEW_TITLE = "logs-webtraffic-*"

DASHBOARD_ID = "webtraffic-dashboard"

VIZ_REQUESTS    = "wt-viz-requests"
VIZ_STATUS      = "wt-viz-status-codes"
VIZ_METHODS     = "wt-viz-http-methods"
VIZ_TOP_PATHS   = "wt-viz-top-paths"
VIZ_RESP_TIME   = "wt-viz-response-time"


# ── HTTP session ───────────────────────────────────────────────────────────────

def session() -> req.Session:
    s = req.Session()
    s.auth = (ES_USER, ES_PASSWORD)
    s.headers.update({"kbn-xsrf": "true", "Content-Type": "application/json"})
    return s


def wait_for_kibana(s: req.Session, retries: int = 24, delay: float = 10.0) -> None:
    for attempt in range(1, retries + 1):
        try:
            resp = s.get(f"{KIBANA_HOST}/api/status", timeout=10)
            level = resp.json().get("status", {}).get("overall", {}).get("level", "")
            if level == "available":
                version = resp.json().get("version", {}).get("number", "?")
                print(f"  Kibana {version} is available.")
                return
        except Exception:
            pass
        print(f"  Attempt {attempt}/{retries}: not ready. Retrying in {delay}s...")
        time.sleep(delay)
    print("ERROR: Kibana did not become available.")
    sys.exit(1)


# ── Data view ──────────────────────────────────────────────────────────────────

def create_data_view(s: req.Session) -> None:
    payload = {
        "data_view": {
            "id": DATA_VIEW_ID,
            "title": DATA_VIEW_TITLE,
            "timeFieldName": "@timestamp",
            "name": "Web Traffic Logs",
        },
        "override": True,
    }
    resp = s.post(f"{KIBANA_HOST}/api/data_views/data_view", json=payload)
    resp.raise_for_status()
    print(f"  Data view '{DATA_VIEW_ID}' ({DATA_VIEW_TITLE}) ready.")


# ── Lens visualization helpers ─────────────────────────────────────────────────

def _layer_ref(layer_id: str) -> str:
    return f"indexpattern-datasource-layer-{layer_id}"


def _upsert_lens(s: req.Session, viz_id: str, title: str, viz_type: str, state: dict, refs: list) -> None:
    payload = {
        "attributes": {
            "title": title,
            "visualizationType": viz_type,
            "state": state,
        },
        "references": refs,
    }
    resp = s.post(
        f"{KIBANA_HOST}/api/saved_objects/lens/{viz_id}?overwrite=true",
        json=payload,
    )
    if not resp.ok:
        print(f"  ERROR on {viz_id}: {resp.text}", file=sys.stderr)
        resp.raise_for_status()
    print(f"  Lens '{title}' saved.")


def _date_histogram_col(col_id: str) -> dict:
    return {
        col_id: {
            "label": "@timestamp",
            "dataType": "date",
            "operationType": "date_histogram",
            "sourceField": "@timestamp",
            "isBucketed": True,
            "scale": "interval",
            "params": {"interval": "auto", "includeEmptyRows": True},
        }
    }


def _count_col(col_id: str, label: str = "Requests") -> dict:
    return {
        col_id: {
            "label": label,
            "dataType": "number",
            "operationType": "count",
            "isBucketed": False,
            "scale": "ratio",
            "sourceField": "___records___",
        }
    }


def _terms_col(col_id: str, field: str, label: str, order_col: str, size: int = 10) -> dict:
    return {
        col_id: {
            "label": label,
            "dataType": "string",
            "operationType": "terms",
            "sourceField": field,
            "isBucketed": True,
            "scale": "ordinal",
            "params": {
                "size": size,
                "orderBy": {"type": "column", "columnId": order_col},
                "orderDirection": "desc",
                "otherBucket": False,
                "missingBucket": False,
            },
        }
    }


def _xy_state(layer_id: str, columns: dict, col_order: list, series_type: str,
              x_col: str, y_cols: list) -> dict:
    return {
        "datasourceStates": {
            "formBased": {
                "layers": {
                    layer_id: {
                        "columns": columns,
                        "columnOrder": col_order,
                        "incompleteColumns": {},
                    }
                }
            }
        },
        "visualization": {
            "preferredSeriesType": series_type,
            "legend": {"isVisible": True, "position": "right"},
            "valueLabels": "hide",
            "fittingFunction": "None",
            "axisTitlesVisibilitySettings": {"x": True, "yLeft": True, "yRight": True},
            "gridlinesVisibilitySettings": {"x": True, "yLeft": True, "yRight": True},
            "tickLabelsVisibilitySettings": {"x": True, "yLeft": True, "yRight": True},
            "layers": [
                {
                    "layerId": layer_id,
                    "accessors": y_cols,
                    "seriesType": series_type,
                    "xAccessor": x_col,
                    "layerType": "data",
                }
            ],
        },
        "filters": [],
        "query": {"query": "", "language": "kuery"},
    }


def _pie_state(layer_id: str, columns: dict, col_order: list, shape: str,
               bucket_cols: list, metric_col: str) -> dict:
    return {
        "datasourceStates": {
            "formBased": {
                "layers": {
                    layer_id: {
                        "columns": columns,
                        "columnOrder": col_order,
                        "incompleteColumns": {},
                    }
                }
            }
        },
        "visualization": {
            "shape": shape,
            "layers": [
                {
                    "layerId": layer_id,
                    "primaryGroups": bucket_cols,
                    "metrics": [metric_col],
                    "numberDisplay": "percent",
                    "categoryDisplay": "default",
                    "legendDisplay": "default",
                    "nestedLegend": False,
                    "layerType": "data",
                    "allowMultipleMetrics": False,
                }
            ],
        },
        "filters": [],
        "query": {"query": "", "language": "kuery"},
    }


# ── Individual visualizations ──────────────────────────────────────────────────

def create_viz_requests_over_time(s: req.Session) -> None:
    layer = "req-layer"
    cols = {}
    cols.update(_date_histogram_col("col-ts"))
    cols.update(_count_col("col-count"))
    state = _xy_state(layer, cols, ["col-ts", "col-count"], "area", "col-ts", ["col-count"])
    refs = [{"type": "index-pattern", "id": DATA_VIEW_ID, "name": _layer_ref(layer)}]
    _upsert_lens(s, VIZ_REQUESTS, "Requests Over Time", "lnsXY", state, refs)


def create_viz_status_codes(s: req.Session) -> None:
    layer = "status-layer"
    cols = {}
    cols.update(_terms_col("col-status", "http.response.status_code", "Status Code", "col-count"))
    cols.update(_count_col("col-count", "Count"))
    state = _pie_state(layer, cols, ["col-status", "col-count"], "donut", ["col-status"], "col-count")
    refs = [{"type": "index-pattern", "id": DATA_VIEW_ID, "name": _layer_ref(layer)}]
    _upsert_lens(s, VIZ_STATUS, "HTTP Status Code Distribution", "lnsPie", state, refs)


def create_viz_http_methods(s: req.Session) -> None:
    layer = "methods-layer"
    cols = {}
    cols.update(_terms_col("col-method", "http.request.method", "Method", "col-count"))
    cols.update(_count_col("col-count", "Count"))
    state = _pie_state(layer, cols, ["col-method", "col-count"], "pie", ["col-method"], "col-count")
    refs = [{"type": "index-pattern", "id": DATA_VIEW_ID, "name": _layer_ref(layer)}]
    _upsert_lens(s, VIZ_METHODS, "HTTP Method Breakdown", "lnsPie", state, refs)


def create_viz_top_paths(s: req.Session) -> None:
    layer = "paths-layer"
    cols = {}
    cols.update(_terms_col("col-path", "url.path", "URL Path", "col-count"))
    cols.update(_count_col("col-count", "Requests"))
    state = _xy_state(layer, cols, ["col-path", "col-count"], "bar_horizontal", "col-path", ["col-count"])
    # Hide legend for a simple ranked bar chart
    state["visualization"]["legend"]["isVisible"] = False
    refs = [{"type": "index-pattern", "id": DATA_VIEW_ID, "name": _layer_ref(layer)}]
    _upsert_lens(s, VIZ_TOP_PATHS, "Top 10 URL Paths", "lnsXY", state, refs)


def create_viz_response_time(s: req.Session) -> None:
    layer = "rt-layer"
    cols = {}
    cols.update(_date_histogram_col("col-ts"))
    cols["col-rt"] = {
        "label": "Avg Response Time (ms)",
        "dataType": "number",
        "operationType": "average",
        "sourceField": "event.duration",
        "isBucketed": False,
        "scale": "ratio",
        "params": {
            "format": {"id": "number", "params": {"decimals": 0}},
            "emptyAsNull": True,
        },
    }
    state = _xy_state(layer, cols, ["col-ts", "col-rt"], "line", "col-ts", ["col-rt"])
    state["visualization"]["fittingFunction"] = "Linear"
    refs = [{"type": "index-pattern", "id": DATA_VIEW_ID, "name": _layer_ref(layer)}]
    _upsert_lens(s, VIZ_RESP_TIME, "Avg Response Time (ns)", "lnsXY", state, refs)


# ── Dashboard ──────────────────────────────────────────────────────────────────

def create_dashboard(s: req.Session) -> None:
    # Grid is 48 units wide.
    # Row 0 (y=0):  Requests Over Time — full width
    # Row 1 (y=15): Status Codes | HTTP Methods | Response Time
    # Row 2 (y=30): Top URL Paths — full width
    layout = [
        {"i": "p1", "id": VIZ_REQUESTS,  "x": 0,  "y": 0,  "w": 48, "h": 15},
        {"i": "p2", "id": VIZ_STATUS,    "x": 0,  "y": 15, "w": 16, "h": 15},
        {"i": "p3", "id": VIZ_METHODS,   "x": 16, "y": 15, "w": 16, "h": 15},
        {"i": "p4", "id": VIZ_RESP_TIME, "x": 32, "y": 15, "w": 16, "h": 15},
        {"i": "p5", "id": VIZ_TOP_PATHS, "x": 0,  "y": 30, "w": 48, "h": 15},
    ]

    panels_json = []
    references = []
    for p in layout:
        ref_name = f"panel_{p['i']}"
        panels_json.append({
            "type": "lens",
            "gridData": {"x": p["x"], "y": p["y"], "w": p["w"], "h": p["h"], "i": p["i"]},
            "panelIndex": p["i"],
            "embeddableConfig": {"enhancements": {}},
            "panelRefName": ref_name,
        })
        references.append({"name": ref_name, "type": "lens", "id": p["id"]})

    attributes = {
        "title": "Web Traffic Log Pipeline",
        "description": "ECS log pipeline: request volume, status codes, HTTP methods, response times, top endpoints",
        "panelsJSON": json.dumps(panels_json),
        "optionsJSON": json.dumps({
            "useMargins": True,
            "syncColors": True,
            "syncCursor": True,
            "syncTooltips": False,
            "hidePanelTitles": False,
        }),
        "timeRestore": False,
        "kibanaSavedObjectMeta": {
            "searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})
        },
    }

    resp = s.post(
        f"{KIBANA_HOST}/api/saved_objects/dashboard/{DASHBOARD_ID}?overwrite=true",
        json={"attributes": attributes, "references": references},
    )
    if not resp.ok:
        print(f"  ERROR creating dashboard: {resp.text}", file=sys.stderr)
        resp.raise_for_status()
    print(f"  Dashboard created.")
    print(f"\n  Open: {KIBANA_HOST}/app/dashboards#/view/{DASHBOARD_ID}")


# ── Main ───────────────────────────────────────────────────────────────────────

def main() -> None:
    s = session()

    print("Waiting for Kibana...")
    wait_for_kibana(s)

    print("\nCreating data view...")
    create_data_view(s)

    print("\nCreating visualizations...")
    create_viz_requests_over_time(s)
    create_viz_status_codes(s)
    create_viz_http_methods(s)
    create_viz_top_paths(s)
    create_viz_response_time(s)

    print("\nAssembling dashboard...")
    create_dashboard(s)

    print("\nKibana setup complete.")


if __name__ == "__main__":
    main()
