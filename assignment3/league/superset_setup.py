"""Build the Superset league dashboard from code (stage 6, section 6/10).

Superset reaches Cube through Cube's SQL API (Postgres wire protocol) with
the shared league account. cube/cube.js maps that login to league_viewer, so
Superset can only ever read the aggregate TeamLeague view - no customers, no
services, no per-manager data (section 10: a shared service account shows
only the allowed aggregate league; Superset's user name is not passed on to
Cube's security context).

Everything is created through Superset's REST API and is idempotent: a
rerun finds the objects by name and replaces them, so the dashboard can be
rebuilt from Git on a clean machine.

  database   "Cube league (SQL API)"  postgresql://<league user>@cube:15432/cube
  dataset    TeamLeague, with the Cube measures as MEASURE(...) metrics
  charts     league table, league score by team, completion rate by team,
             approved services by round (aggregate, no service or customer ids)
  dashboard  "ליגת השירות בבנק" (slug bank-service-league)

Usage: uv run python -m league.superset_setup
"""
from __future__ import annotations

import json
import os
import sys

import requests

from league.config import Settings, load_settings

DB_NAME = "Cube league (SQL API)"
DATASET = "TeamLeague"
DASHBOARD_TITLE = "ליגת השירות בבנק"
DASHBOARD_SLUG = "bank-service-league"
CUBE_SQL_HOST = "cube"  # Compose service name; see docker/superset/superset_config.py
CUBE_SQL_INNER_PORT = 15432

# Metric name -> (Cube measure, Hebrew label, d3 format)
METRICS = {
    "league_score": ("league_score", "ציון ליגה", ".2f"),
    "completion_rate": ("completion_rate", "שיעור השלמה", ".0%"),
    "approved_cases": ("approved_cases", "מקרים מאושרים", "d"),
    "total_points": ("total_points", "נקודות", ".2f"),
    "q_total": ("q_total", "סך Q", ".1f"),
    "approved_round_1": ("approved_round_1", "סבב 1", "d"),
    "approved_round_2": ("approved_round_2", "סבב 2", "d"),
    "avg_completed_score": ("avg_completed_score", "ממוצע במקרים שהושלמו (מדד נוסף)", ".2f"),
}
CHART_NAMES = ("טבלת הליגה", "ציון ליגה לפי קבוצה", "שיעור השלמה לפי קבוצה",
               "שירותים מאושרים לפי סבב")
RANK_ORDER = {"expressionType": "SQL", "sqlExpression": "MIN(league_rank)", "label": "rank_order"}
COLUMNS = {"team_id": "מזהה קבוצה", "team_name": "קבוצה", "league_rank": "מקום", "cases_total": "מקרים בחבילה"}


class Superset:
    def __init__(self, settings: Settings):
        self.base = settings.superset_url
        self.s = requests.Session()
        r = self.s.post(self.base + "/api/v1/security/login", timeout=30, json={
            "username": os.environ.get("A3_SUPERSET_ADMIN_USER") or "admin",
            "password": os.environ["A3_SUPERSET_ADMIN_PASSWORD"], "provider": "db", "refresh": False})
        r.raise_for_status()
        self.s.headers["Authorization"] = "Bearer " + r.json()["access_token"]
        csrf = self.s.get(self.base + "/api/v1/security/csrf_token/", timeout=30)
        csrf.raise_for_status()
        self.s.headers.update({"X-CSRFToken": csrf.json()["result"], "Referer": self.base})

    def call(self, method: str, path: str, **kw) -> dict:
        r = self.s.request(method, self.base + path, timeout=120, **kw)
        if not r.ok:
            raise RuntimeError(f"Superset {method} {path}: {r.status_code} {r.text[:400]}")
        return r.json() if r.content else {}

    def find(self, resource: str, column: str, value: str) -> list[dict]:
        q = json.dumps({"filters": [{"col": column, "opr": "eq", "value": value}], "page_size": 100})
        return self.call("GET", f"/api/v1/{resource}/", params={"q": q}).get("result", [])


def sqlalchemy_uri(settings: Settings) -> str:
    return (f"postgresql+psycopg2://{settings.cube_sql_league_user}:{settings.cube_sql_league_password}"
            f"@{CUBE_SQL_HOST}:{CUBE_SQL_INNER_PORT}/cube")


def ensure_database(sp: Superset, settings: Settings) -> int:
    body = {"database_name": DB_NAME, "sqlalchemy_uri": sqlalchemy_uri(settings), "expose_in_sqllab": True,
            "allow_run_async": False, "allow_dml": False, "allow_ctas": False, "allow_cvas": False}
    existing = sp.find("database", "database_name", DB_NAME)
    if existing:
        sp.call("PUT", f"/api/v1/database/{existing[0]['id']}", json=body)
        return existing[0]["id"]
    return sp.call("POST", "/api/v1/database/", json=body)["id"]


def remove_old(sp: Superset) -> None:
    for d in sp.find("dashboard", "slug", DASHBOARD_SLUG):
        sp.call("DELETE", f"/api/v1/dashboard/{d['id']}")
    for name in CHART_NAMES:
        for c in sp.find("chart", "slice_name", name):
            sp.call("DELETE", f"/api/v1/chart/{c['id']}")
    for d in sp.find("dataset", "table_name", DATASET):
        sp.call("DELETE", f"/api/v1/dataset/{d['id']}")


def create_dataset(sp: Superset, db_id: int) -> int:
    ds_id = sp.call("POST", "/api/v1/dataset/", json={"database": db_id, "schema": "public", "table_name": DATASET})["id"]
    ds = sp.call("GET", f"/api/v1/dataset/{ds_id}")["result"]
    columns = [{"id": c["id"], "column_name": c["column_name"], "verbose_name": COLUMNS.get(c["column_name"]),
                "groupby": c["column_name"] in COLUMNS, "filterable": c["column_name"] in COLUMNS}
               for c in ds["columns"]]
    metrics = [{"metric_name": name, "expression": f"MEASURE({measure})", "verbose_name": label, "d3format": fmt}
               for name, (measure, label, fmt) in METRICS.items()]
    sp.call("PUT", f"/api/v1/dataset/{ds_id}", params={"override_columns": "true"},
            json={"columns": columns, "metrics": metrics,
                  "description": "ליגת הקבוצות מ־Cube (View ‏TeamLeague). המכנה תמיד 20 המקרים."})
    return ds_id


def chart(sp: Superset, ds_id: int, name: str, viz: str, params: dict, columns: list[str],
          orderby: list | None = None) -> int:
    params = {"datasource": f"{ds_id}__table", "viz_type": viz, **params}
    # The saved query context is what Superset runs for the chart's data API
    # (and what stage6_e2e reads back to compare with Cube).
    query_context = {"datasource": {"id": ds_id, "type": "table"}, "force": False, "form_data": params,
                     "result_format": "json", "result_type": "full",
                     "queries": [{"columns": columns, "metrics": params["metrics"], "orderby": orderby or [],
                                  "row_limit": 100, "filters": [], "extras": {}}]}
    return sp.call("POST", "/api/v1/chart/", json={
        "slice_name": name, "viz_type": viz, "datasource_id": ds_id, "datasource_type": "table",
        "params": json.dumps(params, ensure_ascii=False),
        "query_context": json.dumps(query_context, ensure_ascii=False)})["id"]


def create_charts(sp: Superset, ds_id: int) -> dict[str, int]:
    table = chart(sp, ds_id, "טבלת הליגה", "table", {
        "query_mode": "aggregate", "groupby": ["league_rank", "team_name", "team_id"],
        "metrics": ["league_score", "completion_rate", "approved_cases", "total_points", "q_total",
                    "avg_completed_score"],
        # The table plugin ignores "orderby" and sorts by the first metric unless this is set.
        "timeseries_limit_metric": RANK_ORDER, "order_desc": False, "row_limit": 100, "server_pagination": False,
        "include_search": False, "table_timestamp_format": "smart_date"},
        columns=["league_rank", "team_name", "team_id"], orderby=[[RANK_ORDER, True]])
    score = chart(sp, ds_id, "ציון ליגה לפי קבוצה", "echarts_timeseries_bar", {
        "x_axis": "team_name", "metrics": ["league_score"], "groupby": [], "row_limit": 100,
        "orientation": "vertical", "show_value": True, "y_axis_format": ".2f", "show_legend": False,
        "x_axis_sort_asc": True}, columns=["team_name"])
    completion = chart(sp, ds_id, "שיעור השלמה לפי קבוצה", "echarts_timeseries_bar", {
        "x_axis": "team_name", "metrics": ["completion_rate"], "groupby": [], "row_limit": 100,
        "orientation": "vertical", "show_value": True, "y_axis_format": ".0%", "show_legend": False,
        "x_axis_sort_asc": True}, columns=["team_name"])
    rounds = chart(sp, ds_id, "שירותים מאושרים לפי סבב", "echarts_timeseries_bar", {
        "x_axis": "team_name", "metrics": ["approved_round_1", "approved_round_2"], "groupby": [], "row_limit": 100,
        "orientation": "vertical", "stack": "Stack", "show_value": True, "y_axis_format": "d", "show_legend": True,
        "x_axis_sort_asc": True}, columns=["team_name"])
    return {"table": table, "league_score": score, "completion_rate": completion, "rounds": rounds}


def create_dashboard(sp: Superset, charts: dict[str, int]) -> int:
    def cell(key: str, cid: int, width: int, height: int) -> dict:
        return {"type": "CHART", "id": f"CHART-{key}", "children": [],
                "meta": {"chartId": cid, "width": width, "height": height}}
    rows = {"ROW-1": ["CHART-table"], "ROW-2": ["CHART-league_score", "CHART-completion_rate", "CHART-rounds"]}
    position = {"DASHBOARD_VERSION_KEY": "v2",
                "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
                "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": list(rows)},
                "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": DASHBOARD_TITLE}}}
    for row, kids in rows.items():
        position[row] = {"type": "ROW", "id": row, "children": kids, "meta": {"background": "BACKGROUND_TRANSPARENT"}}
    position["CHART-table"] = cell("table", charts["table"], 12, 28)
    position["CHART-league_score"] = cell("league_score", charts["league_score"], 4, 50)
    position["CHART-completion_rate"] = cell("completion_rate", charts["completion_rate"], 4, 50)
    position["CHART-rounds"] = cell("rounds", charts["rounds"], 4, 50)
    dash_id = sp.call("POST", "/api/v1/dashboard/", json={
        "dashboard_title": DASHBOARD_TITLE, "slug": DASHBOARD_SLUG, "published": True,
        "position_json": json.dumps(position, ensure_ascii=False),
        "json_metadata": json.dumps({"refresh_frequency": 0, "color_scheme": "supersetColors"})})["id"]
    for cid in charts.values():
        sp.call("PUT", f"/api/v1/chart/{cid}", json={"dashboards": [dash_id]})
    return dash_id


def chart_data(sp: Superset, chart_id: int) -> list[dict]:
    """The rows a chart shows, through Superset's own query path (for reconciliation)."""
    r = sp.call("GET", f"/api/v1/chart/{chart_id}/data/", params={"format": "json", "type": "full"})
    return r["result"][0]["data"]


def setup(settings: Settings | None = None) -> dict:
    settings = settings or load_settings()
    sp = Superset(settings)
    db_id = ensure_database(sp, settings)
    remove_old(sp)
    ds_id = create_dataset(sp, db_id)
    charts = create_charts(sp, ds_id)
    dash_id = create_dashboard(sp, charts)
    return {"database_id": db_id, "dataset_id": ds_id, "charts": charts, "dashboard_id": dash_id,
            "dashboard_url": f"{settings.superset_url}/superset/dashboard/{DASHBOARD_SLUG}/"}


def main(_argv: list[str]) -> int:
    out = setup()
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
