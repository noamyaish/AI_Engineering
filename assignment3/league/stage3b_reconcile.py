"""Stage 3b evidence: Cube views give the same answers as SQL on the source.

Every check asks one business question twice: through the Cube REST API (as
competition_admin) and with direct SQL on Doris (as cube_reader). The two
result sets are normalised and must be identical. Then:

* hierarchy links: every customer / representative / service is connected to
  the right branch, manager and team (in the source and through Cube);
* no fan-out: joining events to the current service does not change counts;
* access: league_viewer (Superset's account) sees no view in /meta and is
  refused on REST and on the SQL API.

Usage: uv run python -m league.stage3b_reconcile  -> evidence/stage3b_reconcile.json
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from decimal import Decimal

import psycopg

from league import config
from league.config import Settings, load_settings
from league.cube_client import Cube, CubeError, issue_token
from league.stage2_e2e import doris_rows

NS = f"{config.DORIS_CATALOG}.{config.LAKE_NAMESPACE}"
VIEWS = ("Customers", "Representatives", "Service", "ServiceEvents")


def norm(value):
    if value is None:
        return None
    if isinstance(value, (int, float, Decimal)):
        return round(float(value), 4)
    text = str(value)
    try:
        return round(float(text), 4)
    except ValueError:
        return text


def cube_rows(cube: Cube, query: dict) -> list[tuple]:
    members = query.get("dimensions", []) + query.get("measures", [])
    data = cube.load(query)
    return sorted(tuple(norm(row.get(m)) for m in members) for row in data)


def sql_rows(settings: Settings, sql: str) -> list[tuple]:
    return sorted(tuple(norm(v) for v in row.values()) for row in doris_rows(settings, sql))


# (name, question in Hebrew, Cube query, equivalent SQL on the source tables).
# The SQL column order must match: dimensions first, then measures.
COMPARISONS = [
    ("customers_per_branch", "כמה לקוחות יש בכל סניף?",
     {"dimensions": ["Customers.branch_id", "Customers.manager_id"], "measures": ["Customers.customer_count"]},
     f"SELECT c.branch_id, b.manager_id, COUNT(*) FROM {NS}.dim_customers c "
     f"JOIN {NS}.dim_branches b ON b.branch_id = c.branch_id GROUP BY c.branch_id, b.manager_id"),
    ("representatives_per_manager", "מי הנציגים הכפופים לכל מנהל?",
     {"dimensions": ["Representatives.manager_id", "Representatives.representative_id",
                     "Representatives.representative_name"],
      "measures": ["Representatives.representative_count"]},
     f"SELECT manager_id, representative_id, representative_name, COUNT(*) FROM {NS}.dim_representatives "
     "GROUP BY manager_id, representative_id, representative_name"),
    ("customers_per_team", "כמה לקוחות יש בכל קבוצה?",
     {"dimensions": ["Customers.team_id", "Customers.team_name", "Customers.league_member"],
      "measures": ["Customers.customer_count"]},
     # Doris returns BOOLEAN as 1/0, both directly and through Cube.
     f"SELECT c.team_id, t.team_name, t.league_member, COUNT(*) "
     f"FROM {NS}.dim_customers c JOIN {NS}.dim_teams t ON t.team_id = c.team_id "
     "GROUP BY c.team_id, t.team_name, t.league_member"),
    ("services_by_status", "כמה שירותים פתוחים וסגורים יש לכל קבוצה?",
     {"dimensions": ["Service.team_id", "Service.status"],
      "measures": ["Service.service_count", "Service.open_count", "Service.closed_count"]},
     f"SELECT team_id, status, COUNT(*), SUM(IF(status <> 'closed', 1, 0)), SUM(IF(status = 'closed', 1, 0)) "
     f"FROM {NS}.service_current GROUP BY team_id, status"),
    ("service_detail", "שירות נוכחי עם לקוח, נציג, סניף ומקרה",
     {"dimensions": ["Service.service_id", "Service.customer_name", "Service.representative_name",
                     "Service.branch_id", "Service.case_title", "Service.state_version",
                     "Service.ownership_variants"]},
     f"SELECT s.service_id, c.customer_name, r.representative_name, s.branch_id, k.title_he, s.state_version, "
     f"s.ownership_variants FROM {NS}.service_current s "
     f"LEFT JOIN {NS}.dim_customers c ON c.customer_id = s.customer_id "
     f"LEFT JOIN {NS}.dim_representatives r ON r.representative_id = s.representative_id "
     f"LEFT JOIN {NS}.dim_cases k ON k.case_id = s.case_id"),
    ("first_response_minutes", "מה זמן התגובה הראשונה הממוצע לכל קבוצה?",
     {"dimensions": ["Service.team_id"], "measures": ["Service.avg_first_response_minutes"]},
     f"SELECT team_id, AVG(TIMESTAMPDIFF(MINUTE, opened_at, first_response_at)) FROM {NS}.service_current "
     "GROUP BY team_id"),
    ("events_per_service", "כמה אירועים נרשמו לכל שירות?",
     {"dimensions": ["ServiceEvents.service_id"],
      "measures": ["ServiceEvents.event_count", "ServiceEvents.max_version"]},
     f"SELECT service_id, COUNT(event_id), MAX(event_version) FROM {NS}.service_events GROUP BY service_id"),
    ("event_order", "באיזה סדר נרשמו האירועים בשירות T99-S9001?",
     {"dimensions": ["ServiceEvents.event_version", "ServiceEvents.event_id", "ServiceEvents.event_type",
                     "ServiceEvents.status"],
      "filters": [{"member": "ServiceEvents.service_id", "operator": "equals", "values": ["T99-S9001"]}],
      "order": {"ServiceEvents.event_version": "asc"}},
     f"SELECT event_version, event_id, event_type, status FROM {NS}.service_events "
     "WHERE service_id = 'T99-S9001'"),
]

# Rows that break a hierarchy link; each query must return 0.
LINK_CHECKS = {
    "representative_manager_runs_branch":
        f"SELECT r.representative_id FROM {NS}.dim_representatives r "
        f"LEFT JOIN {NS}.dim_branches b ON b.branch_id = r.branch_id "
        "WHERE b.manager_id IS NULL OR b.manager_id <> r.manager_id OR b.team_id <> r.team_id",
    "customer_branch_in_team":
        f"SELECT c.customer_id FROM {NS}.dim_customers c LEFT JOIN {NS}.dim_branches b ON b.branch_id = c.branch_id "
        "WHERE b.team_id IS NULL OR b.team_id <> c.team_id",
    "manager_runs_own_branch":
        f"SELECT m.manager_id FROM {NS}.dim_managers m LEFT JOIN {NS}.dim_branches b ON b.branch_id = m.branch_id "
        "WHERE b.manager_id IS NULL OR b.manager_id <> m.manager_id",
    "service_customer_and_rep_in_service_branch":
        f"SELECT s.service_id FROM {NS}.service_current s "
        f"LEFT JOIN {NS}.dim_customers c ON c.customer_id = s.customer_id "
        f"LEFT JOIN {NS}.dim_representatives r ON r.representative_id = s.representative_id "
        "WHERE c.branch_id IS NULL OR r.branch_id IS NULL OR c.branch_id <> s.branch_id "
        "OR r.branch_id <> s.branch_id OR r.manager_id <> s.manager_id OR c.team_id <> s.team_id",
    "case_assignment_consistent":
        f"SELECT a.team_id, a.case_id FROM {NS}.dim_case_assignments a "
        f"LEFT JOIN {NS}.dim_customers c ON c.customer_id = a.customer_id "
        f"LEFT JOIN {NS}.dim_representatives r ON r.representative_id = a.representative_id "
        "WHERE c.branch_id <> a.branch_id OR r.branch_id <> a.branch_id OR r.manager_id <> a.manager_id "
        "OR c.team_id <> a.team_id OR c.customer_id IS NULL OR r.representative_id IS NULL",
}


def league_viewer_access(settings: Settings) -> dict:
    viewer = Cube(settings, issue_token(settings, "league_viewer", "stage3b_league_viewer"))
    out = {"meta_views": [c["name"] for c in viewer.meta().get("cubes", [])], "rest": {}, "sql_api": {}}
    probes = {"Customers": "customer_count", "Representatives": "representative_count",
              "Service": "service_count", "ServiceEvents": "event_count"}
    for view, measure in probes.items():
        try:
            viewer.load({"measures": [f"{view}.{measure}"]})
            out["rest"][view] = "ALLOWED"
        except CubeError as exc:
            out["rest"][view] = f"refused ({exc.status})"
    params = dict(host="127.0.0.1", port=settings.cube_sql_port, dbname="cube", connect_timeout=10,
                  user=settings.cube_sql_league_user, password=settings.cube_sql_league_password)
    for view in VIEWS:
        try:
            with psycopg.connect(**params) as conn:
                conn.execute(f"SELECT COUNT(*) FROM {view}").fetchall()
            out["sql_api"][view] = "ALLOWED"
        except psycopg.Error as exc:
            out["sql_api"][view] = "refused: " + str(exc).splitlines()[0][:160]
    return out


def main() -> int:
    settings = load_settings()
    admin = Cube(settings, issue_token(settings, "competition_admin", "stage3b_reconcile"))
    report: dict = {"step": "stage3b_reconcile", "started_at": datetime.now(timezone.utc).isoformat(),
                    "cube_identity": "competition_admin (server-issued JWT)",
                    "doris_identity": settings.doris_cube_user}
    checks: dict[str, bool] = {}

    meta = admin.meta()
    report["views"] = {
        c["name"]: {"title": c.get("title"), "type": c.get("type"),
                    "members": len(c.get("measures", [])) + len(c.get("dimensions", [])),
                    "untitled_members": [m["name"] for m in c.get("measures", []) + c.get("dimensions", [])
                                         if not m.get("shortTitle") and not m.get("title")]}
        for c in meta.get("cubes", [])}
    # Stage 4b added the scoring views (cube/model/scoring.js); this stage checks its own four are
    # there and that Cube still exposes views only, never a base cube.
    checks["only_views_exposed"] = set(VIEWS) <= set(report["views"]) and all(
        v["type"] == "view" for v in report["views"].values())
    checks["hebrew_titles"] = all(any("\u0590" <= ch <= "\u05ff" for ch in (v["title"] or ""))
                                  for v in report["views"].values())

    report["comparisons"] = {}
    for name, question, query, sql in COMPARISONS:
        via_cube = cube_rows(admin, query)
        via_sql = sql_rows(settings, sql)
        same = via_cube == via_sql
        report["comparisons"][name] = {"question_he": question, "cube_query": query, "doris_sql": sql,
                                       "rows": len(via_cube), "identical": same,
                                       "cube_result": via_cube if not same or len(via_cube) <= 12 else via_cube[:12],
                                       **({} if same else {"doris_result": via_sql})}
        checks[f"same_{name}"] = same and len(via_cube) > 0

    report["hierarchy_links"] = {name: doris_rows(settings, sql) for name, sql in LINK_CHECKS.items()}
    checks["hierarchy_links_ok"] = all(not rows for rows in report["hierarchy_links"].values())
    # Through Cube: the representative's own manager equals the manager of
    # the branch reached by the join, for every representative.
    reps = admin.load({"dimensions": ["Representatives.representative_id", "Representatives.manager_id",
                                      "Representatives.branch_manager_id", "Representatives.team_name"]})
    report["cube_rep_manager_mismatch"] = [r for r in reps if r["Representatives.manager_id"]
                                           != r["Representatives.branch_manager_id"]
                                           or not r["Representatives.team_name"]]
    checks["cube_joins_resolve_hierarchy"] = len(reps) > 0 and not report["cube_rep_manager_mismatch"]

    # No fan-out: grouping events by the joined current status keeps the total.
    total = admin.load({"measures": ["ServiceEvents.event_count"]})[0]["ServiceEvents.event_count"]
    by_status = admin.load({"measures": ["ServiceEvents.event_count"],
                            "dimensions": ["ServiceEvents.service_current_status"]})
    joined_total = sum(int(r["ServiceEvents.event_count"]) for r in by_status)
    services_total = admin.load({"measures": ["Service.service_count"]})[0]["Service.service_count"]
    report["fan_out"] = {"events_total": int(total), "events_summed_over_joined_status": joined_total,
                         "services_total": int(services_total)}
    checks["no_fan_out"] = int(total) == joined_total

    report["league_viewer_access"] = league_viewer_access(settings)
    lv = report["league_viewer_access"]
    checks["league_viewer_denied"] = (not lv["meta_views"] and all(v.startswith("refused") for v in lv["rest"].values())
                                      and all(v.startswith("refused") for v in lv["sql_api"].values()))

    report["checks"] = checks
    report["all_ok"] = all(checks.values())
    report["finished_at"] = datetime.now(timezone.utc).isoformat()
    out = config.EVIDENCE_DIR / "stage3b_reconcile.json"
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps(checks, indent=2))
    print(f"\nall_ok={report['all_ok']}  ->  {out.relative_to(config.ROOT)}")
    return 0 if report["all_ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
