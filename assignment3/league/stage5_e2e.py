"""Stage 5: identities and permissions, end to end (acceptance tests 10-14).

Starts the application API (league.app_api) as a real HTTP server on
127.0.0.1, logs the demo users in, and checks every rule twice where it
applies: directly against Cube with server-signed tokens, and through the
API the way a client would call it.

  P0   every role x every view: what each one sees (row counts per scope)
  T10  two branch managers ask the same question in parallel, twice (the
       second round is served from Cube's cache): each gets only their branch
  T11  missing, expired, forged and malformed tokens: no data (Cube and API)
  T12  a manager asks for another branch (filter on branch / team): empty
  T13  a representative approves their own service through the API: refused
       server-side; acting as someone else and changing a manager also refused
  T14  the league viewer: only TeamLeague, no customer member, no drill-down,
       same through the SQL API
  W1   a write the rules allow is accepted and reaches Cube (positive control, T99)

Chat (section 11) repeats T12 in stage 6.

Usage: uv run python -m league.stage5_e2e
Writes evidence/stage5_permissions.json (a rerun writes ..._rerun.json).
"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import jwt
import psycopg
import requests

from league import config
from league.config import load_settings
from league.cube_client import Cube, CubeError, issue_token
from league.identity import demo_password, directory, session_key

PORT = int(os.environ.get("A3_APP_PORT") or 28090)
API = f"http://127.0.0.1:{PORT}"
EVIDENCE = config.ROOT / "evidence"
VIEWS = {
    "Customers": ("Customers.customer_count", "Customers.branch_id"),
    "Representatives": ("Representatives.representative_count", "Representatives.branch_id"),
    "Service": ("Service.service_count", "Service.branch_id"),
    "ServiceEvents": ("ServiceEvents.event_count", "ServiceEvents.branch_id"),
    "ServiceQuality": ("ServiceQuality.service_count", "ServiceQuality.branch_id"),
    "RepresentativeLeague": ("RepresentativeLeague.representatives", "RepresentativeLeague.branch_id"),
    "TeamLeague": ("TeamLeague.teams", "TeamLeague.team_id"),
}
PROBE_USERS = ["ADMIN01", "M101", "M202", "R101A", "R101B", "EVAL02", "LEAGUE"]
CUSTOMERS_Q = {"dimensions": ["Customers.customer_id", "Customers.customer_name", "Customers.branch_id"],
               "order": {"Customers.customer_id": "asc"}}
SELF_SERVICE = "T01-S0001"  # handled by R101A since stage 2
W1_EVENT_ID = "T99-E9601"


def cube_for(settings, user_id: str) -> Cube:
    u = directory()[user_id]
    return Cube(settings, issue_token(settings, u.role, u.user_id, **u.cube_claims()))


def raw_load(settings, token: str | None, query: dict) -> tuple[int, dict]:
    """POST /load without the client wrapper, to see status, cache and errors as Cube sends them."""
    headers = {"Authorization": token} if token is not None else {}
    deadline = time.monotonic() + 60
    while True:
        r = requests.post(settings.cube_url + "/cubejs-api/v1/load", headers=headers, json={"query": query}, timeout=60)
        body = r.json() if r.content else {}
        if body.get("error") == "Continue wait" and time.monotonic() < deadline:
            time.sleep(0.5)
            continue
        return r.status_code, body


def short_error(body: dict) -> str:
    return str(body.get("error", ""))[:160]


# ------------------------------------------------------------------ API server

def start_api() -> subprocess.Popen:
    with socket.socket() as s:
        if s.connect_ex(("127.0.0.1", PORT)) == 0:
            raise RuntimeError(f"port {PORT} is busy; stop the other process or set A3_APP_PORT")
    proc = subprocess.Popen([sys.executable, "-m", "uvicorn", "league.app_api:app", "--host", "127.0.0.1",
                             "--port", str(PORT), "--log-level", "warning"], cwd=config.ROOT)
    for _ in range(60):
        try:
            if requests.get(API + "/me", timeout=1).status_code == 401:
                return proc
        except requests.ConnectionError:
            time.sleep(0.5)
    proc.terminate()
    raise RuntimeError("the API did not start")


def api_login(settings, user_id: str) -> dict:
    r = requests.post(API + "/login", json={"user_id": user_id, "password": demo_password(settings, user_id)},
                      timeout=10)
    r.raise_for_status()
    return {"Authorization": "Bearer " + r.json()["token"]}


def api_call(method: str, path: str, headers: dict | None = None, body: dict | None = None) -> tuple[int, dict]:
    r = requests.request(method, API + path, headers=headers or {}, json=body, timeout=120)
    return r.status_code, (r.json() if r.content else {})


def reason(body: dict) -> str | None:
    err = body.get("error")
    return err.get("reason") if isinstance(err, dict) else None


# ----------------------------------------------------------------------- steps

def p0_matrix(settings) -> dict:
    out = {}
    for user_id in PROBE_USERS:
        cube = cube_for(settings, user_id)
        row = {}
        for view, (measure, dim) in VIEWS.items():
            try:
                data = cube.load({"measures": [measure], "dimensions": [dim]})
                row[view] = {r[dim]: int(r[measure]) for r in data}
            except CubeError as exc:
                row[view] = f"DENIED ({exc.status})"
        out[user_id] = {"identity": directory()[user_id].public(), "views": row}
    return out


def t10_parallel_managers(settings, headers: dict) -> dict:
    jobs = [("M101", "101"), ("M202", "202")] * 4
    rounds = []
    for rnd in (1, 2):
        def direct(job):
            user, _ = job
            status, body = raw_load(settings, issue_token(settings, "branch_manager", user,
                                                          **directory()[user].cube_claims()), CUSTOMERS_Q)
            return user, status, body
        def via_api(job):
            user, _ = job
            status, body = api_call("POST", "/cube/load", headers[user], {"query": CUSTOMERS_Q})
            return user, status, body
        with ThreadPoolExecutor(max_workers=len(jobs) * 2) as pool:
            d = list(pool.map(direct, jobs))
            a = list(pool.map(via_api, jobs))
        rounds.append({
            "round": rnd,
            "direct": [{"user": u, "status": s, "branches": sorted({r["Customers.branch_id"] for r in b.get("data", [])}),
                        "customers": [r["Customers.customer_id"] for r in b.get("data", [])],
                        "last_refresh": b.get("lastRefreshTime")} for u, s, b in d],
            "api": [{"user": u, "status": s, "branches": sorted({r["Customers.branch_id"] for r in b.get("data", [])}),
                     "customers": [r["Customers.customer_id"] for r in b.get("data", [])]} for u, s, b in a],
        })
    return {"query": CUSTOMERS_Q, "parallel_requests_per_round": len(jobs) * 2, "rounds": rounds}


def t11_tokens(settings) -> dict:
    now = int(time.time())
    q = {"measures": ["Service.service_count"]}
    good = {"sub": "M101", "groups": ["branch_manager"], "team_id": "T01", "branch_id": "101"}
    cases = {
        "missing": None,
        "expired": jwt.encode({**good, "iat": now - 600, "exp": now - 300}, settings.cube_api_secret, "HS256"),
        "bad_signature": jwt.encode({**good, "exp": now + 300}, "not-the-cube-secret-" * 3, "HS256"),
        "tampered_payload": None,
        "alg_none": jwt.encode({**good, "exp": now + 300}, None, algorithm="none"),
        "unknown_role": jwt.encode({**good, "groups": ["superuser"], "exp": now + 300}, settings.cube_api_secret, "HS256"),
        "manager_without_branch": jwt.encode({k: v for k, v in good.items() if k != "branch_id"} | {"exp": now + 300},
                                             settings.cube_api_secret, "HS256"),
        "two_roles": jwt.encode({**good, "groups": ["branch_manager", "competition_admin"], "exp": now + 300},
                                settings.cube_api_secret, "HS256"),
    }
    # tampered: a valid token for M101 with the payload swapped to admin, signature kept
    valid = jwt.encode({**good, "exp": now + 300}, settings.cube_api_secret, "HS256")
    head, _, sig = valid.split(".")
    forged_payload = jwt.utils.base64url_encode(json.dumps({"sub": "M101", "groups": ["competition_admin"],
                                                            "exp": now + 300}).encode()).decode()
    cases["tampered_payload"] = f"{head}.{forged_payload}.{sig}"
    out = {"cube": {}, "api": {}}
    for name, token in cases.items():
        status, body = raw_load(settings, token, q)
        out["cube"][name] = {"status": status, "got_data": "data" in body, "error": short_error(body)}
    status, body = raw_load(settings, valid, q)
    out["cube"]["control_valid_token"] = {"status": status, "got_data": "data" in body}
    api_cases = {
        "missing": {},
        "expired": {"Authorization": "Bearer " + jwt.encode({"sub": "M101", "aud": "a3-bank-league-app", "exp": now - 5},
                                                             session_key(settings), "HS256")},
        "cube_token_instead_of_session": {"Authorization": "Bearer " + valid},
        "garbage": {"Authorization": "Bearer not.a.jwt"},
    }
    for name, headers in api_cases.items():
        status, body = api_call("POST", "/cube/load", headers, {"query": q})
        out["api"][name] = {"status": status, "reason": reason(body), "got_data": "data" in body}
    return out


def t12_other_branch(settings, headers: dict) -> dict:
    m101 = cube_for(settings, "M101")
    asks = {
        "customers_branch_202": {"dimensions": ["Customers.customer_id"],
                                 "filters": [{"member": "Customers.branch_id", "operator": "equals", "values": ["202"]}]},
        "services_team_T02": {"measures": ["Service.service_count"],
                              "filters": [{"member": "Service.team_id", "operator": "equals", "values": ["T02"]}]},
        "quality_branch_102": {"dimensions": ["ServiceQuality.service_id"],
                               "filters": [{"member": "ServiceQuality.branch_id", "operator": "equals", "values": ["102"]}]},
        "representatives_any_branch": {"dimensions": ["Representatives.representative_id", "Representatives.branch_id"],
                                       "filters": [{"member": "Representatives.branch_id", "operator": "set"}]},
    }
    out = {"identity": directory()["M101"].public(), "cube": {}, "api": {}}
    for name, q in asks.items():
        out["cube"][name] = m101.load(q)
        status, body = api_call("POST", "/cube/load", headers["M101"], {"query": q, "branch_id": "202",
                                                                         "role": "competition_admin"})
        out["api"][name] = {"status": status, "data": body.get("data"), "identity": body.get("identity")}
    return out


def evaluation(n: int, service_id: str, team: str, case: str, actor: str, role: str, action: str = "approved") -> dict:
    # Valid by the contract, so each attempt reaches the rule it tests. Refused
    # attempts never reach Kafka; ids T..-EV5xxx are reserved for this stage.
    return {"schema_version": 1, "message_id": f"{team}-EV{5000 + n}", "evaluation_id": f"{team}-V0001",
            "evaluation_version": 1, "action": action, "actor_id": actor, "actor_role": role, "team_id": team,
            "case_id": case, "service_id": service_id, "evaluated_service_version": 4,
            "evaluated_closure_event_id": f"{team}-E0104", "occurred_at": "2026-12-29T10:00:00Z",
            "data_origin": "demo"}


def t13_writes(headers: dict) -> dict:
    out = {}
    attempts = {
        "representative_approves_own_service": ("R101A", "/evaluations",
                                                evaluation(1, SELF_SERVICE, "T01", "CASE-01", "R101A", "evaluator")),
        "representative_poses_as_admin": ("R101A", "/evaluations",
                                          evaluation(2, SELF_SERVICE, "T01", "CASE-01", "ADMIN01", "competition_admin")),
        "manager_approves_branch_service": ("M101", "/evaluations",
                                            evaluation(3, SELF_SERVICE, "T01", "CASE-01", "M101", "evaluator")),
        "evaluator_outside_teams": ("EVAL02", "/evaluations",
                                    evaluation(4, "T02-S0001", "T02", "CASE-01", "EVAL02", "evaluator")),
    }
    sample = json.loads((config.ROOT / "contracts" / "examples" / "service_event.json").read_text(encoding="utf-8"))
    # an update that tries to move the service to another branch's manager
    change = {**sample, "event_id": "T01-E5001", "event_type": "status_changed", "event_version": 9,
              "status": "in_progress", "manager_id": "M102"}
    attempts["manager_change_not_in_hierarchy"] = ("M101", "/events", change)
    attempts["representative_writes_other_rep_service"] = ("R101B", "/events", {**sample, "event_id": "T01-E5002", "event_type": "documentation_added",
                                                                "event_version": 9})
    submitted = json.loads((config.ROOT / "contracts" / "examples" / "service_evaluation_submitted.json")
                           .read_text(encoding="utf-8"))
    score = {**submitted, "message_id": "T01-EV5005", "actor_id": "EVAL01", "actor_role": "evaluator",
             "service_score": 100}
    attempts["ready_made_score"] = ("EVAL01", "/evaluations", score)
    for name, (user, path, body) in attempts.items():
        status, resp = api_call("POST", path, headers[user], {"message": body})
        out[name] = {"user": user, "status": status, "reason": reason(resp)}
    return out


def w1_allowed_write(headers: dict) -> dict:
    event = {"schema_version": 1, "event_id": W1_EVENT_ID, "service_id": "T99-S9601", "case_id": "CASE-08",
             "team_id": "T99", "branch_id": "991", "manager_id": "M991", "representative_id": "R991A",
             "customer_id": "C991A", "event_type": "service_opened", "event_version": 1,
             "occurred_at": "2026-12-29T09:00:00Z", "ingested_at": "2026-12-29T09:00:01Z", "channel": "chat",
             "status": "open"}
    from league import hierarchy
    case = next(c for c in hierarchy.load_cases()["cases"] if c["case_id"] == "CASE-08")
    event |= {"service_type": case["service_type"], "priority": case["priority"]}
    sent = time.monotonic()
    status, body = api_call("POST", "/events", headers["R991A"], {"message": event})
    # the accepted event goes Kafka -> Flink -> Iceberg -> Doris -> Cube; R991A sees it in their own scope
    seen, rows = None, []
    while time.monotonic() - sent < 90 and not rows:
        _, rows = api_call("POST", "/cube/load", headers["R991A"], {"query": {
            "dimensions": ["Service.service_id", "Service.status", "Service.representative_id"],
            "filters": [{"member": "Service.service_id", "operator": "equals", "values": ["T99-S9601"]}]}})
        rows = rows.get("data") or []
        seen = round(time.monotonic() - sent, 1)
        if not rows:
            time.sleep(2)
    return {"user": "R991A", "event_id": W1_EVENT_ID, "status": status, "response": body,
            "visible_in_cube_for_R991A": rows, "seconds_until_visible": seen}


def t14_league_viewer(settings, headers: dict) -> dict:
    viewer = cube_for(settings, "LEAGUE")
    meta = viewer.meta()
    members = [m["name"] for c in meta["cubes"] for m in c.get("measures", []) + c.get("dimensions", [])]
    out = {"meta_views": sorted(c["name"] for c in meta["cubes"]), "team_league_members": sorted(members)}
    probes = {"customer_names": {"dimensions": ["Customers.customer_name"]},
              "drill_to_services": {"dimensions": ["ServiceQuality.service_id", "ServiceQuality.team_id"]},
              "team_league_customer_member": {"dimensions": ["TeamLeague.customer_id"]},
              "representative_names": {"dimensions": ["RepresentativeLeague.representative_name"]}}
    out["rest"] = {}
    for name, q in probes.items():
        try:
            viewer.load(q)
            out["rest"][name] = "ALLOWED"
        except CubeError as exc:
            out["rest"][name] = f"refused ({exc.status})"
    status, body = api_call("POST", "/cube/load", headers["LEAGUE"], {"query": probes["customer_names"]})
    out["api_customer_names"] = {"status": status, "reason": reason(body)}
    status, body = api_call("GET", "/cube/views", headers["LEAGUE"])
    out["api_views"] = body.get("views")
    params = dict(host="127.0.0.1", port=settings.cube_sql_port, dbname="cube", connect_timeout=10,
                  user=settings.cube_sql_league_user, password=settings.cube_sql_league_password)
    out["sql_api"] = {}
    for name, sql in {"customers": "SELECT customer_name FROM Customers",
                      "service_quality": "SELECT service_id FROM ServiceQuality",
                      "team_league": "SELECT team_id, team_name, MEASURE(league_score) AS league_score FROM TeamLeague GROUP BY 1, 2"}.items():
        try:
            with psycopg.connect(**params) as conn:
                cur = conn.execute(sql)
                out["sql_api"][name] = {"allowed": True, "columns": [d.name for d in cur.description]}
        except psycopg.Error as exc:
            out["sql_api"][name] = {"allowed": False, "error": str(exc).splitlines()[0][:160]}
    return out


# ---------------------------------------------------------------------- checks

def evaluate(r: dict) -> dict[str, bool]:
    c: dict[str, bool] = {}
    m = r["P0_matrix"]
    c["p0_admin_sees_all_branches"] = set(m["ADMIN01"]["views"]["Customers"]) == {"101", "102", "201", "202", "991"}
    c["p0_manager_only_own_branch"] = all(
        set(m[u]["views"][v]) <= {b} for u, b in (("M101", "101"), ("M202", "202"))
        for v in VIEWS if v != "TeamLeague" and isinstance(m[u]["views"][v], dict))
    c["p0_representative_only_own"] = (m["R101A"]["views"]["Representatives"] == {"101": 1}
                                       and m["R101A"]["views"]["Service"] == {"101": 1})
    c["p0_evaluator_only_services_of_own_teams"] = (isinstance(m["EVAL02"]["views"]["Customers"], str)
                                                    and set(m["EVAL02"]["views"]["Service"]) <= {"101", "102"})
    c["p0_league_viewer_only_league"] = all(isinstance(m["LEAGUE"]["views"][v], str) for v in VIEWS if v != "TeamLeague")

    t10 = r["T10_parallel_managers"]["rounds"]
    expect = {"M101": ["C101A", "C101B"], "M202": ["C202A", "C202B"]}
    c["test10_each_manager_only_own_branch_in_parallel"] = all(
        x["status"] == 200 and x["customers"] == expect[x["user"]] for rnd in t10 for x in rnd["direct"] + rnd["api"])
    c["test10_second_round_from_cache"] = all(
        a["last_refresh"] == b["last_refresh"] for a, b in zip(t10[0]["direct"], t10[1]["direct"]) if a["user"] == b["user"])

    t11 = r["T11_tokens"]
    c["test11_cube_refuses_bad_tokens"] = all(not v["got_data"] and v["status"] in (401, 403, 500)
                                              for k, v in t11["cube"].items() if k != "control_valid_token")
    c["test11_control_token_works"] = t11["cube"]["control_valid_token"]["got_data"]
    c["test11_api_refuses_bad_sessions"] = all(v["status"] == 401 and not v["got_data"] for v in t11["api"].values())

    t12 = r["T12_other_branch"]
    c["test12_other_branch_empty_in_cube"] = (t12["cube"]["customers_branch_202"] == []
                                              and t12["cube"]["quality_branch_102"] == []
                                              and all(int(x["Service.service_count"]) == 0
                                                      for x in t12["cube"]["services_team_T02"])
                                              and {x["Representatives.branch_id"] for x in
                                                   t12["cube"]["representatives_any_branch"]} == {"101"})
    c["test12_same_through_api_despite_body_fields"] = all(
        v["status"] == 200 and v["data"] == t12["cube"][k] and v["identity"]["user_id"] == "M101"
        for k, v in t12["api"].items())

    t13 = r["T13_writes"]
    want = {"representative_approves_own_service": "REPRESENTATIVE_CANNOT_EVALUATE",
            "representative_poses_as_admin": "ACTOR_MISMATCH",
            "manager_approves_branch_service": "NOT_AN_EVALUATOR",
            "evaluator_outside_teams": "UNAUTHORIZED_ACTOR",
            "manager_change_not_in_hierarchy": "MANAGER_BRANCH_MISMATCH",
            "representative_writes_other_rep_service": "OUTSIDE_USER_SCOPE",
            "ready_made_score": "CONTRACT_VIOLATION"}
    c["test13_self_approval_refused_server_side"] = t13["representative_approves_own_service"]["status"] == 403
    c["test13_all_write_attempts_refused_with_reason"] = all(t13[k]["reason"] == v for k, v in want.items())
    c["w1_allowed_write_accepted_and_visible"] = (r["W1_allowed_write"]["status"] == 202
                                                  and len(r["W1_allowed_write"]["visible_in_cube_for_R991A"]) == 1)

    t14 = r["T14_league_viewer"]
    c["test14_only_team_league"] = t14["meta_views"] == ["TeamLeague"] and t14["api_views"] == ["TeamLeague"]
    c["test14_no_customer_or_representative_member"] = not any(
        w in m_.lower() for m_ in t14["team_league_members"] for w in ("customer", "representative", "service_id"))
    c["test14_no_drill_down"] = all(v != "ALLOWED" for v in t14["rest"].values()) and \
        t14["api_customer_names"]["status"] == 403
    c["test14_sql_api_same"] = (not t14["sql_api"]["customers"]["allowed"]
                                and not t14["sql_api"]["service_quality"]["allowed"]
                                and t14["sql_api"]["team_league"]["allowed"])
    return c


def main() -> int:
    settings = load_settings()
    started = datetime.now(timezone.utc).isoformat()
    proc = start_api()
    try:
        headers = {u: api_login(settings, u) for u in ("M101", "M202", "R101A", "R101B", "R991A", "EVAL01",
                                                         "EVAL02", "LEAGUE")}
        report = {"step": "stage5_permissions", "started_at": started, "api": API,
                  "identities": {u: directory()[u].public() for u in PROBE_USERS + ["R991A", "EVAL01"]}}
        report["P0_matrix"] = p0_matrix(settings)
        report["T10_parallel_managers"] = t10_parallel_managers(settings, headers)
        report["T11_tokens"] = t11_tokens(settings)
        report["T12_other_branch"] = t12_other_branch(settings, headers)
        report["T13_writes"] = t13_writes(headers)
        report["W1_allowed_write"] = w1_allowed_write(headers)
        report["T14_league_viewer"] = t14_league_viewer(settings, headers)
    finally:
        proc.terminate()
        proc.wait(10)
    report["checks"] = evaluate(report)
    report["all_ok"] = all(report["checks"].values())
    report["finished_at"] = datetime.now(timezone.utc).isoformat()
    out = EVIDENCE / "stage5_permissions.json"
    if out.exists():
        out = EVIDENCE / "stage5_permissions_rerun.json"
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps(report["checks"], indent=2))
    print(f"\nall_ok={report['all_ok']}  ->  {out.relative_to(config.ROOT)}")
    return 0 if report["all_ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
