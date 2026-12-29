"""Synthetic demo hierarchy: load, validate, and derive what Flink needs.

data/hierarchy.json is the single source of truth for teams, branches,
managers, representatives and customers (section 4). From it we derive:

* dimension rows for the Iceberg tables dim_* (loaded by league.dimensions);
* ownership "key lists" that are compiled into the curated Flink job, so the
  job can check ownership with string lookups instead of streaming joins
  (a lookup cannot retract, so the output stays append-only for Kafka);
* the per-team case assignment (branch_slot A/B -> real branch,
  customer_slot 1/2 -> customer in that branch) used by stage 3/4 scenarios.

Usage: uv run python -m league.hierarchy   (prints a validation summary)
"""
from __future__ import annotations

import json
import re
from pathlib import Path

from league import config

HIERARCHY_FILE = config.ROOT / "data" / "hierarchy.json"

ID_PATTERNS = {
    "team_id": r"^T[0-9]{2}$",
    "branch_id": r"^[0-9]{3}$",
    "manager_id": r"^M[0-9]{3}$",
    "representative_id": r"^R[0-9]{3}[A-Z]$",
    "customer_id": r"^C[0-9]{3}[A-Z]$",
    "evaluator_id": r"^(EVAL|ADMIN)[0-9]{2}$",
}
EVALUATOR_ROLES = {"evaluator", "competition_admin"}
# Keys are pasted into SQL text: allow only characters that cannot break a
# string literal.
SAFE_KEY = re.compile(r"^[A-Za-z0-9_/\-]+$")


class HierarchyError(ValueError):
    pass


def load(path: Path = HIERARCHY_FILE) -> dict:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def load_cases(path: Path = config.CASES_FILE) -> dict:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def validate(h: dict) -> list[str]:
    """Return a list of rule violations (empty list = valid)."""
    errors: list[str] = []
    if h.get("synthetic_only") is not True:
        errors.append("synthetic_only must be true")

    def unique(rows, key, label):
        ids = [r.get(key) for r in rows]
        dup = sorted({i for i in ids if ids.count(i) > 1})
        if dup:
            errors.append(f"duplicate {label}: {dup}")
        for i in ids:
            if not isinstance(i, str) or not re.match(ID_PATTERNS[key], i):
                errors.append(f"bad {key}: {i!r}")
        return set(ids)

    teams = unique(h.get("teams", []), "team_id", "team_id")
    branches = unique(h.get("branches", []), "branch_id", "branch_id")
    managers = unique(h.get("managers", []), "manager_id", "manager_id")
    unique(h.get("representatives", []), "representative_id", "representative_id")
    unique(h.get("customers", []), "customer_id", "customer_id")

    for b in h.get("branches", []):
        if b.get("team_id") not in teams:
            errors.append(f"branch {b.get('branch_id')} -> unknown team {b.get('team_id')}")
    for m in h.get("managers", []):
        if m.get("branch_id") not in branches:
            errors.append(f"manager {m.get('manager_id')} -> unknown branch {m.get('branch_id')}")
    for r in h.get("representatives", []):
        if r.get("manager_id") not in managers:
            errors.append(f"representative {r.get('representative_id')} -> unknown manager {r.get('manager_id')}")
    for c in h.get("customers", []):
        if c.get("branch_id") not in branches:
            errors.append(f"customer {c.get('customer_id')} -> unknown branch {c.get('branch_id')}")

    # Section 4 minimums: >=2 branches per team, exactly one manager per
    # branch, two representatives per manager, >=2 customers per branch.
    for t in teams:
        n = sum(1 for b in h.get("branches", []) if b.get("team_id") == t)
        is_league = any(x.get("team_id") == t and x.get("league_member") for x in h.get("teams", []))
        if is_league and n < 2:
            errors.append(f"team {t} has {n} branches (min 2)")
    for b in branches:
        n = sum(1 for m in h.get("managers", []) if m.get("branch_id") == b)
        if n != 1:
            errors.append(f"branch {b} has {n} managers (exactly 1)")
        n = sum(1 for c in h.get("customers", []) if c.get("branch_id") == b)
        if n < 2:
            errors.append(f"branch {b} has {n} customers (min 2)")
    for m in managers:
        n = sum(1 for r in h.get("representatives", []) if r.get("manager_id") == m)
        if n != 2:
            errors.append(f"manager {m} has {n} representatives (exactly 2)")
    if not any(t.get("league_member") for t in h.get("teams", [])):
        errors.append("no league team")

    # Evaluators: known role, known teams, and never a representative (a
    # representative may not evaluate or approve their own service).
    evaluators = h.get("evaluators", [])
    unique(evaluators, "evaluator_id", "evaluator_id")
    rep_ids = {r.get("representative_id") for r in h.get("representatives", [])}
    for e in evaluators:
        if e.get("role") not in EVALUATOR_ROLES:
            errors.append(f"evaluator {e.get('evaluator_id')} has unknown role {e.get('role')!r}")
        if not e.get("teams") or any(t not in teams for t in e.get("teams", [])):
            errors.append(f"evaluator {e.get('evaluator_id')} -> unknown or empty teams {e.get('teams')}")
        if e.get("evaluator_id") in rep_ids:
            errors.append(f"evaluator {e.get('evaluator_id')} is also a representative")
        if not isinstance(e.get("official"), bool):
            errors.append(f"evaluator {e.get('evaluator_id')}: official must be true/false")
    return errors


def require_valid(h: dict) -> dict:
    errors = validate(h)
    if errors:
        raise HierarchyError("; ".join(errors))
    return h


def _index(h: dict):
    branch = {b["branch_id"]: b for b in h["branches"]}
    manager = {m["manager_id"]: m for m in h["managers"]}
    return branch, manager


def dimension_rows(h: dict, cases: dict) -> dict[str, list[dict]]:
    """Rows for the Iceberg dimension tables (denormalised parent keys)."""
    require_valid(h)
    branch, manager = _index(h)
    manager_of_branch = {m["branch_id"]: m["manager_id"] for m in h["managers"]}
    return {
        "dim_teams": [
            {"team_id": t["team_id"], "team_name": t["team_name"],
             "league_member": bool(t["league_member"]), "is_demo": bool(t.get("is_demo", True))}
            for t in h["teams"]
        ],
        "dim_branches": [
            {"branch_id": b["branch_id"], "team_id": b["team_id"], "branch_name": b["branch_name"],
             "manager_id": manager_of_branch[b["branch_id"]]}
            for b in h["branches"]
        ],
        "dim_managers": [
            {"manager_id": m["manager_id"], "branch_id": m["branch_id"],
             "team_id": branch[m["branch_id"]]["team_id"], "manager_name": m["manager_name"]}
            for m in h["managers"]
        ],
        "dim_representatives": [
            {"representative_id": r["representative_id"], "manager_id": r["manager_id"],
             "branch_id": manager[r["manager_id"]]["branch_id"],
             "team_id": branch[manager[r["manager_id"]]["branch_id"]]["team_id"],
             "representative_name": r["representative_name"]}
            for r in h["representatives"]
        ],
        "dim_customers": [
            {"customer_id": c["customer_id"], "branch_id": c["branch_id"],
             "team_id": branch[c["branch_id"]]["team_id"], "customer_name": c["customer_name"]}
            for c in h["customers"]
        ],
        "dim_cases": [
            {"case_id": c["case_id"], "case_pack_id": cases["case_pack_id"], "round": int(c["round"]),
             "branch_slot": c["branch_slot"], "customer_slot": int(c["customer_slot"]),
             "service_type": c["service_type"], "priority": c["priority"],
             "first_response_target_minutes": int(c["first_response_target_minutes"]),
             "title_he": c["title_he"], "success_criterion_he": c["success_criterion_he"]}
            for c in cases["cases"]
        ],
        "dim_case_assignments": case_assignments(h, cases),
        "dim_evaluators": [
            {"evaluator_id": e["evaluator_id"], "team_id": team, "evaluator_name": e["evaluator_name"],
             "role": e["role"], "official": bool(e["official"])}
            for e in h.get("evaluators", []) for team in e["teams"]
        ],
    }


def case_assignments(h: dict, cases: dict) -> list[dict]:
    """One instance of every case per league team (section 7 mapping rule).

    branch_slot A/B -> the team's branches in id order; customer_slot 1/2 ->
    the branch's customers in id order; representatives alternate A/B so each
    representative gets work. The assignment is deterministic, so a rebuild
    from Git produces the same mapping.
    """
    rows = []
    for team in h["teams"]:
        if not team["league_member"]:
            continue
        team_branches = sorted(b["branch_id"] for b in h["branches"] if b["team_id"] == team["team_id"])
        slots = {"A": team_branches[0], "B": team_branches[1]}
        for case in cases["cases"]:
            branch_id = slots[case["branch_slot"]]
            customers = sorted(c["customer_id"] for c in h["customers"] if c["branch_id"] == branch_id)
            manager_id = next(m["manager_id"] for m in h["managers"] if m["branch_id"] == branch_id)
            reps = sorted(r["representative_id"] for r in h["representatives"] if r["manager_id"] == manager_id)
            n = int(case["case_id"].split("-")[1])
            rows.append({
                "team_id": team["team_id"], "case_id": case["case_id"], "round": int(case["round"]),
                "branch_id": branch_id, "manager_id": manager_id,
                "representative_id": reps[n % len(reps)],
                "customer_id": customers[(int(case["customer_slot"]) - 1) % len(customers)],
            })
    return rows


def ownership_keys(h: dict, cases: dict) -> dict[str, str]:
    """'|k1|k2|...|' strings for POSITION('|key|' IN ...) checks in Flink SQL.

    TEAM_KEYS     team_id
    BRANCH_KEYS   team_id/branch_id                  branch belongs to the team
    MANAGER_KEYS  branch_id/manager_id               manager runs that branch
    REP_KEYS      branch_id/manager_id/representative representative reports to that manager
    CUSTOMER_KEYS branch_id/customer_id              customer belongs to that branch
    CASE_KEYS     case_id
    CASE_ATTR_KEYS case_id/service_type/priority     event matches the case pack
    REP_IDS       representative_id                  may not act as evaluator
    EVALUATOR_KEYS team_id/actor_id/role             may submit, approve, revoke for that team
    OFFICIAL_KEYS  team_id/actor_id                  may send data_origin = official
    """
    require_valid(h)
    _, manager = _index(h)
    keys = {
        "TEAM_KEYS": [t["team_id"] for t in h["teams"]],
        "BRANCH_KEYS": [f"{b['team_id']}/{b['branch_id']}" for b in h["branches"]],
        "MANAGER_KEYS": [f"{m['branch_id']}/{m['manager_id']}" for m in h["managers"]],
        "REP_KEYS": [f"{manager[r['manager_id']]['branch_id']}/{r['manager_id']}/{r['representative_id']}"
                     for r in h["representatives"]],
        "CUSTOMER_KEYS": [f"{c['branch_id']}/{c['customer_id']}" for c in h["customers"]],
        "CASE_KEYS": [c["case_id"] for c in cases["cases"]],
        "CASE_ATTR_KEYS": [f"{c['case_id']}/{c['service_type']}/{c['priority']}" for c in cases["cases"]],
        "REP_IDS": [r["representative_id"] for r in h["representatives"]],
        "EVALUATOR_KEYS": [f"{t}/{e['evaluator_id']}/{e['role']}" for e in h.get("evaluators", []) for t in e["teams"]],
        "OFFICIAL_KEYS": [f"{t}/{e['evaluator_id']}" for e in h.get("evaluators", []) if e["official"]
                          for t in e["teams"]],
    }
    out = {}
    for name, values in keys.items():
        for v in values:
            if not SAFE_KEY.match(v):
                raise HierarchyError(f"unsafe key for SQL: {v!r}")
        out[name] = "|" + "|".join(sorted(values)) + "|"
    return out


def check_ownership(event: dict, h: dict, cases: dict) -> str | None:
    """Python mirror of the Flink ownership rules (used by offline tests).

    Returns the reject reason or None. The order matches the CASE in
    flink/curated_events.sql.
    """
    k = ownership_keys(h, cases)

    def has(name, key):
        return f"|{key}|" in k[name]

    if not has("CASE_KEYS", event["case_id"]):
        return "UNKNOWN_CASE"
    if not has("CASE_ATTR_KEYS", f"{event['case_id']}/{event['service_type']}/{event['priority']}"):
        return "CASE_ATTRIBUTE_MISMATCH"
    if not has("TEAM_KEYS", event["team_id"]):
        return "UNKNOWN_TEAM"
    if not has("BRANCH_KEYS", f"{event['team_id']}/{event['branch_id']}"):
        return "BRANCH_TEAM_MISMATCH"
    if not has("MANAGER_KEYS", f"{event['branch_id']}/{event['manager_id']}"):
        return "MANAGER_BRANCH_MISMATCH"
    if not has("REP_KEYS", f"{event['branch_id']}/{event['manager_id']}/{event['representative_id']}"):
        return "REPRESENTATIVE_OWNERSHIP_MISMATCH"
    if not has("CUSTOMER_KEYS", f"{event['branch_id']}/{event['customer_id']}"):
        return "CUSTOMER_BRANCH_MISMATCH"
    return None


def check_evaluation_actor(message: dict, h: dict, cases: dict) -> str | None:
    """Python mirror of the actor rules in flink/curated_evaluations.sql."""
    k = ownership_keys(h, cases)

    def has(name, key):
        return f"|{key}|" in k[name]

    if not has("CASE_KEYS", message["case_id"]):
        return "UNKNOWN_CASE"
    if not has("TEAM_KEYS", message["team_id"]):
        return "UNKNOWN_TEAM"
    if has("REP_IDS", message["actor_id"]):
        return "REPRESENTATIVE_CANNOT_EVALUATE"
    if not has("EVALUATOR_KEYS", f"{message['team_id']}/{message['actor_id']}/{message['actor_role']}"):
        return "UNAUTHORIZED_ACTOR"
    if message["data_origin"] == "official" and not has("OFFICIAL_KEYS", f"{message['team_id']}/{message['actor_id']}"):
        return "OFFICIAL_NOT_AUTHORIZED"
    return None


def main() -> int:
    h = load()
    errors = validate(h)
    cases = load_cases()
    summary = {
        "valid": not errors, "errors": errors,
        "counts": {k: len(h.get(k, [])) for k in ("teams", "branches", "managers", "representatives", "customers",
                                                    "evaluators")},
        "cases": len(cases["cases"]),
    }
    if not errors:
        summary["case_assignments"] = len(case_assignments(h, cases))
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if not errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
