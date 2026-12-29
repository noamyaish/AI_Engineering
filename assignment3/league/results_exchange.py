"""Export and import of team_service_results.jsonl (section 8, contract version 1).

Export (a team's own stack): exactly 20 lines, one per case of the official
pack, built from the facts Flink stored in Iceberg - never from a score.
result_version grows whenever anything in the line changes, compared with the
previously exported file; an unchanged line keeps its version.

Import (the central copy, run by the lecturer): the whole file is verified
first and refused as a unit, with every reason listed. What the file says
about itself is not proof: the team and the commit must match the central
registry, and evaluators and approvers must be authorised in the central
hierarchy. Accepted lines become ordinary events and evaluation messages on
the central Kafka, pass the same Flink checks, and the score is recomputed in
the central Cube with the SLA targets of the official pack.

Message ids are derived from (team, case, version), so importing the same
content again - even with an empty ledger - is deduplicated by Flink.
The contract carries no time for the closing event; the importer fills in a
synthetic one (opened_at + 1 hour per version). It has no part in the score.

Central state (registry, ledger, rejections) lives in .central/, outside Git.

Usage: uv run python -m league.results_exchange export T01 [--out DIR]
       uv run python -m league.results_exchange register T01 <commit sha>
       uv run python -m league.results_exchange import <file.jsonl> [--resend]
"""
from __future__ import annotations

import hashlib
import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from jsonschema import Draft202012Validator

from league import config, hierarchy
from league.producer import publish

SCHEMA = json.loads((config.ROOT / "contracts" / "team_service_results.schema.json").read_text(encoding="utf-8"))
VALIDATOR = Draft202012Validator(SCHEMA)
EXPORT_DIR = config.ROOT / "exports"
CENTRAL_DIR = config.ROOT / ".central"
Q_ITEMS = ("request_identification", "solution_correctness", "handling_completeness", "explanation_clarity")
D_ITEMS = ("request_description", "actions_taken", "handling_outcome", "follow_up_or_closure")
FIXED_SERVICE_FIELDS = ("service_id", "branch_id", "customer_id", "representative_id", "manager_id", "opened_at")


def load_lines(path: Path) -> list[dict]:
    return [json.loads(line) for line in Path(path).read_text(encoding="utf-8").splitlines() if line.strip()]


def dump_lines(lines: list[dict]) -> str:
    return "".join(json.dumps(x, ensure_ascii=False, separators=(",", ":")) + "\n" for x in lines)


def content_hash(line: dict | list) -> str:
    return hashlib.sha256(json.dumps(line, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def utc(value) -> str | None:
    """Doris returns naive UTC datetimes (or text); the contract wants ...Z."""
    if value is None:
        return None
    if not isinstance(value, datetime):
        value = datetime.fromisoformat(str(value))
    if value.tzinfo:
        value = value.astimezone(timezone.utc)
    return value.strftime("%Y-%m-%dT%H:%M:%S") + (f".{value.microsecond:06d}" if value.microsecond else "") + "Z"


# -------------------------------------------------------------------- export

def evaluation_statuses(versions: list[int], decisions: list[dict]) -> dict[int, tuple[str, str | None]]:
    """version -> (status, approver). Same rule as Flink: the highest approved version is the
    active one, and revoking it does not bring an older version back."""
    approver, revoked = {}, set()
    for d in sorted(decisions, key=lambda x: str(x["occurred_at"])):
        if d["action"] == "approved":
            approver.setdefault(d["evaluation_version"], d["actor_id"])
        elif d["action"] == "revoked":
            revoked.add(d["evaluation_version"])
    top = max(approver, default=None)
    return {v: ("revoked" if v in revoked else "draft" if v not in approver else
                "approved" if v == top else "superseded", approver.get(v)) for v in versions}


def build_lines(team_id: str, commit: str, services: list[dict], versions: list[dict], decisions: list[dict],
                refs: dict[str, list[dict]], previous: list[dict] | None = None) -> list[dict]:
    """Pure part of the export: facts in, 20 contract lines out."""
    cases = hierarchy.load_cases()
    before = {x["case_id"]: x for x in previous or []}
    by_case: dict[str, dict] = {}
    for s in sorted(services, key=lambda s: (str(s["opened_at"] or "9999"), s["service_id"])):
        by_case.setdefault(s["case_id"], s)  # the first service of a case is the only eligible one
    lines = []
    for case in cases["cases"]:
        s = by_case.get(case["case_id"])
        service, evaluations = None, []
        if s:
            service = {k: s[k] for k in ("service_id", "branch_id", "customer_id", "representative_id", "manager_id")}
            service |= {"state_version": int(s["state_version"]), "status": s["status"], "opened_at": utc(s["opened_at"]),
                        "first_response_at": utc(s["first_response_at"]),
                        "closure_ref": {"event_id": s["closure_event_id"], "event_version": int(s["closure_version"])}
                        if s["closure_event_id"] else None}
            mine = sorted((v for v in versions if v["service_id"] == s["service_id"]),
                          key=lambda v: (v["evaluation_id"], v["evaluation_version"]))
            status = evaluation_statuses([v["evaluation_version"] for v in mine],
                                         [d for d in decisions if d["service_id"] == s["service_id"]])
            evaluations = [{
                "evaluation_id": v["evaluation_id"], "evaluation_version": v["evaluation_version"],
                "status": status[v["evaluation_version"]][0], "evaluator_id": v["submitted_by"],
                "approver_id": status[v["evaluation_version"]][1],
                "q_levels": {i: v[f"q_{i}"] for i in Q_ITEMS}, "d_levels": {i: v[f"d_{i}"] for i in D_ITEMS},
                "customer_rating": v["customer_rating"], "evaluated_service_version": v["evaluated_service_version"],
                "evaluated_closure_event_id": v["evaluated_closure_event_id"], "data_origin": v["data_origin"],
            } for v in mine]
        line = {"schema_version": 1, "case_pack_id": cases["case_pack_id"], "team_id": team_id,
                "case_id": case["case_id"], "result_version": 1, "submission_commit": commit,
                "service": service, "evaluations": evaluations,
                "evidence_refs": refs.get(s["service_id"], []) if s else []}
        old = before.get(case["case_id"])
        if old:
            same = {**line, "result_version": old["result_version"]} == old
            line["result_version"] = old["result_version"] + (0 if same else 1)
        VALIDATOR.validate(line)
        lines.append(line)
    return lines


def export_team(settings, team_id: str, commit: str, previous: list[dict] | None = None) -> list[dict]:
    from league.stage2_e2e import doris_rows
    ns = f"{config.DORIS_CATALOG}.{config.LAKE_NAMESPACE}"
    services = doris_rows(settings, f"SELECT * FROM {ns}.service_current WHERE team_id = %s", (team_id,))
    versions = doris_rows(settings, f"SELECT * FROM {ns}.evaluation_versions WHERE team_id = %s", (team_id,))
    decisions = doris_rows(settings, f"SELECT service_id, evaluation_version, action, actor_id, occurred_at "
                                     f"FROM {ns}.evaluation_history WHERE team_id = %s "
                                     "AND action IN ('approved', 'revoked')", (team_id,))
    refs: dict[str, list[dict]] = {}
    for topic, table, key in ((config.TOPIC_EVENTS, "service_events", "event_version"),
                              (config.TOPIC_EVALUATIONS, "evaluation_history", "evaluation_version")):
        for r in doris_rows(settings, f"SELECT service_id, kafka_partition AS p, MAX(kafka_offset) AS o FROM {ns}.{table} "
                                      "WHERE team_id = %s GROUP BY service_id, kafka_partition ORDER BY 1, 2", (team_id,)):
            refs.setdefault(r["service_id"], []).append({"kind": "kafka_offset", "ref": f"{topic}/{r['p']}/{r['o']}"})
    return build_lines(team_id, commit, services, versions, decisions, refs, previous)


def head_commit() -> str:
    return subprocess.run(["git", "rev-parse", "HEAD"], cwd=config.ROOT, capture_output=True, text=True,
                          check=True).stdout.strip()


# -------------------------------------------------------------------- import

def problems(lines: list[dict], registry: dict, ledger: dict, h: dict | None = None) -> list[dict]:
    """Every reason to refuse the file (empty = accepted)."""
    h, cases = h or hierarchy.load(), hierarchy.load_cases()
    out: list[dict] = []

    def bad(reason: str, detail: str, case_id: str | None = None) -> None:
        out.append({"reason": reason, "case_id": case_id, "detail": detail})

    for i, line in enumerate(lines):
        for e in VALIDATOR.iter_errors(line):
            case_id = line.get("case_id") if isinstance(line, dict) else None
            bad("CONTRACT_VIOLATION", f"line {i + 1} {'/'.join(map(str, e.path)) or '<root>'}: {e.message[:160]}", case_id)
    if out:
        return out  # the fields below cannot be trusted to exist

    teams = {x["team_id"] for x in lines}
    if len(teams) != 1:
        bad("MIXED_TEAMS", f"one file per team, got {sorted(teams)}")
        return out
    team_id = teams.pop()
    registered = registry.get("teams", {}).get(team_id)
    if not registered:
        bad("TEAM_NOT_REGISTERED", f"{team_id} has no registered submission")
        return out
    if {x["submission_commit"] for x in lines} != {registered["submission_commit"]}:
        bad("SUBMISSION_COMMIT_MISMATCH", f"the registered commit of {team_id} is {registered['submission_commit']}")

    expected, got = [c["case_id"] for c in cases["cases"]], [x["case_id"] for x in lines]
    if sorted(got) != sorted(expected):
        bad("CASES_NOT_EXACTLY_20", f"missing {sorted(set(expected) - set(got))}, "
                                    f"repeated {sorted({c for c in got if got.count(c) > 1})}")

    official = registry.get("mode") == "official"
    roles = {e["evaluator_id"]: e for e in h.get("evaluators", [])}
    pack = {c["case_id"]: c for c in cases["cases"]}
    seen_ids: set[str] = set()
    for line in lines:
        case_id, s, evals = line["case_id"], line["service"], line["evaluations"]
        if s is None:
            if evals:
                bad("EVALUATION_WITHOUT_SERVICE", "evaluations need a service", case_id)
        else:
            ids = {s["service_id"]} | ({s["closure_ref"]["event_id"]} if s["closure_ref"] else set())
            if any(not i.startswith(team_id + "-") for i in ids):
                bad("ID_TEAM_MISMATCH", f"{sorted(ids)}", case_id)
            if ids & seen_ids:
                bad("ID_REUSED", f"{sorted(ids & seen_ids)} already used by another case", case_id)
            seen_ids |= ids
            owner = hierarchy.check_ownership({**s, "team_id": team_id, "case_id": case_id,
                                               "service_type": pack[case_id]["service_type"],
                                               "priority": pack[case_id]["priority"]}, h, cases)
            if owner:
                bad(owner, "service ownership is not in the central hierarchy", case_id)
            if (s["status"] == "closed") != (s["closure_ref"] is not None) or (
                    s["closure_ref"] and s["closure_ref"]["event_version"] > s["state_version"]):
                bad("INCONSISTENT_CLOSURE", "closure_ref must match the status and state_version", case_id)
            if s["first_response_at"] and s["state_version"] < 2:
                bad("INCONSISTENT_STATE", "a first response needs state_version 2 or more", case_id)
            if s["first_response_at"] and parse(s["first_response_at"]) < parse(s["opened_at"]):
                bad("NEGATIVE_RESPONSE_TIME", "first_response_at is before opened_at", case_id)
        if len({e["evaluation_id"] for e in evals}) > 1 or len({e["evaluation_version"] for e in evals}) != len(evals):
            bad("CONFLICTING_EVALUATION_VERSIONS", "one evaluation id with distinct versions per case", case_id)
        # Same rule as Flink: the highest version that was ever approved is the active one.
        top = max((e["evaluation_version"] for e in evals if e["approver_id"]), default=None)
        for e in evals:
            may_be = {"draft", "revoked"} if not e["approver_id"] else (
                {"approved", "revoked"} if e["evaluation_version"] == top else {"superseded", "revoked"})
            if e["status"] not in may_be:
                bad("INCONSISTENT_EVALUATION_STATUS", f"{e['evaluation_id']} v{e['evaluation_version']} is "
                    f"{e['status']} with approver {e['approver_id']}, highest approved version {top}", case_id)
        for e in evals:
            if not (e["evaluation_id"].startswith(team_id) and e["evaluated_closure_event_id"].startswith(team_id)):
                bad("ID_TEAM_MISMATCH", e["evaluation_id"], case_id)
            if official and e["data_origin"] != "official":
                bad("DEMO_DATA_IN_OFFICIAL_LEAGUE", f"{e['evaluation_id']} v{e['evaluation_version']}", case_id)
            for actor in filter(None, (e["evaluator_id"], e["approver_id"])):
                why = hierarchy.check_evaluation_actor(
                    {"case_id": case_id, "team_id": team_id, "actor_id": actor, "data_origin": e["data_origin"],
                     "actor_role": roles.get(actor, {}).get("role", "evaluator")}, h, cases)
                if why is None and actor == e["evaluator_id"] and roles[actor]["role"] != "evaluator":
                    why = "UNAUTHORIZED_ACTOR"  # the message contract lets only evaluators submit
                if why:
                    bad(why, f"{actor} on {e['evaluation_id']} v{e['evaluation_version']}", case_id)

        old = ledger.get(team_id, {}).get(case_id)
        if old:
            was = old["line"]
            if line["result_version"] < was["result_version"]:
                bad("STALE_RESULT_VERSION", f"version {was['result_version']} is already imported", case_id)
            elif line["result_version"] == was["result_version"] and line != was:
                bad("RESULT_VERSION_REWRITTEN", "same result_version with other content", case_id)
            elif was["service"]:
                if s is None or any(s[k] != was["service"][k] for k in FIXED_SERVICE_FIELDS) \
                        or s["state_version"] < was["service"]["state_version"] \
                        or was["service"]["first_response_at"] not in (None, s["first_response_at"]):
                    bad("SERVICE_HISTORY_REWRITTEN", "identity, ownership or opening changed, or the state went back", case_id)
                now = {e["evaluation_version"]: e for e in evals}
                if any(rewritten(e, now.get(e["evaluation_version"])) for e in was["evaluations"]):
                    bad("EVALUATION_HISTORY_REWRITTEN", "an imported evaluation version changed or disappeared", case_id)
    return out


def facts_of(evaluation: dict) -> dict:
    return {k: v for k, v in evaluation.items() if k not in ("status", "approver_id")}


def rewritten(old: dict, new: dict | None) -> bool:
    """An imported version may gain an approval or a revocation; nothing else may change."""
    return (new is None or facts_of(new) != facts_of(old) or old["approver_id"] not in (None, new["approver_id"])
            or (old["status"] == "revoked" and new["status"] != "revoked"))


def parse(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def messages_of(line: dict) -> tuple[list[dict], list[dict]]:
    """The service events and evaluation messages that carry this line's facts."""
    s = line["service"]
    if s is None:
        return [], []
    case = next(c for c in hierarchy.load_cases()["cases"] if c["case_id"] == line["case_id"])
    team_id, n, opened = line["team_id"], int(line["case_id"][-2:]), parse(s["opened_at"])

    def at(hours: int) -> str:
        return utc(opened + timedelta(hours=hours))

    kinds = {"service_opened": 1, "first_response": 2}  # last digit: two facts never share an id

    def event(version: int, event_type: str, status: str, when: str, event_id: str | None = None) -> dict:
        return {"schema_version": 1, "event_id": event_id or f"{team_id}-E8{n:02d}{version:04d}{kinds.get(event_type, 3)}",
                "service_id": s["service_id"], "case_id": line["case_id"], "team_id": team_id,
                **{k: s[k] for k in ("branch_id", "manager_id", "representative_id", "customer_id")},
                "event_type": event_type, "event_version": version, "occurred_at": when, "ingested_at": when,
                "service_type": case["service_type"], "priority": case["priority"], "channel": "chat", "status": status}

    events = [event(1, "service_opened", "open", s["opened_at"])]
    last = 1
    if s["first_response_at"]:
        events.append(event(2, "first_response", "in_progress", s["first_response_at"]))
        last = 2
    if s["closure_ref"]:
        last = s["closure_ref"]["event_version"]
        events.append(event(last, "status_changed", "closed", at(last), s["closure_ref"]["event_id"]))
    if s["state_version"] > last:
        kind = {"closed": "documentation_added", "open": "service_reopened"}.get(s["status"], "status_changed")
        events.append(event(s["state_version"], kind, s["status"], at(s["state_version"])))

    roles = {e["evaluator_id"]: e["role"] for e in hierarchy.load()["evaluators"]}
    evals = []
    for e in line["evaluations"]:
        v = e["evaluation_version"]

        def message(step: int, action: str, actor: str, **extra) -> dict:
            return {"schema_version": 1, "message_id": f"{team_id}-EV8{n:02d}{v:04d}{step}", "action": action,
                    "evaluation_id": e["evaluation_id"], "evaluation_version": v, "team_id": team_id,
                    "case_id": line["case_id"], "service_id": s["service_id"],
                    "evaluated_service_version": e["evaluated_service_version"],
                    "evaluated_closure_event_id": e["evaluated_closure_event_id"], "actor_id": actor,
                    "actor_role": roles[actor], "data_origin": e["data_origin"], "occurred_at": at(24 * v + step), **extra}

        evals.append(message(1, "submitted", e["evaluator_id"], q_levels=e["q_levels"], d_levels=e["d_levels"],
                             customer_rating=e["customer_rating"], rationale="Imported from team_service_results.jsonl",
                             rating_source="examiner" if e["data_origin"] == "official" else "simulated_customer"))
        if e["approver_id"]:
            evals.append(message(2, "approved", e["approver_id"]))
        if e["status"] == "revoked":
            evals.append(message(3, "revoked", e["approver_id"] or e["evaluator_id"],
                                 rationale="Revoked in the imported evaluation history"))
    return events, evals


class Central:
    """Registry, ledger and rejection log of the central copy."""

    def __init__(self, root: Path = CENTRAL_DIR):
        self.root = root
        root.mkdir(exist_ok=True)
        (root / ".gitignore").write_text("*\n", encoding="utf-8")

    def _read(self, name: str, default: dict) -> dict:
        path = self.root / name
        return json.loads(path.read_text(encoding="utf-8")) if path.exists() else default

    def _write(self, name: str, data: dict) -> None:
        (self.root / name).write_text(json.dumps(data, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")

    def registry(self) -> dict:
        return self._read("registry.json", {"mode": "demo", "teams": {}})

    def register(self, team_id: str, commit: str, mode: str = "demo") -> dict:
        registry = self.registry()
        registry["mode"] = mode
        registry["teams"][team_id] = {"submission_commit": commit}
        self._write("registry.json", registry)
        return registry

    def import_file(self, path: Path, resend: bool = False) -> dict:
        try:
            lines = load_lines(path)
        except ValueError as exc:
            return self._refuse([{"reason": "INVALID_JSON", "case_id": None, "detail": str(exc)[:160]}], [])
        return self.import_lines(lines, resend)

    def _refuse(self, found: list[dict], lines: list) -> dict:
        entry = {"at": datetime.now(timezone.utc).isoformat(),
                 "claimed_team": sorted({str(x.get("team_id")) for x in lines if isinstance(x, dict)}),
                 "content_sha256": content_hash(lines), "problems": found}
        with (self.root / "rejections.jsonl").open("a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
        return {"accepted": False, "messages_sent": 0, "problems": found}

    def import_lines(self, lines: list[dict], resend: bool = False, send=publish) -> dict:
        ledger = self._read("ledger.json", {})
        found = problems(lines, self.registry(), ledger)
        if found:
            return self._refuse(found, lines)
        team = ledger.setdefault(lines[0]["team_id"], {})
        changed = [x for x in lines if team.get(x["case_id"], {}).get("line") != x]
        events, evals = [], []
        for line in lines if resend else changed:
            ev, em = messages_of(line)
            events, evals = events + ev, evals + em
        if events:
            send(events)
        if evals:
            send(evals, topic=config.TOPIC_EVALUATIONS)
        for line in changed:  # only after Kafka confirmed everything
            team[line["case_id"]] = {"line": line, "sha256": content_hash(line)}
        self._write("ledger.json", ledger)
        return {"accepted": True, "team_id": lines[0]["team_id"], "changed_lines": len(changed),
                "messages_sent": len(events) + len(evals), "problems": []}


def main(argv: list[str]) -> int:
    if argv[:1] == ["export"] and len(argv) >= 2:
        out_dir = Path(argv[argv.index("--out") + 1]) if "--out" in argv else EXPORT_DIR
        path = out_dir / argv[1] / "team_service_results.jsonl"
        previous = load_lines(path) if path.exists() else None
        lines = export_team(config.load_settings(), argv[1], head_commit(), previous)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(dump_lines(lines), encoding="utf-8")
        print(json.dumps({"file": str(path), "lines": len(lines), "with_service": sum(x["service"] is not None for x in lines),
                          "result_versions": sorted({x["result_version"] for x in lines})}, indent=2))
        return 0
    if argv[:1] == ["register"] and len(argv) == 3:
        print(json.dumps(Central().register(argv[1], argv[2]), indent=2))
        return 0
    if argv[:1] == ["import"] and len(argv) >= 2:
        result = Central().import_file(Path(argv[1]), resend="--resend" in argv)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result["accepted"] else 1
    print(__doc__)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
