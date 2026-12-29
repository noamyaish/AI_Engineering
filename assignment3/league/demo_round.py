"""Generate and publish one demo round for the league teams (T01, T02).

For every planned case of a team: a full service lifecycle on
bank.service.events (opened -> first_response -> resolved -> closed, versions
1..4) and an evaluation on bank.service.evaluations (submitted v1 by EVAL01,
approved by ADMIN01, both demo identities). Ownership comes from
dim_case_assignments (league.hierarchy.case_assignments), so every event
passes the Flink ownership checks.

The messages carry only facts - levels, rating and times. The score is
computed in Cube; the profile names below say which score Cube should
produce, and stage4b_e2e checks that it does.

Ids are deterministic, so publishing a round twice sends the same event_ids
and message_ids again (deduplicated in Flink, no change in the league).

Round 1 plan (section 13, acceptance test 7 + tie-break):
  T02: cases 1-10 at 95 (Q=87.5, C=100, S=100, D=100)         -> 950 / 20 = 47.5, 50 %
  T01: cases 1-5 at 100, cases 6-10 at 90 (S=50: late reply)  -> 950 / 20 = 47.5, 50 %
       same score and same approved cases; Q total 1000 > 875 -> T01 ranks first.

Round 2 plan (sections 6 and 12: the league table must change):
  T01: cases 11-15 at 90, 16-19 at 95, 20 at 60      -> 1840 / 20 = 92.0, 100 %
  T02: cases 11-19 at 100, case 20 still in progress -> 1850 / 20 = 92.5,  95 %  (T02 leads)
  Correction of T02 / CASE-12 (version 2, 100 -> 60) -> 1810 / 20 = 90.5         (T01 leads)

Usage: uv run python -m league.demo_round 1      (or 2, or: correction)
"""
from __future__ import annotations

import json
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from league import config, hierarchy
from league.producer import publish

C, P, M = "complete", "partial", "missing"


@dataclass(frozen=True)
class Profile:
    """Facts that lead to a known score: 4 Q levels, 4 D levels, rating, reply time."""
    name: str
    q: tuple[str, str, str, str]
    d: tuple[str, str, str, str]
    rating: int
    reply_factor: float  # first response after reply_factor x target minutes
    closed: bool = True  # False: opened and answered, still in progress, no evaluation


PERFECT = Profile("perfect_100", (C, C, C, C), (C, C, C, C), 5, 0.5)
LATE_REPLY = Profile("late_reply_90", (C, C, C, C), (C, C, C, C), 5, 1.25)      # S = 50
ONE_PARTIAL = Profile("one_partial_95", (C, C, C, P), (C, C, C, C), 5, 0.5)     # Q = 87.5
WEAK = Profile("weak_60", (C, P, P, M), (C, P, P, M), 3, 0.5)     # Q=50, C=50, S=100, D=50
IN_PROGRESS = Profile("in_progress", (C, C, C, C), (C, C, C, C), 5, 0.5, closed=False)

ROUND_PLANS: dict[int, dict[str, list[Profile]]] = {
    1: {
        "T01": [PERFECT] * 5 + [LATE_REPLY] * 5,
        "T02": [ONE_PARTIAL] * 10,
    },
    2: {
        "T01": [LATE_REPLY] * 5 + [ONE_PARTIAL] * 4 + [WEAK],
        "T02": [PERFECT] * 9 + [IN_PROGRESS],
    },
}
ROUND_START = {1: datetime(2026, 12, 16, 8, 0, tzinfo=timezone.utc),
               2: datetime(2026, 12, 21, 8, 0, tzinfo=timezone.utc)}
CORRECTED_SERVICE = "T02-S0012"

# T01 / CASE-01 was already opened in stage 2 by the section 5 sample event;
# the round continues that service instead of opening a second one.
SAMPLE_EVENT = json.loads((config.ROOT / "contracts" / "examples" / "service_event.json").read_text(encoding="utf-8"))


def ts(value: datetime) -> str:
    return value.strftime("%Y-%m-%dT%H:%M:%SZ")


def case_number(case_id: str) -> int:
    return int(case_id.split("-")[1])


def service_messages(team_id: str, case: dict, assignment: dict, profile: Profile, opened: datetime,
                     existing_opening: dict | None = None) -> tuple[list[dict], list[dict]]:
    n = case_number(case["case_id"])
    service_id = f"{team_id}-S{n:04d}"
    owner = {k: assignment[k] for k in ("branch_id", "manager_id", "representative_id", "customer_id")}
    if existing_opening:
        owner = {k: existing_opening[k] for k in owner}
        opened = datetime.fromisoformat(existing_opening["occurred_at"].replace("Z", "+00:00"))
    target = int(case["first_response_target_minutes"])
    reply = opened + timedelta(minutes=profile.reply_factor * target)
    resolved = opened + timedelta(minutes=2 * target + 10)
    closed = resolved + timedelta(minutes=10)

    def event(step: int, event_type: str, status: str, at: datetime) -> dict:
        return {"schema_version": 1, "event_id": f"{team_id}-E{n:02d}{step:02d}", "service_id": service_id,
                "case_id": case["case_id"], "team_id": team_id, **owner, "event_type": event_type,
                "event_version": step, "occurred_at": ts(at), "ingested_at": ts(at + timedelta(seconds=1)),
                "service_type": case["service_type"], "priority": case["priority"], "channel": "chat",
                "status": status}

    events = [] if existing_opening else [event(1, "service_opened", "open", opened)]
    events += [event(2, "first_response", "in_progress", reply),
               event(3, "status_changed", "resolved", resolved),
               event(4, "status_changed", "closed", closed)]

    if not profile.closed:
        return events[:-2], []

    base = {"schema_version": 1, "evaluation_id": f"{team_id}-V{n:04d}", "evaluation_version": 1,
            "team_id": team_id, "case_id": case["case_id"], "service_id": service_id,
            "evaluated_service_version": 4, "evaluated_closure_event_id": f"{team_id}-E{n:02d}04",
            "data_origin": "demo"}
    submitted = {**base, "message_id": f"{team_id}-EV{n:02d}01", "action": "submitted", "actor_id": "EVAL01",
                 "actor_role": "evaluator", "occurred_at": ts(closed + timedelta(hours=1)),
                 "rationale": f"Demo round evaluation ({profile.name})",
                 "q_levels": dict(zip(("request_identification", "solution_correctness", "handling_completeness",
                                       "explanation_clarity"), profile.q)),
                 "d_levels": dict(zip(("request_description", "actions_taken", "handling_outcome",
                                       "follow_up_or_closure"), profile.d)),
                 "customer_rating": profile.rating, "rating_source": "simulated_customer"}
    approved = {**base, "message_id": f"{team_id}-EV{n:02d}02", "action": "approved", "actor_id": "ADMIN01",
                "actor_role": "competition_admin", "occurred_at": ts(closed + timedelta(hours=2))}
    return events, [submitted, approved]


def round_messages(round_no: int) -> dict:
    h, cases = hierarchy.load(), hierarchy.load_cases()
    assignments = {(a["team_id"], a["case_id"]): a for a in hierarchy.case_assignments(h, cases)}
    round_cases = [c for c in cases["cases"] if int(c["round"]) == round_no]
    events, evaluations, plan = [], [], []
    for team_id, profiles in ROUND_PLANS[round_no].items():
        if len(profiles) != len(round_cases):
            raise ValueError(f"{team_id}: {len(profiles)} profiles for {len(round_cases)} cases")
        for i, (case, profile) in enumerate(zip(round_cases, profiles)):
            existing = SAMPLE_EVENT if (team_id, case["case_id"]) == (SAMPLE_EVENT["team_id"], SAMPLE_EVENT["case_id"]) else None
            opened = ROUND_START[round_no] + timedelta(minutes=30 * i)
            ev, evals = service_messages(team_id, case, assignments[(team_id, case["case_id"])], profile, opened, existing)
            events += ev
            evaluations += evals
            plan.append({"team_id": team_id, "case_id": case["case_id"], "service_id": ev[-1]["service_id"],
                         "profile": profile.name})
    return {"round": round_no, "events": events, "evaluations": evaluations, "plan": plan}


def correction_messages() -> tuple[dict, dict]:
    """Version 2 of one evaluation of round 2: (draft, approval). Version 1 is never edited."""
    v1 = [m for m in round_messages(2)["evaluations"] if m["service_id"] == CORRECTED_SERVICE]
    submitted, approved = (next(m for m in v1 if m["action"] == a) for a in ("submitted", "approved"))
    later = {"evaluation_version": 2, "occurred_at": "2026-12-22T09:00:00Z"}
    draft = {**submitted, **later, "message_id": "T02-EV1203",
             "rationale": "Correction: the solution was only partly right and the follow-up was not documented",
             "q_levels": dict(zip(submitted["q_levels"], WEAK.q)), "d_levels": dict(zip(submitted["d_levels"], WEAK.d)),
             "customer_rating": WEAK.rating}
    return draft, {**approved, **later, "message_id": "T02-EV1204", "occurred_at": "2026-12-22T10:00:00Z"}


def publish_round(round_no: int) -> dict:
    msgs = round_messages(round_no)
    ev = publish(msgs["events"])
    evals = publish(msgs["evaluations"], topic=config.TOPIC_EVALUATIONS)
    return {"round": round_no, "plan": msgs["plan"], "events_published": len(ev), "evaluations_published": len(evals),
            "kafka_offsets": {"events": [(r["partition"], r["offset"]) for r in ev[:3]] + ["..."],
                              "evaluations": [(r["partition"], r["offset"]) for r in evals[:3]] + ["..."]}}


def main(argv: list[str]) -> int:
    if argv == ["correction"]:
        print(json.dumps(publish(list(correction_messages()), topic=config.TOPIC_EVALUATIONS), indent=2))
        return 0
    round_no = int(argv[0]) if argv else 1
    print(json.dumps(publish_round(round_no), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
