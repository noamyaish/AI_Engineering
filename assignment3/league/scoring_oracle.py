"""Test oracle for the scoring rules - NOT a production formula.

The league is computed only in the Cube model (cube/model/scoring.js). This
module re-implements the written rules of sections 7-8 independently, so
that (a) the numeric examples of section 13 can be checked offline, and
(b) stage4b_e2e can compare every Cube result with a second, separately
written calculation over the same source rows. Nothing in the product
(Superset, chat, API) reads from here.
"""
from __future__ import annotations

from decimal import Decimal

LEVEL_POINTS = {"missing": Decimal("0"), "partial": Decimal("12.5"), "complete": Decimal("25")}
CASES_TOTAL = 20


def level_score(levels: list[str | None]) -> Decimal | None:
    if any(lv is None for lv in levels):
        return None
    return sum((LEVEL_POINTS[lv] for lv in levels), Decimal("0"))


def c_score(rating: int | None) -> Decimal | None:
    return None if rating is None else (Decimal(rating) - 1) / 4 * 100


def s_score(response_seconds: int | None, target_minutes: int) -> int | None:
    if response_seconds is None or response_seconds < 0:
        return None  # data error
    if response_seconds <= target_minutes * 60:
        return 100
    if response_seconds * 2 <= target_minutes * 60 * 3:  # t <= 1.5T, in whole seconds
        return 50
    return 0


def service_score(q, c, s, d) -> Decimal | None:
    if None in (q, c, s, d):
        return None
    return Decimal("0.40") * q + Decimal("0.25") * c + Decimal("0.20") * Decimal(s) + Decimal("0.15") * d


def score_status(row: dict) -> str:
    """Same order of reasons as the Cube model; row holds the source columns."""
    if row["case_service_rank"] > 1:
        return "NOT_FIRST_SERVICE_FOR_CASE"
    if not row["is_closed"]:
        return "REOPENED_NOT_CLOSED" if row["reopen_count"] > 0 else "NOT_CLOSED"
    if row["evaluation_id"] is None:
        return "NO_APPROVED_EVALUATION"
    if row["approval_state"] == "revoked":
        return "APPROVAL_REVOKED"
    if row["evaluation_case_id"] != row["case_id"]:
        return "EVALUATION_CASE_MISMATCH"
    if row["version_submitted_id"] is None:
        return "APPROVED_VERSION_NOT_SUBMITTED"
    if (row["approved_service_version"] != row["closure_version"]
            or row["approved_closure_event_id"] != row["closure_event_id"]
            or row["evaluated_service_version"] != row["closure_version"]):
        return "EVALUATION_NOT_FOR_CURRENT_CLOSURE"
    if s_score(row["response_seconds"], row["target_minutes"]) is None:
        return "DATA_ERROR_RESPONSE_TIME"
    return "COUNTED"


def league(team_ids: list[str], counted: list[dict]) -> list[dict]:
    """counted: rows {team_id, case_id, score, q}; returns ranked teams (RANK semantics)."""
    rows = []
    for team in team_ids:
        mine = [c for c in counted if c["team_id"] == team]
        if len({c["case_id"] for c in mine}) != len(mine):
            raise ValueError(f"{team}: more than one counted service for a case")
        points = sum((c["score"] for c in mine), Decimal("0"))
        rows.append({"team_id": team, "points": points, "approved_cases": len(mine),
                     "q_total": sum((c["q"] for c in mine), Decimal("0")),
                     "league_score": points / CASES_TOTAL,
                     "completion_rate": Decimal(len(mine)) / CASES_TOTAL})
    key = lambda r: (r["league_score"], r["approved_cases"], r["q_total"])  # noqa: E731
    for r in rows:
        r["league_rank"] = 1 + sum(1 for o in rows if key(o) > key(r))
    return sorted(rows, key=lambda r: (r["league_rank"], r["team_id"]))
