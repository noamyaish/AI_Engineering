"""Offline checks of the scoring rules (oracle), the demo round and the scoring model text."""
import re
from decimal import Decimal

import pytest

from league import config, hierarchy
from league.demo_round import ROUND_PLANS, round_messages
from league.producer import validate
from league.scoring_oracle import c_score, league, level_score, s_score, service_score

H = hierarchy.load()
CASES = hierarchy.load_cases()
MODEL = (config.ROOT / "cube" / "model" / "scoring.js").read_text(encoding="utf-8")
C, P, M = "complete", "partial", "missing"


# --- section 7-8 numeric examples -------------------------------------------------

def test_section13_example_88_75():
    q = level_score([C, C, P, C])        # 87.5
    d = level_score([C, C, C, C])        # 100
    assert (q, c_score(4), d) == (Decimal("87.5"), Decimal("75"), Decimal("100"))
    assert service_score(q, c_score(4), s_score(20 * 60, 30), d) == Decimal("88.75")


def test_missing_levels_give_no_score_not_zero():
    assert level_score([C, None, C, C]) is None
    assert service_score(None, Decimal(100), 100, Decimal(100)) is None


@pytest.mark.parametrize("seconds, target, expected", [
    (30 * 60, 30, 100),          # exactly T
    (30 * 60 + 1, 30, 50),
    (45 * 60, 30, 50),           # exactly 1.5T
    (45 * 60 + 1, 30, 0),
    (16 * 60, 10, 0),            # A6: 1.5T + 60 s
    (-1, 30, None),              # negative time = data error
    (None, 30, None),
])
def test_sla_boundaries(seconds, target, expected):
    assert s_score(seconds, target) == expected


def test_ten_cases_at_95_is_47_5_and_half_completion():
    counted = [{"team_id": "T02", "case_id": f"CASE-{n:02d}", "score": Decimal(95), "q": Decimal("87.5")}
               for n in range(1, 11)]
    (row,) = league(["T02"], counted)
    assert row["league_score"] == Decimal("47.5") and row["completion_rate"] == Decimal("0.5")


def test_tie_broken_by_approved_cases_then_q_total_and_rank_is_shared():
    def rows(team, scores, q):
        return [{"team_id": team, "case_id": f"CASE-{i:02d}", "score": Decimal(s), "q": Decimal(q)}
                for i, s in enumerate(scores, 1)]
    counted = (rows("A", [100] * 5 + [90] * 5, 100) + rows("B", [95] * 10, "87.5")
               + rows("C", [95] * 10, "87.5") + rows("D", [190] * 5, 100))
    ranked = {r["team_id"]: r["league_rank"] for r in league(["A", "B", "C", "D"], counted)}
    # all four have 950 points; D has fewer approved cases, A has the highest Q total, B and C share a place
    assert ranked == {"A": 1, "B": 2, "C": 2, "D": 4}


def test_team_without_services_appears_with_zero():
    counted = [{"team_id": "T01", "case_id": "CASE-01", "score": Decimal(100), "q": Decimal(100)}]
    ranked = league(["T01", "T02"], counted)
    t02 = next(r for r in ranked if r["team_id"] == "T02")
    assert (t02["league_score"], t02["completion_rate"], t02["approved_cases"], t02["league_rank"]) == (0, 0, 0, 2)


def test_league_grid_is_every_team_times_every_case_with_left_join():
    # The Cube league starts from league teams x dim_cases, so a team with no
    # counted service still has 20 rows and gets 0 points, not a missing row.
    sql = re.search(r"const TEAM_LEAGUE_SQL = `(.*?)`;", MODEL, re.S).group(1)
    assert "dim_teams t CROSS JOIN ${NS}.dim_cases k" in sql and "WHERE t.league_member" in sql
    assert "LEFT JOIN (SELECT * FROM (${SCORED_SQL}) w WHERE w.score_status = 'COUNTED') sc" in sql
    assert "COALESCE(SUM(sc.final_case_score), 0) AS points" in sql
    assert "(SELECT COUNT(*) FROM ${NS}.dim_cases) AS cases_total" in sql


def test_two_counted_services_for_one_case_is_an_error():
    dup = [{"team_id": "T01", "case_id": "CASE-01", "score": Decimal(90), "q": Decimal(100)}] * 2
    with pytest.raises(ValueError):
        league(["T01"], dup)


# --- demo round 1 ------------------------------------------------------------------

def test_round1_messages_pass_contracts_and_ownership():
    msgs = round_messages(1)
    for event in msgs["events"]:
        validate(event)
        assert hierarchy.check_ownership(event, H, CASES) is None, event["event_id"]
    for message in msgs["evaluations"]:
        validate(message, config.TOPIC_EVALUATIONS)
        assert hierarchy.check_evaluation_actor(message, H, CASES) is None, message["message_id"]
    ids = [e["event_id"] for e in msgs["events"]] + [m["message_id"] for m in msgs["evaluations"]]
    assert len(ids) == len(set(ids))


def test_round1_is_deterministic_and_carries_no_score():
    first, second = round_messages(1), round_messages(1)
    assert first == second
    for message in first["evaluations"]:
        assert not any("score" in key for key in message)


def test_round1_plan_ties_on_score_and_t01_wins_on_q():
    expected = {}
    for team, profiles in ROUND_PLANS[1].items():
        counted = []
        for n, p in enumerate(profiles, 1):
            q = level_score(list(p.q))
            s = s_score(int(p.reply_factor * 60 * 30), 30)
            counted.append({"team_id": team, "case_id": f"CASE-{n:02d}", "q": q,
                            "score": service_score(q, c_score(p.rating), s, level_score(list(p.d)))})
        expected[team] = counted
    ranked = league(["T01", "T02"], expected["T01"] + expected["T02"])
    assert [r["league_score"] for r in ranked] == [Decimal("47.5"), Decimal("47.5")]
    assert [r["team_id"] for r in ranked] == ["T01", "T02"] and ranked[0]["league_rank"] == 1


# --- the scoring model text ---------------------------------------------------------

def view_block(name: str) -> str:
    return re.search(rf"^view\('{name}'.*?^\}}\);", MODEL, re.S | re.M).group(0)


def test_scoring_views_and_policies():
    assert set(re.findall(r"^view\('(\w+)'", MODEL, re.M)) == {"ServiceQuality", "TeamLeague", "RepresentativeLeague"}
    assert "access_policy: leagueReaders()" in view_block("TeamLeague")
    for name in ("ServiceQuality", "RepresentativeLeague"):
        assert "access_policy: adminOnly()" in view_block(name)
    assert "league_viewer" not in re.search(r"const adminOnly = \(\) => \[(.*?)\];", MODEL, re.S).group(1)
    for body in re.findall(r"^cube\('\w+'.*?^\}\);", MODEL, re.S | re.M):
        assert "public: false" in body


def test_formula_weights_live_in_cube():
    assert all(w in MODEL for w in ("0.40", "0.25", "0.20", "0.15"))
    for sql in ("curated_events.sql", "curated_evaluations.sql", "raw_events.sql"):
        text = (config.ROOT / "flink" / sql).read_text(encoding="utf-8").lower()
        assert "0.40" not in text and "service_score" not in text, sql


def test_every_ineligibility_reason_is_in_the_model():
    for reason in ("NOT_FIRST_SERVICE_FOR_CASE", "REOPENED_NOT_CLOSED", "NOT_CLOSED", "NO_APPROVED_EVALUATION",
                   "APPROVAL_REVOKED", "EVALUATION_CASE_MISMATCH", "APPROVED_VERSION_NOT_SUBMITTED",
                   "EVALUATION_NOT_FOR_CURRENT_CLOSURE", "DATA_ERROR_RESPONSE_TIME", "COUNTED"):
        assert f"'{reason}'" in MODEL, reason
