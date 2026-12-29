"""Offline checks of the stage 5 access policies (section 10) in the Cube model text."""
import re

import pytest

from league import config

MODELS = {name: (config.ROOT / "cube" / "model" / name).read_text(encoding="utf-8")
          for name in ("league.js", "scoring.js")}
CUBE_JS = (config.ROOT / "cube" / "cube.js").read_text(encoding="utf-8")


def views() -> dict[str, str]:
    out = {}
    for text in MODELS.values():
        for m in re.finditer(r"^view\('(\w+)'.*?^\}\);", text, re.S | re.M):
            out[m.group(1)] = m.group(0)
    return out


def policy(view: str) -> str:
    body = views()[view]
    return body[body.index("access_policy:"):body.index("cubes:")]


def group_block(view: str, group: str) -> str | None:
    text = policy(view)
    m = re.search(rf"group: '{group}'.*?(?=\{{ group: |all\('|\],\n  cubes|\Z)", text, re.S)
    return m.group(0) if m else None


SCOPED = ["Customers", "Representatives", "Service", "ServiceEvents", "ServiceQuality", "RepresentativeLeague"]


def test_all_seven_views_have_a_policy_and_admin_sees_all():
    assert set(views()) == set(SCOPED) | {"TeamLeague"}
    for name in views():
        text = policy(name)
        assert "admin()" in text or "all('competition_admin')" in text or "leagueReaders()" in text, name


@pytest.mark.parametrize("view", SCOPED)
def test_branch_manager_sees_only_own_team_and_branch(view):
    block = group_block(view, "branch_manager")
    assert "values: [securityContext.team_id]" in block and "values: [securityContext.branch_id]" in block


@pytest.mark.parametrize("view", ["Representatives", "Service", "ServiceEvents", "ServiceQuality",
                                  "RepresentativeLeague"])
def test_representative_sees_only_own_rows(view):
    block = group_block(view, "representative")
    assert "member: 'representative_id'" in block and "values: [securityContext.representative_id]" in block
    assert "values: [securityContext.team_id]" in block


def test_representative_sees_only_assigned_customers():
    block = group_block("Customers", "representative")
    assert "member: 'assigned_representatives', operator: 'contains'" in block
    assert "`|${securityContext.representative_id}|`" in block


def test_evaluator_sees_services_of_own_teams_only():
    for view in ("Service", "ServiceEvents", "ServiceQuality"):
        assert "values: securityContext.teams" in group_block(view, "evaluator"), view
    for view in ("Customers", "Representatives", "RepresentativeLeague"):
        assert group_block(view, "evaluator") is None, view


def test_league_viewer_only_in_team_league():
    for name, body in views().items():
        if name != "TeamLeague":
            assert "league_viewer" not in policy(name), name
    assert "'league_viewer'" in re.search(r"const leagueReaders = .*?;", MODELS["scoring.js"], re.S).group(0)


def test_team_league_exposes_no_personal_member():
    body = views()["TeamLeague"]
    includes = body[body.index("includes:"):]
    for word in ("customer", "representative", "service_id", "branch_id"):
        assert word not in includes, word


def test_row_filter_values_come_only_from_the_signed_context():
    for name in views():
        for values in re.findall(r"values: (.*?) \}", policy(name)):
            assert "securityContext." in values, (name, values)


def test_cube_validates_the_claims_filters_depend_on():
    for text in ("A team-scoped role requires team_id", "A branch manager token requires branch_id",
                 "A representative token requires representative_id", "An evaluator token requires the list of teams",
                 "exactly one known league role"):
        assert text in CUBE_JS
    assert "const ID = /^[A-Za-z0-9_-]{1,32}$/;" in CUBE_JS
