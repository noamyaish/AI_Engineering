"""Offline checks of the Cube model text and the reconcile definitions."""
import re

from league import config
from league.stage3b_reconcile import COMPARISONS, VIEWS

MODEL = (config.ROOT / "cube" / "model" / "league.js").read_text(encoding="utf-8")


def blocks(kind: str) -> dict[str, str]:
    """name -> body text of every cube('...') / view('...') block."""
    starts = [(m.start(), m.group(1), m.group(2)) for m in re.finditer(r"^(cube|view)\('(\w+)'", MODEL, re.M)]
    out = {}
    for i, (pos, k, name) in enumerate(starts):
        end = starts[i + 1][0] if i + 1 < len(starts) else len(MODEL)
        if k == kind:
            out[name] = MODEL[pos:end]
    return out


def test_every_base_cube_is_private():
    cubes = blocks("cube")
    assert cubes, "no cubes found"
    for name, body in cubes.items():
        assert "public: false" in body, name


def test_views_match_section9_names_and_have_hebrew_titles():
    views = blocks("view")
    assert sorted(views) == sorted(VIEWS)
    for name, body in views.items():
        title = re.search(r"title: '([^']+)'", body).group(1)
        assert re.search(r"[\u0590-\u05ff]", title), name


def test_every_view_has_its_own_access_policy():
    # A shared policy constant hid the members of all views but one (Cube
    # 1.8.39 expands the object in place), so each view calls adminOnly().
    for name, body in blocks("view").items():
        assert "access_policy: adminOnly()" in body, name
    assert "league_viewer" not in re.search(r"const adminOnly = \(\) => \[(.*?)\];", MODEL, re.S).group(1)


def test_joins_are_many_to_one_only():
    relationships = re.findall(r"relationship: '(\w+)'", MODEL)
    assert relationships and set(relationships) == {"many_to_one"}


def test_cube_tables_are_in_the_league_namespace():
    for table in re.findall(r"sql_table: `\$\{NS\}\.(\w+)`", MODEL):
        assert table.startswith("dim_") or table in {"service_current", "service_events"}
    assert "const NS = 'lake.bank_service';" in MODEL


def test_reconcile_sql_has_one_column_per_cube_member():
    for name, _question, query, sql in COMPARISONS:
        members = query.get("dimensions", []) + query.get("measures", [])
        select = sql.split(" FROM ", 1)[0][len("SELECT "):]
        depth, columns = 0, 1
        for ch in select:
            depth += ch == "("
            depth -= ch == ")"
            columns += ch == "," and depth == 0
        assert columns == len(members), name
        for member in members:
            assert member.split(".")[0] in VIEWS, (name, member)
