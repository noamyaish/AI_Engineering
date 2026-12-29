"""Offline checks of stage 6: MCP query building, tool-server isolation, the chat agent and Superset setup."""
from types import SimpleNamespace

import pytest

from league import chat_agent, chat_app, config, mcp_client, superset_setup
from league.mcp_server import build_query, rank_note, split_members

DESCRIBED = {"measures": [{"name": "TeamLeague.league_score"}, {"name": "TeamLeague.q_total"}],
             "dimensions": [{"name": "TeamLeague.team_id"}, {"name": "TeamLeague.league_rank"}]}


def test_build_query_prefixes_members_and_caps_rows():
    q = build_query("TeamLeague", ["league_score"], ["TeamLeague.team_id"],
                    [{"member": "team_id", "values": ["T01"]}], {"league_rank": "desc"}, limit=10_000)
    assert q == {"limit": 200, "measures": ["TeamLeague.league_score"], "dimensions": ["TeamLeague.team_id"],
                 "filters": [{"member": "TeamLeague.team_id", "operator": "equals", "values": ["T01"]}],
                 "order": {"TeamLeague.league_rank": "desc"}}


@pytest.mark.parametrize("kwargs", [
    {"view": "Customers", "dimensions": ["TeamLeague.team_id"]},              # member of another view
    {"view": "TeamLeague", "measures": ["league_score; DROP"]},               # not a member name
    {"view": "TeamLeague", "measures": ["league_score"],
     "filters": [{"member": "team_id", "operator": "sql", "values": ["1=1"]}]},  # operator not allowed
    {"view": "Team League", "measures": ["x"]},
    {"view": "TeamLeague"},                                                   # nothing asked
])
def test_build_query_refuses_bad_input(kwargs):
    with pytest.raises(ValueError):
        build_query(**kwargs)


def test_members_are_routed_by_the_view_definition():
    # a model may list a measure under dimensions; the tool fixes it from describe_view
    assert split_members("TeamLeague", DESCRIBED, ["team_id", "q_total", "TeamLeague.league_score"]) == (
        ["TeamLeague.q_total", "TeamLeague.league_score"], ["TeamLeague.team_id"])
    with pytest.raises(ValueError):
        split_members("TeamLeague", DESCRIBED, ["customer_name"])


def test_tool_server_gets_no_secret_from_the_environment(monkeypatch):
    for key in ("A3_CUBE_API_SECRET", "A3_DORIS_ROOT_PASSWORD", "GEMINI_API_KEY", "OPENAI_API_KEY"):
        monkeypatch.setenv(key, "must-not-leak")
    env = mcp_client.server_params("http://127.0.0.1:28090", "user-session").env
    assert "must-not-leak" not in env.values()
    assert env["A3_APP_TOKEN"] == "user-session" and env["A3_APP_URL"].startswith("http://127.0.0.1")
    assert set(env) <= set(mcp_client.PASS_THROUGH) | {"A3_APP_URL", "A3_APP_TOKEN", "PYTHONPATH"}


def test_chat_reads_only_model_keys_from_env(tmp_path, monkeypatch):
    env = tmp_path / ".env"
    env.write_text("A3_CUBE_API_SECRET=cube\nA3_DORIS_ROOT_PASSWORD=doris\nGEMINI_API_KEY=g\nGEMINI_MODEL=m\n")
    monkeypatch.setattr(config, "ENV_FILE", env)
    for key in chat_agent.LLM_KEYS:
        monkeypatch.delenv(key, raising=False)
    assert chat_agent.llm_settings() == {"GEMINI_API_KEY": "g", "GEMINI_MODEL": "m"}
    client, model, provider = chat_agent.make_client()
    assert provider == "gemini" and model == "m" and str(client.base_url) == chat_agent.GEMINI_BASE_URL


def test_openai_key_wins_when_both_are_set(tmp_path, monkeypatch):
    env = tmp_path / ".env"
    env.write_text("OPENAI_API_KEY=o\nGEMINI_API_KEY=g\n")
    monkeypatch.setattr(config, "ENV_FILE", env)
    for key in chat_agent.LLM_KEYS:
        monkeypatch.delenv(key, raising=False)
    assert chat_agent.make_client()[2] == "openai"


def test_system_prompt_rules():
    p = chat_agent.SYSTEM_PROMPT
    for rule in ("אל תמציא מספר", "אינן משתנות לפי נוסח השאלה", "ok=false", "חלקי 20", "league_rank"):
        assert rule in p


def test_evidence_trims_rows_and_has_no_token():
    result = {"ok": True, "identity": {"user_id": "M101"}, "query": {"limit": 5},
              "data": [{"i": i} for i in range(30)]}
    e = chat_agent.evidence_entry("run_query", {"view": "Service"}, result)
    assert len(e["result"]["data"]) == 21 and e["identity"] == {"user_id": "M101"} and e["view"] == "Service"
    assert "token" not in str(e).lower()


def test_screen_evidence_keeps_the_query_and_result_whole():
    identity = {"user_id": "M101"}
    described = {"ok": True, "identity": identity, "measures": [{"name": "m", "description": "x" * 9000}]}
    query = {"measures": ["TeamLeague.league_score"], "limit": 100}
    rows = {"ok": True, "identity": identity, "query": query, "data": [{"TeamLeague.league_score": "47.5"}]}
    calls = [chat_agent.evidence_entry("list_views", {}, {"ok": True, "views": [{"name": "TeamLeague"}]}),
             chat_agent.evidence_entry("describe_view", {"view": "TeamLeague"}, described),
             chat_agent.evidence_entry("run_query", {"view": "TeamLeague"}, rows),
             chat_agent.evidence_entry("run_query", {"view": "X"}, {"ok": False, "reason": "VIEW_NOT_AVAILABLE"})]
    shown = chat_agent.display_evidence(calls)
    assert shown[0]["views"] == ["TeamLeague"]
    assert "x" * 100 not in str(shown) and shown[1]["measures"] == 1
    assert shown[2]["query"] == query and shown[2]["result"]["data"] == rows["data"]
    assert shown[3]["ok"] is False and shown[3]["result"]["reason"] == "VIEW_NOT_AVAILABLE"


def test_rank_note_follows_league_rank_not_the_score():
    def rows(*ranks):
        return [{"TeamLeague.league_rank": r, "TeamLeague.team_name": n, "TeamLeague.league_score": "47.5"}
                for r, n in zip(ranks, "AB")]
    assert rank_note({"limit": 100}, rows("1", "2")) == "מקום 1: A בלבד; מקום 2: B בלבד"
    assert rank_note({"limit": 100}, rows("1", "1")) == "מקום 1: במשותף A, B"
    assert rank_note({"limit": 2}, rows("1", "2")) is None       # maybe cut by the limit
    assert rank_note({"limit": 100, "filters": [{}]}, rows("1", "2")) is None
    assert rank_note({"limit": 100}, [{"Customers.customer_id": "C101A"}]) is None


def test_login_and_catalog_do_not_call_the_model(monkeypatch):
    def no_model(*_a, **_k):
        raise AssertionError("the model must not be called on login")
    monkeypatch.setattr(chat_agent, "make_client", no_model)
    monkeypatch.setattr(chat_app.requests, "post", lambda *a, **k: SimpleNamespace(
        status_code=200, json=lambda: {"token": "t", "user": {"user_id": "M101", "role": "branch_manager",
                                                               "name": "מנהל/ת סניף 101"}}))

    async def fake_call(api, token, name, args):
        assert name == "list_views" and token == "t"
        return {"ok": True, "views": [{"name": "Customers", "title": "לקוחות"}]}
    monkeypatch.setattr(chat_app, "call", fake_call)
    state, status, _ = chat_app.login("M101", "pw")
    assert state["token"] == "t" and "לקוחות" in status and "t" not in status.split("·")[0].replace("מחובר/ת", "")


def test_failure_is_unwrapped_from_task_groups():
    inner = ValueError("boom")
    assert chat_agent.first_error(ExceptionGroup("g", [ExceptionGroup("h", [inner])])) is inner


def test_superset_uses_the_league_account_and_only_team_league():
    s = SimpleNamespace(cube_sql_league_user="league_viewer", cube_sql_league_password="pw")
    assert superset_setup.sqlalchemy_uri(s) == "postgresql+psycopg2://league_viewer:pw@cube:15432/cube"
    assert superset_setup.DATASET == "TeamLeague"
    assert all(m[0] and f"MEASURE({m[0]})" for m in superset_setup.METRICS.values())
    assert "league_score" in superset_setup.METRICS and "completion_rate" in superset_setup.METRICS
    # the table plugin sorts by its first metric unless this one is given: place 1 must be on top
    assert superset_setup.RANK_ORDER["sqlExpression"] == "MIN(league_rank)"
    # the shared account shows aggregates only
    assert not {"customer_id", "customer_name", "service_id", "representative_id"} & set(superset_setup.COLUMNS)
