"""Offline checks of the application API: login, scope and server-side write rules.

Cube and Kafka are replaced by fakes, so these tests show what the API itself
refuses before anything reaches Cube or Kafka.
"""
import json
import time
from types import SimpleNamespace

import jwt
import pytest
from fastapi.testclient import TestClient

from league import config
from league.app_api import AUDIENCE, create_app
from league.identity import demo_password, directory, session_key

SETTINGS = SimpleNamespace(cube_api_secret="offline-test-secret-not-used-anywhere-else", cube_url="http://cube.invalid")
EVENT = json.loads((config.ROOT / "contracts" / "examples" / "service_event.json").read_text(encoding="utf-8"))
EVAL = json.loads((config.ROOT / "contracts" / "examples" / "service_evaluation_submitted.json").read_text(encoding="utf-8"))


class FakeCube:
    def __init__(self, token):
        self.claims = jwt.decode(token, SETTINGS.cube_api_secret, algorithms=["HS256"])

    def load(self, query):
        return [{"claims": self.claims}]

    def meta(self):
        return {"cubes": [{"name": "TeamLeague"}]}


@pytest.fixture
def api():
    sent = []
    app = create_app(SETTINGS, publisher=lambda msgs, topic: sent.extend(msgs) or [
        {"partition": 0, "offset": len(sent)}], cube_factory=FakeCube)
    client = TestClient(app)
    client.sent = sent
    return client


def login(api, user_id):
    r = api.post("/login", json={"user_id": user_id, "password": demo_password(SETTINGS, user_id)})
    assert r.status_code == 200, r.text
    return {"Authorization": f"Bearer {r.json()['token']}"}


def reason(r):
    return r.json()["error"]["reason"]


def test_directory_covers_every_role():
    roles = {u.role for u in directory().values()}
    assert roles == {"branch_manager", "representative", "evaluator", "competition_admin", "league_viewer"}
    assert directory()["M101"].cube_claims() == {"team_id": "T01", "branch_id": "101"}
    assert directory()["R101A"].cube_claims() == {"team_id": "T01", "representative_id": "R101A"}
    assert directory()["EVAL02"].cube_claims() == {"teams": ["T01"]}


def test_bad_password_and_unknown_user_refused(api):
    assert api.post("/login", json={"user_id": "M101", "password": "guess"}).status_code == 401
    assert api.post("/login", json={"user_id": "NOBODY", "password": "x"}).status_code == 401


@pytest.mark.parametrize("make, expected", [
    (lambda: None, "MISSING_TOKEN"),
    (lambda: jwt.encode({"sub": "M101", "aud": AUDIENCE, "exp": int(time.time()) - 5},
                        session_key(SETTINGS), algorithm="HS256"), "EXPIRED_TOKEN"),
    (lambda: jwt.encode({"sub": "M101", "aud": AUDIENCE, "exp": int(time.time()) + 60},
                        b"wrong-key-wrong-key-wrong-key-wrong-key", algorithm="HS256"), "INVALID_TOKEN"),
    # a Cube token (Cube key, no audience) is not an application session
    (lambda: jwt.encode({"sub": "M101", "groups": ["competition_admin"], "exp": int(time.time()) + 60},
                        SETTINGS.cube_api_secret, algorithm="HS256"), "INVALID_TOKEN"),
])
def test_missing_expired_or_forged_session_refused(api, make, expected):
    token = make()
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    r = api.post("/cube/load", json={"query": {"measures": ["Service.service_count"]}}, headers=headers)
    assert r.status_code == 401 and reason(r) == expected


def test_cube_token_is_built_from_the_directory_not_the_request(api):
    headers = login(api, "M101")
    # extra fields in the body do not reach the security context
    r = api.post("/cube/load", headers=headers, json={"query": {"measures": ["Service.service_count"]},
                                                      "role": "competition_admin", "branch_id": "202"})
    claims = r.json()["data"][0]["claims"]
    assert claims["groups"] == ["branch_manager"] and claims["branch_id"] == "101" and claims["team_id"] == "T01"
    assert claims["exp"] - claims["iat"] <= 60


def test_representative_cannot_approve_own_service(api):
    headers = login(api, "R101A")
    own = {**EVAL, "action": "approved", "actor_id": "R101A", "actor_role": "evaluator",
           "team_id": "T01", "service_id": "T01-S0001"}
    r = api.post("/evaluations", headers=headers, json={"message": own})
    assert r.status_code == 403 and reason(r) == "REPRESENTATIVE_CANNOT_EVALUATE"
    assert api.sent == []


@pytest.mark.parametrize("user, change, expected", [
    ("R101A", {"actor_id": "ADMIN01", "actor_role": "competition_admin"}, "ACTOR_MISMATCH"),  # impersonation
    ("M101", {"actor_id": "M101", "actor_role": "evaluator"}, "NOT_AN_EVALUATOR"),
    ("EVAL01", {"actor_role": "competition_admin"}, "ROLE_MISMATCH"),
    ("EVAL02", {"actor_id": "EVAL02", "team_id": "T02"}, "UNAUTHORIZED_ACTOR"),
    ("LEAGUE", {"actor_id": "LEAGUE"}, "NOT_AN_EVALUATOR"),
])
def test_evaluation_writes_checked_server_side(api, user, change, expected):
    r = api.post("/evaluations", headers=login(api, user), json={"message": {**EVAL, **change}})
    assert r.status_code == 403 and reason(r) == expected
    assert api.sent == []


def test_ready_made_score_refused_by_contract(api):
    r = api.post("/evaluations", headers=login(api, "EVAL01"), json={"message": {**EVAL, "service_score": 100}})
    assert r.status_code == 422 and reason(r) == "CONTRACT_VIOLATION"


def test_authorized_evaluator_is_accepted(api):
    r = api.post("/evaluations", headers=login(api, "EVAL01"), json={"message": EVAL})
    assert r.status_code == 202 and api.sent == [EVAL]


@pytest.mark.parametrize("user, change, status, expected", [
    ("R101A", {}, 202, None),
    ("R101B", {}, 403, "OUTSIDE_USER_SCOPE"),                          # someone else's service
    ("M202", {}, 403, "OUTSIDE_USER_SCOPE"),                           # another branch
    ("M101", {"manager_id": "M102"}, 403, "MANAGER_BRANCH_MISMATCH"),  # change of manager
    ("ADMIN01", {"branch_id": "102"}, 403, "MANAGER_BRANCH_MISMATCH"),
    ("EVAL01", {}, 403, "ROLE_CANNOT_WRITE_EVENTS"),
    ("LEAGUE", {}, 403, "ROLE_CANNOT_WRITE_EVENTS"),
])
def test_event_writes_checked_server_side(api, user, change, status, expected):
    r = api.post("/events", headers=login(api, user), json={"message": {**EVENT, **change}})
    assert r.status_code == status, r.text
    if expected:
        assert reason(r) == expected and api.sent == []
