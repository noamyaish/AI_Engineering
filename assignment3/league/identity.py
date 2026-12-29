"""Demo user directory and the server-side security context (section 10).

Every identity comes from data/hierarchy.json: branch managers, representatives,
evaluators, the competition admin, plus one league viewer. The server looks
the user up after login and builds the context (user, role, scope) from this
directory; nothing the client sends - a form field, a query filter, a JSON
field or chat text - can choose or widen it.

Keys. Two keys are derived from A3_CUBE_API_SECRET with HMAC and a fixed
label, so .env needs no new entry:
  * the application session key - signs the app's own login tokens. It is not
    the Cube key, so an app session token is not a valid Cube token and the
    app never hands the Cube signing key to a client or a tool server;
  * the demo password key - each demo user's password is
    HMAC(key, user_id). Demo identities only (section 7: official approvals
    belong to the lecturer). List them locally with
        uv run python -m league.identity --show-passwords
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import sys
from dataclasses import asdict, dataclass, field

from league import hierarchy
from league.config import Settings, load_settings

LEAGUE_VIEWER_ID = "LEAGUE"


@dataclass(frozen=True)
class User:
    user_id: str
    role: str
    name: str
    team_id: str | None = None
    branch_id: str | None = None
    representative_id: str | None = None
    teams: tuple[str, ...] = field(default_factory=tuple)

    def cube_claims(self) -> dict:
        """The claims Cube's row filters read (validated again in cube/cube.js)."""
        claims: dict = {}
        if self.role in ("branch_manager", "representative"):
            claims["team_id"] = self.team_id
        if self.role == "branch_manager":
            claims["branch_id"] = self.branch_id
        if self.role == "representative":
            claims["representative_id"] = self.representative_id
        if self.role == "evaluator":
            claims["teams"] = list(self.teams)
        return claims

    def public(self) -> dict:
        """What may be shown to the user and written to evidence (no secrets)."""
        out = {k: v for k, v in asdict(self).items() if v not in (None, ())}
        if self.teams:
            out["teams"] = list(self.teams)
        return out


def directory(h: dict | None = None) -> dict[str, User]:
    h = h or hierarchy.load()
    branch_team = {b["branch_id"]: b["team_id"] for b in h["branches"]}
    manager_branch = {m["manager_id"]: m["branch_id"] for m in h["managers"]}
    users: dict[str, User] = {}
    for m in h["managers"]:
        users[m["manager_id"]] = User(m["manager_id"], "branch_manager", m["manager_name"],
                                      team_id=branch_team[m["branch_id"]], branch_id=m["branch_id"])
    for r in h["representatives"]:
        branch = manager_branch[r["manager_id"]]
        users[r["representative_id"]] = User(r["representative_id"], "representative", r["representative_name"],
                                             team_id=branch_team[branch], branch_id=branch,
                                             representative_id=r["representative_id"])
    for e in h["evaluators"]:
        users[e["evaluator_id"]] = User(e["evaluator_id"], e["role"], e["evaluator_name"], teams=tuple(e["teams"]))
    users[LEAGUE_VIEWER_ID] = User(LEAGUE_VIEWER_ID, "league_viewer", "צופה בליגה")
    return users


def _derive(settings: Settings, label: str) -> bytes:
    return hmac.new(settings.cube_api_secret.encode(), f"a3-bank-league/{label}/v1".encode(), hashlib.sha256).digest()


def session_key(settings: Settings) -> bytes:
    return _derive(settings, "app-session")


def demo_password(settings: Settings, user_id: str) -> str:
    raw = hmac.new(_derive(settings, "demo-password"), user_id.encode(), hashlib.sha256).digest()
    return base64.urlsafe_b64encode(raw).decode()[:16]


def check_password(settings: Settings, user_id: str, password: str) -> bool:
    return hmac.compare_digest(demo_password(settings, user_id), password or "")


def main(argv: list[str]) -> int:
    show = "--show-passwords" in argv
    settings = load_settings() if show else None
    for user in directory().values():
        row = user.public()
        if show:
            row["password"] = demo_password(settings, user.user_id)
        print(json.dumps(row, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
