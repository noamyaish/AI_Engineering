"""Server-side Cube REST client.

Tokens are signed here with CUBEJS_API_SECRET from .env; the secret never
leaves the server process, and the claims (role, team, branch) come from
this code, not from user input. Per-user identities and their claims come
from league.identity (stage 5).
"""
from __future__ import annotations

import time

import jwt
import requests

from league.config import Settings


class CubeError(RuntimeError):
    def __init__(self, status: int, message: str):
        super().__init__(f"Cube {status}: {message}")
        self.status = status
        self.message = message


def issue_token(settings: Settings, role: str, sub: str, ttl: int = 300, **claims) -> str:
    now = int(time.time())
    payload = {"sub": sub, "groups": [role], "iat": now, "exp": now + ttl, **claims}
    return jwt.encode(payload, settings.cube_api_secret, algorithm="HS256")


class Cube:
    def __init__(self, settings: Settings, token: str):
        self.base = settings.cube_url + "/cubejs-api/v1"
        self.headers = {"Authorization": token}

    def meta(self) -> dict:
        r = requests.get(self.base + "/meta", headers=self.headers, timeout=30)
        if not r.ok:
            raise CubeError(r.status_code, r.text[:500])
        return r.json()

    def load(self, query: dict, timeout: float = 120) -> list[dict]:
        """POST /load; Cube answers 'Continue wait' while the query runs."""
        deadline = time.monotonic() + timeout
        while True:
            r = requests.post(self.base + "/load", headers=self.headers, json={"query": query}, timeout=60)
            body = r.json() if r.content else {}
            if r.ok and body.get("error") != "Continue wait":
                return body["data"]
            if body.get("error") == "Continue wait" and time.monotonic() < deadline:
                time.sleep(0.5)
                continue
            raise CubeError(r.status_code, str(body.get("error") or r.text)[:500])
