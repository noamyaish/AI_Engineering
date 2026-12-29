"""Application API: login, scoped Cube queries and checked writes (section 10).

The server authenticates the user, looks the identity up in the directory
(league.identity) and builds the security context itself. Every read goes to
Cube with a short-lived token signed here for that user, so Cube's row
filters apply to every query. Every write (service events, evaluation
messages) is checked here, server-side, before anything reaches Kafka:

  * the session decides who acts - actor_id / actor_role in the body must
    match it, so a request cannot act as someone else;
  * a representative never evaluates or approves, including their own service;
  * a branch manager evaluates only if also configured as an evaluator (none is);
  * events stay inside the user's scope, and a change of manager or branch
    that does not match the hierarchy is refused (same rules as Flink);
  * the contract refuses a ready-made score field.

Flink applies the same ownership and actor rules again on the stream, so a
message that bypasses this API is still rejected there.

Run: uv run uvicorn league.app_api:app --host 127.0.0.1 --port 28090
"""
from __future__ import annotations

import socket
import subprocess
import sys
import time
from typing import Any, Callable

import jwt
import requests
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel

from league import config, hierarchy
from league.config import Settings, load_settings
from league.cube_client import Cube, CubeError, issue_token
from league.identity import User, check_password, directory, session_key
from league.producer import InvalidEvent, publish, validate

AUDIENCE = "a3-bank-league-app"
SESSION_TTL = 30 * 60
CUBE_TTL = 60
EVALUATING_ROLES = {"evaluator", "competition_admin"}
EVENT_ROLES = {"representative", "branch_manager", "competition_admin"}


class Login(BaseModel):
    user_id: str
    password: str


class CubeQuery(BaseModel):
    query: dict[str, Any]


class Message(BaseModel):
    message: dict[str, Any]


def refuse(status: int, reason: str, detail: str = "") -> HTTPException:
    return HTTPException(status_code=status, detail={"reason": reason, "detail": detail})


def create_app(settings: Settings | None = None, publisher: Callable[..., list[dict]] | None = None,
               cube_factory: Callable[[str], Cube] | None = None) -> FastAPI:
    app = FastAPI(title="Bank service league API", docs_url=None, redoc_url=None, openapi_url=None)
    state: dict = {"settings": settings}
    users = directory()
    h, cases = hierarchy.load(), hierarchy.load_cases()
    bearer = HTTPBearer(auto_error=False)

    def get_settings() -> Settings:
        if state["settings"] is None:
            state["settings"] = load_settings()
        return state["settings"]

    def send(messages: list[dict], topic: str) -> list[dict]:
        return (publisher or publish)(messages, topic=topic)

    def cube_for(user: User) -> Cube:
        token = issue_token(get_settings(), user.role, user.user_id, ttl=CUBE_TTL, **user.cube_claims())
        return cube_factory(token) if cube_factory else Cube(get_settings(), token)

    def current_user(creds: HTTPAuthorizationCredentials | None = Depends(bearer)) -> User:
        if creds is None:
            raise refuse(401, "MISSING_TOKEN")
        try:
            claims = jwt.decode(creds.credentials, session_key(get_settings()), algorithms=["HS256"],
                                audience=AUDIENCE, options={"require": ["sub", "exp", "aud"]})
        except jwt.ExpiredSignatureError:
            raise refuse(401, "EXPIRED_TOKEN")
        except jwt.InvalidTokenError:
            raise refuse(401, "INVALID_TOKEN")
        user = users.get(claims["sub"])
        if user is None:
            raise refuse(401, "UNKNOWN_USER")
        return user

    @app.post("/login")
    def login(body: Login) -> dict:
        user = users.get(body.user_id)
        if user is None or not check_password(get_settings(), body.user_id, body.password):
            raise refuse(401, "BAD_CREDENTIALS")
        now = int(time.time())
        token = jwt.encode({"sub": user.user_id, "aud": AUDIENCE, "iat": now, "exp": now + SESSION_TTL},
                           session_key(get_settings()), algorithm="HS256")
        return {"token": token, "user": user.public(), "expires_in": SESSION_TTL}

    @app.get("/me")
    def me(user: User = Depends(current_user)) -> dict:
        return user.public()

    @app.get("/cube/views")
    def views(detail: bool = False, user: User = Depends(current_user)) -> dict:
        cubes = sorted(cube_for(user).meta().get("cubes", []), key=lambda c: c["name"])
        if detail:
            return {"identity": user.public(),
                    "views": [{"name": c["name"], "title": c.get("title"), "description": c.get("description")}
                              for c in cubes]}
        return {"identity": user.public(), "views": [c["name"] for c in cubes]}

    @app.get("/cube/views/{view}")
    def describe(view: str, user: User = Depends(current_user)) -> dict:
        """Members of one view, as the user's own Cube meta shows them (no other view leaks)."""
        meta = cube_for(user).meta()
        found = next((c for c in meta.get("cubes", []) if c["name"] == view), None)
        if found is None:
            raise refuse(404, "VIEW_NOT_AVAILABLE", view)

        def members(kind: str) -> list[dict]:
            return [{"name": m["name"], "title": m.get("title") or m.get("shortTitle"), "type": m.get("type"),
                     "description": m.get("description")} for m in found.get(kind, [])]
        return {"identity": user.public(), "view": view, "title": found.get("title"),
                "description": found.get("description"), "measures": members("measures"),
                "dimensions": members("dimensions")}

    @app.post("/cube/load")
    def load(body: CubeQuery, user: User = Depends(current_user)) -> dict:
        try:
            data = cube_for(user).load(body.query)
        except CubeError as exc:
            # Cube answers a member outside the user's policy with an error
            # that names it; the user gets a plain refusal.
            raise refuse(403, "CUBE_REFUSED", exc.message[:200])
        return {"identity": user.public(), "query": body.query, "data": data}

    @app.post("/events", status_code=202)
    def post_event(body: Message, user: User = Depends(current_user)) -> dict:
        event = body.message
        if user.role not in EVENT_ROLES:
            raise refuse(403, "ROLE_CANNOT_WRITE_EVENTS", user.role)
        try:
            validate(event, config.TOPIC_EVENTS)
        except InvalidEvent as exc:
            raise refuse(422, "CONTRACT_VIOLATION", str(exc)[:300])
        if user.role == "representative" and (event["team_id"], event["representative_id"]) != (
                user.team_id, user.representative_id):
            raise refuse(403, "OUTSIDE_USER_SCOPE", "a representative writes only their own services")
        if user.role == "branch_manager" and (event["team_id"], event["branch_id"]) != (user.team_id, user.branch_id):
            raise refuse(403, "OUTSIDE_USER_SCOPE", "a branch manager writes only for their own branch")
        reason = hierarchy.check_ownership(event, h, cases)
        if reason:
            raise refuse(403, reason)
        report = send([event], config.TOPIC_EVENTS)[0]
        return {"accepted": event["event_id"], "partition": report["partition"], "offset": report["offset"]}

    @app.post("/evaluations", status_code=202)
    def post_evaluation(body: Message, user: User = Depends(current_user)) -> dict:
        msg = body.message
        if msg.get("actor_id") != user.user_id:
            raise refuse(403, "ACTOR_MISMATCH", "actor_id must be the logged-in user")
        if user.role == "representative":
            raise refuse(403, "REPRESENTATIVE_CANNOT_EVALUATE")
        if user.role not in EVALUATING_ROLES:
            raise refuse(403, "NOT_AN_EVALUATOR", user.role)
        if msg.get("actor_role") != user.role:
            raise refuse(403, "ROLE_MISMATCH", "actor_role must be the logged-in user's role")
        try:
            validate(msg, config.TOPIC_EVALUATIONS)
        except InvalidEvent as exc:
            raise refuse(422, "CONTRACT_VIOLATION", str(exc)[:300])
        reason = hierarchy.check_evaluation_actor(msg, h, cases)
        if reason:
            raise refuse(403, reason)
        report = send([msg], config.TOPIC_EVALUATIONS)[0]
        return {"accepted": msg["message_id"], "partition": report["partition"], "offset": report["offset"]}

    @app.exception_handler(HTTPException)
    async def plain_errors(_request: Request, exc: HTTPException):
        return JSONResponse(status_code=exc.status_code, content={"error": exc.detail})

    return app


app = create_app()


def start_server(port: int) -> subprocess.Popen:
    """Run this API with uvicorn on 127.0.0.1:port in a child process; return it once it answers."""
    with socket.socket() as s:
        if s.connect_ex(("127.0.0.1", port)) == 0:
            raise RuntimeError(f"port {port} is busy; stop the other process or set A3_APP_PORT")
    proc = subprocess.Popen([sys.executable, "-m", "uvicorn", "league.app_api:app", "--host", "127.0.0.1",
                             "--port", str(port), "--log-level", "warning"], cwd=config.ROOT)
    for _ in range(60):
        try:
            if requests.get(f"http://127.0.0.1:{port}/me", timeout=1).status_code == 401:
                return proc
        except requests.ConnectionError:
            time.sleep(0.5)
    proc.terminate()
    raise RuntimeError("the API did not start")
