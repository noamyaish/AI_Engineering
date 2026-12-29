"""MCP server: discover the semantic layer and run scoped Cube queries (section 11).

Tools
  list_views     the views (trays) this user may read, with Hebrew titles
  describe_view  the measures and dimensions of one view, with descriptions
  run_query      a bounded semantic query on one view

The server holds no signing key and reads no .env. It is started per user
with two environment variables only:
  A3_APP_URL    the application API (league.app_api)
  A3_APP_TOKEN  that user's login session token (30 minutes)
Every tool call goes to the API with that token; the API builds the security
context from its own directory and signs a short Cube token, and Cube's row
filters apply. So the tool server - and the language model behind it - can
neither choose nor widen the identity, whatever the question says.

Run (stdio): A3_APP_URL=... A3_APP_TOKEN=... uv run python -m league.mcp_server
"""
from __future__ import annotations

import os

import requests
from mcp.server.fastmcp import FastMCP

MAX_ROWS = 200
OPERATORS = {"equals", "notEquals", "contains", "notContains", "gt", "gte", "lt", "lte", "set", "notSet"}

mcp = FastMCP("bank-service-league", log_level="WARNING")


def _api(method: str, path: str, body: dict | None = None, params: dict | None = None) -> dict:
    url = os.environ["A3_APP_URL"].rstrip("/") + path
    r = requests.request(method, url, json=body, params=params, timeout=120,
                         headers={"Authorization": "Bearer " + os.environ["A3_APP_TOKEN"]})
    payload = r.json() if r.content else {}
    if not r.ok:
        err = payload.get("error") if isinstance(payload, dict) else None
        return {"ok": False, "status": r.status_code,
                "reason": err.get("reason") if isinstance(err, dict) else str(err or r.text[:200]),
                "detail": err.get("detail") if isinstance(err, dict) else None}
    return {"ok": True, **payload}


def _member(view: str, name: str) -> str:
    """Accept 'league_score' or 'TeamLeague.league_score'; refuse members of other views."""
    if "." in name:
        prefix, _, short = name.partition(".")
        if prefix != view:
            raise ValueError(f"member {name} is not in view {view}")
        name = short
    if not name.replace("_", "").isalnum():
        raise ValueError(f"invalid member name {name!r}")
    return f"{view}.{name}"


def build_query(view: str, measures: list[str] | None = None, dimensions: list[str] | None = None,
                filters: list[dict] | None = None, order: dict[str, str] | None = None, limit: int = 100) -> dict:
    if not view.isidentifier():
        raise ValueError(f"invalid view name {view!r}")
    query: dict = {"limit": max(1, min(int(limit), MAX_ROWS))}
    if measures:
        query["measures"] = [_member(view, m) for m in measures]
    if dimensions:
        query["dimensions"] = [_member(view, d) for d in dimensions]
    if not measures and not dimensions:
        raise ValueError("ask for at least one measure or dimension")
    if filters:
        out = []
        for f in filters:
            op = f.get("operator", "equals")
            if op not in OPERATORS:
                raise ValueError(f"operator {op!r} is not allowed")
            item = {"member": _member(view, f["member"]), "operator": op}
            if op not in ("set", "notSet"):
                item["values"] = [str(v) for v in f.get("values", [])]
            out.append(item)
        query["filters"] = out
    if order:
        query["order"] = {_member(view, k): ("desc" if str(v).lower() == "desc" else "asc") for k, v in order.items()}
    return query


def split_members(view: str, described: dict, names: list[str]) -> tuple[list[str], list[str]]:
    """Put each requested member where the view defines it (a model may list a measure as a dimension)."""
    kinds = {m["name"]: "measure" for m in described.get("measures", [])}
    kinds |= {m["name"]: "dimension" for m in described.get("dimensions", [])}
    measures, dimensions = [], []
    for name in dict.fromkeys(names):
        full = _member(view, name)
        if full not in kinds:
            raise ValueError(f"{full} is not a member of {view}; call describe_view")
        (measures if kinds[full] == "measure" else dimensions).append(full)
    return measures, dimensions


def rank_note(query: dict, rows: list[dict]) -> str | None:
    """Say which teams hold which place, straight from Cube's league_rank.

    Equal scores do not mean a shared place (section 8 has tie-breakers), and a
    language model tends to confuse the two. Only for a full, unfiltered league.
    """
    key, name = "TeamLeague.league_rank", "TeamLeague.team_name"
    if query.get("filters") or len(rows) >= query["limit"] or not rows or not all(key in r and name in r for r in rows):
        return None
    places: dict[int, list[str]] = {}
    for r in rows:
        places.setdefault(int(float(r[key])), []).append(str(r[name]))
    return "; ".join(f"מקום {p}: " + (f"{t[0]} בלבד" if len(t) == 1 else "במשותף " + ", ".join(t))
                     for p, t in sorted(places.items()))


@mcp.tool()
def list_views() -> dict:
    """List the data views (מגשים) the logged-in user may read, with Hebrew titles and descriptions."""
    return _api("GET", "/cube/views", params={"detail": "true"})


@mcp.tool()
def describe_view(view: str) -> dict:
    """Describe one view: its measures (מדדים) and dimensions (שדות), with types and Hebrew descriptions."""
    return _api("GET", f"/cube/views/{view}")


@mcp.tool()
def run_query(view: str, measures: list[str] = [], dimensions: list[str] = [],  # noqa: B006 (schema defaults)
              filters: list[dict] = [], order: dict[str, str] = {}, limit: int = 100) -> dict:
    """Run a semantic query on one view and return its rows.

    view: a view name from list_views, e.g. "TeamLeague".
    measures / dimensions: member names of that view, e.g. ["league_score"], ["team_name"].
    filters: [{"member": "status", "operator": "equals", "values": ["closed"]}].
    order: {"league_rank": "asc"}. limit: at most 200 rows.
    The user's permissions are applied by the server; a filter can narrow the result but never widen it.
    """
    described = _api("GET", f"/cube/views/{view}")
    if not described.get("ok"):
        return described  # the view is not available to this user
    try:
        measures, dimensions = split_members(view, described, list(measures) + list(dimensions))
        query = build_query(view, measures, dimensions, filters, order, limit)
    except (ValueError, KeyError, TypeError) as exc:
        return {"ok": False, "reason": "INVALID_QUERY", "detail": str(exc)}
    result = _api("POST", "/cube/load", {"query": query})
    if result.get("ok"):
        result["row_count"] = len(result.get("data", []))
        note = rank_note(query, result.get("data", []))
        if note:
            result["rank_note"] = note
    return result


if __name__ == "__main__":
    mcp.run()
