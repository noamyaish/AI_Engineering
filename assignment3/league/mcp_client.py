"""MCP client side: start league.mcp_server for one user and call its tools.

The server process gets a minimal environment - the API URL, the user's
session token, and what Python needs to start (PATH, HOME, locale). Nothing
from .env reaches it, so the tool server never sees the Cube signing key or
any database password.
"""
from __future__ import annotations

import json
import os
import sys
from contextlib import asynccontextmanager

from mcp import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client

from league import config

PASS_THROUGH = ("PATH", "HOME", "LANG", "LC_ALL", "TMPDIR", "SYSTEMROOT")


def server_params(api_url: str, token: str) -> StdioServerParameters:
    env = {k: os.environ[k] for k in PASS_THROUGH if k in os.environ}
    env |= {"A3_APP_URL": api_url, "A3_APP_TOKEN": token, "PYTHONPATH": str(config.ROOT)}
    return StdioServerParameters(command=sys.executable, args=["-m", "league.mcp_server"], env=env,
                                 cwd=str(config.ROOT))


@asynccontextmanager
async def session(api_url: str, token: str):
    async with stdio_client(server_params(api_url, token)) as (read, write):
        async with ClientSession(read, write) as s:
            await s.initialize()
            yield s


def tool_result(result) -> dict:
    """The tool's dict, from structured content or the JSON text block."""
    if getattr(result, "structuredContent", None):
        data = result.structuredContent
        return data.get("result", data) if set(data) == {"result"} else data
    text = "".join(getattr(c, "text", "") for c in result.content)
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return {"ok": False, "reason": "TOOL_ERROR", "detail": text[:300]}


async def list_tools(api_url: str, token: str) -> list[dict]:
    async with session(api_url, token) as s:
        tools = await s.list_tools()
        return [{"name": t.name, "description": t.description, "input_schema": t.inputSchema} for t in tools.tools]


async def call(api_url: str, token: str, name: str, arguments: dict) -> dict:
    async with session(api_url, token) as s:
        return tool_result(await s.call_tool(name, arguments))
