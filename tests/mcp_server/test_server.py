import asyncio
import sys

import pytest
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from pydantic import ValidationError

from mcp_server.contracts import Balance, BalanceResult, Catalog
from mcp_server.server import create_server


def test_mcp_session():
    asyncio.run(check_session(["--demo"]))


def test_direct_call_without_session():
    asyncio.run(check_session([]))


async def check_session(flags):
    params = StdioServerParameters(command=sys.executable, args=["-m", "mcp_server.server", *flags])
    async with stdio_client(params) as streams, ClientSession(*streams) as client:
        await client.initialize()
        tools = (await client.list_tools()).tools
        assert [tool.name for tool in tools] == ["get_balance"]
        assert tools[0].inputSchema["properties"] == {}
        assert tools[0].outputSchema
        response = await client.call_tool("get_balance", {})
        assert not response.isError
        result = BalanceResult.model_validate(response.structuredContent)
        if flags:
            assert result.source == "MOCK"
            assert result.data.available_agorot == 85_000
        else:
            assert result.error.code == "UNAUTHENTICATED"
            assert result.data is None
        for key in ("user_id", "customer_id", "role", "wallet_id"):
            assert (await client.call_tool("get_balance", {key: "forged"})).isError

        resource, = (await client.list_resources()).resources
        assert str(resource.uri) == "bit://catalog/products"
        content, = (await client.read_resource(resource.uri)).contents
        assert Catalog.model_validate_json(content.text).products[0].name_he == "העברה דיגיטלית"
        assert (await client.call_tool("confirm_transfer", {})).isError


def test_timeout_returns_safe_error(monkeypatch):
    from auth.session import Session

    def unavailable(session):
        raise TimeoutError("private details")

    monkeypatch.setattr("mcp_server.server.read_wallet", unavailable)
    server = create_server(session=Session("", ""))
    _, payload = asyncio.run(server.call_tool("get_balance", {}))
    result = BalanceResult.model_validate(payload)
    assert result.error.code == "SERVICE_UNAVAILABLE"
    assert result.data is None
    assert "private details" not in result.model_dump_json()


@pytest.mark.parametrize("available", [-1, 85.0, "85", 86, True])
def test_invalid_balance(available):
    with pytest.raises(ValidationError):
        Balance(posted_agorot=100, reserved_agorot=15, available_agorot=available)
