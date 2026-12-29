import asyncio
import secrets
from unittest.mock import MagicMock

import jwt
import pytest
from mcp.shared.memory import create_connected_server_and_client_session

from auth import demo_login
from auth.session import Session, Unauthenticated
from mcp_server.contracts import BalanceResult
from mcp_server.server import create_server


@pytest.fixture
def demo(monkeypatch):
    settings = {"BIT_SESSION_KEY": secrets.token_hex(32), "BIT_DEMO_USERS": "U-C001, U-C002"}
    monkeypatch.setattr(demo_login, "dotenv_values", lambda *a, **kw: settings)
    connect = MagicMock()
    monkeypatch.setattr(demo_login, "connect", connect)
    monkeypatch.setattr("mcp_server.wallet.connect", connect)
    return settings, connect.return_value.__enter__.return_value


@pytest.mark.parametrize("user", ["", "U-ADMIN-1", "U-C003", "U-C00"])
def test_only_explicit_demo_users(demo, user):
    _, conn = demo
    with pytest.raises(Unauthenticated):
        demo_login.login(user)
    conn.execute.assert_not_called()


@pytest.mark.parametrize("setting", ["BIT_SESSION_KEY", "BIT_DEMO_USERS"])
def test_missing_configuration_disables_login(demo, setting):
    settings, conn = demo
    del settings[setting]
    with pytest.raises(Unauthenticated):
        demo_login.login("U-C001")
    conn.execute.assert_not_called()


def test_no_eligible_user(demo):
    _, conn = demo
    conn.execute.return_value.fetchone.return_value = None
    with pytest.raises(Unauthenticated):
        demo_login.login("U-C001")


def test_login_to_mcp_balance(demo):
    settings, conn = demo
    conn.execute.return_value.fetchone.side_effect = [
        {"user_id": "U-C002"},
        {"role": "CUSTOMER", "customer_id": "C002"},
        dict(currency="ILS", posted_agorot=5000, reserved_agorot=800, available_agorot=4200),
    ]
    token = demo_login.login("U-C002")
    key = settings["BIT_SESSION_KEY"]
    claims = jwt.decode(token, key, algorithms=["HS256"], audience="bit-mcp", issuer="bit-app")
    assert claims["exp"] - claims["iat"] == 300
    assert "role" not in claims and "customer_id" not in claims
    server = create_server(session=Session(token, key))

    async def check():
        async with create_connected_server_and_client_session(server) as client:
            assert [tool.name for tool in (await client.list_tools()).tools] == ["get_balance"]
            assert (await client.call_tool("get_balance", {"user_id": "U-C001"})).isError
            response = await client.call_tool("get_balance", {})
            result = BalanceResult.model_validate(response.structuredContent)
            assert result.source == "WALLET"
            assert result.data.available_agorot == 4200
            assert token not in result.model_dump_json()

    asyncio.run(check())
    assert conn.execute.call_args.args[1] == ("U-C002", "C002")
