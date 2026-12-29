import asyncio
import secrets
import time
from unittest.mock import MagicMock

import jwt
import pytest

from auth.session import Session
from mcp_server.contracts import BalanceResult
from mcp_server.server import create_server


def signed_session(**changes):
    now = int(time.time())
    claims = dict(iss="bit-app", aud="bit-mcp", sub="U-C001", iat=now, exp=now + 300)
    claims.update(changes)
    key = secrets.token_hex(32)
    return Session(jwt.encode(claims, key, algorithm="HS256"), key)


def balance(server):
    _, result = asyncio.run(server.call_tool("get_balance", {}))
    return BalanceResult.model_validate(result)


@pytest.fixture
def connection(monkeypatch):
    connect = MagicMock()
    monkeypatch.setattr("mcp_server.wallet.connect", connect)
    return connect.return_value.__enter__.return_value


@pytest.mark.parametrize("changes", [
    {"exp": 1}, {"aud": "other"}, {"iss": "other"}, {"sub": ""}, {"iat": None},
])
def test_invalid_token_never_queries_database(connection, changes):
    result = balance(create_server(session=signed_session(**changes)))
    assert result.error.code == "UNAUTHENTICATED"
    connection.execute.assert_not_called()


def test_wrong_signature(connection):
    session = Session(signed_session().token, secrets.token_hex(32))
    assert balance(create_server(session=session)).next_action == "SIGN_IN"
    connection.execute.assert_not_called()


@pytest.mark.parametrize("role", ["ADMIN", "REPRESENTATIVE", "FRAUD_REVIEWER", "SYSTEM"])
def test_database_role_overrides_token_claim(connection, role):
    connection.execute.return_value.fetchone.return_value = {"role": role}
    result = balance(create_server(session=signed_session(role="CUSTOMER")))
    assert result.error.code == "NOT_AUTHORIZED"
    assert result.data is None
    assert connection.execute.call_count == 1


def test_customer_binding_and_deactivation(connection):
    connection.execute.return_value.fetchone.side_effect = [
        {"role": "CUSTOMER", "customer_id": "C001"},
        dict(currency="ILS", posted_agorot=300, reserved_agorot=20, available_agorot=280),
        None,  # The same user is no longer active on the next call.
    ]
    server = create_server(session=signed_session(customer_id="C002"))
    result = balance(server)
    assert result.source == "WALLET"
    assert result.data.available_agorot == 280
    assert connection.execute.call_args.args[1] == ("U-C001", "C001")
    assert balance(server).error.code == "NOT_AUTHORIZED"
