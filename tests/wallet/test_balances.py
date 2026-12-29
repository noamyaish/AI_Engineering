import pytest

from financial_core.errors import InvalidInput, NotAuthorized
from financial_core.risk import StubRiskService
from payments import transfers
from wallet import balances


def send(conn, key, risk="ALLOW"):
    return transfers.create_transfer(
        conn, StubRiskService(conn, risk), "U-C001", receiver_customer_id="C002", amount_agorot=20_000, idempotency_key=key)


def test_balance_shows_held_money_separately(conn):
    send(conn, "a")
    shown = balances.get_balance(conn, "U-C001")
    assert (shown["posted_balance_agorot"], shown["held_agorot"], shown["available_balance_agorot"]) == (
        963_700, 20_000, 943_700)
    assert shown["deposits_principal_agorot"] == 0
    with pytest.raises(NotAuthorized):
        balances.get_balance(conn, "U-R001")


def test_history_explains_the_whole_balance(conn):
    transfer = send(conn, "a")
    transfers.approve_incoming_transfer(conn, StubRiskService(conn, "ALLOW"), "U-C002", transfer["transfer_request_id"],
                                        amount_agorot=20_000, fee_quote_version=1, fee_agorot=0)
    blocked = send(conn, "b", "BLOCK")
    for customer in ("C001", "C002"):
        rows = balances.get_transactions(conn, f"U-{customer}", limit=200)
        assert sum(r["wallet_change_agorot"] for r in rows) == balances.get_balance(conn, f"U-{customer}")["posted_balance_agorot"]
        assert len({r["operation_id"] for r in rows}) == len(rows)  # one line per operation

    sent = balances.get_transactions(conn, "U-C001", limit=2)
    assert [(r["operation_id"], r["status"], r["wallet_change_agorot"]) for r in sent] == [
        (blocked["operation_id"], "BLOCKED", 0), (transfer["operation_id"], "POSTED", -20_000)]
    received = balances.get_transactions(conn, "U-C002", limit=1)[0]
    assert (received["wallet_change_agorot"], received["other_customer_id"]) == (20_000, "C001")
    with pytest.raises(InvalidInput):
        balances.get_transactions(conn, "U-C001", limit=0)
