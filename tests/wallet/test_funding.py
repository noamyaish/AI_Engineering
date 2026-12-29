"""Test family 29, and the choice of funding source."""

from datetime import timedelta

import pytest

from financial_core.clock import business_now, set_clock
from financial_core.errors import InsufficientFunds, InvalidState, LimitExceeded, NotFound, StaleTerms
from tests.helpers import balance, books_stay_balanced, in_parallel  # noqa: F401 (fixture)
from wallet import funding
from wallet.gateway import SimulatedGateway

OWNER, START = "U-C007", 116_700  # card limit: 500,000 agorot


def prepare(conn, amount=50_000, key="f1"):
    return funding.prepare_card_funding(conn, OWNER, card_id="CARD-C007", amount_agorot=amount, idempotency_key=key)


def confirm(conn, request, mode="APPROVE", user=OWNER, **changes):
    shown = {"amount_agorot": request["amount_agorot"], "funding_version": 1, **changes}
    return funding.confirm_card_funding(conn, SimulatedGateway(conn, mode), user, request["card_funding_request_id"], **shown)


def card(conn):
    row = conn.execute("SELECT * FROM synthetic_cards WHERE card_id = 'CARD-C007'").fetchone()
    return row["used_credit_agorot"], row["held_credit_agorot"]


def reconcile(conn, request, mode="APPROVE"):
    return funding.reconcile_card_funding(conn, SimulatedGateway(conn, mode), request["card_funding_request_id"])


def test_confirmed_charge_credits_the_wallet_once(conn):
    request = prepare(conn)
    assert balance(conn, "C007")[0] == START and card(conn) == (0, 0)
    assert confirm(conn, request)["status"] == "POSTED"
    assert confirm(conn, request)["status"] == "POSTED"
    assert balance(conn, "C007")[0] == START + 50_000
    assert card(conn) == (50_000, 0)


def test_declined_charge_adds_nothing(conn):
    request = prepare(conn)
    assert confirm(conn, request, "DECLINE")["status"] == "DECLINED"
    assert balance(conn, "C007")[0] == START and card(conn) == (0, 0)


@pytest.mark.parametrize("problem", ["LOSE_RESPONSE", "UNREACHABLE"])
def test_unknown_result_waits_and_then_credits_once(conn, problem):
    request = prepare(conn)
    assert confirm(conn, request, problem)["status"] == "RECONCILIATION_REQUIRED"
    assert balance(conn, "C007")[0] == START
    assert card(conn) == (0, 50_000)  # still reserved
    with pytest.raises(InvalidState):
        funding.cancel_card_funding(conn, OWNER, request["card_funding_request_id"])
    set_clock(conn, "U-ADMIN-1", business_now(conn) + timedelta(days=2))  # time alone releases nothing
    in_parallel(*[lambda c: reconcile(c, request)] * 3)
    assert balance(conn, "C007")[0] == START + 50_000
    assert card(conn) == (50_000, 0)
    assert conn.execute("SELECT count(*) AS n FROM simulated_gateway_charges").fetchone()["n"] == 1


def test_stop_between_charge_and_credit_is_completed_later(conn, monkeypatch):
    request = prepare(conn)

    def broken(*args):
        raise ConnectionError("power cut")

    with monkeypatch.context() as patch:
        patch.setattr(funding, "_post", broken)
        with pytest.raises(ConnectionError):
            confirm(conn, request)
    assert balance(conn, "C007")[0] == START
    assert reconcile(conn, request) == "POSTED"
    assert balance(conn, "C007")[0] == START + 50_000


def test_refused_requests(conn):
    with pytest.raises(InsufficientFunds):
        prepare(conn, 500_001)
    with pytest.raises(NotFound):
        funding.prepare_card_funding(conn, OWNER, card_id="CARD-C001", amount_agorot=1, idempotency_key="x")
    request = prepare(conn)
    with pytest.raises(NotFound):
        confirm(conn, request, user="U-C001")
    with pytest.raises(StaleTerms):
        confirm(conn, request, amount_agorot=1)
    set_clock(conn, "U-ADMIN-1", business_now(conn) + timedelta(hours=24))
    assert confirm(conn, request)["status"] == "EXPIRED"


def test_parallel_charges_cannot_pass_the_credit_limit(conn):
    one, two = prepare(conn, 300_000, "a"), prepare(conn, 300_000, "b")
    results = in_parallel(lambda c: confirm(c, one), lambda c: confirm(c, two))
    assert sorted(type(r).__name__ for r in results) == ["InsufficientFunds", "dict"]
    assert card(conn) == (300_000, 0)


def test_unclear_charge_keeps_its_place_under_the_holding_cap(conn):
    conn.execute("UPDATE activity_limit_versions SET max_total_funds_agorot = %s", (START + 60_000,))
    confirm(conn, prepare(conn, 50_000, "a"), "LOSE_RESPONSE")
    with pytest.raises(LimitExceeded):
        confirm(conn, prepare(conn, 10_001, "b"))
    assert confirm(conn, prepare(conn, 10_000, "c"))["status"] == "POSTED"


def test_funding_sources_are_shown_separately(conn):
    sources = funding.get_funding_sources(conn, OWNER, 150_000)
    assert sources["wallet"]["available_agorot"] == START
    assert sources["funding_gap_agorot"] == 33_300
    assert sources["cards"] == [{"card_id": "CARD-C007", "available_agorot": 500_000}]
    assert sources["matured_deposits"] == []
