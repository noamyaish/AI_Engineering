"""Test families 22 and 30, and the deposit part of 28. Offers are inserted directly, as the offers service will."""

from datetime import timedelta

import pytest

from deposits import deposits
from financial_core.clock import business_now, set_clock
from financial_core.errors import (
    InformationRequired, InsufficientFunds, InvalidInput, InvalidState, LimitExceeded, NotFound, StaleTerms,
)
from financial_core.risk import StubRiskService
from payments import transfers
from tests.helpers import balance, books_stay_balanced, in_parallel  # noqa: F401 (fixture)
from wallet import funding, withdrawals

OWNER, START = "U-C001", 963_700  # must keep 250,000 + 120,000 liquid


def offer(conn, principal=100_000, product="DP030", interest=300, offer_id="OF1", rep="U-R001", accepted=True):
    conn.execute(
        """INSERT INTO offers (offer_id, offer_version, offer_type, customer_id, status, deposit_product_id,
               deposit_product_version, principal_agorot, expected_interest_agorot, liquidity_preference_version,
               terms_version, policy_version, trigger_rule, created_at, expires_at)
           VALUES (%s, 1, 'DEPOSIT', 'C001', 'CUSTOMER_ACCEPTED', %s, '2026.12.1', %s, %s, 1, '2026.12.1',
                   '2026.12.1', 'TEST', business_now(), business_now() + interval '1 day')""",
        (offer_id, product, principal, interest))
    for kind, user, decision in [("REP", rep, "REP_APPROVED"), ("CUSTOMER", OWNER, "CUSTOMER_ACCEPTED")][:1 + accepted]:
        conn.execute(
            """INSERT INTO human_decisions (decision_id, offer_id, offer_version, actor_type, actor_id, decision,
                   decided_at, evidence_reference) VALUES (%s, %s, 1, %s, %s, %s, business_now(), %s)""",
            (f"{offer_id}-{kind}", offer_id, kind, user, decision, f"EV-{offer_id}-{kind}"))
    return offer_id


def open_one(conn, **terms):
    return deposits.open_deposit(conn, OWNER, offer(conn, **terms), 1)


def pass_days(conn, days):
    set_clock(conn, "U-ADMIN-1", business_now(conn) + timedelta(days=days))


@pytest.mark.parametrize("principal, bps, days, interest", [
    (100_000, 365, 30, 300), (100_000, 200, 7, 38), (100_000, 400, 90, 986), (5_000, 365, 1, 1), (4_999, 365, 1, 0)])
def test_interest_formula(principal, bps, days, interest):
    assert deposits.deposit_interest(principal, bps, days) == interest


def test_open_and_redeem_in_full(conn):
    deposit = open_one(conn)
    assert deposits.open_deposit(conn, OWNER, "OF1", 1)["deposit_position_id"] == deposit["deposit_position_id"]
    assert balance(conn, "C001") == (START - 100_000, 0, START - 100_000)
    assert deposit["expected_interest_agorot"] == 300  # shown, but not in the wallet
    with pytest.raises(InvalidState):
        deposits.redeem_deposit(conn, OWNER, deposit["deposit_position_id"])
    with pytest.raises(NotFound):
        deposits.redeem_deposit(conn, "U-C002", deposit["deposit_position_id"])

    pass_days(conn, 45)  # late redemption adds no interest
    sources = funding.get_funding_sources(conn, OWNER, 0)["matured_deposits"]
    assert [s["available_agorot"] for s in sources] == [100_300]
    in_parallel(*[lambda c: deposits.redeem_deposit(c, OWNER, deposit["deposit_position_id"])] * 2,
                *[deposits.mature_deposits] * 2)
    assert balance(conn, "C001")[0] == START + 300
    assert deposits.get_deposits(conn, OWNER)[0]["status"] == "MATURED"
    assert funding.get_funding_sources(conn, OWNER, 0)["matured_deposits"] == []  # not counted twice


def test_liquidity_rules(conn):
    assert deposits.check_deposit(conn, "C001", "DP030", 100_000)["allowed_agorot"] == 593_700
    with pytest.raises(InsufficientFunds):
        deposits.check_deposit(conn, "C001", "DP030", 593_701)
    with pytest.raises(InvalidState):  # does not agree to lock money
        deposits.check_deposit(conn, "C003", "DP007", 10_000)
    with pytest.raises(InvalidState):  # agrees to 7 days only
        deposits.check_deposit(conn, "C004", "DP030", 50_000)
    with pytest.raises(InformationRequired) as error:
        deposits.check_deposit(conn, "C010", "DP007", 10_000)
    assert "allow_locked_deposit" in error.value.details["missing"]
    for amount in (49_999, 3_000_001, 0):
        with pytest.raises(InvalidInput):
            deposits.check_deposit(conn, "C001", "DP030", amount)


def test_both_approvals_are_required(conn):
    with pytest.raises(InvalidState):
        open_one(conn, accepted=False)
    with pytest.raises(InvalidState):  # representative of another branch
        open_one(conn, offer_id="OF2", rep="U-R003")
    with pytest.raises(NotFound):
        deposits.open_deposit(conn, "U-C002", "OF1", 1)
    with pytest.raises(StaleTerms):  # the approved interest is not the real one
        open_one(conn, offer_id="OF3", interest=999)
    assert balance(conn, "C001")[0] == START


def test_liquidity_is_checked_again_at_opening(conn):
    ready = offer(conn, principal=590_000, interest=1_770)
    transfers.create_transfer(conn, StubRiskService(conn, "ALLOW"), OWNER, receiver_customer_id="C002",
                              amount_agorot=10_000, idempotency_key="t")
    with pytest.raises(InsufficientFunds):
        deposits.open_deposit(conn, OWNER, ready, 1)


def test_deposit_and_withdrawal_cannot_use_the_same_money(conn):
    ready = offer(conn, principal=500_000, interest=1_500)
    request = withdrawals.prepare_withdrawal(conn, OWNER, amount_agorot=900_000, idempotency_key="w")
    results = in_parallel(
        lambda c: deposits.open_deposit(c, OWNER, ready, 1),
        lambda c: withdrawals.confirm_withdrawal(c, OWNER, request["withdrawal_request_id"], amount_agorot=900_000,
                                                 withdrawal_version=1))
    assert sorted(type(r).__name__ for r in results) == ["InsufficientFunds", "dict"]


def test_future_interest_needs_room_under_the_cap(conn):
    conn.execute("UPDATE activity_limit_versions SET max_total_funds_agorot = %s", (START + 299,))
    with pytest.raises(LimitExceeded):
        open_one(conn)
    conn.execute("UPDATE activity_limit_versions SET max_total_funds_agorot = %s", (START + 300,))
    assert deposits.open_deposit(conn, OWNER, "OF1", 1)["status"] == "OPEN"


def test_matured_deposit_can_fund_a_transfer(conn):
    deposit = open_one(conn, principal=500_000, interest=1_500)
    pass_days(conn, 30)
    request = withdrawals.prepare_withdrawal(conn, OWNER, amount_agorot=400_000, idempotency_key="w")
    withdrawals.confirm_withdrawal(conn, OWNER, request["withdrawal_request_id"], amount_agorot=400_000, withdrawal_version=1)

    def send():
        return transfers.create_transfer(conn, StubRiskService(conn, "ALLOW"), OWNER, receiver_customer_id="C002",
                                         amount_agorot=100_000, idempotency_key="t")

    with pytest.raises(InsufficientFunds):  # the matured deposit is offered, but never used automatically
        send()
    assert funding.get_funding_sources(conn, OWNER, 100_000)["funding_gap_agorot"] == 36_300
    deposits.redeem_deposit(conn, OWNER, deposit["deposit_position_id"])
    transfer = send()
    assert transfer["status"] == "PENDING_RECIPIENT"  # funding does not replace the recipient's approval
    transfers.cancel_transfer(conn, OWNER, transfer["transfer_request_id"])
    assert balance(conn, "C001") == (START + 1_500, 400_000, START + 1_500 - 400_000)  # the money stays in the wallet
