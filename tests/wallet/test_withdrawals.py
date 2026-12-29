"""Test family 27, and the withdrawal part of 28."""

from datetime import timedelta

import pytest

from financial_core.clock import business_now, set_clock
from financial_core.errors import InsufficientFunds, InvalidInput, InvalidState, NotAuthorized, NotFound, StaleTerms
from financial_core.risk import StubRiskService
from payments import transfers
from tests.helpers import balance, books_stay_balanced, in_parallel  # noqa: F401 (fixture)
from wallet import withdrawals

OWNER = "U-C007"  # 1,167 ILS


def prepare(conn, amount=30_000, key="w1"):
    return withdrawals.prepare_withdrawal(conn, OWNER, amount_agorot=amount, idempotency_key=key)


def confirm(conn, request, user=OWNER, **changes):
    shown = {"amount_agorot": request["amount_agorot"], "withdrawal_version": 1, **changes}
    return withdrawals.confirm_withdrawal(conn, user, request["withdrawal_request_id"], **shown)


def review(conn, request, decision, reviewer="U-FRAUD-1"):
    conn.execute(
        """UPDATE fraud_reviews SET review_status = 'RESOLVED', resolved_at = business_now(), reviewer_user_id = %s,
               reviewer_decision = %s, reason = 'checked' WHERE operation_id = %s AND review_status = 'OPEN'""",
        (reviewer, decision, request["operation_id"]))
    return withdrawals.continue_after_review(conn, request["withdrawal_request_id"])


def test_full_withdrawal(conn):
    request = prepare(conn)
    assert (request["fee_agorot"], request["available_after_agorot"]) == (0, 86_700)
    assert balance(conn, "C007") == (116_700, 0, 116_700)  # nothing is held before approval

    assert confirm(conn, request)["next_action"] == "FRAUD_REVIEW"
    assert balance(conn, "C007") == (116_700, 30_000, 86_700)
    risk = conn.execute("SELECT * FROM fraud_risk_assessments").fetchone()
    assert (risk["decision"], risk["model_score"], risk["reason_codes_json"]) == ("REVIEW", None, ["UNSUPPORTED_OPERATION"])
    with pytest.raises(InvalidState):
        withdrawals.continue_after_review(conn, request["withdrawal_request_id"])

    assert review(conn, request, "ALLOW") == "POSTED"
    assert withdrawals.continue_after_review(conn, request["withdrawal_request_id"]) == "POSTED"  # no second charge
    assert balance(conn, "C007") == (86_700, 0, 86_700)
    assert withdrawals.get_withdrawal_status(conn, OWNER, request["withdrawal_request_id"])["reference"]
    external = conn.execute("SELECT posted_balance_agorot AS b FROM accounts WHERE account_id = 'SYS-WITHDRAWAL-EXTERNAL'")
    assert external.fetchone()["b"] == 30_000


def test_refused_requests(conn):
    with pytest.raises(InvalidInput):
        prepare(conn, 0)
    with pytest.raises(InsufficientFunds) as error:
        prepare(conn, 116_701)
    assert error.value.details["available_agorot"] == 116_700
    request = prepare(conn)
    assert prepare(conn)["withdrawal_request_id"] == request["withdrawal_request_id"]
    with pytest.raises(NotFound):
        confirm(conn, request, user="U-C001")
    for change in ({"amount_agorot": 1}, {"withdrawal_version": 2}):
        with pytest.raises(StaleTerms):
            confirm(conn, request, **change)


def test_only_a_fraud_reviewer_can_allow(conn):
    request = prepare(conn)
    confirm(conn, request)
    with pytest.raises(NotAuthorized):
        review(conn, request, "ALLOW", reviewer="U-R001")
    assert balance(conn, "C007")[0] == 116_700


@pytest.mark.parametrize("status", ["REJECTED", "CANCELLED", "EXPIRED"])
def test_closing_releases_the_money(conn, status):
    request = prepare(conn)
    confirm(conn, request)
    if status == "CANCELLED":
        withdrawals.cancel_withdrawal(conn, OWNER, request["withdrawal_request_id"])
    elif status == "EXPIRED":
        set_clock(conn, "U-ADMIN-1", business_now(conn) + timedelta(hours=24))
    assert review(conn, request, "BLOCK" if status == "REJECTED" else "ALLOW") == status  # a late ALLOW changes nothing
    assert balance(conn, "C007") == (116_700, 0, 116_700)


def test_withdrawal_and_transfer_cannot_use_the_same_money(conn):
    request = prepare(conn, 90_000)
    results = in_parallel(
        lambda c: confirm(c, request),
        lambda c: transfers.create_transfer(c, StubRiskService(c, "ALLOW"), OWNER, receiver_customer_id="C002",
                                            amount_agorot=90_000, idempotency_key="t"))
    assert sorted(type(r).__name__ for r in results) == ["InsufficientFunds", "dict"]
    assert balance(conn, "C007") == (116_700, 90_000, 26_700)


def test_cancel_against_review_has_one_winner(conn):
    request = prepare(conn)
    confirm(conn, request)
    in_parallel(lambda c: review(c, request, "ALLOW"),
                lambda c: withdrawals.cancel_withdrawal(c, OWNER, request["withdrawal_request_id"]))
    status = withdrawals.get_withdrawal_status(conn, OWNER, request["withdrawal_request_id"])["status"]
    assert (status, balance(conn, "C007")) in [
        ("POSTED", (86_700, 0, 86_700)), ("CANCELLED", (116_700, 0, 116_700))]
