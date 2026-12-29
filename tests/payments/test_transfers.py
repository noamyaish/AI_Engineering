"""Test families 2-10, 12-14, 16, 31 and 32 for transfers. Risk decisions come from a declared stub."""

import threading
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from database.connection import connect
from financial_core.clock import business_now, set_clock
from financial_core.errors import (
    InsufficientFunds, InvalidInput, InvalidState, LimitExceeded, NotAuthorized, NotFound, StaleTerms,
)
from financial_core.fees import recipient_fee
from financial_core.risk import StubRiskService
from payments import requests, transfers

SENDER, RECEIVER, OTHER = "U-C001", "U-C002", "U-C003"


def allow(conn):
    return StubRiskService(conn, "ALLOW")


def create(conn, amount=20_000, key="k1", risk=None, sender=SENDER, receiver="C002"):
    return transfers.create_transfer(
        conn, risk or allow(conn), sender, receiver_customer_id=receiver, amount_agorot=amount, idempotency_key=key)


def approve(conn, transfer, risk=None, user=None, **changes):
    recipient = f"U-{transfer['receiver_customer_id']}"
    user = user or recipient
    fee = transfers.get_transfer(conn, recipient, transfer["transfer_request_id"])["recipient_fee"]
    shown = {"amount_agorot": transfer["amount_agorot"], "fee_quote_version": fee["quote_version"],
             "fee_agorot": fee["fee_agorot"], **changes}
    return transfers.approve_incoming_transfer(conn, risk or allow(conn), user, transfer["transfer_request_id"], **shown)


def balance(conn, customer):
    row = conn.execute("SELECT * FROM wallet_balances WHERE customer_id = %s", (customer,)).fetchone()
    return row["posted_balance_agorot"], row["held_agorot"], row["available_balance_agorot"]


def set_received(conn, customer, amount):
    year = conn.execute("SELECT extract(year FROM business_now() AT TIME ZONE 'Asia/Jerusalem')::int AS y").fetchone()["y"]
    conn.execute("INSERT INTO activity_counters VALUES (%s, 'BIT_P2P', 'RECEIVE_YEAR', %s, %s)", (customer, str(year), amount))


def open_first_window(conn, customer):
    """Pretend the first 24 hours ended long ago, so only the regular limits apply."""
    conn.execute(
        """INSERT INTO first_transfer_windows VALUES (%s, 'BIT_P2P', business_now() - interval '3 days',
               business_now() - interval '2 days', 100)""", (customer,))


def count(conn, table):
    return conn.execute(f"SELECT count(*) AS n FROM {table}").fetchone()["n"]


def resolve_review(conn, transfer, decision, reviewer="U-FRAUD-1"):
    conn.execute(
        """UPDATE fraud_reviews SET review_status = 'RESOLVED', resolved_at = business_now(), reviewer_user_id = %s,
               reviewer_decision = %s, reason = 'checked' WHERE operation_id = %s AND review_status = 'OPEN'""",
        (reviewer, decision, transfer["operation_id"]))
    return transfers.continue_after_review(conn, transfer["transfer_request_id"])


@pytest.fixture(autouse=True)
def books_stay_balanced(conn):
    """After every test: wallets match the ledger and all accounts together sum to zero."""
    yield
    assert conn.execute("SELECT sum(posted_balance_agorot) AS s FROM accounts").fetchone()["s"] == 0
    assert conn.execute(
        """SELECT account_id FROM accounts a LEFT JOIN ledger_entries e USING (account_id) GROUP BY account_id
           HAVING a.posted_balance_agorot <> coalesce(sum(e.amount_agorot), 0)""").fetchall() == []


# ---------- 2: input ----------

@pytest.mark.parametrize("amount", [0, -1, 10.5, "100", True, None])
def test_invalid_amounts_are_refused(conn, amount):
    with pytest.raises(InvalidInput):
        create(conn, amount)


@pytest.mark.parametrize("receiver", ["C001", "C999", None])
def test_invalid_recipients_are_refused(conn, receiver):
    with pytest.raises(InvalidInput):
        create(conn, receiver=receiver)


def test_missing_funds_are_refused_and_leave_nothing(conn):
    before = count(conn, "operations")
    with pytest.raises(InsufficientFunds) as error:
        create(conn, 120_000, sender="U-C007")
    assert error.value.details == {"available_agorot": 116_700, "funding_gap_agorot": 3_300}
    assert count(conn, "operations") == before


# ---------- 3, 4: before and after the recipient's approval ----------

def test_before_approval_money_is_only_held(conn):
    posted, _, _ = balance(conn, "C001")
    receiver_before = balance(conn, "C002")
    transfer = create(conn)
    assert (transfer["status"], transfer["next_action"]) == ("PENDING_RECIPIENT", "RECIPIENT_APPROVAL")
    assert balance(conn, "C001") == (posted, 20_000, posted - 20_000)
    assert balance(conn, "C002") == receiver_before
    assert count(conn, "fee_accruals") == 0


def test_approval_posts_everything_once(conn):
    sender_before, receiver_before = balance(conn, "C001")[0], balance(conn, "C002")[0]
    transfer = create(conn)
    result = approve(conn, transfer)
    assert result["status"] == "POSTED"
    assert balance(conn, "C001") == (sender_before - 20_000, 0, sender_before - 20_000)
    assert balance(conn, "C002")[0] == receiver_before + 20_000
    counters = {(r["customer_id"], r["counter_type"]): r["amount_agorot"]
                for r in conn.execute("SELECT * FROM activity_counters")}
    assert counters == {("C001", "SEND_DAY"): 20_000, ("C001", "SEND_MONTH"): 20_000, ("C002", "RECEIVE_YEAR"): 20_000}
    assert conn.execute("SELECT status, fee_amount_agorot AS fee FROM fee_accruals").fetchall() == [{"status": "NO_FEE", "fee": 0}]
    events = [r["event_type"] for r in conn.execute(
        "SELECT event_type FROM outbox_events WHERE operation_id = %s ORDER BY event_sequence", (transfer["operation_id"],))]
    assert events == ["TRANSFER_PENDING_RECIPIENT", "FEE_ACCRUED", "TRANSFER_POSTED"]
    assert approve(conn, transfer)["row_version"] == result["row_version"]  # second click changes nothing


def test_recipient_fee_is_hidden_from_the_sender(conn):
    transfer = create(conn)
    assert "recipient_fee" not in transfer
    assert "recipient_fee" in transfers.get_transfer(conn, RECEIVER, transfer["transfer_request_id"])
    with pytest.raises(NotFound):
        transfers.get_transfer(conn, OTHER, transfer["transfer_request_id"])


# ---------- 5: closing without money ----------

@pytest.mark.parametrize("close, user, status", [
    (transfers.reject_incoming_transfer, RECEIVER, "REJECTED"), (transfers.cancel_transfer, SENDER, "CANCELLED")])
def test_reject_and_cancel_release_the_hold_once(conn, close, user, status):
    before = balance(conn, "C001")
    transfer = create(conn)
    assert close(conn, user, transfer["transfer_request_id"])["status"] == status
    assert close(conn, user, transfer["transfer_request_id"])["status"] == status
    assert balance(conn, "C001") == before
    assert count(conn, "fee_accruals") == 0
    with pytest.raises(InvalidState):
        approve(conn, transfer)


def test_expired_transfer_cannot_be_approved(conn):
    before = balance(conn, "C001")
    transfer = create(conn)
    set_clock(conn, "U-ADMIN-1", business_now(conn) + timedelta(hours=24))
    assert approve(conn, transfer)["status"] == "EXPIRED"
    assert balance(conn, "C001") == before
    assert transfers.expire_due_transfers(conn) == 0


# ---------- 6: wrong approvals ----------

def test_only_the_recipient_can_approve(conn):
    transfer = create(conn)
    with pytest.raises(NotAuthorized):
        approve(conn, transfer, user=SENDER)
    with pytest.raises(NotFound):
        transfers.approve_incoming_transfer(conn, allow(conn), OTHER, transfer["transfer_request_id"],
                                            amount_agorot=20_000, fee_quote_version=1, fee_agorot=0)
    with pytest.raises(NotAuthorized):
        transfers.approve_incoming_transfer(conn, allow(conn), "U-R001", transfer["transfer_request_id"],
                                            amount_agorot=20_000, fee_quote_version=1, fee_agorot=0)


@pytest.mark.parametrize("change", [{"amount_agorot": 19_999}, {"fee_quote_version": 2}, {"fee_agorot": 1}])
def test_approval_of_other_terms_is_refused(conn, change):
    transfer = create(conn)
    with pytest.raises(StaleTerms):
        approve(conn, transfer, **change)
    assert transfers.get_transfer(conn, SENDER, transfer["transfer_request_id"])["status"] == "PENDING_RECIPIENT"


# ---------- 7, 8: parallel requests and retries ----------

def in_parallel(*actions):
    """Run each action on its own connection at the same moment. Return results or errors."""
    results, start = [None] * len(actions), threading.Barrier(len(actions))

    def run(index, action):
        with connect(autocommit=True) as own:
            start.wait()
            try:
                results[index] = action(own)
            except Exception as error:
                results[index] = error

    threads = [threading.Thread(target=run, args=item) for item in enumerate(actions)]
    [t.start() for t in threads]
    [t.join(30) for t in threads]
    assert None not in results, "a thread did not finish"
    return results


def test_two_transfers_cannot_spend_the_same_money(conn):
    open_first_window(conn, "C007")  # C007 has 1,167 ILS
    results = in_parallel(
        lambda c: create(c, 100_000, "a", sender="U-C007", receiver="C002"),
        lambda c: create(c, 100_000, "b", sender="U-C007", receiver="C003"))
    assert sorted(type(r).__name__ for r in results) == ["InsufficientFunds", "dict"]
    assert balance(conn, "C007") == (116_700, 100_000, 16_700)


def test_parallel_requests_cannot_pass_a_limit_together(conn):
    results = in_parallel(*[lambda c, k=k: create(c, 60_000, k) for k in ("a", "b")])
    assert sorted(type(r).__name__ for r in results) == ["LimitExceeded", "dict"]


def test_same_key_creates_one_transfer(conn):
    results = in_parallel(*[lambda c: create(c, 20_000, "same")] * 4)
    assert len({r["transfer_request_id"] for r in results}) == 1
    assert balance(conn, "C001")[1] == 20_000
    with pytest.raises(InvalidInput):
        create(conn, 30_000, "same")


def test_double_approval_posts_once(conn):
    before = balance(conn, "C002")[0]
    transfer = create(conn)
    in_parallel(*[lambda c: approve(c, transfer)] * 4)
    assert transfers.get_transfer(conn, SENDER, transfer["transfer_request_id"])["status"] == "POSTED"
    assert balance(conn, "C002")[0] == before + 20_000


def test_approve_against_cancel_has_one_winner(conn):
    before = balance(conn, "C002")[0]
    transfer = create(conn)
    in_parallel(lambda c: approve(c, transfer),
                lambda c: transfers.cancel_transfer(c, SENDER, transfer["transfer_request_id"]))
    status = transfers.get_transfer(conn, SENDER, transfer["transfer_request_id"])["status"]
    assert (status, balance(conn, "C002")[0] - before) in [("POSTED", 20_000), ("CANCELLED", 0)]
    assert balance(conn, "C001")[1] == 0


def test_opposite_transfers_do_not_deadlock(conn):
    one, two = create(conn, key="a"), create(conn, key="b", sender=RECEIVER, receiver="C001")
    results = in_parallel(lambda c: approve(c, one), lambda c: approve(c, two))
    assert [r["status"] for r in results] == ["POSTED", "POSTED"]


# ---------- 9: own hold ----------

def test_own_hold_is_not_subtracted_twice(conn):
    open_first_window(conn, "C007")
    transfer = create(conn, 80_000, sender="U-C007")
    assert balance(conn, "C007")[2] == 36_700  # less than the amount, and it still completes
    assert approve(conn, transfer)["status"] == "POSTED"
    assert balance(conn, "C007") == (36_700, 0, 36_700)


# ---------- 10: payment requests ----------

def test_payment_request_still_needs_the_recipient(conn):
    before = balance(conn, "C001")
    request = requests.request_payment(conn, RECEIVER, payer_customer_id="C001", amount_agorot=20_000, idempotency_key="r")
    assert balance(conn, "C001") == before  # asking holds nothing
    with pytest.raises(NotAuthorized):
        requests.approve_payment_request(conn, allow(conn), RECEIVER, request["payment_request_id"], amount_agorot=20_000)
    transfer = requests.approve_payment_request(
        conn, allow(conn), SENDER, request["payment_request_id"], amount_agorot=20_000)
    assert transfer["status"] == "PENDING_RECIPIENT"
    again = requests.approve_payment_request(conn, allow(conn), SENDER, request["payment_request_id"], amount_agorot=20_000)
    assert again["transfer_request_id"] == transfer["transfer_request_id"]
    assert requests.get_payment_request(conn, RECEIVER, request["payment_request_id"])["status"] == "TRANSFER_CREATED"
    approve(conn, transfer)
    assert requests.get_payment_request(conn, RECEIVER, request["payment_request_id"])["status"] == "PAID"


def test_rejected_payment_request_creates_no_transfer(conn):
    request = requests.request_payment(conn, RECEIVER, payer_customer_id="C001", amount_agorot=500, idempotency_key="r")
    assert requests.reject_payment_request(conn, SENDER, request["payment_request_id"])["status"] == "REJECTED"
    with pytest.raises(InvalidState):
        requests.approve_payment_request(conn, allow(conn), SENDER, request["payment_request_id"], amount_agorot=500)


# ---------- 12: failure and restart ----------

def test_failure_during_posting_leaves_nothing_behind(conn, monkeypatch):
    transfer = create(conn)
    before = balance(conn, "C001"), balance(conn, "C002")

    def broken(*args, **kwargs):
        raise ConnectionError("power cut")

    with monkeypatch.context() as patch:
        patch.setattr(transfers, "_accrue_fee", broken)
        with pytest.raises(ConnectionError):
            approve(conn, transfer)
    assert (balance(conn, "C001"), balance(conn, "C002")) == before
    with connect(autocommit=True) as restarted:
        assert approve(restarted, transfer)["status"] == "POSTED"


def test_stop_before_the_risk_check_is_safe_and_can_continue(conn, monkeypatch):
    with monkeypatch.context() as patch:
        patch.setattr(transfers, "run_first_risk_check", lambda *a: None)
        create(conn)
    waiting = conn.execute("SELECT status FROM transfer_requests WHERE pricing_profile = 'BIT_P2P'").fetchall()
    assert waiting == [{"status": "REVIEW_REQUIRED"}]
    assert create(conn)["status"] == "PENDING_RECIPIENT"
    assert balance(conn, "C001")[1] == 20_000


# ---------- 14, 16: risk ----------

def test_block_at_the_start_releases_the_money(conn):
    before = balance(conn, "C001")
    assert create(conn, risk=StubRiskService(conn, "BLOCK"))["status"] == "BLOCKED"
    assert balance(conn, "C001") == before


def test_block_after_both_approvals_stops_the_transfer(conn):
    before = balance(conn, "C001"), balance(conn, "C002")
    transfer = create(conn)
    assert approve(conn, transfer, StubRiskService(conn, "BLOCK"))["status"] == "BLOCKED"
    assert (balance(conn, "C001"), balance(conn, "C002")) == before


def test_risk_is_checked_twice(conn):
    service = allow(conn)
    approve(conn, create(conn, risk=service), service)
    assert [call.assessment_phase for call in service.calls] == ["INITIATION", "PRE_COMMIT"]


def test_unavailable_risk_service_means_review(conn):
    class Broken:
        def assess(self, request):
            raise TimeoutError

    transfer = create(conn, risk=Broken())
    assert (transfer["status"], transfer["next_action"]) == ("REVIEW_REQUIRED", "FRAUD_REVIEW")
    assert count(conn, "fraud_reviews") == 1


def test_reviewer_does_not_replace_the_recipient(conn):
    transfer = create(conn, risk=StubRiskService(conn, "REVIEW"))
    with pytest.raises(InvalidState):
        approve(conn, transfer)
    assert resolve_review(conn, transfer, "ALLOW") == "PENDING_RECIPIENT"
    assert approve(conn, transfer)["status"] == "POSTED"


def test_review_after_approval_completes_once_allowed(conn):
    transfer = create(conn)
    assert approve(conn, transfer, StubRiskService(conn, "REVIEW"))["status"] == "REVIEW_REQUIRED"
    with pytest.raises(InvalidState):
        transfers.continue_after_review(conn, transfer["transfer_request_id"])
    assert resolve_review(conn, transfer, "ALLOW") == "POSTED"


def test_only_a_fraud_reviewer_can_decide(conn):
    transfer = create(conn, risk=StubRiskService(conn, "REVIEW"))
    with pytest.raises(NotAuthorized):
        resolve_review(conn, transfer, "ALLOW", reviewer="U-R001")


def test_late_review_does_not_revive_an_expired_transfer(conn):
    transfer = create(conn)
    approve(conn, transfer, StubRiskService(conn, "REVIEW"))
    set_clock(conn, "U-ADMIN-1", business_now(conn) + timedelta(hours=25))
    assert resolve_review(conn, transfer, "ALLOW") == "EXPIRED"
    assert balance(conn, "C001")[1] == 0


# ---------- 31: recipient fee ----------

@pytest.mark.parametrize("before, amount, rate, fee", [
    (2_490_000, 100_000, "0.008", 720), (2_490_000, 100_000, "0.011", 990), (0, 2_500_000, "0.008", 0),
    (2_500_000, 1, "0.008", 0), (3_000_000, 100_000, "0.008", 800), (2_500_000, 63, "0.008", 1), (2_500_000, 62, "0.008", 0)])
def test_fee_formula(before, amount, rate, fee):
    assert recipient_fee(before, amount, 2_500_000, Decimal(rate))[1] == fee


def test_fee_is_owed_but_the_full_amount_arrives(conn):
    set_received(conn, "C002", 2_490_000)
    before = balance(conn, "C002")[0]
    assert approve(conn, create(conn, 100_000))["status"] == "POSTED"
    assert balance(conn, "C002")[0] == before + 100_000
    row = conn.execute("SELECT status, taxable_increment_agorot AS t, fee_amount_agorot AS f FROM fee_accruals").fetchone()
    assert row["status"] == "ACCRUED" and row["t"] == 90_000 and row["f"] > 0


def test_changed_fee_needs_a_new_approval(conn):
    set_received(conn, "C002", 2_490_000)
    first = create(conn, 5_000, key="a")
    second = create(conn, 10_000, key="b", sender=OTHER)
    approve(conn, second)
    result = approve(conn, first)
    assert (result["status"], result["status_reason"]) == ("PENDING_RECIPIENT", "FEE_CHANGED")
    assert result["recipient_fee"]["quote_version"] == 2
    assert approve(conn, first)["status"] == "POSTED"


def test_new_year_changes_the_rate_and_resets_the_counter(conn):
    new_year = datetime(2026, 12, 31, 22, tzinfo=timezone.utc)  # midnight in Israel
    set_clock(conn, "U-ADMIN-1", new_year - timedelta(hours=2))
    set_received(conn, "C002", 2_490_000)
    transfer = create(conn, 100_000)
    set_clock(conn, "U-ADMIN-1", new_year + timedelta(minutes=1))
    result = approve(conn, transfer)
    assert result["status_reason"] == "FEE_CHANGED"
    assert result["recipient_fee"]["fee_policy_version"] == "BIT-P2P-FEE-2027-01-01-v1"
    assert result["recipient_fee"]["fee_agorot"] == 0  # a new year starts from zero
    assert approve(conn, transfer)["status"] == "POSTED"


# ---------- 32: limits ----------

def test_first_day_limit_is_exactly_1000_shekels(conn):
    approve(conn, create(conn, 60_000, "a"))
    approve(conn, create(conn, 40_000, "b"))
    with pytest.raises(LimitExceeded) as error:
        create(conn, 1, "c")
    assert error.value.details == {"limit": "FIRST_24_HOURS", "remaining_agorot": 0}
    set_clock(conn, "U-ADMIN-1", business_now(conn) + timedelta(hours=24, minutes=1))
    assert create(conn, 100_001, "d")["status"] == "PENDING_RECIPIENT"


def test_daily_and_monthly_limits(conn):
    open_first_window(conn, "C001")
    approve(conn, create(conn, 700_000, "a"))
    with pytest.raises(LimitExceeded) as error:
        create(conn, 1, "b")
    assert error.value.details["limit"] == "DAILY_SEND"
    conn.execute("DELETE FROM activity_counters WHERE counter_type = 'SEND_DAY'")  # as on the next day
    create(conn, 130_000, "c")
    with pytest.raises(LimitExceeded) as error:
        create(conn, 1, "d")
    assert error.value.details["limit"] == "MONTHLY_SEND"


def test_annual_receive_limit(conn):
    set_received(conn, "C002", 9_990_000)
    create(conn, 10_000, "a")
    with pytest.raises(LimitExceeded) as error:
        create(conn, 1, "b", sender=OTHER)
    assert error.value.details == {"limit": "ANNUAL_RECEIVE"}


def test_total_funds_cap(conn):
    conn.execute("UPDATE activity_limit_versions SET max_total_funds_agorot = %s", (balance(conn, "C002")[0] + 100,))
    create(conn, 100, "a")
    with pytest.raises(LimitExceeded) as error:
        create(conn, 1, "b", sender=OTHER)
    assert error.value.details == {"limit": "TOTAL_FUNDS"}


def test_closing_a_transfer_frees_its_limit(conn):
    transfer = create(conn, 100_000, "a")
    with pytest.raises(LimitExceeded):
        create(conn, 1, "b")
    transfers.cancel_transfer(conn, SENDER, transfer["transfer_request_id"])
    assert create(conn, 100_000, "c")["status"] == "PENDING_RECIPIENT"


def test_clock_is_for_administrators_and_never_goes_back(conn):
    with pytest.raises(NotAuthorized):
        set_clock(conn, SENDER, business_now(conn) + timedelta(days=1))
    with pytest.raises(InvalidInput):
        set_clock(conn, "U-ADMIN-1", business_now(conn) - timedelta(days=1))
