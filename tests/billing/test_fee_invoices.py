"""Test families 21 and 31: the monthly invoice, its original rates and a single collection."""

from datetime import datetime, timedelta, timezone

import pytest

from billing import fee_invoices
from financial_core.clock import set_clock
from financial_core.errors import InvalidInput, InvalidState, NotFound, StaleTerms
from financial_core.risk import StubRiskService
from payments import transfers
from tests.helpers import balance, books_stay_balanced, in_parallel  # noqa: F401 (fixture)
from wallet.gateway import SimulatedGateway

OWNER = "U-C002"  # 2,906 ILS before the transfers
DUE = datetime(2027, 1, 5, 7, tzinfo=timezone.utc)  # 09:00 in Israel


def receive(conn, sender, amount, key):
    risk = StubRiskService(conn, "ALLOW")
    transfer = transfers.create_transfer(
        conn, risk, sender, receiver_customer_id="C002", amount_agorot=amount, idempotency_key=key)
    fee = transfers.get_transfer(conn, OWNER, transfer["transfer_request_id"])["recipient_fee"]
    return transfers.approve_incoming_transfer(
        conn, risk, OWNER, transfer["transfer_request_id"], amount_agorot=amount,
        fee_quote_version=fee["quote_version"], fee_agorot=fee["fee_agorot"])


@pytest.fixture
def invoice(conn):
    """December: 24,900 ILS received before, then 1,000 and 500 more. Fees at 0.8%: 7.20 + 4.00 ILS."""
    conn.execute("INSERT INTO activity_counters VALUES ('C002', 'BIT_P2P', 'RECEIVE_YEAR', '2026', 2490000)")
    receive(conn, "U-C001", 100_000, "a")
    receive(conn, "U-C003", 50_000, "b")
    set_clock(conn, "U-ADMIN-1", DUE - timedelta(minutes=5))
    assert fee_invoices.create_due_invoices(conn) == 0
    set_clock(conn, "U-ADMIN-1", DUE)
    in_parallel(*[fee_invoices.create_due_invoices] * 3)
    [only] = fee_invoices.get_fee_invoices(conn, OWNER)
    return only


def pay(conn, invoice, method="WALLET", mode="APPROVE", user=OWNER, **changes):
    shown = {"amount_agorot": invoice["invoice_total_agorot"], "invoice_version": 1, "method": method,
             "card_id": "CARD-C002" if method == "CARD" else None, **changes}
    return fee_invoices.pay_invoice(conn, SimulatedGateway(conn, mode), user, invoice["fee_invoice_id"], **shown)


def account(conn, account_id):
    return conn.execute("SELECT posted_balance_agorot AS b FROM accounts WHERE account_id = %s", (account_id,)).fetchone()["b"]


def card(conn):
    row = conn.execute("SELECT * FROM synthetic_cards WHERE card_id = 'CARD-C002'").fetchone()
    return row["used_credit_agorot"], row["held_credit_agorot"]


def test_invoice_keeps_the_december_rate(conn, invoice):
    assert (invoice["business_month"], invoice["invoice_total_agorot"], invoice["status"]) == ("2026-12", 1_120, "DUE")
    assert [a["fee_amount_agorot"] for a in invoice["accruals"]] == [720, 400]
    assert {str(a["applied_fee_rate"]) for a in invoice["accruals"]} == {"0.008000"}
    assert conn.execute("SELECT count(*) AS n FROM fee_invoices").fetchone()["n"] == 1  # history creates no invoice


def test_wallet_payment_happens_once(conn, invoice):
    before = balance(conn, "C002")[0]
    in_parallel(*[lambda c: pay(c, invoice)] * 3)
    assert pay(conn, invoice)["status"] == "PAID"
    assert balance(conn, "C002")[0] == before - 1_120
    assert account(conn, "SYS-P2P-FEE-REVENUE") == 1_120
    assert {r["status"] for r in conn.execute("SELECT status FROM fee_accruals")} == {"SETTLED"}


def test_missing_money_leaves_an_open_debt(conn, invoice):
    conn.execute(
        """INSERT INTO operations VALUES ('H', 'WITHDRAWAL', 'BIT_P2P', 'test', 'h', 'f', 'c', business_now())""")
    conn.execute(
        """INSERT INTO wallet_holds (hold_id, operation_id, operation_type, operation_version, wallet_id,
               held_amount_agorot, held_at, expires_at)
           SELECT 'H', 'H', 'WITHDRAWAL', 1, wallet_id, available_balance_agorot - 1119, business_now(),
                  business_now() + interval '1 day' FROM wallet_balances WHERE customer_id = 'C002'""")
    before = balance(conn, "C002")[0]
    result = pay(conn, invoice)
    assert (result["status"], result["failure_reason"], result["outstanding_amount_agorot"]) == (
        "OUTSTANDING", "INSUFFICIENT_FUNDS", 1_120)
    assert balance(conn, "C002")[0] == before
    assert pay(conn, invoice, "CARD")["status"] == "PAID"  # another method, still one payment


def test_card_payment_does_not_load_the_wallet(conn, invoice):
    before = balance(conn, "C002")
    assert pay(conn, invoice, "CARD", "DECLINE")["status"] == "OUTSTANDING"
    assert card(conn) == (0, 0)
    assert pay(conn, invoice, "CARD")["status"] == "PAID"
    assert balance(conn, "C002") == before
    assert card(conn) == (1_120, 0)
    assert account(conn, "SYS-CARD-CLEARING") == -1_120


def test_lost_card_answer_is_checked_before_any_new_payment(conn, invoice):
    assert pay(conn, invoice, "CARD", "LOSE_RESPONSE")["status"] == "RECONCILIATION_REQUIRED"
    assert card(conn) == (0, 1_120)
    with pytest.raises(InvalidState):
        pay(conn, invoice)
    gateway = SimulatedGateway(conn)
    assert fee_invoices.reconcile_invoice(conn, gateway, invoice["fee_invoice_id"]) == "PAID"
    assert fee_invoices.reconcile_invoice(conn, gateway, invoice["fee_invoice_id"]) == "PAID"
    assert account(conn, "SYS-P2P-FEE-REVENUE") == 1_120


def test_only_the_owner_approves_the_exact_invoice(conn, invoice):
    with pytest.raises(NotFound):
        pay(conn, invoice, user="U-C001")
    for change in ({"amount_agorot": 1}, {"invoice_version": 2}):
        with pytest.raises(StaleTerms):
            pay(conn, invoice, **change)
    with pytest.raises(NotFound):
        pay(conn, invoice, "CARD", card_id="CARD-C001")
    with pytest.raises(InvalidInput):
        pay(conn, invoice, "CASH")
