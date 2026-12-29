"""Test family 1: supplied history is loaded exactly once and matches the source files."""

from collections import Counter

import pytest

from database import load_data
from database.connection import connect
from database.load_data import load_all, read_csv, to_agorot
from financial_core.ledger import IdempotencyConflict


@pytest.fixture(scope="module")
def loaded():
    conn = connect()
    conn.execute("SELECT 1")  # opens the outer transaction, so the load is rolled back at the end
    conn.created = load_all(conn)
    yield conn
    conn.rollback()
    conn.close()


def wallet_balances(conn):
    rows = conn.execute("SELECT customer_id, posted_balance_agorot AS b FROM wallet_balances").fetchall()
    return {row["customer_id"]: row["b"] for row in rows}


def test_expected_record_counts(loaded):
    assert loaded.created == {"opening balances": 10, "service charges": 500, "transfers": 90}


def test_balances_match_an_independent_calculation(loaded):
    expected = Counter()
    for row in read_csv("data_extension/wallet_opening_balances"):
        expected[row["customer_id"]] += int(row["opening_balance_agorot"])
    for row in read_csv("base_data/purchases"):
        expected[row["customer_id"]] -= to_agorot(row["total_amount_ils"])
    for row in read_csv("data_extension/payment_history"):
        expected[row["sender_customer_id"]] -= int(row["amount_agorot"])
        expected[row["receiver_customer_id"]] += int(row["amount_agorot"])
    assert wallet_balances(loaded) == dict(expected)


def test_history_fees_total_4115_shekels(loaded):
    row = loaded.execute(
        "SELECT posted_balance_agorot AS b FROM accounts WHERE account_id = 'SYS-SERVICE-FEES'").fetchone()
    assert row["b"] == 411_500


def test_every_account_can_be_rebuilt_from_the_ledger(loaded):
    rows = loaded.execute(
        """SELECT a.account_id FROM accounts a LEFT JOIN ledger_entries e USING (account_id)
           GROUP BY a.account_id HAVING a.posted_balance_agorot <> coalesce(sum(e.amount_agorot), 0)""").fetchall()
    assert rows == []


def test_second_load_changes_nothing(loaded):
    def state():
        counts = loaded.execute(
            """SELECT (SELECT count(*) FROM ledger_entries) AS entries,
                      (SELECT count(*) FROM outbox_events) AS events,
                      (SELECT count(*) FROM approvals) AS approvals""").fetchone()
        return wallet_balances(loaded), counts

    before = state()
    assert set(load_all(loaded).values()) == {0}
    assert state() == before


def test_exercise_clock_starts_with_the_scenario(loaded):
    row = loaded.execute("SELECT business_now() - '2026-12-26T08:00:00Z'::timestamptz AS passed").fetchone()
    assert 0 <= row["passed"].total_seconds() < 600


def test_history_does_not_touch_new_profile_counters(loaded):
    row = loaded.execute(
        """SELECT (SELECT count(*) FROM activity_counters) + (SELECT count(*) FROM fee_accruals)
                + (SELECT count(*) FROM wallet_holds) + (SELECT count(*) FROM deposit_positions) AS n""").fetchone()
    assert row["n"] == 0


def test_each_movement_has_one_event(loaded):
    row = loaded.execute(
        """SELECT count(*) AS n FROM ledger_transactions t
           JOIN operations o USING (operation_id)
           LEFT JOIN outbox_events e USING (ledger_transaction_id)
           WHERE o.pricing_profile = 'LEGACY_SERVICE_LAB' AND e.event_id IS NULL""").fetchone()
    assert row["n"] == 0


def test_changed_record_with_the_same_id_is_refused(loaded):
    row = {**read_csv("data_extension/payment_history")[0], "amount_agorot": "999999"}
    with pytest.raises(IdempotencyConflict):
        load_data.load_transfer(loaded, row)


def test_fraction_of_an_agora_is_refused():
    assert to_agorot("8.0") == 800
    with pytest.raises(ValueError):
        to_agorot("8.005")
