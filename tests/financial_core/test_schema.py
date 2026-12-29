"""The database itself must refuse wrong money, even if a service has a bug."""

import pytest
from psycopg import errors

from database.connection import connect
from database.migrate import migrate

NOW = "2026-12-26T10:00:00Z"


@pytest.fixture
def wallets(db):
    """Two customers with empty wallets."""
    db.execute("INSERT INTO branches VALUES ('B1', 'b', 'M1', 'm', 'm@example.invalid')")
    db.execute("INSERT INTO service_representatives VALUES ('R1', 'r', 'r@example.invalid', 'B1', 'M1', true)")
    db.execute(
        "INSERT INTO pricing_plans VALUES ('PAYG', 'p', 'PAY_PER_USE', NULL, 0, 0, NULL, 'PER_USE',"
        " 'NA', 0, 'x', 'x', false, 'ILS', '1', '1', '2026-09-01', '2027-08-31', true)"
    )
    for c in ("C1", "C2"):
        db.execute(
            "INSERT INTO customers VALUES (%s, 'n', 'e@example.invalid', 'B1', 'R1', 'ACTIVE', true, %s,"
            " 'PROACTIVE_MARKETING', 'PORTAL', 'NOT_STATED', NULL, NULL, NULL, 'PAYG')",
            (c, NOW),
        )
        db.execute(
            "INSERT INTO accounts (account_id, account_type, customer_id) VALUES (%s, 'WALLET', %s)",
            ("W-" + c, c),
        )
    return db


def operation(db, op, kind="TRANSFER"):
    db.execute(
        "INSERT INTO operations VALUES (%s, %s, 'BIT_P2P', 'tester', %s, 'fp', 'corr', %s)",
        (op, kind, "key-" + op, NOW),
    )


def post(db, op, entries, kind="TRANSFER"):
    operation(db, op, kind)
    db.execute(
        "INSERT INTO ledger_transactions (ledger_transaction_id, operation_id, operation_version, occurred_at)"
        " VALUES (%s, %s, 1, %s)",
        ("LT-" + op, op, NOW),
    )
    for n, (account, amount) in enumerate(entries, 1):
        db.execute(
            "INSERT INTO ledger_entries VALUES (%s, %s, %s, 'PRINCIPAL', %s)",
            ("LT-" + op, n, account, amount),
        )
    db.execute("SET CONSTRAINTS ALL IMMEDIATE")  # run the commit-time check now
    db.execute("SET CONSTRAINTS ALL DEFERRED")


def fund(db, wallet, amount):
    post(db, "fund-" + wallet, [("SYS-FUNDING", -amount), (wallet, amount)], "OPENING_BALANCE")


def hold(db, op, wallet, amount):
    operation(db, op)
    db.execute(
        "INSERT INTO wallet_holds (hold_id, operation_id, operation_type, operation_version, wallet_id,"
        " held_amount_agorot, held_at, expires_at)"
        " VALUES (%s, %s, 'TRANSFER', 1, %s, %s, %s, '2026-12-27T10:00:00Z')",
        ("H-" + op, op, wallet, amount, NOW),
    )


def balance(db, wallet):
    row = db.execute("SELECT * FROM wallet_balances WHERE wallet_id = %s", (wallet,)).fetchone()
    return row["posted_balance_agorot"], row["held_agorot"], row["available_balance_agorot"]


def test_migration_runs_once():
    with connect() as conn:
        assert migrate(conn) == []


def test_balanced_posting_moves_money(wallets):
    fund(wallets, "W-C1", 100_000)
    post(wallets, "t1", [("W-C1", -20_000), ("W-C2", 20_000)])
    assert balance(wallets, "W-C1") == (80_000, 0, 80_000)
    assert balance(wallets, "W-C2") == (20_000, 0, 20_000)


def test_hold_lowers_only_available_balance(wallets):
    fund(wallets, "W-C1", 100_000)
    hold(wallets, "t1", "W-C1", 20_000)
    assert balance(wallets, "W-C1") == (100_000, 20_000, 80_000)


@pytest.mark.parametrize("entries", [[("W-C2", 500)], [("W-C1", -500), ("W-C2", 499)], []])
def test_unbalanced_posting_is_refused(wallets, entries):
    fund(wallets, "W-C1", 100_000)
    with pytest.raises(errors.CheckViolation, match="not balanced"):
        post(wallets, "bad", entries)


def test_wallet_cannot_go_negative(wallets):
    fund(wallets, "W-C1", 100)
    with pytest.raises(errors.CheckViolation):
        post(wallets, "t1", [("W-C1", -101), ("W-C2", 101)])


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE ledger_entries SET amount_agorot = amount_agorot * 2",
        "DELETE FROM ledger_entries",
        "TRUNCATE ledger_transactions CASCADE",
        "UPDATE accounts SET posted_balance_agorot = 999 WHERE account_id = 'W-C1'",
    ],
)
def test_ledger_and_balances_cannot_be_edited(wallets, statement):
    fund(wallets, "W-C1", 100_000)
    with pytest.raises(errors.RestrictViolation):
        wallets.execute(statement)


def test_one_posting_per_operation(wallets):
    fund(wallets, "W-C1", 100_000)
    post(wallets, "t1", [("W-C1", -100), ("W-C2", 100)])
    with pytest.raises(errors.UniqueViolation):
        wallets.execute(
            "INSERT INTO ledger_transactions (ledger_transaction_id, operation_id, operation_version, occurred_at)"
            " VALUES ('LT-again', 't1', 1, %s)", (NOW,))


def test_same_idempotency_key_creates_one_operation(wallets):
    operation(wallets, "t1")
    with pytest.raises(errors.UniqueViolation):
        wallets.execute(
            "INSERT INTO operations VALUES ('t2', 'TRANSFER', 'BIT_P2P', 'tester', 'key-t1', 'fp', 'c', %s)", (NOW,))


def test_hold_closes_only_once(wallets):
    fund(wallets, "W-C1", 100_000)
    hold(wallets, "t1", "W-C1", 100)
    release = "UPDATE wallet_holds SET status = %s, closed_at = %s, release_reason = %s"
    wallets.execute(release, ("RELEASED", NOW, "CANCELLED"))
    assert wallets.execute("SELECT row_version FROM wallet_holds").fetchone()["row_version"] == 2
    with pytest.raises(errors.RestrictViolation, match="already final"):
        wallets.execute(release, ("ACTIVE", None, None))


def test_withdrawal_never_gets_a_model_score(wallets):
    operation(wallets, "w1", "WITHDRAWAL")
    insert = (
        "INSERT INTO fraud_risk_assessments (assessment_id, operation_id, operation_type, operation_version,"
        " assessment_phase, evaluated_at, policy_version, decision, model_score, reason_codes_json,"
        " correlation_id, idempotency_key)"
        " VALUES (%s, 'w1', 'WITHDRAWAL', 1, 'INITIATION', %s, 'v1', %s, %s, '[\"UNSUPPORTED_OPERATION\"]', 'c', %s)"
    )
    wallets.execute(insert, ("A1", NOW, "REVIEW", None, "k1"))
    with pytest.raises(errors.CheckViolation):
        wallets.execute(insert, ("A2", NOW, "ALLOW", 0.1, "k2"))


def test_outbox_event_changes_only_when_published(wallets):
    wallets.execute(
        "INSERT INTO outbox_events (event_id, event_type, event_category, entity_type, entity_id, entity_version,"
        " status, occurred_at, correlation_id) VALUES ('E1', 'X', 'STATE_CHANGE', 'T', '1', 1, 'S', %s, 'c')", (NOW,))
    wallets.execute("UPDATE outbox_events SET published_at = now()")
    with pytest.raises(errors.RestrictViolation):
        wallets.execute("UPDATE outbox_events SET status = 'changed'")


def test_entries_cannot_be_added_to_a_committed_posting():
    """Needs real commits, so it uses system accounts only."""
    with connect() as conn:
        post(conn, "sys-1", [("SYS-FUNDING", -5), ("SYS-CARD-CLEARING", 5)], "OPENING_BALANCE")
    with pytest.raises(errors.RestrictViolation, match="completed ledger"):
        with connect() as conn:
            conn.execute("INSERT INTO ledger_entries VALUES ('LT-sys-1', 3, 'SYS-FUNDING', 'PRINCIPAL', 5)")


def test_clock_can_be_advanced(db):
    db.execute("UPDATE exercise_clock SET clock_offset = '30 days'")
    row = db.execute("SELECT business_now() - clock_timestamp() AS shift").fetchone()
    assert 29.99 < row["shift"].total_seconds() / 86400 < 30.01
