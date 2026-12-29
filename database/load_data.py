"""Load the course data package. Running it again changes nothing.

    python -m database.load_data

The CSV files are used; the JSON files hold the same records and are ignored.
Supplied history keeps its original fees under LEGACY_SERVICE_LAB and never reaches BIT_P2P counters.
"""

import csv
from decimal import Decimal
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from database.connection import connect
from database.migrate import migrate
from financial_core.ledger import add_cash_event, create_operation, post_transaction

DATA_DIR = Path(__file__).resolve().parent.parent / "data"
LEGACY = "LEGACY_SERVICE_LAB"
IMPORTER = "SYSTEM"
SCENARIO_START = "2026-12-26T08:00:00Z"  # 10:00 in Israel, first day of BIT_P2P

# Order matters: a table comes after the tables it points to.
REFERENCE_FILES = [
    "base_data/branches",
    "base_data/service_representatives",
    "base_data/retention_representatives",
    "base_data/products",
    "base_data/pricing_plans",
    "base_data/customers",
    "base_data/customer_products",
    "data_extension/deposit_products",
    "data_extension/liquidity_preferences",
    "data_extension/device_contact_snapshots",
    "data_extension/fee_policy_versions",
    "data_extension/activity_limit_versions",
    "data_extension/synthetic_cards",
    "base_data/billing_history",
]

# File columns we do not store: derived, constant, or kept in another column.
NOT_STORED = {
    "billing_history": {"currency"},
    "fee_policy_versions": {
        "effective_from_business_date", "effective_to_business_date", "official_reference_url",
        "source_kind", "source_checked_at", "lab_adopted"},
    "activity_limit_versions": {
        "first_window_anchor", "reserve_open_deposit_interest_capacity",
        "reserve_pending_card_funding_capacity", "counter_scope", "opening_counter_policy",
        "limit_boundary_rule", "source_checked_at"},
}


def read_csv(name: str) -> list[dict[str, str | None]]:
    """Read a data file. An empty field is NULL, never zero."""
    with open(DATA_DIR / f"{name}.csv", encoding="utf-8-sig", newline="") as file:
        return [{k: (v if v != "" else None) for k, v in row.items()} for row in csv.DictReader(file)]


def to_agorot(shekels: str | None) -> int | None:
    """Convert shekels exactly. A fraction of an agora is an error, not something to round."""
    if shekels is None:
        return None
    agorot = Decimal(shekels) * 100
    if agorot != agorot.to_integral_value():
        raise ValueError(f"{shekels} ILS is not a whole number of agorot")
    return int(agorot)


def insert(conn: psycopg.Connection, table: str, row: dict) -> None:
    """Insert a row, or do nothing if its key is already there."""
    conn.execute(
        sql.SQL("INSERT INTO {} ({}) VALUES ({}) ON CONFLICT DO NOTHING").format(
            sql.Identifier(table),
            sql.SQL(", ").join(map(sql.Identifier, row)),
            sql.SQL(", ").join(sql.Placeholder() * len(row)),
        ),
        list(row.values()),
    )


def load_reference(conn: psycopg.Connection) -> None:
    for name in REFERENCE_FILES:
        table = name.split("/")[1]
        for source in read_csv(name):
            row = {}
            for column, value in source.items():
                if column in NOT_STORED.get(table, ()):
                    continue
                if column.endswith("_ils"):
                    column, value = column.removesuffix("_ils") + "_agorot", to_agorot(value)
                row[column] = value
            insert(conn, table, row)


def load_users_and_accounts(conn: psycopg.Connection) -> None:
    """Test identities, and one wallet and one deposit account per customer."""
    for user_id, role in [(IMPORTER, "SYSTEM"), ("U-ADMIN-1", "ADMIN"), ("U-FRAUD-1", "FRAUD_REVIEWER")]:
        insert(conn, "app_users", {"user_id": user_id, "role": role})
    for rep in read_csv("base_data/service_representatives"):
        rep_id = rep["representative_id"]
        insert(conn, "app_users",
               {"user_id": f"U-{rep_id}", "role": "REPRESENTATIVE", "representative_id": rep_id})
    for customer in read_csv("base_data/customers"):
        customer_id = customer["customer_id"]
        insert(conn, "app_users",
               {"user_id": f"U-{customer_id}", "role": "CUSTOMER", "customer_id": customer_id})
        for prefix, account_type in [("W", "WALLET"), ("D", "DEPOSIT")]:
            insert(conn, "accounts", {"account_id": f"{prefix}-{customer_id}",
                                      "account_type": account_type, "customer_id": customer_id})


def load_opening_balance(conn: psycopg.Connection, row: dict) -> bool:
    operation_id, amount = f"OP-{row['opening_id']}", int(row["opening_balance_agorot"])
    if not create_operation(
        conn, operation_id=operation_id, operation_type="OPENING_BALANCE", pricing_profile=LEGACY,
        initiated_by=IMPORTER, idempotency_key=f"import:{row['opening_id']}", content=row,
        correlation_id=operation_id, created_at=row["opened_at"],
    ):
        return False
    accounts = [row["counterparty_system_account"], row["wallet_id"]]
    transaction_id = f"LT-{row['opening_id']}"
    post_transaction(
        conn, ledger_transaction_id=transaction_id, operation_id=operation_id, occurred_at=row["opened_at"],
        entries=[(accounts[0], "OPENING", -amount), (accounts[1], "OPENING", amount)],
    )
    add_cash_event(
        conn, event_id=f"EVT-{row['opening_id']}", event_type="OPENING_BALANCE_POSTED",
        operation_id=operation_id, operation_type="OPENING_BALANCE", pricing_profile=LEGACY,
        ledger_transaction_id=transaction_id, amounts_agorot={"principal": amount},
        account_refs=accounts, occurred_at=row["opened_at"], correlation_id=operation_id,
        recipient_id=row["customer_id"],
    )
    return True


def load_service_charge(conn: psycopg.Connection, row: dict) -> bool:
    """A paid service. For P01 this is only the fee; the transferred money is loaded separately."""
    operation_id, amount = row["operation_id"], to_agorot(row["total_amount_ils"])
    if not create_operation(
        conn, operation_id=operation_id, operation_type="SERVICE_CHARGE", pricing_profile=LEGACY,
        initiated_by=IMPORTER, idempotency_key=row["idempotency_key"], content=row,
        correlation_id=operation_id, created_at=row["purchased_at"],
    ):
        return False
    stored = ["purchase_id", "event_id", "operation_id", "customer_id", "product_id", "plan_id", "branch_id",
              "representative_id", "purchased_at", "billing_period", "quantity", "status", "source", "recorded_at"]
    insert(conn, "service_purchases", {
        **{column: row[column] for column in stored},
        "unit_price_agorot": to_agorot(row["unit_price_ils"]), "total_agorot": amount})
    accounts = [f"W-{row['customer_id']}", "SYS-SERVICE-FEES"]
    transaction_id = f"LT-{row['purchase_id']}"
    post_transaction(
        conn, ledger_transaction_id=transaction_id, operation_id=operation_id, occurred_at=row["purchased_at"],
        entries=[(accounts[0], "FEE", -amount), (accounts[1], "FEE", amount)],
    )
    add_cash_event(
        conn, event_id=row["event_id"], event_type=row["event_type"], operation_id=operation_id,
        operation_type="SERVICE_CHARGE", pricing_profile=LEGACY, ledger_transaction_id=transaction_id,
        amounts_agorot={"fee": amount}, account_refs=accounts, occurred_at=row["purchased_at"],
        correlation_id=operation_id, sender_id=row["customer_id"],
        payload={"purchase_id": row["purchase_id"], "product_id": row["product_id"]},
    )
    return True


def load_transfer(conn: psycopg.Connection, row: dict) -> bool:
    """Principal only. The linked P01 fee is already charged by load_service_charge."""
    transaction_id, amount = row["transaction_id"], int(row["amount_agorot"])
    operation_id = f"OP-{transaction_id}"
    if not create_operation(
        conn, operation_id=operation_id, operation_type="TRANSFER", pricing_profile=LEGACY,
        initiated_by=IMPORTER, idempotency_key=row["idempotency_key"], content=row,
        correlation_id=operation_id, created_at=row["initiated_at"],
    ):
        return False
    accounts = [row["sender_wallet_id"], row["receiver_wallet_id"]]
    post_transaction(
        conn, ledger_transaction_id=transaction_id, operation_id=operation_id, occurred_at=row["posted_at"],
        entries=[(accounts[0], "PRINCIPAL", -amount), (accounts[1], "PRINCIPAL", amount)],
    )
    insert(conn, "transfer_requests", {
        "transfer_request_id": f"TR-{transaction_id}", "operation_id": operation_id,
        "transfer_version": row["transfer_version"], "pricing_profile": LEGACY,
        "sender_customer_id": row["sender_customer_id"], "sender_wallet_id": accounts[0],
        "receiver_customer_id": row["receiver_customer_id"], "receiver_wallet_id": accounts[1],
        "amount_agorot": amount, "quoted_fee_agorot": row["historical_fee_agorot"], "status": "POSTED",
        "created_at": row["initiated_at"], "posted_transaction_id": transaction_id,
        "posted_at": row["posted_at"], "service_purchase_id": row["service_purchase_id"]})
    for role, customer, reference, decided_at in [
        ("SENDER", row["sender_customer_id"], row["sender_approval_reference"], row["sender_approved_at"]),
        ("RECIPIENT", row["receiver_customer_id"], row["recipient_approval_reference"], row["recipient_approved_at"]),
    ]:
        insert(conn, "approvals", {
            "approval_id": reference, "operation_id": operation_id, "operation_version": row["transfer_version"],
            "approval_role": role, "decision": "APPROVED", "user_id": f"U-{customer}", "decided_at": decided_at,
            "terms_shown": Jsonb({"amount_agorot": amount, "synthetic_history": True})})
    add_cash_event(
        conn, event_id=row["event_id"], event_type="TRANSFER_POSTED", operation_id=operation_id,
        operation_type="TRANSFER", pricing_profile=LEGACY, ledger_transaction_id=transaction_id,
        amounts_agorot={"principal": amount}, account_refs=accounts, occurred_at=row["posted_at"],
        correlation_id=operation_id, sender_id=row["sender_customer_id"], recipient_id=row["receiver_customer_id"],
        payload={"service_purchase_id": row["service_purchase_id"], "service_event_id": row["service_event_id"]},
    )
    return True


def load_history(conn: psycopg.Connection) -> dict[str, int]:
    """Replay the supplied history in time order. Return how many records were new."""
    jobs = [
        *((row["opened_at"], 0, load_opening_balance, row) for row in read_csv("data_extension/wallet_opening_balances")),
        *((row["purchased_at"], 1, load_service_charge, row) for row in read_csv("base_data/purchases")),
        *((row["posted_at"], 2, load_transfer, row) for row in read_csv("data_extension/payment_history")),
    ]
    created = {"opening balances": 0, "service charges": 0, "transfers": 0}
    names = list(created)
    for _, order, load, row in sorted(jobs, key=lambda job: job[:2]):
        created[names[order]] += load(conn, row)
    for row in read_csv("base_data/service_cases"):
        insert(conn, "service_cases", row)
    return created


def check_billing_matches(conn: psycopg.Connection) -> None:
    """The monthly summary must equal the charges it describes. It is never charged itself."""
    differences = conn.execute(
        """SELECT coalesce(b.customer_id, p.customer_id) AS customer_id
           FROM billing_history b
           FULL JOIN (SELECT customer_id, product_id, billing_period, sum(quantity) AS quantity,
                             sum(total_agorot) AS total
                      FROM service_purchases WHERE source = 'SYNTHETIC_HISTORY' GROUP BY 1, 2, 3) p
             USING (customer_id, product_id, billing_period)
           WHERE b.total_charge_agorot IS DISTINCT FROM p.total OR b.quantity IS DISTINCT FROM p.quantity"""
    ).fetchall()
    if differences:
        raise RuntimeError(f"billing_history does not match the charges in {len(differences)} rows")


def load_all(conn: psycopg.Connection) -> dict[str, int]:
    """Load everything in one database transaction."""
    with conn.transaction():
        load_reference(conn)
        load_users_and_accounts(conn)
        created = load_history(conn)
        if created["opening balances"]:  # first load only: start the exercise clock
            conn.execute("UPDATE exercise_clock SET clock_offset = %s::timestamptz - clock_timestamp()", (SCENARIO_START,))
        check_billing_matches(conn)
        conn.execute("SET CONSTRAINTS ALL IMMEDIATE")
        conn.execute("SET CONSTRAINTS ALL DEFERRED")
    return created


def main() -> None:
    with connect() as conn:
        migrate(conn)
        created = load_all(conn)
        balances = conn.execute("SELECT * FROM wallet_balances ORDER BY wallet_id").fetchall()
    print("New records: " + ", ".join(f"{count} {name}" for name, count in created.items()))
    for row in balances:
        print(f"  {row['wallet_id']}  {Decimal(row['posted_balance_agorot']) / 100:>12,.2f} ILS")


if __name__ == "__main__":
    main()
