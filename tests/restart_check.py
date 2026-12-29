"""Test family 12 on the real container: stop PostgreSQL abruptly and check that nothing is lost.

    python -m tests.restart_check

Uses its own database. Needs Docker and the running postgres service.
"""

import os
import subprocess

from database.connection import connect
from database.load_data import load_all
from database.migrate import migrate
from financial_core.ledger import create_operation
from financial_core.risk import StubRiskService
from payments import transfers
from tests.conftest import recreate
from wallet import balances


def restart_database() -> None:
    subprocess.run(["docker", "compose", "kill", "postgres"], check=True)
    subprocess.run(["docker", "compose", "up", "-d", "--wait", "postgres"], check=True)


def main() -> None:
    recreate("bit_wallet_restart")
    os.environ["POSTGRES_DB"] = "bit_wallet_restart"
    with connect() as conn:
        migrate(conn)
        load_all(conn)

    conn = connect(autocommit=True)
    transfer = transfers.create_transfer(conn, StubRiskService(conn, "ALLOW"), "U-C001", receiver_customer_id="C002",
                                         amount_agorot=20_000, idempotency_key="restart")
    before = balances.get_balance(conn, "U-C001"), balances.get_transactions(conn, "U-C001", limit=200)

    # A payment that was charged but not yet credited when the power goes out.
    conn.execute("BEGIN")
    create_operation(conn, operation_id="OP-HALF", operation_type="TRANSFER", pricing_profile="BIT_P2P", initiated_by="test",
                     idempotency_key="half", content={}, correlation_id="half", created_at=transfer["expires_at"])
    conn.execute("INSERT INTO ledger_transactions (ledger_transaction_id, operation_id, operation_version, occurred_at)"
                 " VALUES ('LT-HALF', 'OP-HALF', 1, now())")
    conn.execute("INSERT INTO ledger_entries VALUES ('LT-HALF', 1, 'W-C001', 'PRINCIPAL', -5000)")
    restart_database()

    conn = connect(autocommit=True)
    after = balances.get_balance(conn, "U-C001"), balances.get_transactions(conn, "U-C001", limit=200)
    for state in (*before[:1], *after[:1]):
        state.pop("as_of")
    assert after == before, "the balance, hold or history changed"
    assert conn.execute("SELECT count(*) AS n FROM operations WHERE operation_id = 'OP-HALF'").fetchone()["n"] == 0
    assert conn.execute("SELECT count(*) AS n FROM approvals WHERE operation_id = %s",
                        (transfer["operation_id"],)).fetchone()["n"] == 1
    done = transfers.approve_incoming_transfer(conn, StubRiskService(conn, "ALLOW"), "U-C002", transfer["transfer_request_id"],
                                               amount_agorot=20_000, fee_quote_version=1, fee_agorot=0)
    assert done["status"] == "POSTED"
    print("OK: request, approval, hold and history survived; the half-finished payment left nothing; "
          "the waiting transfer was completed after the restart")


if __name__ == "__main__":
    main()
