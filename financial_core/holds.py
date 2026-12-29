"""Locking wallets and holding money for a waiting operation."""

from datetime import datetime

import psycopg

from financial_core.errors import InsufficientFunds


def lock_wallets(conn: psycopg.Connection, *wallet_ids: str) -> None:
    """Lock wallets in a fixed order. The wallet lock also protects the customer's limits and counters."""
    conn.execute(
        "SELECT account_id FROM accounts WHERE account_id = ANY(%s) ORDER BY account_id FOR UPDATE",
        (list(wallet_ids),),
    )


def available(conn: psycopg.Connection, wallet_id: str, own_operation: str | None = None) -> int:
    """Posted balance minus active holds. When completing an operation, its own hold is not subtracted."""
    return conn.execute(
        """SELECT a.posted_balance_agorot - coalesce(sum(h.held_amount_agorot), 0)::bigint AS available
           FROM accounts a
           LEFT JOIN wallet_holds h ON h.wallet_id = a.account_id AND h.status = 'ACTIVE'
                AND h.operation_id IS DISTINCT FROM %s
           WHERE a.account_id = %s GROUP BY a.account_id""",
        (own_operation, wallet_id),
    ).fetchone()["available"]


def require_available(conn, wallet_id: str, amount: int, own_operation: str | None = None) -> None:
    money = available(conn, wallet_id, own_operation)
    if amount > money:
        raise InsufficientFunds("there is not enough available money in the wallet",
                                available_agorot=money, funding_gap_agorot=amount - money)


def place_hold(
    conn, *, operation_id: str, operation_type: str, wallet_id: str, amount: int, at: datetime, until: datetime,
    operation_version: int = 1,
) -> None:
    conn.execute(
        """INSERT INTO wallet_holds (hold_id, operation_id, operation_type, operation_version, wallet_id,
               held_amount_agorot, held_at, expires_at)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
        (f"HOLD-{operation_id}-{operation_version}", operation_id, operation_type, operation_version,
         wallet_id, amount, at, until),
    )


def release_hold(conn, operation_id: str, reason: str, at: datetime) -> None:
    conn.execute(
        """UPDATE wallet_holds SET status = 'RELEASED', release_reason = %s, closed_at = %s
           WHERE operation_id = %s AND status = 'ACTIVE'""",
        (reason, at, operation_id),
    )


def consume_hold(conn, operation_id: str, ledger_transaction_id: str, at: datetime) -> None:
    done = conn.execute(
        """UPDATE wallet_holds SET status = 'CONSUMED', posting_transaction_id = %s, closed_at = %s
           WHERE operation_id = %s AND status = 'ACTIVE'""",
        (ledger_transaction_id, at, operation_id),
    )
    if done.rowcount != 1:
        raise RuntimeError(f"operation {operation_id} has no active hold to consume")
