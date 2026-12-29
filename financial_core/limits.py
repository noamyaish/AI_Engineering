"""Activity limits. Every function here needs the wallets of the customers involved to be locked.

A check counts completed activity plus the active reservations of other operations, so
parallel requests cannot pass a limit together. Reaching a limit exactly is allowed.
"""

from datetime import datetime, timedelta

import psycopg

from financial_core.clock import day_key, month_key, year_key
from financial_core.errors import LimitExceeded
from financial_core.fees import PROFILE


def limits_in_force(conn: psycopg.Connection, at: datetime) -> dict:
    row = conn.execute(
        """SELECT * FROM activity_limit_versions
           WHERE pricing_profile = %s AND tstzrange(effective_from, effective_to) @> %s::timestamptz""",
        (PROFILE, at),
    ).fetchone()
    if row is None:
        raise RuntimeError(f"no activity limits are in force at {at}")
    return row


def _completed(conn, customer_id: str, counter_type: str, period_key: str) -> int:
    row = conn.execute(
        """SELECT amount_agorot FROM activity_counters
           WHERE customer_id = %s AND pricing_profile = %s AND counter_type = %s AND period_key = %s""",
        (customer_id, PROFILE, counter_type, period_key),
    ).fetchone()
    return row["amount_agorot"] if row else 0


def _reserved(conn, customer_id: str, direction: str, own_operation: str | None) -> int:
    return conn.execute(
        """SELECT coalesce(sum(amount_agorot), 0)::bigint AS total FROM limit_reservations
           WHERE customer_id = %s AND direction = %s AND status = 'ACTIVE'
             AND operation_id IS DISTINCT FROM %s""",
        (customer_id, direction, own_operation),
    ).fetchone()["total"]


def remaining_to_send(
    conn: psycopg.Connection, customer_id: str, at: datetime, own_operation: str | None = None
) -> dict[str, int]:
    """How much the customer can still send under each limit."""
    limits = limits_in_force(conn, at)
    reserved = _reserved(conn, customer_id, "SEND", own_operation)
    remaining = {
        "DAILY_SEND": limits["daily_send_limit_agorot"]
        - _completed(conn, customer_id, "SEND_DAY", day_key(at)) - reserved,
        "MONTHLY_SEND": limits["monthly_send_limit_agorot"]
        - _completed(conn, customer_id, "SEND_MONTH", month_key(at)) - reserved,
    }
    window = conn.execute(
        "SELECT ends_at, amount_agorot FROM first_transfer_windows WHERE customer_id = %s AND pricing_profile = %s",
        (customer_id, PROFILE),
    ).fetchone()
    if window is None or at < window["ends_at"]:
        used = window["amount_agorot"] if window else 0
        remaining["FIRST_24_HOURS"] = limits["first_posted_window_limit_agorot"] - used - reserved
    return {name: max(0, amount) for name, amount in remaining.items()}


def check_send(conn, customer_id: str, amount: int, at: datetime, own_operation: str | None = None) -> None:
    for name, left in remaining_to_send(conn, customer_id, at, own_operation).items():
        if amount > left:
            raise LimitExceeded("the amount is above a transfer limit", limit=name, remaining_agorot=left)


def total_funds(conn: psycopg.Connection, customer_id: str, own_operation: str | None = None) -> int:
    """Money counted against the holding cap. Holds are already inside the posted balance."""
    return conn.execute(
        """SELECT (SELECT posted_balance_agorot FROM accounts
                   WHERE customer_id = %(c)s AND account_type = 'WALLET')
                + (SELECT coalesce(sum(principal_agorot + maturity_interest_agorot), 0) FROM deposit_positions
                   WHERE customer_id = %(c)s AND status = 'OPEN')
                + (SELECT coalesce(sum(wallet_capacity_reserved_agorot), 0) FROM card_funding_requests
                   WHERE customer_id = %(c)s AND operation_id IS DISTINCT FROM %(own)s) AS total""",
        {"c": customer_id, "own": own_operation},
    ).fetchone()["total"] + _reserved(conn, customer_id, "RECEIVE", own_operation)


def check_receive(conn, customer_id: str, amount: int, at: datetime, own_operation: str | None = None) -> None:
    """The sender may see this error, so it does not reveal the recipient's balance."""
    limits = limits_in_force(conn, at)
    year_total = _completed(conn, customer_id, "RECEIVE_YEAR", year_key(at)) + _reserved(
        conn, customer_id, "RECEIVE", own_operation)
    if year_total + amount > limits["annual_receive_limit_agorot"]:
        raise LimitExceeded("the recipient cannot receive this amount", limit="ANNUAL_RECEIVE")
    if total_funds(conn, customer_id, own_operation) + amount > limits["max_total_funds_agorot"]:
        raise LimitExceeded("the recipient cannot receive this amount", limit="TOTAL_FUNDS")


def reserve(conn, operation_id: str, sender: str, receiver: str, amount: int, at: datetime, until: datetime) -> None:
    for customer_id, direction in [(sender, "SEND"), (receiver, "RECEIVE")]:
        conn.execute(
            """INSERT INTO limit_reservations (operation_id, customer_id, direction, amount_agorot, created_at, expires_at)
               VALUES (%s, %s, %s, %s, %s, %s)""",
            (operation_id, customer_id, direction, amount, at, until),
        )


def close_reservations(conn, operation_id: str, status: str) -> None:
    conn.execute(
        "UPDATE limit_reservations SET status = %s WHERE operation_id = %s AND status = 'ACTIVE'",
        (status, operation_id),
    )


def record_completed(conn, sender: str, receiver: str, amount: int, at: datetime) -> None:
    """Add a completed transfer to the counters."""
    for customer_id, counter_type, period_key in [
        (sender, "SEND_DAY", day_key(at)),
        (sender, "SEND_MONTH", month_key(at)),
        (receiver, "RECEIVE_YEAR", year_key(at)),
    ]:
        conn.execute(
            """INSERT INTO activity_counters (customer_id, pricing_profile, counter_type, period_key, amount_agorot)
               VALUES (%s, %s, %s, %s, %s)
               ON CONFLICT (customer_id, pricing_profile, counter_type, period_key)
               DO UPDATE SET amount_agorot = activity_counters.amount_agorot + EXCLUDED.amount_agorot""",
            (customer_id, PROFILE, counter_type, period_key, amount),
        )
    hours = limits_in_force(conn, at)["first_posted_window_hours"]
    conn.execute(
        """INSERT INTO first_transfer_windows AS w (customer_id, pricing_profile, started_at, ends_at, amount_agorot)
           VALUES (%s, %s, %s, %s, %s)
           ON CONFLICT (customer_id, pricing_profile)
           DO UPDATE SET amount_agorot = w.amount_agorot + EXCLUDED.amount_agorot
           WHERE EXCLUDED.started_at < w.ends_at""",
        (sender, PROFILE, at, at + timedelta(hours=hours), amount),
    )
