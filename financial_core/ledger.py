"""The only code that creates operations, ledger postings and outbox events.

Every function works inside the caller's database transaction, so the money movement,
the status change and the event are saved together or not at all.
"""

import hashlib
import json
from datetime import datetime

import psycopg
from psycopg.types.json import Jsonb


class IdempotencyConflict(Exception):
    """The same key or operation id was used again with different content."""


def fingerprint(content: dict) -> str:
    """Stable hash of a request, used to recognise a retry."""
    text = json.dumps(content, sort_keys=True, default=str, ensure_ascii=False)
    return hashlib.sha256(text.encode()).hexdigest()


def create_operation(
    conn: psycopg.Connection,
    *,
    operation_id: str,
    operation_type: str,
    pricing_profile: str,
    initiated_by: str,
    idempotency_key: str,
    content: dict,
    correlation_id: str,
    created_at: datetime | str,
) -> bool:
    """Register an operation. Return False when this exact operation already exists."""
    request_fingerprint = fingerprint(content)
    created = conn.execute(
        """INSERT INTO operations (operation_id, operation_type, pricing_profile, initiated_by,
               idempotency_key, request_fingerprint, correlation_id, created_at)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
           ON CONFLICT DO NOTHING RETURNING operation_id""",
        (operation_id, operation_type, pricing_profile, initiated_by, idempotency_key,
         request_fingerprint, correlation_id, created_at),
    ).fetchone()
    if created:
        return True
    existing = conn.execute(
        """SELECT request_fingerprint FROM operations
           WHERE operation_id = %s OR (initiated_by = %s AND idempotency_key = %s)""",
        (operation_id, initiated_by, idempotency_key),
    ).fetchall()
    if [row["request_fingerprint"] for row in existing] != [request_fingerprint]:
        raise IdempotencyConflict(f"{operation_id} already exists with different content")
    return False


def post_transaction(
    conn: psycopg.Connection,
    *,
    ledger_transaction_id: str,
    operation_id: str,
    entries: list[tuple[str, str, int]],
    occurred_at: datetime | str,
    operation_version: int = 1,
) -> None:
    """Move money. Each entry is (account_id, entry_kind, amount_agorot) and the sum must be zero."""
    if sum(amount for _, _, amount in entries) != 0:
        raise ValueError(f"entries of {ledger_transaction_id} do not sum to zero")
    # A fixed lock order prevents two postings from waiting for each other.
    conn.execute(
        "SELECT account_id FROM accounts WHERE account_id = ANY(%s) ORDER BY account_id FOR UPDATE",
        ([account for account, _, _ in entries],),
    )
    conn.execute(
        """INSERT INTO ledger_transactions (ledger_transaction_id, operation_id, operation_version, occurred_at)
           VALUES (%s, %s, %s, %s)""",
        (ledger_transaction_id, operation_id, operation_version, occurred_at),
    )
    for entry_no, (account_id, entry_kind, amount) in enumerate(entries, start=1):
        conn.execute(
            """INSERT INTO ledger_entries (ledger_transaction_id, entry_no, account_id, entry_kind, amount_agorot)
               VALUES (%s, %s, %s, %s, %s)""",
            (ledger_transaction_id, entry_no, account_id, entry_kind, amount),
        )


def add_event(
    conn: psycopg.Connection,
    *,
    event_id: str,
    event_type: str,
    event_category: str,
    entity_type: str,
    entity_id: str,
    entity_version: int,
    operation_id: str,
    operation_type: str,
    pricing_profile: str,
    status: str,
    amounts_agorot: dict[str, int],
    occurred_at: datetime | str,
    correlation_id: str,
    operation_version: int = 1,
    ledger_transaction_id: str | None = None,
    account_refs: list[str] | None = None,
    sender_id: str | None = None,
    recipient_id: str | None = None,
    payload: dict | None = None,
) -> None:
    """Queue an event for publishing, in the same transaction as the change it describes."""
    conn.execute(
        """INSERT INTO outbox_events (event_id, event_type, event_category, entity_type, entity_id,
               entity_version, operation_id, operation_type, operation_version, ledger_transaction_id,
               pricing_profile, status, amounts_agorot, sender_id, recipient_id, account_refs,
               occurred_at, correlation_id, payload)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
        (event_id, event_type, event_category, entity_type, entity_id, entity_version, operation_id,
         operation_type, operation_version, ledger_transaction_id, pricing_profile, status,
         Jsonb(amounts_agorot), sender_id, recipient_id, Jsonb(account_refs or []), occurred_at,
         correlation_id, Jsonb(payload or {})),
    )


def add_cash_event(
    conn: psycopg.Connection, *, operation_id: str, operation_type: str, entity_version: int = 1, **fields
) -> None:
    """Queue the event of a completed money movement."""
    add_event(
        conn, event_category="CASH_MOVEMENT", entity_type=operation_type, entity_id=operation_id,
        entity_version=entity_version, operation_id=operation_id, operation_type=operation_type,
        status="POSTED", **fields,
    )


def add_audit(
    conn: psycopg.Connection,
    *,
    occurred_at: datetime,
    actor_id: str,
    action: str,
    entity_type: str,
    entity_id: str,
    correlation_id: str,
    details: dict | None = None,
) -> None:
    """Record who did what."""
    conn.execute(
        """INSERT INTO audit_log (occurred_at, actor_id, action, entity_type, entity_id, correlation_id, details)
           VALUES (%s, %s, %s, %s, %s, %s, %s)""",
        (occurred_at, actor_id, action, entity_type, entity_id, correlation_id, Jsonb(details or {})),
    )
