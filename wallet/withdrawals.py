"""Simulated withdrawal from a wallet to SYS-WITHDRAWAL-EXTERNAL. No real bank, no fee.

prepare_withdrawal     show the terms; nothing is held
confirm_withdrawal     the owner approves; money is held and a human review is opened
continue_after_review  apply the reviewer's decision: post or reject
cancel / expire        release the hold

`conn` must be opened with connect(autocommit=True). Lock order: withdrawal row, then wallet.
"""

import uuid
from datetime import datetime, timedelta

import psycopg
from psycopg.types.json import Jsonb

from financial_core import risk
from financial_core.actors import require_customer
from financial_core.clock import business_now
from financial_core.errors import InvalidInput, InvalidState, NotAuthorized, NotFound, StaleTerms
from financial_core.fees import PROFILE
from financial_core.holds import available, consume_hold, lock_wallets, place_hold, release_hold, require_available
from financial_core.ledger import (
    IdempotencyConflict, add_audit, add_cash_event, add_event, create_operation, post_transaction,
)

WITHDRAWAL_TTL = timedelta(hours=24)
DESTINATION = "SYS-WITHDRAWAL-EXTERNAL"
OPEN_STATUSES = ("AWAITING_CONFIRMATION", "REVIEW_REQUIRED")
NEXT_ACTION = {"AWAITING_CONFIRMATION": "OWNER_APPROVAL", "REVIEW_REQUIRED": "FRAUD_REVIEW"}


def prepare_withdrawal(
    conn: psycopg.Connection, user_id: str, *, amount_agorot: int, idempotency_key: str,
    correlation_id: str | None = None,
) -> dict:
    """Create the request and return the terms to show. A retry with the same key returns the same request."""
    if type(amount_agorot) is not int or amount_agorot <= 0:
        raise InvalidInput("the amount must be a positive whole number of agorot")
    if not idempotency_key:
        raise InvalidInput("an idempotency key is required")
    expire_due_withdrawals(conn)
    unique = uuid.uuid4().hex
    operation_id, withdrawal_id = f"OP-{unique}", f"WD-{unique}"
    with conn.transaction():
        customer = require_customer(conn, user_id)
        now = business_now(conn)
        try:
            created = create_operation(
                conn, operation_id=operation_id, operation_type="WITHDRAWAL", pricing_profile=PROFILE,
                initiated_by=user_id, idempotency_key=idempotency_key,
                correlation_id=correlation_id or f"CORR-{unique}", created_at=now,
                content={"type": "WITHDRAWAL", "customer": customer, "amount": amount_agorot})
        except IdempotencyConflict:
            raise InvalidInput("this idempotency key was already used for a different request") from None
        if created:
            require_available(conn, f"W-{customer}", amount_agorot)
            conn.execute(
                """INSERT INTO withdrawal_requests (withdrawal_request_id, operation_id, customer_id, wallet_id,
                       amount_agorot, funding_source_id, status, created_at, expires_at)
                   VALUES (%s, %s, %s, %s, %s, %s, 'AWAITING_CONFIRMATION', %s, %s)""",
                (withdrawal_id, operation_id, customer, f"W-{customer}", amount_agorot, f"W-{customer}", now,
                 now + WITHDRAWAL_TTL))
        else:
            withdrawal_id = conn.execute(
                """SELECT withdrawal_request_id FROM withdrawal_requests JOIN operations USING (operation_id)
                   WHERE initiated_by = %s AND idempotency_key = %s""", (user_id, idempotency_key),
            ).fetchone()["withdrawal_request_id"]
    return get_withdrawal_status(conn, user_id, withdrawal_id)


def confirm_withdrawal(
    conn: psycopg.Connection, user_id: str, withdrawal_request_id: str, *, amount_agorot: int, withdrawal_version: int
) -> dict:
    """The owner approves exactly this amount and version. Money is held, and a person must review it."""
    customer = require_customer(conn, user_id)
    with conn.transaction():
        row, now = _lock(conn, withdrawal_request_id, customer)
        if row["status"] in ("REJECTED", "CANCELLED", "EXPIRED"):
            raise InvalidState("the withdrawal is already closed", status=row["status"])
        if row["status"] == "AWAITING_CONFIRMATION" and not _expire_if_due(conn, row, now):
            if (amount_agorot, withdrawal_version) != (row["amount_agorot"], row["withdrawal_version"]):
                raise StaleTerms("the approved amount or version is not the current one")
            operation_id, amount, version = row["operation_id"], row["amount_agorot"], row["withdrawal_version"]
            require_available(conn, row["wallet_id"], amount)
            place_hold(conn, operation_id=operation_id, operation_type="WITHDRAWAL", operation_version=version,
                       wallet_id=row["wallet_id"], amount=amount, at=now, until=row["expires_at"])
            conn.execute(
                """INSERT INTO approvals (approval_id, operation_id, operation_version, approval_role, decision,
                       user_id, terms_shown, decided_at)
                   VALUES (%s, %s, %s, 'OWNER', 'APPROVED', %s, %s, %s)""",
                (f"AP-{operation_id}-OWNER-{version}", operation_id, version, user_id,
                 Jsonb({"amount_agorot": amount, "currency": "ILS", "fee_agorot": 0, "destination": DESTINATION}), now))
            risk.review_unsupported(conn, operation_id=operation_id, operation_type="WITHDRAWAL",
                                    operation_version=version, correlation_id=row["correlation_id"], at=now)
            _set_status(conn, row, "REVIEW_REQUIRED", "UNSUPPORTED_OPERATION", user_id, now)
    return get_withdrawal_status(conn, user_id, withdrawal_request_id)


def cancel_withdrawal(conn: psycopg.Connection, user_id: str, withdrawal_request_id: str) -> dict:
    customer = require_customer(conn, user_id)
    with conn.transaction():
        row, now = _lock(conn, withdrawal_request_id, customer)
        if row["status"] in OPEN_STATUSES:
            if not _expire_if_due(conn, row, now):
                _close(conn, row, "CANCELLED", None, user_id, now)
        elif row["status"] != "CANCELLED":
            raise InvalidState("the withdrawal is already closed", status=row["status"])
    return get_withdrawal_status(conn, user_id, withdrawal_request_id)


def continue_after_review(conn: psycopg.Connection, withdrawal_request_id: str) -> str:
    """Apply the stored decision of a fraud reviewer. Returns the new status."""
    with conn.transaction():
        row, now = _lock(conn, withdrawal_request_id)
        if row["status"] == "REVIEW_REQUIRED" and not _expire_if_due(conn, row, now):
            review = risk.latest_review(conn, row["operation_id"], row["withdrawal_version"])
            if review is None or review["review_status"] != "RESOLVED":
                raise InvalidState("the fraud review is not finished")
            if review["reviewer_role"] != "FRAUD_REVIEWER" or not review["reviewer_active"]:
                raise NotAuthorized("the decision was not made by a fraud reviewer")
            if review["reviewer_decision"] == "ALLOW":
                _post(conn, row, review["reviewer_user_id"], now)
            else:
                _close(conn, row, "REJECTED", "FRAUD_REVIEW", review["reviewer_user_id"], now)
    return _read(conn, withdrawal_request_id)["status"]


def expire_due_withdrawals(conn: psycopg.Connection) -> int:
    due = conn.execute(
        """SELECT withdrawal_request_id FROM withdrawal_requests
           WHERE status IN ('AWAITING_CONFIRMATION', 'REVIEW_REQUIRED') AND expires_at <= business_now()""").fetchall()
    expired = 0
    for item in due:
        with conn.transaction():
            row, now = _lock(conn, item["withdrawal_request_id"])
            expired += row["status"] in OPEN_STATUSES and _expire_if_due(conn, row, now)
    return expired


def get_withdrawal_status(conn: psycopg.Connection, user_id: str, withdrawal_request_id: str) -> dict:
    row = _read(conn, withdrawal_request_id, require_customer(conn, user_id))
    result = {
        "operation_type": "WITHDRAWAL",
        **{key: row[key] for key in (
            "operation_id", "withdrawal_request_id", "withdrawal_version", "status", "status_reason", "row_version",
            "correlation_id", "amount_agorot", "currency", "posted_at")},
        "fee_agorot": row["quoted_fee_agorot"],
        "next_action": NEXT_ACTION.get(row["status"], "NONE"),
        "expires_at": row["expires_at"] if row["status"] in OPEN_STATUSES else None,
        "reference": row["posted_transaction_id"],
    }
    if row["status"] == "AWAITING_CONFIRMATION":
        result["available_after_agorot"] = available(conn, row["wallet_id"]) - row["amount_agorot"]
    return result


def _post(conn, row: dict, reviewer_id: str, now: datetime) -> None:
    operation_id, amount, version = row["operation_id"], row["amount_agorot"], row["withdrawal_version"]
    approved = conn.execute(
        """SELECT 1 FROM approvals WHERE operation_id = %s AND operation_version = %s
             AND approval_role = 'OWNER' AND decision = 'APPROVED'""", (operation_id, version)).fetchone()
    if not approved:
        raise InvalidState("the owner did not approve this version")
    require_available(conn, row["wallet_id"], amount, own_operation=operation_id)
    transaction_id = f"LT-{operation_id}"
    post_transaction(
        conn, ledger_transaction_id=transaction_id, operation_id=operation_id, operation_version=version,
        occurred_at=now, entries=[(row["wallet_id"], "PRINCIPAL", -amount), (DESTINATION, "PRINCIPAL", amount)])
    consume_hold(conn, operation_id, transaction_id, now)
    row_version = conn.execute(
        """UPDATE withdrawal_requests SET status = 'POSTED', status_reason = NULL, posted_transaction_id = %s,
               posted_at = %s WHERE withdrawal_request_id = %s RETURNING row_version""",
        (transaction_id, now, row["withdrawal_request_id"])).fetchone()["row_version"]
    add_audit(conn, occurred_at=now, actor_id=reviewer_id, action="WITHDRAWAL_POSTED", entity_type="WITHDRAWAL",
              entity_id=row["withdrawal_request_id"], correlation_id=row["correlation_id"],
              details={"amount_agorot": amount, "ledger_transaction_id": transaction_id})
    add_cash_event(
        conn, event_id=f"EVT-{operation_id}-POSTED", event_type="WITHDRAWAL_POSTED", operation_id=operation_id,
        operation_type="WITHDRAWAL", operation_version=version, entity_version=row_version, pricing_profile=PROFILE,
        ledger_transaction_id=transaction_id, amounts_agorot={"principal": amount},
        account_refs=[row["wallet_id"], DESTINATION], occurred_at=now, correlation_id=row["correlation_id"],
        sender_id=row["customer_id"])


def _expire_if_due(conn, row: dict, now: datetime) -> bool:
    if now < row["expires_at"]:
        return False
    _close(conn, row, "EXPIRED", None, "SYSTEM", now)
    return True


def _close(conn, row: dict, status: str, reason: str | None, actor_id: str, now: datetime) -> None:
    release_hold(conn, row["operation_id"], status, now)
    _set_status(conn, row, status, reason, actor_id, now)


def _set_status(conn, row: dict, status: str, reason: str | None, actor_id: str, now: datetime) -> None:
    version = conn.execute(
        """UPDATE withdrawal_requests SET status = %s, status_reason = %s WHERE withdrawal_request_id = %s
           RETURNING row_version""", (status, reason, row["withdrawal_request_id"])).fetchone()["row_version"]
    add_audit(conn, occurred_at=now, actor_id=actor_id, action=f"WITHDRAWAL_{status}", entity_type="WITHDRAWAL",
              entity_id=row["withdrawal_request_id"], correlation_id=row["correlation_id"], details={"reason": reason})
    add_event(
        conn, event_id=f"EVT-{row['operation_id']}-{version}", event_type=f"WITHDRAWAL_{status}",
        event_category="STATE_CHANGE", entity_type="WITHDRAWAL", entity_id=row["operation_id"], entity_version=version,
        operation_id=row["operation_id"], operation_type="WITHDRAWAL", operation_version=row["withdrawal_version"],
        pricing_profile=PROFILE, status=status, amounts_agorot={"principal": row["amount_agorot"]}, occurred_at=now,
        correlation_id=row["correlation_id"], sender_id=row["customer_id"], payload={"reason": reason})


def _read(conn, withdrawal_id: str, customer: str | None = None) -> dict:
    """Another customer's withdrawal looks like one that does not exist."""
    row = conn.execute(
        """SELECT w.*, o.correlation_id FROM withdrawal_requests w JOIN operations o USING (operation_id)
           WHERE withdrawal_request_id = %s""", (withdrawal_id,)).fetchone()
    if row is None or customer not in (None, row["customer_id"]):
        raise NotFound("withdrawal not found")
    return row


def _lock(conn, withdrawal_id: str, customer: str | None = None) -> tuple[dict, datetime]:
    conn.execute("SELECT 1 FROM withdrawal_requests WHERE withdrawal_request_id = %s FOR UPDATE", (withdrawal_id,))
    row = _read(conn, withdrawal_id, customer)
    lock_wallets(conn, row["wallet_id"])
    return row, business_now(conn)
