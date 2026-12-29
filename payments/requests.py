"""Payment requests. A request moves no money and holds no money.

When the payer approves, a normal transfer is created, and the requester must still approve it as recipient.
"""

import uuid
from datetime import timedelta

import psycopg
from psycopg.types.json import Jsonb

from financial_core import risk
from financial_core.actors import require_customer
from financial_core.clock import business_now
from financial_core.errors import InvalidInput, InvalidState, NotAuthorized, NotFound
from financial_core.fees import PROFILE
from financial_core.ledger import IdempotencyConflict, add_audit, add_event, create_operation
from payments import transfers

REQUEST_TTL = timedelta(days=7)
NEXT_ACTION = {"PENDING_PAYER": "PAYER_APPROVAL", "TRANSFER_CREATED": "SEE_TRANSFER"}


def request_payment(
    conn: psycopg.Connection, user_id: str, *, payer_customer_id: str, amount_agorot: int,
    idempotency_key: str, note: str | None = None, correlation_id: str | None = None,
) -> dict:
    if not idempotency_key:
        raise InvalidInput("an idempotency key is required")
    unique = uuid.uuid4().hex
    operation_id, request_id = f"OP-{unique}", f"PR-{unique}"
    with conn.transaction():
        requester = require_customer(conn, user_id)
        transfers.check_input(conn, payer_customer_id, requester, amount_agorot)
        now = business_now(conn)
        try:
            created = create_operation(
                conn, operation_id=operation_id, operation_type="PAYMENT_REQUEST", pricing_profile=PROFILE,
                initiated_by=user_id, idempotency_key=idempotency_key,
                correlation_id=correlation_id or f"CORR-{unique}", created_at=now,
                content={"type": "PAYMENT_REQUEST", "payer": payer_customer_id, "amount": amount_agorot, "note": note})
        except IdempotencyConflict:
            raise InvalidInput("this idempotency key was already used for a different request") from None
        if created:
            conn.execute(
                """INSERT INTO payment_requests (payment_request_id, operation_id, requester_customer_id,
                       payer_customer_id, amount_agorot, note, status, created_at, expires_at)
                   VALUES (%s, %s, %s, %s, %s, %s, 'PENDING_PAYER', %s, %s)""",
                (request_id, operation_id, requester, payer_customer_id, amount_agorot, note, now, now + REQUEST_TTL))
            _record(conn, request_id, user_id, now)
        else:
            request_id = conn.execute(
                """SELECT payment_request_id FROM payment_requests JOIN operations USING (operation_id)
                   WHERE initiated_by = %s AND idempotency_key = %s""", (user_id, idempotency_key),
            ).fetchone()["payment_request_id"]
    return get_payment_request(conn, user_id, request_id)


def approve_payment_request(
    conn: psycopg.Connection, risk_service: risk.RiskService, user_id: str, payment_request_id: str, *,
    amount_agorot: int,
) -> dict:
    """The payer approves. Returns the transfer, which still waits for the requester's approval as recipient."""
    transfers.expire_due_transfers(conn)
    payer = require_customer(conn, user_id)
    with conn.transaction():
        row, now = _lock(conn, payment_request_id)
        if row["payer_customer_id"] != payer:
            raise NotAuthorized("only the payer can approve this request")
        transfer_id = row["transfer_request_id"]
        if row["status"] == "PENDING_PAYER" and now < row["expires_at"]:
            if amount_agorot != row["amount_agorot"]:
                raise InvalidInput("the approved amount is not the requested amount")
            transfer_id = transfers.insert_transfer(
                conn, user_id=user_id, sender=payer, receiver=row["requester_customer_id"],
                amount=amount_agorot, idempotency_key=f"payment-request:{payment_request_id}",
                correlation_id=row["correlation_id"])
            conn.execute(
                """INSERT INTO approvals (approval_id, operation_id, operation_version, approval_role, decision,
                       user_id, terms_shown, decided_at)
                   VALUES (%s, %s, 1, 'PAYER', 'APPROVED', %s, %s, %s)""",
                (f"AP-{row['operation_id']}-PAYER", row["operation_id"], user_id,
                 Jsonb({"requester_customer_id": row["requester_customer_id"], "amount_agorot": amount_agorot,
                        "sender_fee_agorot": 0}), now))
            conn.execute(
                """UPDATE payment_requests SET status = 'TRANSFER_CREATED', transfer_request_id = %s
                   WHERE payment_request_id = %s""", (transfer_id, payment_request_id))
            _record(conn, payment_request_id, user_id, now)
        elif transfer_id is None:
            raise InvalidState("the payment request is closed or has expired", status=row["status"])
    return transfers.run_first_risk_check(conn, risk_service, user_id, transfer_id)


def reject_payment_request(conn: psycopg.Connection, user_id: str, payment_request_id: str) -> dict:
    return _close(conn, user_id, payment_request_id, "payer_customer_id", "REJECTED")


def cancel_payment_request(conn: psycopg.Connection, user_id: str, payment_request_id: str) -> dict:
    return _close(conn, user_id, payment_request_id, "requester_customer_id", "CANCELLED")


def expire_due_requests(conn: psycopg.Connection) -> int:
    with conn.transaction():
        now = business_now(conn)
        rows = conn.execute(
            """UPDATE payment_requests SET status = 'EXPIRED'
               WHERE status = 'PENDING_PAYER' AND expires_at <= %s RETURNING payment_request_id""", (now,)).fetchall()
        for row in rows:
            _record(conn, row["payment_request_id"], "SYSTEM", now)
    return len(rows)


def get_payment_request(conn: psycopg.Connection, user_id: str, payment_request_id: str) -> dict:
    customer = require_customer(conn, user_id)
    row = _read(conn, payment_request_id)
    if customer not in (row["requester_customer_id"], row["payer_customer_id"]):
        raise NotFound("payment request not found")
    return {
        "operation_id": row["operation_id"],
        "operation_type": "PAYMENT_REQUEST",
        **{key: row[key] for key in (
            "payment_request_id", "status", "row_version", "expires_at", "correlation_id", "requester_customer_id",
            "payer_customer_id", "amount_agorot", "currency", "note", "transfer_request_id")},
        "next_action": NEXT_ACTION.get(row["status"], "NONE"),
    }


def _close(conn, user_id, request_id, party, status) -> dict:
    customer = require_customer(conn, user_id)
    with conn.transaction():
        row, now = _lock(conn, request_id)
        if row[party] != customer:
            raise NotAuthorized("this customer cannot close the request")
        if row["status"] == "PENDING_PAYER":
            conn.execute("UPDATE payment_requests SET status = %s WHERE payment_request_id = %s", (status, request_id))
            _record(conn, request_id, user_id, now)
        elif row["status"] != status:
            raise InvalidState("the payment request is already handled", status=row["status"])
    return get_payment_request(conn, user_id, request_id)


def _read(conn, request_id: str) -> dict:
    row = conn.execute(
        """SELECT p.*, o.correlation_id FROM payment_requests p JOIN operations o USING (operation_id)
           WHERE payment_request_id = %s""", (request_id,)).fetchone()
    if row is None:
        raise NotFound("payment request not found")
    return row


def _lock(conn, request_id: str):
    conn.execute("SELECT 1 FROM payment_requests WHERE payment_request_id = %s FOR UPDATE", (request_id,))
    return _read(conn, request_id), business_now(conn)


def _record(conn, request_id: str, actor_id: str, now) -> None:
    row = _read(conn, request_id)
    add_audit(conn, occurred_at=now, actor_id=actor_id, action=f"PAYMENT_REQUEST_{row['status']}",
              entity_type="PAYMENT_REQUEST", entity_id=request_id, correlation_id=row["correlation_id"])
    add_event(
        conn, event_id=f"EVT-{row['operation_id']}-{row['row_version']}", event_type=f"PAYMENT_REQUEST_{row['status']}",
        event_category="STATE_CHANGE", entity_type="PAYMENT_REQUEST", entity_id=row["operation_id"],
        entity_version=row["row_version"], operation_id=row["operation_id"], operation_type="PAYMENT_REQUEST",
        pricing_profile=PROFILE, status=row["status"], amounts_agorot={"principal": row["amount_agorot"]},
        occurred_at=now, correlation_id=row["correlation_id"], sender_id=row["payer_customer_id"],
        recipient_id=row["requester_customer_id"], payload={"transfer_request_id": row["transfer_request_id"]})
