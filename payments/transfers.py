"""Customer-to-customer transfers.

create_transfer            sender approves; money is held; first risk check
approve_incoming_transfer  recipient approves the amount and the fee quote; second risk check; posting
reject / cancel / expire   release the hold; no money moves
continue_after_review      apply a fraud reviewer's decision

`conn` must be opened with connect(autocommit=True). Each step is one short transaction, and the
risk service is called between transactions. Lock order: transfer row, then wallets.
Refusals raise a FinancialError and change nothing. Anything that changed state returns the transfer.
"""

import uuid
from datetime import datetime, timedelta

import psycopg
from psycopg.types.json import Jsonb

from financial_core import limits, risk
from financial_core.actors import require_customer
from financial_core.clock import business_now, month_key
from financial_core.errors import (
    FinancialError, InvalidInput, InvalidState, NotAuthorized, NotFound, StaleTerms,
)
from financial_core.fees import PROFILE, FeeQuote, quote_fee
from financial_core.holds import (
    available, consume_hold, lock_wallets, place_hold, release_hold, require_available,
)
from financial_core.ledger import (
    IdempotencyConflict, add_audit, add_cash_event, add_event, create_operation, post_transaction,
)

TRANSFER_TTL = timedelta(hours=24)
AWAITING_RISK_CHECK = "AWAITING_RISK_CHECK"
OPEN_STATUSES = ("PENDING_RECIPIENT", "REVIEW_REQUIRED")
NEXT_ACTION = {"PENDING_RECIPIENT": "RECIPIENT_APPROVAL", "REVIEW_REQUIRED": "FRAUD_REVIEW"}


# ---------- Reading ----------

def quote_transfer(conn: psycopg.Connection, user_id: str, receiver_customer_id: str, amount_agorot: int) -> dict:
    """What the sender sees before approving. Changes nothing."""
    sender = require_customer(conn, user_id)
    check_input(conn, sender, receiver_customer_id, amount_agorot)
    money = available(conn, f"W-{sender}")
    return {
        "receiver_customer_id": receiver_customer_id,
        "amount_agorot": amount_agorot,
        "sender_fee_agorot": 0,
        "currency": "ILS",
        "available_agorot": money,
        "available_after_agorot": money - amount_agorot,
        "funding_gap_agorot": max(0, amount_agorot - money),
        "remaining_limits_agorot": limits.remaining_to_send(conn, sender, business_now(conn)),
    }


def get_transfer(conn: psycopg.Connection, user_id: str, transfer_request_id: str) -> dict:
    """The transfer as this customer may see it. Only the recipient sees the fee quote."""
    customer = require_customer(conn, user_id)
    row = conn.execute(
        """SELECT t.*, o.correlation_id FROM transfer_requests t JOIN operations o USING (operation_id)
           WHERE transfer_request_id = %s AND %s IN (sender_customer_id, receiver_customer_id)""",
        (transfer_request_id, customer),
    ).fetchone()
    if row is None:
        raise NotFound("transfer not found")
    return _view(row, customer)


def get_pending_incoming_transfers(conn: psycopg.Connection, user_id: str) -> list[dict]:
    customer = require_customer(conn, user_id)
    rows = conn.execute(
        """SELECT t.*, o.correlation_id FROM transfer_requests t JOIN operations o USING (operation_id)
           WHERE receiver_customer_id = %s AND status = 'PENDING_RECIPIENT' AND expires_at > business_now()
           ORDER BY created_at""",
        (customer,),
    ).fetchall()
    return [_view(row, customer) for row in rows]


def _view(row: dict, customer: str) -> dict:
    waiting = row["status"] in OPEN_STATUSES
    view = {
        "operation_id": row["operation_id"],
        "operation_type": "TRANSFER",
        "transfer_request_id": row["transfer_request_id"],
        "transfer_version": row["transfer_version"],
        "status": row["status"],
        "status_reason": row["status_reason"],
        "row_version": row["row_version"],
        "next_action": NEXT_ACTION.get(row["status"], "NONE"),
        "expires_at": row["expires_at"] if waiting else None,
        "correlation_id": row["correlation_id"],
        "sender_customer_id": row["sender_customer_id"],
        "receiver_customer_id": row["receiver_customer_id"],
        "amount_agorot": row["amount_agorot"],
        "sender_fee_agorot": row["quoted_fee_agorot"],
        "currency": row["currency"],
        "posted_at": row["posted_at"],
        "ledger_transaction_id": row["posted_transaction_id"],
    }
    if customer == row["receiver_customer_id"] and row["recipient_fee_quote_version"]:
        view["recipient_fee"] = {
            "quote_version": row["recipient_fee_quote_version"],
            "fee_agorot": row["recipient_fee_quote_agorot"],
            "taxable_agorot": row["recipient_taxable_increment_quote_agorot"],
            "fee_policy_version": row["fee_policy_version"],
            "collected": "MONTHLY_INVOICE",
        }
    return view


# ---------- Creating ----------

def create_transfer(
    conn: psycopg.Connection, risk_service: risk.RiskService, user_id: str, *,
    receiver_customer_id: str, amount_agorot: int, idempotency_key: str, correlation_id: str | None = None,
) -> dict:
    """The sender approves this recipient and amount. A retry with the same key returns the same transfer."""
    if not idempotency_key:
        raise InvalidInput("an idempotency key is required")
    expire_due_transfers(conn)
    with conn.transaction():
        sender = require_customer(conn, user_id)
        transfer_id = insert_transfer(
            conn, user_id=user_id, sender=sender, receiver=receiver_customer_id, amount=amount_agorot,
            idempotency_key=idempotency_key, correlation_id=correlation_id)
    return run_first_risk_check(conn, risk_service, user_id, transfer_id)


def insert_transfer(
    conn: psycopg.Connection, *, user_id: str, sender: str, receiver: str, amount: int,
    idempotency_key: str, correlation_id: str | None,
) -> str:
    """Record the transfer, the sender's approval and the hold. Runs inside the caller's transaction.

    The row starts as REVIEW_REQUIRED: if the process stops before the risk check, nothing can be posted.
    """
    check_input(conn, sender, receiver, amount)
    unique = uuid.uuid4().hex
    operation_id, transfer_id = f"OP-{unique}", f"TR-{unique}"
    correlation_id = correlation_id or f"CORR-{unique}"
    now = business_now(conn)
    try:
        created = create_operation(
            conn, operation_id=operation_id, operation_type="TRANSFER", pricing_profile=PROFILE,
            initiated_by=user_id, idempotency_key=idempotency_key, correlation_id=correlation_id, created_at=now,
            content={"type": "TRANSFER", "sender": sender, "receiver": receiver, "amount": amount})
    except IdempotencyConflict:
        raise InvalidInput("this idempotency key was already used for a different request") from None
    if not created:
        return conn.execute(
            """SELECT transfer_request_id FROM transfer_requests JOIN operations USING (operation_id)
               WHERE initiated_by = %s AND idempotency_key = %s""",
            (user_id, idempotency_key),
        ).fetchone()["transfer_request_id"]

    sender_wallet, receiver_wallet = f"W-{sender}", f"W-{receiver}"
    lock_wallets(conn, sender_wallet, receiver_wallet)
    now = business_now(conn)
    expires_at = now + TRANSFER_TTL
    require_available(conn, sender_wallet, amount)
    limits.check_send(conn, sender, amount, now)
    limits.check_receive(conn, receiver, amount, now)
    quote = quote_fee(conn, receiver, amount, now)
    row = conn.execute(
        """INSERT INTO transfer_requests (transfer_request_id, operation_id, pricing_profile,
               sender_customer_id, sender_wallet_id, receiver_customer_id, receiver_wallet_id, amount_agorot,
               status, status_reason, created_at, expires_at, funding_source_id, activity_limit_version,
               fee_policy_version, recipient_fee_quote_version, recipient_fee_quoted_at,
               recipient_fee_quote_business_year, recipient_annual_received_before_quote_agorot,
               recipient_taxable_increment_quote_agorot, recipient_fee_quote_agorot)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'REVIEW_REQUIRED', %s, %s, %s, %s, %s, %s, 1, %s, %s, %s, %s, %s)
           RETURNING *""",
        (transfer_id, operation_id, PROFILE, sender, sender_wallet, receiver, receiver_wallet, amount,
         AWAITING_RISK_CHECK, now, expires_at, sender_wallet,
         limits.limits_in_force(conn, now)["activity_limit_version"], quote.fee_policy_version, now,
         quote.business_year, quote.received_before_agorot, quote.taxable_agorot, quote.fee_agorot),
    ).fetchone()
    place_hold(conn, operation_id=operation_id, operation_type="TRANSFER", wallet_id=sender_wallet,
               amount=amount, at=now, until=expires_at)
    limits.reserve(conn, operation_id, sender, receiver, amount, now, expires_at)
    _add_approval(conn, row, "SENDER", user_id, now,
                  {"receiver_customer_id": receiver, "amount_agorot": amount, "currency": "ILS", "sender_fee_agorot": 0})
    add_audit(conn, occurred_at=now, actor_id=user_id, action="TRANSFER_CREATED", entity_type="TRANSFER",
              entity_id=transfer_id, correlation_id=correlation_id, details={"amount_agorot": amount})
    return transfer_id


def run_first_risk_check(conn, risk_service: risk.RiskService, user_id: str, transfer_id: str) -> dict:
    row = _read(conn, transfer_id)
    if row["status"] == "REVIEW_REQUIRED" and row["status_reason"] == AWAITING_RISK_CHECK:
        assessment = _assess(conn, risk_service, row, "INITIATION")
        with conn.transaction():
            row, now = _lock(conn, transfer_id)
            if row["status_reason"] == AWAITING_RISK_CHECK and not _expire_if_due(conn, row, now):
                if assessment["decision"] == "ALLOW":
                    _set_status(conn, row, "PENDING_RECIPIENT", None, "SYSTEM", now)
                else:
                    _stop_for_risk(conn, row, assessment, now)
    return get_transfer(conn, user_id, transfer_id)


# ---------- Recipient decision ----------

def approve_incoming_transfer(
    conn: psycopg.Connection, risk_service: risk.RiskService, user_id: str, transfer_request_id: str, *,
    amount_agorot: int, fee_quote_version: int, fee_agorot: int,
) -> dict:
    """The recipient approves exactly what was shown. If the fee changed, a new approval is needed."""
    recipient = require_customer(conn, user_id)
    with conn.transaction():
        row, now = _lock(conn, transfer_request_id)
        _require_party(row, "receiver_customer_id", recipient)
        ready = False
        if row["status"] == "PENDING_RECIPIENT" and not _expire_if_due(conn, row, now):
            shown = (amount_agorot, fee_quote_version, fee_agorot)
            current = (row["amount_agorot"], row["recipient_fee_quote_version"], row["recipient_fee_quote_agorot"])
            if shown != current:
                raise StaleTerms("the approved amount or fee is not the current one")
            if not _requote_if_changed(conn, row, now):
                _add_approval(conn, row, "RECIPIENT", user_id, now, {
                    "sender_customer_id": row["sender_customer_id"], "amount_agorot": amount_agorot,
                    "currency": "ILS", "recipient_fee_agorot": fee_agorot,
                    "fee_policy_version": row["fee_policy_version"]})
                ready = True
        elif row["status"] in ("REJECTED", "CANCELLED", "BLOCKED"):
            raise InvalidState("the transfer is already closed", status=row["status"])
        elif row["status"] == "REVIEW_REQUIRED" and not _has_recipient_approval(conn, row):
            raise InvalidState("the transfer is waiting for a fraud review", status=row["status"])
    if ready:
        assessment = _assess(conn, risk_service, row, "PRE_COMMIT")
        with conn.transaction():
            row, now = _lock(conn, transfer_request_id)
            if row["status"] == "PENDING_RECIPIENT" and not _expire_if_due(conn, row, now):
                if assessment["decision"] == "ALLOW":
                    _complete(conn, row, now)
                else:
                    _stop_for_risk(conn, row, assessment, now)
    return get_transfer(conn, user_id, transfer_request_id)


def reject_incoming_transfer(
    conn: psycopg.Connection, user_id: str, transfer_request_id: str, reason: str | None = None
) -> dict:
    return _close_by_customer(conn, user_id, transfer_request_id, "receiver_customer_id", "REJECTED", reason)


def cancel_transfer(
    conn: psycopg.Connection, user_id: str, transfer_request_id: str, reason: str | None = None
) -> dict:
    return _close_by_customer(conn, user_id, transfer_request_id, "sender_customer_id", "CANCELLED", reason)


def _close_by_customer(conn, user_id, transfer_id, party, status, reason) -> dict:
    customer = require_customer(conn, user_id)
    with conn.transaction():
        row, now = _lock(conn, transfer_id)
        _require_party(row, party, customer)
        if row["status"] in OPEN_STATUSES:
            if not _expire_if_due(conn, row, now):
                _close(conn, row, status, reason, user_id, now)
        elif row["status"] != status:
            raise InvalidState("the transfer is already closed", status=row["status"])
    return get_transfer(conn, user_id, transfer_id)


# ---------- After a fraud review, and expiry ----------

def continue_after_review(conn: psycopg.Connection, transfer_request_id: str) -> str:
    """Apply the stored decision of a fraud reviewer. It never replaces a customer's approval.

    Returns the new status.
    """
    with conn.transaction():
        row, now = _lock(conn, transfer_request_id)
        if row["status"] == "REVIEW_REQUIRED" and not _expire_if_due(conn, row, now):
            review = risk.latest_review(conn, row["operation_id"], row["transfer_version"])
            if review is None or review["review_status"] != "RESOLVED":
                raise InvalidState("the fraud review is not finished")
            if review["reviewer_role"] != "FRAUD_REVIEWER" or not review["reviewer_active"]:
                raise NotAuthorized("the decision was not made by a fraud reviewer")
            if review["reviewer_decision"] == "BLOCK":
                _close(conn, row, "BLOCKED", "FRAUD_REVIEW", review["reviewer_user_id"], now)
            elif review["assessment_phase"] == "PRE_COMMIT" and _has_recipient_approval(conn, row):
                _complete(conn, row, now)
            else:
                _set_status(conn, row, "PENDING_RECIPIENT", None, review["reviewer_user_id"], now)
    return _read(conn, transfer_request_id)["status"]


def expire_due_transfers(conn: psycopg.Connection) -> int:
    """Close every waiting transfer whose time has passed. Safe to run at any time."""
    due = conn.execute(
        """SELECT transfer_request_id FROM transfer_requests
           WHERE status IN ('PENDING_RECIPIENT', 'REVIEW_REQUIRED') AND expires_at <= business_now()"""
    ).fetchall()
    expired = 0
    for item in due:
        with conn.transaction():
            row, now = _lock(conn, item["transfer_request_id"])
            expired += row["status"] in OPEN_STATUSES and _expire_if_due(conn, row, now)
    return expired


# ---------- Inside a transaction, with the transfer and both wallets locked ----------

def _complete(conn, row: dict, now: datetime) -> None:
    """Move the money. Everything here is saved together or not at all."""
    if _requote_if_changed(conn, row, now):
        return
    if not _has_recipient_approval(conn, row):
        raise RuntimeError("cannot post a transfer without the recipient's approval")
    operation_id, amount = row["operation_id"], row["amount_agorot"]
    sender, receiver = row["sender_customer_id"], row["receiver_customer_id"]
    try:
        require_available(conn, row["sender_wallet_id"], amount, own_operation=operation_id)
        limits.check_send(conn, sender, amount, now, own_operation=operation_id)
        limits.check_receive(conn, receiver, amount, now, own_operation=operation_id)
    except FinancialError as error:
        _close(conn, row, "BLOCKED", error.details.get("limit", error.code), "SYSTEM", now)
        return

    quote = quote_fee(conn, receiver, amount, now)
    transaction_id = f"LT-{operation_id}"
    accounts = [row["sender_wallet_id"], row["receiver_wallet_id"]]
    post_transaction(
        conn, ledger_transaction_id=transaction_id, operation_id=operation_id,
        operation_version=row["transfer_version"], occurred_at=now,
        entries=[(accounts[0], "PRINCIPAL", -amount), (accounts[1], "PRINCIPAL", amount)])
    consume_hold(conn, operation_id, transaction_id, now)
    limits.close_reservations(conn, operation_id, "CONSUMED")
    limits.record_completed(conn, sender, receiver, amount, now)
    posted = conn.execute(
        """UPDATE transfer_requests SET status = 'POSTED', status_reason = NULL, posted_transaction_id = %s,
               posted_at = %s, activity_limit_version = %s
           WHERE transfer_request_id = %s RETURNING row_version""",
        (transaction_id, now, limits.limits_in_force(conn, now)["activity_limit_version"],
         row["transfer_request_id"]),
    ).fetchone()
    accrual_id = _accrue_fee(conn, row, quote, transaction_id, now)
    conn.execute(
        "UPDATE payment_requests SET status = 'PAID' WHERE transfer_request_id = %s", (row["transfer_request_id"],))
    add_audit(conn, occurred_at=now, actor_id="SYSTEM", action="TRANSFER_POSTED", entity_type="TRANSFER",
              entity_id=row["transfer_request_id"], correlation_id=row["correlation_id"],
              details={"amount_agorot": amount, "ledger_transaction_id": transaction_id})
    add_cash_event(
        conn, event_id=f"EVT-{operation_id}-POSTED", event_type="TRANSFER_POSTED", operation_id=operation_id,
        operation_type="TRANSFER", operation_version=row["transfer_version"], entity_version=posted["row_version"],
        pricing_profile=PROFILE, ledger_transaction_id=transaction_id, amounts_agorot={"principal": amount},
        account_refs=accounts, occurred_at=now, correlation_id=row["correlation_id"], sender_id=sender,
        recipient_id=receiver, payload={"fee_accrual_id": accrual_id})


def _accrue_fee(conn, row: dict, quote: FeeQuote, transaction_id: str, now: datetime) -> str:
    """Record what the recipient owes. The wallet still receives the full amount."""
    operation_id, amount = row["operation_id"], row["amount_agorot"]
    accrual_id = f"FA-{operation_id}"
    status = "ACCRUED" if quote.fee_agorot else "NO_FEE"
    conn.execute(
        """INSERT INTO fee_accruals (fee_accrual_id, source_operation_id, source_operation_version,
               source_transfer_request_id, source_ledger_transaction_id, recipient_customer_id, recipient_wallet_id,
               fee_policy_version, business_year, business_month, received_amount_agorot,
               annual_received_before_agorot, annual_received_after_agorot, free_threshold_agorot,
               taxable_increment_agorot, applied_fee_rate, fee_amount_agorot, accrued_at, status)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
        (accrual_id, operation_id, row["transfer_version"], row["transfer_request_id"], transaction_id,
         row["receiver_customer_id"], row["receiver_wallet_id"], quote.fee_policy_version, quote.business_year,
         month_key(now), amount, quote.received_before_agorot, quote.received_before_agorot + amount,
         quote.threshold_agorot, quote.taxable_agorot, quote.rate, quote.fee_agorot, now, status))
    add_event(
        conn, event_id=f"EVT-{accrual_id}", event_type="FEE_ACCRUED", event_category="NONCASH_OBLIGATION",
        entity_type="FEE_ACCRUAL", entity_id=accrual_id, entity_version=1, operation_id=operation_id,
        operation_type="TRANSFER", operation_version=row["transfer_version"], pricing_profile=PROFILE,
        status=status, amounts_agorot={"fee": quote.fee_agorot}, occurred_at=now,
        correlation_id=row["correlation_id"], recipient_id=row["receiver_customer_id"],
        payload={"source_ledger_transaction_id": transaction_id, "fee_policy_version": quote.fee_policy_version,
                 "applied_fee_rate": str(quote.rate), "taxable_agorot": quote.taxable_agorot})
    return accrual_id


def _requote_if_changed(conn, row: dict, now: datetime) -> bool:
    """If the recipient's cost or policy changed, store a new quote and wait for a new approval."""
    quote = quote_fee(conn, row["receiver_customer_id"], row["amount_agorot"], now)
    if (quote.fee_agorot, quote.fee_policy_version) == (row["recipient_fee_quote_agorot"], row["fee_policy_version"]):
        return False
    conn.execute(
        """UPDATE transfer_requests SET recipient_fee_quote_version = recipient_fee_quote_version + 1,
               recipient_fee_quoted_at = %s, fee_policy_version = %s, recipient_fee_quote_business_year = %s,
               recipient_annual_received_before_quote_agorot = %s, recipient_taxable_increment_quote_agorot = %s,
               recipient_fee_quote_agorot = %s
           WHERE transfer_request_id = %s""",
        (now, quote.fee_policy_version, quote.business_year, quote.received_before_agorot,
         quote.taxable_agorot, quote.fee_agorot, row["transfer_request_id"]))
    _set_status(conn, row, "PENDING_RECIPIENT", "FEE_CHANGED", "SYSTEM", now)
    return True


def _stop_for_risk(conn, row: dict, assessment: dict, now: datetime) -> None:
    if assessment["decision"] == "BLOCK":
        _close(conn, row, "BLOCKED", "FRAUD_RISK", "SYSTEM", now)
    else:
        risk.open_review(conn, assessment, now)
        _set_status(conn, row, "REVIEW_REQUIRED", "FRAUD_REVIEW", "SYSTEM", now)


def _expire_if_due(conn, row: dict, now: datetime) -> bool:
    if now < row["expires_at"]:
        return False
    _close(conn, row, "EXPIRED", None, "SYSTEM", now)
    return True


def _close(conn, row: dict, status: str, reason: str | None, actor_id: str, now: datetime) -> None:
    """End without moving money: release the hold and the reserved limits."""
    release_hold(conn, row["operation_id"], status, now)
    limits.close_reservations(conn, row["operation_id"], "RELEASED")
    _set_status(conn, row, status, reason, actor_id, now)
    request_status = "CANCELLED" if status == "BLOCKED" else status
    conn.execute(
        "UPDATE payment_requests SET status = %s WHERE transfer_request_id = %s",
        (request_status, row["transfer_request_id"]))


def _set_status(conn, row: dict, status: str, reason: str | None, actor_id: str, now: datetime) -> None:
    version = conn.execute(
        """UPDATE transfer_requests SET status = %s, status_reason = %s WHERE transfer_request_id = %s
           RETURNING row_version""",
        (status, reason, row["transfer_request_id"]),
    ).fetchone()["row_version"]
    add_audit(conn, occurred_at=now, actor_id=actor_id, action=f"TRANSFER_{status}", entity_type="TRANSFER",
              entity_id=row["transfer_request_id"], correlation_id=row["correlation_id"], details={"reason": reason})
    add_event(
        conn, event_id=f"EVT-{row['operation_id']}-{version}", event_type=f"TRANSFER_{status}",
        event_category="STATE_CHANGE", entity_type="TRANSFER", entity_id=row["operation_id"], entity_version=version,
        operation_id=row["operation_id"], operation_type="TRANSFER", operation_version=row["transfer_version"],
        pricing_profile=PROFILE, status=status, amounts_agorot={"principal": row["amount_agorot"]}, occurred_at=now,
        correlation_id=row["correlation_id"], sender_id=row["sender_customer_id"],
        recipient_id=row["receiver_customer_id"], payload={"reason": reason})


def _add_approval(conn, row: dict, role: str, user_id: str, now: datetime, terms: dict) -> None:
    terms_version = row["recipient_fee_quote_version"] if role == "RECIPIENT" else 1
    conn.execute(
        """INSERT INTO approvals (approval_id, operation_id, operation_version, terms_version, approval_role,
               decision, user_id, terms_shown, decided_at)
           VALUES (%s, %s, %s, %s, %s, 'APPROVED', %s, %s, %s)
           ON CONFLICT (operation_id, operation_version, terms_version, approval_role) DO NOTHING""",
        (f"AP-{row['operation_id']}-{role}-{row['transfer_version']}-{terms_version}", row["operation_id"],
         row["transfer_version"], terms_version, role, user_id, Jsonb(terms), now))


def _has_recipient_approval(conn, row: dict) -> bool:
    """Approved for this version and for the current fee quote."""
    return conn.execute(
        """SELECT 1 FROM transfer_requests t JOIN approvals a
             ON a.operation_id = t.operation_id AND a.operation_version = t.transfer_version
            AND a.terms_version = t.recipient_fee_quote_version
           WHERE t.transfer_request_id = %s AND a.approval_role = 'RECIPIENT' AND a.decision = 'APPROVED'""",
        (row["transfer_request_id"],),
    ).fetchone() is not None


# ---------- Small helpers ----------

def check_input(conn, sender: str, receiver: str, amount: int) -> None:
    if type(amount) is not int or amount <= 0:
        raise InvalidInput("the amount must be a positive whole number of agorot")
    if sender == receiver:
        raise InvalidInput("a customer cannot transfer to their own wallet")
    active = conn.execute(
        "SELECT count(*) AS n FROM customers WHERE customer_id IN (%s, %s) AND account_status = 'ACTIVE'",
        (sender, receiver),
    ).fetchone()["n"]
    if active != 2:
        raise InvalidInput("the sender or the recipient is not an active customer")


def _read(conn, transfer_id: str) -> dict:
    row = conn.execute(
        """SELECT t.*, o.correlation_id FROM transfer_requests t JOIN operations o USING (operation_id)
           WHERE transfer_request_id = %s AND t.pricing_profile = %s""",
        (transfer_id, PROFILE),
    ).fetchone()
    if row is None:
        raise NotFound("transfer not found")
    return row


def _lock(conn, transfer_id: str) -> tuple[dict, datetime]:
    """Lock the transfer and both wallets. The time is read after the locks are held."""
    conn.execute("SELECT 1 FROM transfer_requests WHERE transfer_request_id = %s FOR UPDATE", (transfer_id,))
    row = _read(conn, transfer_id)
    lock_wallets(conn, row["sender_wallet_id"], row["receiver_wallet_id"])
    return row, business_now(conn)


def _require_party(row: dict, column: str, customer: str) -> None:
    if customer not in (row["sender_customer_id"], row["receiver_customer_id"]):
        raise NotFound("transfer not found")
    if row[column] != customer:
        raise NotAuthorized("only the other side of the transfer can do this")


def _assess(conn, risk_service, row: dict, phase: str) -> dict:
    return risk.assess(
        conn, risk_service, operation_id=row["operation_id"], operation_type="TRANSFER",
        operation_version=row["transfer_version"], phase=phase, correlation_id=row["correlation_id"])
