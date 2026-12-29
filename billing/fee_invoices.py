"""Monthly collection of the recipient fee.

create_due_invoices  on the 5th, one invoice per customer for the previous month
pay_invoice          the owner approves this amount and pays from the wallet or a simulated card
reconcile_invoice    find out what happened to an unclear card charge, using the same key

The invoice adds up the original accruals, so a later rate never changes them. A failed payment
leaves the debt open. `conn` must be opened with connect(autocommit=True).
Lock order: invoice row, wallet, card.
"""

import logging
from datetime import datetime

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from financial_core.actors import require_customer
from financial_core.clock import ISRAEL, business_now
from financial_core.errors import InsufficientFunds, InvalidInput, InvalidState, NotFound, StaleTerms
from financial_core.fees import PROFILE
from financial_core.holds import lock_wallets, require_available
from financial_core.ledger import add_audit, add_cash_event, add_event, create_operation, post_transaction
from wallet.funding import check_card
from wallet.gateway import SimulatedGateway

log = logging.getLogger(__name__)

REVENUE = "SYS-P2P-FEE-REVENUE"
CARD_CLEARING = "SYS-CARD-CLEARING"
UNCLEAR = ("COLLECTING", "RECONCILIATION_REQUIRED")
NEXT_ACTION = {"DUE": "OWNER_APPROVAL", "OUTSTANDING": "OWNER_APPROVAL", **dict.fromkeys(UNCLEAR, "RECONCILE")}


def create_due_invoices(conn: psycopg.Connection) -> int:
    """Scheduled job. Running it again creates nothing new."""
    open_months = conn.execute(
        """SELECT DISTINCT a.recipient_customer_id AS customer_id, a.business_month,
                  p.collection_day_of_month AS day, p.collection_local_time AS time
           FROM fee_accruals a JOIN fee_policy_versions p USING (fee_policy_version)
           WHERE a.status = 'ACCRUED' ORDER BY 2, 1""").fetchall()
    created = 0
    for item in open_months:
        year, month = map(int, item["business_month"].split("-"))
        start = datetime(year, month, 1, tzinfo=ISRAEL)
        end = datetime(year + month // 12, month % 12 + 1, 1, tzinfo=ISRAEL)
        due_at = datetime.combine(end.replace(day=item["day"]), item["time"], tzinfo=ISRAEL)
        customer, invoice_id = item["customer_id"], f"INV-{item['customer_id']}-{item['business_month']}"
        with conn.transaction():
            lock_wallets(conn, f"W-{customer}")
            now = business_now(conn)
            total = conn.execute(
                """SELECT sum(fee_amount_agorot)::bigint AS total FROM fee_accruals
                   WHERE recipient_customer_id = %s AND business_month = %s AND status = 'ACCRUED'""",
                (customer, item["business_month"])).fetchone()["total"]
            if now < due_at or not total:
                continue
            row = conn.execute(
                """INSERT INTO fee_invoices (fee_invoice_id, customer_id, wallet_id, business_month, period_start,
                       period_end, due_at, invoice_total_agorot, status)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'DUE') RETURNING *""",
                (invoice_id, customer, f"W-{customer}", item["business_month"], start, end, due_at, total)).fetchone()
            conn.execute(
                """UPDATE fee_accruals SET status = 'INVOICED', fee_invoice_id = %s
                   WHERE recipient_customer_id = %s AND business_month = %s AND status = 'ACCRUED'""",
                (invoice_id, customer, item["business_month"]))
            _record(conn, row, "SYSTEM", now)
            created += 1
    return created


def get_fee_invoices(conn: psycopg.Connection, user_id: str) -> list[dict]:
    rows = conn.execute(
        "SELECT * FROM fee_invoices WHERE customer_id = %s ORDER BY business_month", (require_customer(conn, user_id),))
    return [_view(conn, row) for row in rows.fetchall()]


def pay_invoice(
    conn: psycopg.Connection, gateway: SimulatedGateway, user_id: str, fee_invoice_id: str, *,
    amount_agorot: int, invoice_version: int, method: str, card_id: str | None = None,
) -> dict:
    """The owner approves the full amount and the payment method. After a failure it can be tried again."""
    if method not in ("WALLET", "CARD") or (method == "CARD") != (card_id is not None):
        raise InvalidInput("choose WALLET, or CARD with a card")
    customer = require_customer(conn, user_id)
    send = False
    with conn.transaction():
        row, now = _lock(conn, fee_invoice_id, customer)
        if row["status"] in UNCLEAR:
            raise InvalidState("an earlier payment is still being checked", status=row["status"])
        if row["status"] != "PAID":
            total, attempt = row["invoice_total_agorot"], row["collection_attempt_count"] + 1
            if (amount_agorot, invoice_version) != (total, row["invoice_version"]):
                raise StaleTerms("the approved amount or version is not the current one")
            operation_id = f"OP-COLLECT-{fee_invoice_id}"
            create_operation(
                conn, operation_id=operation_id, operation_type="FEE_COLLECTION", pricing_profile=PROFILE,
                initiated_by=user_id, idempotency_key=f"collect:{fee_invoice_id}", content={"invoice": fee_invoice_id},
                correlation_id=f"CORR-{fee_invoice_id}", created_at=now)
            approval_id = f"AP-{operation_id}-{attempt}"
            conn.execute(
                """INSERT INTO approvals (approval_id, operation_id, operation_version, terms_version, approval_role,
                       decision, user_id, terms_shown, decided_at)
                   VALUES (%s, %s, 1, %s, 'OWNER', 'APPROVED', %s, %s, %s)""",
                (approval_id, operation_id, attempt, user_id,
                 Jsonb({"amount_agorot": total, "invoice_version": invoice_version, "method": method, "card_id": card_id}),
                 now))
            fields = {"collection_method": method, "card_id": card_id, "collection_operation_id": operation_id,
                      "collection_authorization_reference": approval_id, "collection_attempt_count": attempt,
                      "last_attempted_at": now, "failure_reason": None, "gateway_status": None}
            try:
                if method == "WALLET":
                    require_available(conn, row["wallet_id"], total)
                else:
                    check_card(conn, card_id, customer, total)
            except InsufficientFunds:
                _update(conn, row, "OUTSTANDING", user_id, now, **{**fields, "failure_reason": "INSUFFICIENT_FUNDS"})
            else:
                if method == "WALLET":
                    _post(conn, {**row, **fields}, row["wallet_id"], user_id, now, **fields)
                else:
                    conn.execute(
                        "UPDATE synthetic_cards SET held_credit_agorot = held_credit_agorot + %s WHERE card_id = %s",
                        (total, card_id))
                    _update(conn, row, "COLLECTING", user_id, now, **{
                        **fields, "reserved_credit_agorot": total, "gateway_status": "PENDING",
                        "gateway_idempotency_key": f"{operation_id}:{attempt}"})
                    send = True
    if send:
        _charge(conn, gateway, fee_invoice_id)
    return _view(conn, _read(conn, fee_invoice_id))


def reconcile_invoice(conn: psycopg.Connection, gateway: SimulatedGateway, fee_invoice_id: str) -> str:
    """Finish an unclear card payment. The same key can never charge the card twice."""
    if _read(conn, fee_invoice_id)["status"] in UNCLEAR:
        _charge(conn, gateway, fee_invoice_id)
    return _read(conn, fee_invoice_id)["status"]


def _charge(conn, gateway: SimulatedGateway, invoice_id: str) -> None:
    """Ask the gateway outside any transaction, then save the result."""
    sent = _read(conn, invoice_id)
    total, key = sent["invoice_total_agorot"], sent["gateway_idempotency_key"]
    try:
        token = conn.execute(
            "SELECT card_token FROM synthetic_cards WHERE card_id = %s", (sent["card_id"],)).fetchone()["card_token"]
        charge = gateway.charge(key, token, total)
    except Exception:
        log.exception("no clear answer from the gateway for %s", invoice_id)
        charge = None
    with conn.transaction():
        row, now = _lock(conn, invoice_id)
        if row["status"] not in UNCLEAR or row["gateway_idempotency_key"] != key:
            return  # another call already finished this attempt
        if charge is None:
            _update(conn, row, "RECONCILIATION_REQUIRED", "SYSTEM", now, gateway_status="UNKNOWN")
            return
        confirmed = charge["result"] == "CONFIRMED"
        conn.execute(
            """UPDATE synthetic_cards SET held_credit_agorot = held_credit_agorot - %s,
                   used_credit_agorot = used_credit_agorot + %s WHERE card_id = %s""",
            (total, total if confirmed else 0, row["card_id"]))
        fields = {"reserved_credit_agorot": 0, "gateway_status": charge["result"], "gateway_reference": charge["reference"]}
        if confirmed:
            _post(conn, row, CARD_CLEARING, "SYSTEM", now, **fields)
        else:
            _update(conn, row, "OUTSTANDING", "SYSTEM", now, failure_reason="CARD_DECLINED", **fields)


def _post(conn, row: dict, source_account: str, actor_id: str, now: datetime, **fields) -> None:
    """Record the payment once: ledger, invoice, accruals and event together."""
    operation_id, total = row["collection_operation_id"], row["invoice_total_agorot"]
    transaction_id = f"LT-{operation_id}"
    post_transaction(conn, ledger_transaction_id=transaction_id, operation_id=operation_id, occurred_at=now,
                     entries=[(source_account, "FEE", -total), (REVENUE, "FEE", total)])
    conn.execute("UPDATE fee_accruals SET status = 'SETTLED' WHERE fee_invoice_id = %s", (row["fee_invoice_id"],))
    paid = _update(conn, row, "PAID", actor_id, now, event=False, paid_amount_agorot=total, paid_at=now,
                   ledger_transaction_id=transaction_id, **fields)
    add_cash_event(
        conn, event_id=f"EVT-{operation_id}-POSTED", event_type="FEE_COLLECTION_POSTED", operation_id=operation_id,
        operation_type="FEE_COLLECTION", entity_version=paid["row_version"], pricing_profile=PROFILE,
        ledger_transaction_id=transaction_id, amounts_agorot={"fee": total}, account_refs=[source_account, REVENUE],
        occurred_at=now, correlation_id=f"CORR-{row['fee_invoice_id']}", sender_id=row["customer_id"],
        payload={"fee_invoice_id": row["fee_invoice_id"], "business_month": row["business_month"],
                 "collection_method": paid["collection_method"]})


def _update(conn, row: dict, status: str, actor_id: str, now: datetime, event: bool = True, **fields) -> dict:
    fields["status"] = status
    row = conn.execute(
        sql.SQL("UPDATE fee_invoices SET {} WHERE fee_invoice_id = %s RETURNING *").format(
            sql.SQL(", ").join(sql.SQL("{} = %s").format(sql.Identifier(name)) for name in fields)),
        (*fields.values(), row["fee_invoice_id"])).fetchone()
    _record(conn, row, actor_id, now, event)
    return row


def _record(conn, row: dict, actor_id: str, now: datetime, event: bool = True) -> None:
    invoice_id, status = row["fee_invoice_id"], row["status"]
    add_audit(conn, occurred_at=now, actor_id=actor_id, action=f"FEE_INVOICE_{status}", entity_type="FEE_INVOICE",
              entity_id=invoice_id, correlation_id=f"CORR-{invoice_id}", details={"reason": row["failure_reason"]})
    if event:
        add_event(
            conn, event_id=f"EVT-{invoice_id}-{row['row_version']}", event_type=f"FEE_INVOICE_{status}",
            event_category="STATE_CHANGE", entity_type="FEE_INVOICE", entity_id=invoice_id,
            entity_version=row["row_version"], operation_id=row["collection_operation_id"],
            operation_type="FEE_COLLECTION", pricing_profile=PROFILE, status=status,
            amounts_agorot={"fee": row["invoice_total_agorot"]}, occurred_at=now, correlation_id=f"CORR-{invoice_id}",
            sender_id=row["customer_id"], payload={"business_month": row["business_month"]})


def _view(conn, row: dict) -> dict:
    accruals = conn.execute(
        """SELECT fee_accrual_id, source_operation_id, received_amount_agorot, taxable_increment_agorot,
                  applied_fee_rate, fee_amount_agorot, accrued_at
           FROM fee_accruals WHERE fee_invoice_id = %s ORDER BY accrued_at""", (row["fee_invoice_id"],)).fetchall()
    return {
        "operation_id": row["collection_operation_id"],
        "operation_type": "FEE_COLLECTION",
        **{key: row[key] for key in (
            "fee_invoice_id", "invoice_version", "status", "row_version", "business_month", "due_at", "invoice_total_agorot",
            "outstanding_amount_agorot", "collection_method", "failure_reason", "paid_at")},
        "correlation_id": f"CORR-{row['fee_invoice_id']}",
        "expires_at": None,
        "next_action": NEXT_ACTION.get(row["status"], "NONE"),
        "reference": row["ledger_transaction_id"],
        "accruals": accruals,
    }


def _read(conn, invoice_id: str, customer: str | None = None) -> dict:
    row = conn.execute("SELECT * FROM fee_invoices WHERE fee_invoice_id = %s", (invoice_id,)).fetchone()
    if row is None or customer not in (None, row["customer_id"]):
        raise NotFound("invoice not found")
    return row


def _lock(conn, invoice_id: str, customer: str | None = None) -> tuple[dict, datetime]:
    conn.execute("SELECT 1 FROM fee_invoices WHERE fee_invoice_id = %s FOR UPDATE", (invoice_id,))
    row = _read(conn, invoice_id, customer)
    lock_wallets(conn, row["wallet_id"])
    return row, business_now(conn)
