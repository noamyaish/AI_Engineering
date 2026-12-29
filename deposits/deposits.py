"""Simulated deposits: how much may be locked, opening, and one full redemption at maturity.

The offer and its approvals are prepared by the recommendations service (offers, human_decisions).
This module checks them again and moves the money.

`conn` must be opened with connect(autocommit=True). Lock order: deposit row, then wallet.
"""

import uuid
from datetime import datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal

import psycopg

from financial_core import limits
from financial_core.actors import require_customer
from financial_core.clock import ISRAEL, business_now
from financial_core.errors import (
    InformationRequired, InsufficientFunds, InvalidInput, InvalidState, LimitExceeded, NotFound, StaleTerms,
)
from financial_core.fees import PROFILE
from financial_core.holds import available, lock_wallets
from financial_core.ledger import add_audit, add_cash_event, create_operation, post_transaction

INTEREST_ACCOUNT = "SYS-DEPOSIT-INTEREST"
MUST_KNOW = ("minimum_liquid_balance_agorot", "allow_locked_deposit", "max_lock_days", "known_upcoming_obligation_agorot")


def deposit_interest(principal_agorot: int, annual_rate_bps: int, term_days: int) -> int:
    """Simple interest, ACT/365, rounded once to the nearest agora."""
    exact = Decimal(principal_agorot * annual_rate_bps * term_days) / Decimal(10_000 * 365)
    return int(exact.quantize(Decimal(1), rounding=ROUND_HALF_UP))


def check_deposit(conn: psycopg.Connection, customer_id: str, deposit_product_id: str, principal_agorot: int) -> dict:
    """Check that this customer may lock this amount now, and return the exact terms.

    Used when preparing an offer and again before opening. The caller is responsible for authorization.
    """
    if type(principal_agorot) is not int or principal_agorot <= 0:
        raise InvalidInput("the amount must be a positive whole number of agorot")
    now = business_now(conn)
    product = conn.execute(
        """SELECT p.* FROM deposit_products p JOIN customers c ON c.account_status = p.eligible_account_status
           WHERE p.deposit_product_id = %s AND c.customer_id = %s AND p.active
             AND %s BETWEEN p.valid_from AND p.valid_to""",
        (deposit_product_id, customer_id, now.astimezone(ISRAEL).date())).fetchone()
    if product is None:
        raise NotFound("no valid deposit product for this customer")
    if not product["min_principal_agorot"] <= principal_agorot <= product["max_principal_agorot"]:
        raise InvalidInput("the amount is outside the product range",
                           min_agorot=product["min_principal_agorot"], max_agorot=product["max_principal_agorot"])

    wishes = conn.execute(
        "SELECT * FROM liquidity_preferences WHERE customer_id = %s ORDER BY preference_version DESC LIMIT 1",
        (customer_id,)).fetchone()
    missing = [field for field in MUST_KNOW if wishes is None or wishes[field] is None]
    if missing:
        raise InformationRequired("the customer must first state liquidity preferences", missing=missing)
    if not wishes["allow_locked_deposit"] or product["term_days"] > wishes["max_lock_days"]:
        raise InvalidState("the customer did not agree to lock money for this term")

    matures_at = now + timedelta(days=product["term_days"])
    keep = wishes["minimum_liquid_balance_agorot"]
    due_at = wishes["known_obligation_due_at"]
    # An obligation whose date has passed stays reserved, because nothing shows that it was paid.
    if due_at is None or due_at <= matures_at:
        keep += wishes["known_upcoming_obligation_agorot"]
    allowed = max(0, available(conn, f"W-{customer_id}") - keep)
    if principal_agorot > allowed:
        raise InsufficientFunds("the customer's liquidity would be too low",
                                allowed_agorot=allowed, must_stay_liquid_agorot=keep)

    interest = deposit_interest(principal_agorot, product["annual_rate_bps"], product["term_days"])
    # The principal is already counted in the wallet; only the future interest needs new room.
    if limits.total_funds(conn, customer_id) + interest > limits.limits_in_force(conn, now)["max_total_funds_agorot"]:
        raise LimitExceeded("there is no room for the future interest under the holding cap", limit="TOTAL_FUNDS")
    return {
        "deposit_product_id": deposit_product_id, "product_version": product["product_version"],
        "principal_agorot": principal_agorot, "annual_rate_bps": product["annual_rate_bps"],
        "term_days": product["term_days"], "interest_agorot": interest, "matures_at": matures_at,
        "liquidity_preference_version": wishes["preference_version"], "allowed_agorot": allowed, "checked_at": now,
    }


def open_deposit(conn: psycopg.Connection, user_id: str, offer_id: str, offer_version: int) -> dict:
    """Open the deposit that a representative approved and this customer accepted. One deposit per offer."""
    customer = require_customer(conn, user_id)
    unique = uuid.uuid4().hex
    deposit_id, operation_id = f"DEP-{unique}", f"OP-{unique}"
    with conn.transaction():
        offer = conn.execute(
            """SELECT * FROM offers WHERE offer_id = %s AND offer_version = %s AND customer_id = %s
                 AND offer_type = 'DEPOSIT' FOR UPDATE""", (offer_id, offer_version, customer)).fetchone()
        if offer is None:
            raise NotFound("deposit offer not found")
        opened = conn.execute(
            "SELECT * FROM deposit_positions WHERE source_offer_id = %s AND source_offer_version = %s",
            (offer_id, offer_version)).fetchone()
        if opened:
            return _view(opened, business_now(conn))

        wallet, deposit_account = f"W-{customer}", f"D-{customer}"
        lock_wallets(conn, wallet)
        if offer["status"] != "CUSTOMER_ACCEPTED" or business_now(conn) >= offer["expires_at"]:
            raise InvalidState("the offer was not accepted or has expired", status=offer["status"])
        approval = _approvals(conn, offer)
        terms = check_deposit(conn, customer, offer["deposit_product_id"], offer["principal_agorot"])
        for field, approved in [
            ("product_version", offer["deposit_product_version"]),
            ("interest_agorot", offer["expected_interest_agorot"]),
            ("liquidity_preference_version", offer["liquidity_preference_version"]),
        ]:
            if terms[field] != approved:
                raise StaleTerms("the terms changed after the approval; a new offer is needed", field=field)

        now, principal = terms["checked_at"], terms["principal_agorot"]
        create_operation(
            conn, operation_id=operation_id, operation_type="DEPOSIT_OPEN", pricing_profile=PROFILE,
            initiated_by=user_id, idempotency_key=f"deposit-offer:{offer_id}:{offer_version}",
            correlation_id=f"CORR-{unique}", created_at=now, content={"offer": offer_id, "version": offer_version})
        transaction_id = f"LT-{operation_id}"
        post_transaction(
            conn, ledger_transaction_id=transaction_id, operation_id=operation_id, occurred_at=now,
            entries=[(wallet, "PRINCIPAL", -principal), (deposit_account, "PRINCIPAL", principal)])
        row = conn.execute(
            """INSERT INTO deposit_positions (deposit_position_id, customer_id, wallet_id, deposit_product_id,
                   product_version, principal_agorot, annual_rate_bps, term_days, maturity_interest_agorot, status,
                   opened_at, matures_at, source_offer_id, source_offer_version, representative_approval_reference,
                   customer_acceptance_reference, actor_rep_id, created_by_actor_id, liquidity_preference_version,
                   opening_operation_id, opening_transaction_id)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'OPEN', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
               RETURNING *""",
            (deposit_id, customer, wallet, terms["deposit_product_id"], terms["product_version"], principal,
             terms["annual_rate_bps"], terms["term_days"], terms["interest_agorot"], now, terms["matures_at"], offer_id,
             offer_version, approval["rep_reference"], approval["customer_reference"], approval["representative_id"],
             user_id, terms["liquidity_preference_version"], operation_id, transaction_id)).fetchone()
        _record(conn, row, "DEPOSIT_OPEN", operation_id, transaction_id, f"CORR-{unique}", user_id, now,
                {"principal": principal})
    return _view(row, now)


def redeem_deposit(conn: psycopg.Connection, user_id: str, deposit_position_id: str) -> dict:
    """The owner takes a matured deposit back into the wallet, in full. Repeating changes nothing."""
    return _redeem(conn, deposit_position_id, user_id, require_customer(conn, user_id))


def mature_deposits(conn: psycopg.Connection) -> int:
    """Scheduled job: redeem every deposit that reached its date. Returns how many were redeemed."""
    due = conn.execute(
        "SELECT deposit_position_id FROM deposit_positions WHERE status = 'OPEN' AND matures_at <= business_now()").fetchall()
    return sum(_redeem(conn, item["deposit_position_id"], "SYSTEM")["redeemed_now"] for item in due)


def get_deposits(conn: psycopg.Connection, user_id: str) -> list[dict]:
    rows = conn.execute(
        "SELECT * FROM deposit_positions WHERE customer_id = %s ORDER BY opened_at", (require_customer(conn, user_id),))
    now = business_now(conn)
    return [_view(row, now) for row in rows.fetchall()]


def _redeem(conn, deposit_id: str, actor_id: str, customer: str | None = None) -> dict:
    with conn.transaction():
        row = conn.execute(
            "SELECT * FROM deposit_positions WHERE deposit_position_id = %s FOR UPDATE", (deposit_id,)).fetchone()
        if row is None or customer not in (None, row["customer_id"]):
            raise NotFound("deposit not found")
        lock_wallets(conn, row["wallet_id"])
        now = business_now(conn)
        if row["status"] == "MATURED":
            return {**_view(row, now), "redeemed_now": False}
        if now < row["matures_at"]:
            raise InvalidState("the deposit is locked until its maturity date", matures_at=row["matures_at"].isoformat())

        # The same operation id for the owner and the scheduled job.
        operation_id = f"OP-REDEEM-{deposit_id}"
        transaction_id, correlation_id = f"LT-{operation_id}", f"CORR-{deposit_id}"
        principal, interest = row["principal_agorot"], row["maturity_interest_agorot"]
        create_operation(
            conn, operation_id=operation_id, operation_type="DEPOSIT_REDEMPTION", pricing_profile=PROFILE,
            initiated_by=actor_id, idempotency_key=f"redeem:{deposit_id}", correlation_id=correlation_id,
            created_at=now, content={"deposit": deposit_id})
        entries = [(f"D-{row['customer_id']}", "PRINCIPAL", -principal), (row["wallet_id"], "PRINCIPAL", principal)]
        if interest:
            entries += [(INTEREST_ACCOUNT, "INTEREST", -interest), (row["wallet_id"], "INTEREST", interest)]
        post_transaction(conn, ledger_transaction_id=transaction_id, operation_id=operation_id, occurred_at=now,
                         entries=entries)
        row = conn.execute(
            """UPDATE deposit_positions SET status = 'MATURED', closed_at = %s, maturity_operation_id = %s,
                   maturity_transaction_id = %s WHERE deposit_position_id = %s RETURNING *""",
            (now, operation_id, transaction_id, deposit_id)).fetchone()
        _record(conn, row, "DEPOSIT_REDEMPTION", operation_id, transaction_id, correlation_id, actor_id, now,
                {"principal": principal, "interest": interest})
    return {**_view(row, now), "redeemed_now": True}


def _approvals(conn, offer: dict) -> dict:
    """A representative of the customer's branch approved this version, and then the customer accepted it."""
    found = conn.execute(
        """SELECT rep.evidence_reference AS rep_reference, cust.evidence_reference AS customer_reference,
                  r.representative_id
           FROM human_decisions rep
           JOIN human_decisions cust USING (offer_id, offer_version)
           JOIN app_users ru ON ru.user_id = rep.actor_id AND ru.active
           JOIN service_representatives r ON r.representative_id = ru.representative_id AND r.active
           JOIN app_users cu ON cu.user_id = cust.actor_id AND cu.customer_id = %(customer)s
           JOIN customers c ON c.customer_id = cu.customer_id AND c.branch_id = r.branch_id
           WHERE offer_id = %(offer)s AND offer_version = %(version)s
             AND rep.decision = 'REP_APPROVED' AND cust.decision = 'CUSTOMER_ACCEPTED'
             AND rep.decided_at <= cust.decided_at""",
        {"customer": offer["customer_id"], "offer": offer["offer_id"], "version": offer["offer_version"]}).fetchone()
    if found is None:
        raise InvalidState("the offer needs a representative's approval and then the customer's acceptance")
    return found


def _record(conn, row, operation_type, operation_id, transaction_id, correlation_id, actor_id, now, amounts) -> None:
    add_audit(conn, occurred_at=now, actor_id=actor_id, action=operation_type, entity_type="DEPOSIT",
              entity_id=row["deposit_position_id"], correlation_id=correlation_id, details=amounts)
    accounts = [row["wallet_id"], f"D-{row['customer_id']}"]
    add_cash_event(
        conn, event_id=f"EVT-{operation_id}-POSTED", event_type=f"{operation_type}_POSTED", operation_id=operation_id,
        operation_type=operation_type, pricing_profile=PROFILE, ledger_transaction_id=transaction_id,
        amounts_agorot=amounts, account_refs=accounts, occurred_at=now, correlation_id=correlation_id,
        sender_id=row["customer_id"], recipient_id=row["customer_id"],
        payload={"deposit_position_id": row["deposit_position_id"], "deposit_product_id": row["deposit_product_id"],
                 "expected_interest_agorot": row["maturity_interest_agorot"], "matures_at": row["matures_at"].isoformat()})


def _view(row: dict, now: datetime) -> dict:
    is_open = row["status"] == "OPEN"
    return {
        "operation_id": row["opening_operation_id"] if is_open else row["maturity_operation_id"],
        "operation_type": "DEPOSIT_OPEN" if is_open else "DEPOSIT_REDEMPTION",
        **{key: row[key] for key in (
            "deposit_position_id", "deposit_product_id", "product_version", "status", "row_version", "principal_agorot",
            "annual_rate_bps", "term_days", "currency", "opened_at", "matures_at", "closed_at")},
        "expected_interest_agorot": row["maturity_interest_agorot"] if is_open else 0,
        "paid_interest_agorot": 0 if is_open else row["maturity_interest_agorot"],
        "next_action": "REDEEM" if is_open and now >= row["matures_at"] else "NONE",
    }
