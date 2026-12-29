"""Funding sources, and loading a wallet from a simulated card.

prepare_card_funding    show the terms; nothing is reserved
confirm_card_funding    the owner approves; credit and wallet space are reserved; the card is charged
reconcile_card_funding  find out what happened to an unclear charge, using the same key

The card charge and the wallet credit are two separate steps. Money enters the wallet only after a
confirmed charge. While the result is unknown, everything stays reserved and no new charge is made.

`conn` must be opened with connect(autocommit=True). Lock order: request row, wallet, card.
"""

import logging
import uuid
from datetime import datetime, timedelta

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from financial_core import limits
from financial_core.actors import require_customer
from financial_core.clock import business_now
from financial_core.errors import InsufficientFunds, InvalidInput, InvalidState, LimitExceeded, NotFound, StaleTerms
from financial_core.fees import PROFILE
from financial_core.holds import available, lock_wallets
from financial_core.ledger import (
    IdempotencyConflict, add_audit, add_cash_event, add_event, create_operation, post_transaction,
)
from wallet.gateway import SimulatedGateway

log = logging.getLogger(__name__)

FUNDING_TTL = timedelta(hours=24)
SOURCE_ACCOUNT = "SYS-CARD-FUNDING"
UNFINISHED = ("PENDING_GATEWAY", "RECONCILIATION_REQUIRED", "GATEWAY_CONFIRMED")
NEXT_ACTION = {"AWAITING_CONFIRMATION": "OWNER_APPROVAL", **dict.fromkeys(UNFINISHED, "RECONCILE")}


def get_funding_sources(conn: psycopg.Connection, user_id: str, required_agorot: int) -> dict:
    """What can pay for an action. The customer chooses; nothing is moved here."""
    customer = require_customer(conn, user_id)
    money = available(conn, f"W-{customer}")
    cards = conn.execute(
        """SELECT card_id, credit_limit_agorot - used_credit_agorot - held_credit_agorot AS available_agorot
           FROM synthetic_cards WHERE customer_id = %s AND status = 'ACTIVE' ORDER BY card_id""", (customer,)).fetchall()
    deposits = conn.execute(
        """SELECT deposit_position_id, principal_agorot + maturity_interest_agorot AS available_agorot
           FROM deposit_positions WHERE customer_id = %s AND status = 'OPEN' AND matures_at <= business_now()
           ORDER BY matures_at""", (customer,)).fetchall()
    return {
        "required_agorot": required_agorot,
        "funding_gap_agorot": max(0, required_agorot - money),
        "wallet": {"wallet_id": f"W-{customer}", "available_agorot": money},
        "cards": cards,
        "matured_deposits": deposits,
    }


def prepare_card_funding(
    conn: psycopg.Connection, user_id: str, *, card_id: str, amount_agorot: int, idempotency_key: str,
    correlation_id: str | None = None,
) -> dict:
    if type(amount_agorot) is not int or amount_agorot <= 0:
        raise InvalidInput("the amount must be a positive whole number of agorot")
    if not idempotency_key:
        raise InvalidInput("an idempotency key is required")
    unique = uuid.uuid4().hex
    operation_id, funding_id = f"OP-{unique}", f"CF-{unique}"
    with conn.transaction():
        customer = require_customer(conn, user_id)
        now = business_now(conn)
        try:
            created = create_operation(
                conn, operation_id=operation_id, operation_type="CARD_FUNDING", pricing_profile=PROFILE,
                initiated_by=user_id, idempotency_key=idempotency_key,
                correlation_id=correlation_id or f"CORR-{unique}", created_at=now,
                content={"type": "CARD_FUNDING", "card": card_id, "amount": amount_agorot})
        except IdempotencyConflict:
            raise InvalidInput("this idempotency key was already used for a different request") from None
        if created:
            _check_card(conn, card_id, customer, amount_agorot)
            conn.execute(
                """INSERT INTO card_funding_requests (card_funding_request_id, operation_id, customer_id, wallet_id,
                       card_id, amount_agorot, status, created_at, expires_at, gateway_idempotency_key)
                   VALUES (%s, %s, %s, %s, %s, %s, 'AWAITING_CONFIRMATION', %s, %s, %s)""",
                (funding_id, operation_id, customer, f"W-{customer}", card_id, amount_agorot, now,
                 now + FUNDING_TTL, f"{operation_id}:1"))
        else:
            funding_id = conn.execute(
                """SELECT card_funding_request_id FROM card_funding_requests JOIN operations USING (operation_id)
                   WHERE initiated_by = %s AND idempotency_key = %s""", (user_id, idempotency_key),
            ).fetchone()["card_funding_request_id"]
    return get_card_funding(conn, user_id, funding_id)


def confirm_card_funding(
    conn: psycopg.Connection, gateway: SimulatedGateway, user_id: str, card_funding_request_id: str, *,
    amount_agorot: int, funding_version: int,
) -> dict:
    """The owner approves exactly this amount and version, and the card is charged once."""
    customer = require_customer(conn, user_id)
    send = False
    with conn.transaction():
        row, now = _lock(conn, card_funding_request_id, customer)
        if row["status"] in ("DECLINED", "CANCELLED", "EXPIRED"):
            raise InvalidState("the funding request is already closed", status=row["status"])
        if row["status"] == "AWAITING_CONFIRMATION" and now >= row["expires_at"]:
            _update(conn, row, "EXPIRED", "SYSTEM", now)
        elif row["status"] == "AWAITING_CONFIRMATION":
            amount = row["amount_agorot"]
            if (amount_agorot, funding_version) != (amount, row["funding_version"]):
                raise StaleTerms("the approved amount or version is not the current one")
            _check_card(conn, row["card_id"], customer, amount)
            cap = limits.limits_in_force(conn, now)["max_total_funds_agorot"]
            if limits.total_funds(conn, customer) + amount > cap:
                raise LimitExceeded("the wallet would pass the holding cap", limit="TOTAL_FUNDS")
            conn.execute(
                "UPDATE synthetic_cards SET held_credit_agorot = held_credit_agorot + %s WHERE card_id = %s",
                (amount, row["card_id"]))
            conn.execute(
                """INSERT INTO approvals (approval_id, operation_id, operation_version, approval_role, decision,
                       user_id, terms_shown, decided_at) VALUES (%s, %s, %s, 'OWNER', 'APPROVED', %s, %s, %s)""",
                (f"AP-{row['operation_id']}-OWNER-{funding_version}", row["operation_id"], funding_version, user_id,
                 Jsonb({"card_id": row["card_id"], "amount_agorot": amount, "currency": "ILS", "fee_agorot": 0}), now))
            _update(conn, row, "PENDING_GATEWAY", user_id, now, gateway_status="PENDING",
                    reserved_credit_agorot=amount, wallet_capacity_reserved_agorot=amount)
            send = True
    if send:
        _charge(conn, gateway, card_funding_request_id)
    return get_card_funding(conn, user_id, card_funding_request_id)


def reconcile_card_funding(conn: psycopg.Connection, gateway: SimulatedGateway, card_funding_request_id: str) -> str:
    """Finish an unclear request. Safe to repeat: the same key can never charge the card twice."""
    if _read(conn, card_funding_request_id)["status"] in UNFINISHED:
        _charge(conn, gateway, card_funding_request_id)
    return _read(conn, card_funding_request_id)["status"]


def cancel_card_funding(conn: psycopg.Connection, user_id: str, card_funding_request_id: str) -> dict:
    """Possible only before the charge is sent."""
    customer = require_customer(conn, user_id)
    with conn.transaction():
        row, now = _lock(conn, card_funding_request_id, customer)
        if row["status"] == "AWAITING_CONFIRMATION":
            _update(conn, row, "CANCELLED", user_id, now)
        elif row["status"] != "CANCELLED":
            raise InvalidState("the charge was already sent or the request is closed", status=row["status"])
    return get_card_funding(conn, user_id, card_funding_request_id)


def get_card_funding(conn: psycopg.Connection, user_id: str, card_funding_request_id: str) -> dict:
    row = _read(conn, card_funding_request_id, require_customer(conn, user_id))
    return {
        "operation_type": "CARD_FUNDING",
        **{key: row[key] for key in (
            "operation_id", "card_funding_request_id", "funding_version", "status", "row_version", "correlation_id",
            "card_id", "amount_agorot", "currency", "gateway_status", "gateway_reference", "posted_at")},
        "fee_agorot": 0,
        "next_action": NEXT_ACTION.get(row["status"], "NONE"),
        "expires_at": row["expires_at"] if row["status"] == "AWAITING_CONFIRMATION" else None,
        "reference": row["posted_transaction_id"],
    }


def _charge(conn, gateway: SimulatedGateway, funding_id: str) -> None:
    """Ask the gateway outside any transaction, save its answer, then credit the wallet."""
    row = _read(conn, funding_id)
    if row["status"] != "GATEWAY_CONFIRMED":
        try:
            token = conn.execute(
                "SELECT card_token FROM synthetic_cards WHERE card_id = %s", (row["card_id"],)).fetchone()["card_token"]
            charge = gateway.charge(row["gateway_idempotency_key"], token, row["amount_agorot"])
        except Exception:
            log.exception("no clear answer from the gateway for %s", funding_id)
            charge = None
        with conn.transaction():
            row, now = _lock(conn, funding_id)
            if row["status"] in ("PENDING_GATEWAY", "RECONCILIATION_REQUIRED"):
                if charge is None:
                    _update(conn, row, "RECONCILIATION_REQUIRED", "SYSTEM", now, gateway_status="UNKNOWN")
                elif charge["result"] == "CONFIRMED":
                    _update(conn, row, "GATEWAY_CONFIRMED", "SYSTEM", now, gateway_status="CONFIRMED",
                            gateway_reference=charge["reference"], gateway_confirmed_at=now)
                else:
                    conn.execute(
                        "UPDATE synthetic_cards SET held_credit_agorot = held_credit_agorot - %s WHERE card_id = %s",
                        (row["amount_agorot"], row["card_id"]))
                    _update(conn, row, "DECLINED", "SYSTEM", now, gateway_status="DECLINED",
                            gateway_reference=charge["reference"], gateway_decline_reason="DECLINED_BY_GATEWAY",
                            reserved_credit_agorot=0, wallet_capacity_reserved_agorot=0)
    with conn.transaction():
        row, now = _lock(conn, funding_id)
        if row["status"] == "GATEWAY_CONFIRMED":
            _post(conn, row, now)


def _post(conn, row: dict, now: datetime) -> None:
    operation_id, amount = row["operation_id"], row["amount_agorot"]
    transaction_id = f"LT-{operation_id}"
    post_transaction(
        conn, ledger_transaction_id=transaction_id, operation_id=operation_id, operation_version=row["funding_version"],
        occurred_at=now, entries=[(SOURCE_ACCOUNT, "PRINCIPAL", -amount), (row["wallet_id"], "PRINCIPAL", amount)])
    conn.execute(
        """UPDATE synthetic_cards SET held_credit_agorot = held_credit_agorot - %s,
               used_credit_agorot = used_credit_agorot + %s WHERE card_id = %s""", (amount, amount, row["card_id"]))
    version = _update(conn, row, "POSTED", "SYSTEM", now, event=False, posted_transaction_id=transaction_id, posted_at=now,
                      reserved_credit_agorot=0, wallet_capacity_reserved_agorot=0)
    add_cash_event(
        conn, event_id=f"EVT-{operation_id}-POSTED", event_type="CARD_FUNDING_POSTED", operation_id=operation_id,
        operation_type="CARD_FUNDING", operation_version=row["funding_version"], entity_version=version,
        pricing_profile=PROFILE, ledger_transaction_id=transaction_id, amounts_agorot={"principal": amount},
        account_refs=[SOURCE_ACCOUNT, row["wallet_id"]], occurred_at=now, correlation_id=row["correlation_id"],
        recipient_id=row["customer_id"], payload={"gateway_reference": row["gateway_reference"]})


def _update(conn, row: dict, status: str, actor_id: str, now: datetime, event: bool = True, **fields) -> int:
    """Change the status with its audit record and event. Return the new row version."""
    fields["status"] = status
    version = conn.execute(
        sql.SQL("UPDATE card_funding_requests SET {} WHERE card_funding_request_id = %s RETURNING row_version").format(
            sql.SQL(", ").join(sql.SQL("{} = %s").format(sql.Identifier(name)) for name in fields)),
        (*fields.values(), row["card_funding_request_id"])).fetchone()["row_version"]
    add_audit(conn, occurred_at=now, actor_id=actor_id, action=f"CARD_FUNDING_{status}", entity_type="CARD_FUNDING",
              entity_id=row["card_funding_request_id"], correlation_id=row["correlation_id"])
    if event:
        add_event(
            conn, event_id=f"EVT-{row['operation_id']}-{version}", event_type=f"CARD_FUNDING_{status}",
            event_category="STATE_CHANGE", entity_type="CARD_FUNDING", entity_id=row["operation_id"],
            entity_version=version, operation_id=row["operation_id"], operation_type="CARD_FUNDING",
            operation_version=row["funding_version"], pricing_profile=PROFILE, status=status,
            amounts_agorot={"principal": row["amount_agorot"]}, occurred_at=now, correlation_id=row["correlation_id"],
            recipient_id=row["customer_id"])
    return version


def _check_card(conn, card_id: str, customer: str, amount: int) -> None:
    """Lock the card and check its owner, status and free credit."""
    card = conn.execute(
        """SELECT status, credit_limit_agorot - used_credit_agorot - held_credit_agorot AS free
           FROM synthetic_cards WHERE card_id = %s AND customer_id = %s FOR UPDATE""", (card_id, customer)).fetchone()
    if card is None:
        raise NotFound("card not found")
    if card["status"] != "ACTIVE":
        raise InvalidState("the card is not active")
    if amount > card["free"]:
        raise InsufficientFunds("the amount is above the free credit of the card", available_agorot=card["free"])


def _read(conn, funding_id: str, customer: str | None = None) -> dict:
    row = conn.execute(
        """SELECT f.*, o.correlation_id FROM card_funding_requests f JOIN operations o USING (operation_id)
           WHERE card_funding_request_id = %s""", (funding_id,)).fetchone()
    if row is None or customer not in (None, row["customer_id"]):
        raise NotFound("funding request not found")
    return row


def _lock(conn, funding_id: str, customer: str | None = None) -> tuple[dict, datetime]:
    conn.execute("SELECT 1 FROM card_funding_requests WHERE card_funding_request_id = %s FOR UPDATE", (funding_id,))
    row = _read(conn, funding_id, customer)
    lock_wallets(conn, row["wallet_id"])
    return row, business_now(conn)
