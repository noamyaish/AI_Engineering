"""Paid services P02 and P03: plan changes and charges. Prices come from the lab catalog, not from bit.

schedule_plan_change      an accepted offer takes effect at the start of the next month
apply_due_plan_changes    scheduled job: end the old plan and start the new one; history is kept
record_service_use        one unit: free inside the quota, otherwise the unit price
charge_monthly_fees       scheduled job: the package fee, once for each active month

Service months are UTC months, like the supplied billing history. P01 is never charged here, because
new transfers are free for the sender. `conn` must be opened with connect(autocommit=True).
"""

import uuid
from datetime import datetime, timezone

import psycopg

from financial_core.actors import require_customer
from financial_core.clock import business_now
from financial_core.errors import InsufficientFunds, InvalidInput, InvalidState, NotFound, StaleTerms
from financial_core.holds import lock_wallets, require_available
from financial_core.ledger import (
    IdempotencyConflict, add_audit, add_cash_event, add_event, create_operation, post_transaction,
)
from financial_core.offers import require_offer_approvals

PROFILE = "LEGACY_SERVICE_LAB"  # the lab price catalog; reports about BIT_P2P fees and limits exclude it
PAID_SERVICES = ("P02", "P03")
REVENUE = "SYS-SERVICE-FEES"


def next_month(moment: datetime) -> datetime:
    moment = moment.astimezone(timezone.utc)
    return datetime(moment.year + moment.month // 12, moment.month % 12 + 1, 1, tzinfo=timezone.utc)


def schedule_plan_change(conn: psycopg.Connection, user_id: str, offer_id: str, offer_version: int) -> dict:
    """Record the change that a representative approved and this customer accepted. Nothing is charged now."""
    customer = require_customer(conn, user_id)
    with conn.transaction():
        offer = conn.execute(
            """SELECT * FROM offers WHERE offer_id = %s AND offer_version = %s AND customer_id = %s
                 AND offer_type = 'SERVICE_PLAN' FOR UPDATE""", (offer_id, offer_version, customer)).fetchone()
        if offer is None:
            raise NotFound("service plan offer not found")
        order_id = f"PCO-{offer_id}-{offer_version}"
        if offer["status"] != "CHANGE_SCHEDULED":
            now = business_now(conn)
            if offer["status"] != "CUSTOMER_ACCEPTED" or now >= offer["expires_at"]:
                raise InvalidState("the offer was not accepted or has expired", status=offer["status"])
            approval = require_offer_approvals(conn, offer)
            current = conn.execute(
                "SELECT * FROM customer_products WHERE assignment_id = %s AND customer_id = %s AND product_id = %s FOR UPDATE",
                (offer["current_assignment_id"], customer, offer["product_id"])).fetchone()
            effective_at = next_month(now)
            if (current is None or current["effective_to"] is not None
                    or current["row_version"] != offer["expected_assignment_version"]
                    or offer["effective_at"] != effective_at):
                raise StaleTerms("the plan or the start date changed after the approval; a new offer is needed")
            plan = conn.execute(
                """SELECT 1 FROM pricing_plans WHERE plan_id = %s AND active AND terms_version = %s
                     AND coalesce(covered_product_id, %s) = %s AND %s BETWEEN valid_from AND valid_to""",
                (offer["proposed_plan_id"], offer["terms_version"], offer["product_id"], offer["product_id"],
                 effective_at.date())).fetchone()
            if plan is None or offer["proposed_plan_id"] == current["plan_id"]:
                raise InvalidState("the proposed plan is not valid for this service")
            if conn.execute("SELECT 1 FROM plan_change_orders WHERE old_assignment_id = %s AND status = 'SCHEDULED'",
                            (current["assignment_id"],)).fetchone():
                raise InvalidState("another change is already scheduled for this service")
            operation_id = f"OP-{order_id}"
            create_operation(
                conn, operation_id=operation_id, operation_type="PLAN_CHANGE", pricing_profile=PROFILE,
                initiated_by=user_id, idempotency_key=order_id, correlation_id=f"CORR-{order_id}", created_at=now,
                content={"offer": offer_id, "version": offer_version})
            order = conn.execute(
                """INSERT INTO plan_change_orders (change_order_id, operation_id, customer_id, product_id,
                       old_assignment_id, new_assignment_id, old_plan_id, new_plan_id, offer_id, offer_version,
                       customer_acceptance_reference, actor_rep_id, expected_assignment_version, effective_at, status,
                       requested_at, catalog_version, terms_version)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'SCHEDULED', %s, %s, %s) RETURNING *""",
                (order_id, operation_id, customer, offer["product_id"], current["assignment_id"], f"CP-{order_id}",
                 current["plan_id"], offer["proposed_plan_id"], offer_id, offer_version, approval["customer_reference"],
                 approval["representative_id"], current["row_version"], effective_at, now, current["catalog_version"],
                 offer["terms_version"])).fetchone()
            conn.execute("UPDATE offers SET status = 'CHANGE_SCHEDULED' WHERE offer_id = %s AND offer_version = %s",
                         (offer_id, offer_version))
            _record_change(conn, order, user_id, now)
        return conn.execute(
            """SELECT change_order_id, operation_id, 'PLAN_CHANGE' AS operation_type, product_id, old_plan_id, new_plan_id,
                      effective_at, status FROM plan_change_orders WHERE change_order_id = %s""", (order_id,)).fetchone()


def apply_due_plan_changes(conn: psycopg.Connection) -> int:
    """If the old plan was changed in the meantime, the order fails and nothing else changes."""
    due = conn.execute(
        """SELECT change_order_id FROM plan_change_orders WHERE status = 'SCHEDULED' AND effective_at <= business_now()
           ORDER BY effective_at""").fetchall()
    applied = 0
    for item in due:
        with conn.transaction():
            order = conn.execute("SELECT * FROM plan_change_orders WHERE change_order_id = %s FOR UPDATE",
                                 (item["change_order_id"],)).fetchone()
            if order["status"] != "SCHEDULED":
                continue
            now = business_now(conn)
            ended = conn.execute(
                """UPDATE customer_products SET effective_to = %s, status = 'ENDED'
                   WHERE assignment_id = %s AND row_version = %s AND effective_to IS NULL""",
                (order["effective_at"], order["old_assignment_id"], order["expected_assignment_version"])).rowcount
            if ended:
                conn.execute(
                    """INSERT INTO customer_products (assignment_id, customer_id, product_id, plan_id, effective_from,
                           status, catalog_version, terms_version, source_offer_id, source_offer_version,
                           customer_acceptance_reference, actor_rep_id, recorded_at)
                       VALUES (%s, %s, %s, %s, %s, 'ACTIVE', %s, %s, %s, %s, %s, %s, %s)""",
                    (order["new_assignment_id"], order["customer_id"], order["product_id"], order["new_plan_id"],
                     order["effective_at"], order["catalog_version"], order["terms_version"], order["offer_id"],
                     order["offer_version"], order["customer_acceptance_reference"], order["actor_rep_id"], now))
            order = conn.execute(
                "UPDATE plan_change_orders SET status = %s, applied_at = %s WHERE change_order_id = %s RETURNING *",
                ("APPLIED" if ended else "FAILED", now if ended else None, order["change_order_id"])).fetchone()
            _record_change(conn, order, "SYSTEM", now)
            applied += ended
    return applied


def record_service_use(conn: psycopg.Connection, user_id: str, *, product_id: str, idempotency_key: str) -> dict:
    """Use one unit of a paid service and charge it by the plan in force now."""
    if product_id not in PAID_SERVICES or not idempotency_key:
        raise InvalidInput("choose a paid service (P02 or P03) and an idempotency key")
    apply_due_plan_changes(conn)
    unique = uuid.uuid4().hex
    operation_id, purchase_id = f"OP-{unique}", f"PUR-{unique}"
    with conn.transaction():
        customer = require_customer(conn, user_id)
        lock_wallets(conn, f"W-{customer}")
        now = business_now(conn)
        try:
            created = create_operation(
                conn, operation_id=operation_id, operation_type="SERVICE_CHARGE", pricing_profile=PROFILE,
                initiated_by=user_id, idempotency_key=idempotency_key, correlation_id=f"CORR-{unique}", created_at=now,
                content={"type": "SERVICE_USE", "product": product_id})
        except IdempotencyConflict:
            raise InvalidInput("this idempotency key was already used for a different request") from None
        if created:
            plan = conn.execute(
                """SELECT p.plan_id, p.included_quantity, coalesce(p.overage_unit_price_agorot, s.unit_price_agorot) AS price,
                          c.branch_id, c.assigned_representative_id,
                          (SELECT coalesce(sum(quantity), 0) FROM service_purchases u
                           WHERE u.customer_id = a.customer_id AND u.product_id = a.product_id
                             AND u.billing_period = %(month)s) AS used
                   FROM customer_products a JOIN pricing_plans p USING (plan_id)
                   JOIN products s ON s.product_id = a.product_id JOIN customers c ON c.customer_id = a.customer_id
                   WHERE a.customer_id = %(customer)s AND a.product_id = %(product)s
                     AND tstzrange(a.effective_from, a.effective_to) @> %(now)s::timestamptz""",
                {"month": _month(now), "customer": customer, "product": product_id, "now": now}).fetchone()
            if plan is None:
                raise NotFound("the customer has no plan for this service")
            price = 0 if plan["used"] < plan["included_quantity"] else plan["price"]
            conn.execute(
                """INSERT INTO service_purchases (purchase_id, event_id, operation_id, customer_id, product_id, plan_id,
                       branch_id, representative_id, purchased_at, billing_period, quantity, unit_price_agorot,
                       total_agorot, status, source, recorded_at)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 1, %s, %s, 'COMPLETED', 'RUNTIME', %s)""",
                (purchase_id, f"EVT-{purchase_id}", operation_id, customer, product_id, plan["plan_id"], plan["branch_id"],
                 plan["assigned_representative_id"], now, _month(now), price, price, now))
            details = {"purchase_id": purchase_id, "product_id": product_id, "plan_id": plan["plan_id"]}
            if price:
                _charge(conn, customer, price, operation_id, f"EVT-{purchase_id}", "SERVICE_USE_CHARGED", now, details)
            else:
                add_event(
                    conn, event_id=f"EVT-{purchase_id}", event_type="SERVICE_USED_IN_QUOTA", event_category="STATE_CHANGE",
                    entity_type="SERVICE_CHARGE", entity_id=operation_id, entity_version=1, operation_id=operation_id,
                    operation_type="SERVICE_CHARGE", pricing_profile=PROFILE, status="COMPLETED", amounts_agorot={"fee": 0},
                    occurred_at=now, correlation_id=f"CORR-{unique}", sender_id=customer, payload=details)
        return conn.execute(
            """SELECT p.purchase_id, p.operation_id, 'SERVICE_CHARGE' AS operation_type, p.product_id, p.plan_id,
                      p.total_agorot AS charged_agorot, p.status
               FROM service_purchases p JOIN operations o USING (operation_id)
               WHERE o.initiated_by = %s AND o.idempotency_key = %s""", (user_id, idempotency_key)).fetchone()


def charge_monthly_fees(conn: psycopg.Connection) -> dict:
    """Charge each active package once a month. Without enough money nothing is charged, and the next run tries again."""
    apply_due_plan_changes(conn)
    fees = conn.execute(
        """SELECT a.assignment_id, a.customer_id, a.product_id, p.plan_id, p.monthly_fee_agorot AS fee, m.month
           FROM customer_products a JOIN pricing_plans p USING (plan_id)
           CROSS JOIN LATERAL generate_series(
               a.effective_from, least(business_now(), a.effective_to - interval '1 second'), interval '1 month') AS m(month)
           WHERE p.monthly_fee_agorot > 0 AND a.product_id = ANY(%s) ORDER BY m.month, a.assignment_id""",
        (list(PAID_SERVICES),)).fetchall()
    result = {"charged": 0, "unpaid": []}
    for item in fees:
        month = _month(item["month"])
        fee_id = f"PLANFEE-{item['assignment_id']}-{month}"
        try:
            with conn.transaction():
                lock_wallets(conn, f"W-{item['customer_id']}")
                now = business_now(conn)
                if create_operation(
                    conn, operation_id=f"OP-{fee_id}", operation_type="SERVICE_CHARGE", pricing_profile=PROFILE,
                    initiated_by="SYSTEM", idempotency_key=fee_id, correlation_id=f"CORR-{fee_id}", created_at=now,
                    content={"assignment": item["assignment_id"], "month": month, "fee": item["fee"]},
                ):
                    _charge(conn, item["customer_id"], item["fee"], f"OP-{fee_id}", f"EVT-{fee_id}", "PLAN_FEE_CHARGED", now,
                            {"product_id": item["product_id"], "plan_id": item["plan_id"], "billing_period": month})
                    result["charged"] += 1
        except InsufficientFunds:
            result["unpaid"].append(fee_id)
    return result


def _charge(conn, customer, amount, operation_id, event_id, event_type, now, details) -> None:
    wallet, transaction_id = f"W-{customer}", f"LT-{operation_id}"
    require_available(conn, wallet, amount)
    post_transaction(conn, ledger_transaction_id=transaction_id, operation_id=operation_id, occurred_at=now,
                     entries=[(wallet, "FEE", -amount), (REVENUE, "FEE", amount)])
    correlation_id = operation_id.replace("OP-", "CORR-", 1)
    add_audit(conn, occurred_at=now, actor_id="SYSTEM", action=event_type, entity_type="SERVICE_CHARGE",
              entity_id=operation_id, correlation_id=correlation_id, details={"amount_agorot": amount, **details})
    add_cash_event(
        conn, event_id=event_id, event_type=event_type, operation_id=operation_id, operation_type="SERVICE_CHARGE",
        pricing_profile=PROFILE, ledger_transaction_id=transaction_id, amounts_agorot={"fee": amount},
        account_refs=[wallet, REVENUE], occurred_at=now, correlation_id=correlation_id, sender_id=customer, payload=details)


def _record_change(conn, order: dict, actor_id: str, now: datetime) -> None:
    status, order_id = order["status"], order["change_order_id"]
    details = {key: order[key] for key in ("product_id", "old_plan_id", "new_plan_id")}
    details["effective_at"] = order["effective_at"].isoformat()
    add_audit(conn, occurred_at=now, actor_id=actor_id, action=f"PLAN_CHANGE_{status}", entity_type="PLAN_CHANGE",
              entity_id=order_id, correlation_id=f"CORR-{order_id}", details=details)
    add_event(
        conn, event_id=f"EVT-{order_id}-{status}", event_type=f"PLAN_CHANGE_{status}", event_category="STATE_CHANGE",
        entity_type="PLAN_CHANGE", entity_id=order["operation_id"], entity_version=1 if status == "SCHEDULED" else 2,
        operation_id=order["operation_id"], operation_type="PLAN_CHANGE", pricing_profile=PROFILE, status=status,
        amounts_agorot={}, occurred_at=now, correlation_id=f"CORR-{order_id}", sender_id=order["customer_id"],
        payload=details)


def _month(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m")
