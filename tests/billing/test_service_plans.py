"""Test family 21 for paid services, and the financial part of 20. Offers are inserted as the offers service will."""

from datetime import datetime, timedelta, timezone

import pytest

from billing import service_plans
from financial_core.clock import set_clock
from financial_core.errors import InvalidInput, InvalidState, NotFound, StaleTerms
from tests.helpers import balance, books_stay_balanced, in_parallel  # noqa: F401 (fixture)

OWNER = "U-C001"
JANUARY = datetime(2027, 1, 1, tzinfo=timezone.utc)


def offer(conn, status="CUSTOMER_ACCEPTED", version=1, plan="DOC10", offer_id="OF1", effective_at=JANUARY):
    conn.execute(
        """INSERT INTO offers (offer_id, offer_version, offer_type, customer_id, status, product_id, current_assignment_id,
               expected_assignment_version, current_plan_id, proposed_plan_id, effective_at, terms_version, policy_version,
               trigger_rule, created_at, expires_at)
           VALUES (%s, 1, 'SERVICE_PLAN', 'C001', %s, 'P02', 'CP-C001-P02-001', %s, 'PAYG', %s, %s, '2026.09.1',
                   '2026.12.1', 'TEST', business_now(), business_now() + interval '1 day')""",
        (offer_id, status, version, plan, effective_at))
    for kind, user, decision in [("REP", "U-R001", "REP_APPROVED"), ("CUSTOMER", OWNER, "CUSTOMER_" + (
            "DECLINED" if status == "CUSTOMER_DECLINED" else "ACCEPTED"))]:
        conn.execute(
            """INSERT INTO human_decisions (decision_id, offer_id, offer_version, actor_type, actor_id, decision, decided_at,
                   evidence_reference) VALUES (%s, %s, 1, %s, %s, %s, business_now(), %s)""",
            (f"{offer_id}-{kind}", offer_id, kind, user, decision, f"EV-{offer_id}-{kind}"))
    return offer_id


def use(conn, key, product="P02"):
    return service_plans.record_service_use(conn, OWNER, product_id=product, idempotency_key=key)


def plans(conn):
    return [(r["plan_id"], r["status"]) for r in conn.execute(
        "SELECT * FROM customer_products WHERE customer_id = 'C001' AND product_id = 'P02' ORDER BY effective_from")]


def test_change_starts_next_month_and_keeps_history(conn):
    offer(conn)
    before = balance(conn, "C001")[0]
    results = in_parallel(*[lambda c: service_plans.schedule_plan_change(c, OWNER, "OF1", 1)] * 2)
    assert [r["status"] for r in results] == ["SCHEDULED", "SCHEDULED"]
    assert service_plans.charge_monthly_fees(conn)["charged"] == 0
    assert plans(conn) == [("PAYG", "ACTIVE")] and balance(conn, "C001")[0] == before
    assert use(conn, "december")["charged_agorot"] == 500  # still pay per use

    set_clock(conn, "U-ADMIN-1", JANUARY)
    in_parallel(*[service_plans.charge_monthly_fees] * 3)
    assert plans(conn) == [("PAYG", "ENDED"), ("DOC10", "ACTIVE")]
    assert balance(conn, "C001")[0] == before - 500 - 3_000

    assert [use(conn, f"u{n}")["charged_agorot"] for n in range(11)] == [0] * 10 + [500]
    assert use(conn, "u10")["charged_agorot"] == 500  # a retry is not another unit
    assert balance(conn, "C001")[0] == before - 500 - 3_000 - 500

    set_clock(conn, "U-ADMIN-1", JANUARY + timedelta(days=31))
    assert service_plans.charge_monthly_fees(conn) == {"charged": 1, "unpaid": []}
    assert use(conn, "february")["charged_agorot"] == 0  # the quota starts again


def test_declined_offer_changes_nothing(conn):
    offer(conn, "CUSTOMER_DECLINED")
    with pytest.raises(InvalidState):
        service_plans.schedule_plan_change(conn, OWNER, "OF1", 1)
    set_clock(conn, "U-ADMIN-1", JANUARY)
    assert service_plans.apply_due_plan_changes(conn) == 0
    assert plans(conn) == [("PAYG", "ACTIVE")]


def test_wrong_offers_are_refused(conn):
    with pytest.raises(NotFound):
        service_plans.schedule_plan_change(conn, "U-C002", offer(conn), 1)
    with pytest.raises(StaleTerms):
        service_plans.schedule_plan_change(conn, OWNER, offer(conn, version=2, offer_id="OF2"), 1)
    with pytest.raises(StaleTerms):
        late = JANUARY + timedelta(days=31)
        service_plans.schedule_plan_change(conn, OWNER, offer(conn, offer_id="OF3", effective_at=late), 1)
    with pytest.raises(InvalidState):  # a package of another service
        service_plans.schedule_plan_change(conn, OWNER, offer(conn, plan="ASSIST4", offer_id="OF4"), 1)
    service_plans.schedule_plan_change(conn, OWNER, "OF1", 1)
    with pytest.raises(InvalidState):  # one change at a time
        service_plans.schedule_plan_change(conn, OWNER, offer(conn, offer_id="OF5"), 1)


def test_transfer_service_is_not_charged_again(conn):
    with pytest.raises(InvalidInput):
        use(conn, "x", product="P01")


def test_monthly_fee_waits_when_there_is_no_money(conn):
    service_plans.schedule_plan_change(conn, OWNER, offer(conn), 1)
    set_clock(conn, "U-ADMIN-1", JANUARY)
    conn.execute("INSERT INTO operations VALUES ('H', 'WITHDRAWAL', 'BIT_P2P', 'test', 'h', 'f', 'c', business_now())")
    conn.execute(
        """INSERT INTO wallet_holds (hold_id, operation_id, operation_type, operation_version, wallet_id, held_amount_agorot,
               held_at, expires_at) VALUES ('H', 'H', 'WITHDRAWAL', 1, 'W-C001', 963700, business_now(),
               business_now() + interval '1 day')""")
    assert service_plans.charge_monthly_fees(conn) == {"charged": 0, "unpaid": ["PLANFEE-CP-PCO-OF1-1-2027-01"]}
    assert balance(conn, "C001")[0] == 963_700
    conn.execute("UPDATE wallet_holds SET status = 'RELEASED', release_reason = 'TEST', closed_at = business_now()")
    assert service_plans.charge_monthly_fees(conn) == {"charged": 1, "unpaid": []}
