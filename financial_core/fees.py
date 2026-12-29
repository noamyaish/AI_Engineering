"""Recipient fee: only the part of a receipt that passes the yearly free threshold is charged."""

from dataclasses import dataclass
from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal

import psycopg

from financial_core.clock import year_key

PROFILE = "BIT_P2P"


@dataclass(frozen=True)
class FeeQuote:
    fee_policy_version: str
    business_year: int
    received_before_agorot: int
    threshold_agorot: int
    taxable_agorot: int
    rate: Decimal
    fee_agorot: int


def recipient_fee(received_before: int, amount: int, threshold: int, rate: Decimal) -> tuple[int, int]:
    """Return (taxable increment, fee) in agorot. Rounded once, half up."""
    taxable = max(0, received_before + amount - threshold) - max(0, received_before - threshold)
    return taxable, int((Decimal(taxable) * rate).quantize(Decimal(1), rounding=ROUND_HALF_UP))


def quote_fee(conn: psycopg.Connection, customer_id: str, amount: int, at: datetime) -> FeeQuote:
    """Quote with the policy and yearly counter in force at `at`."""
    policy = conn.execute(
        """SELECT * FROM fee_policy_versions
           WHERE pricing_profile = %s AND tstzrange(effective_from, effective_to) @> %s::timestamptz""",
        (PROFILE, at),
    ).fetchone()
    if policy is None:
        raise RuntimeError(f"no fee policy is in force at {at}")
    counter = conn.execute(
        """SELECT amount_agorot FROM activity_counters
           WHERE customer_id = %s AND pricing_profile = %s AND counter_type = 'RECEIVE_YEAR' AND period_key = %s""",
        (customer_id, PROFILE, year_key(at)),
    ).fetchone()
    before = counter["amount_agorot"] if counter else 0
    threshold, rate = policy["recipient_annual_free_threshold_agorot"], policy["recipient_fee_rate"]
    taxable, fee = recipient_fee(before, amount, threshold, rate)
    return FeeQuote(policy["fee_policy_version"], int(year_key(at)), before, threshold, taxable, rate, fee)
