"""Exercise clock and Israel business periods."""

from datetime import datetime
from zoneinfo import ZoneInfo

import psycopg

from financial_core.actors import require_role
from financial_core.errors import InvalidInput
from financial_core.ledger import add_audit

ISRAEL = ZoneInfo("Asia/Jerusalem")


def business_now(conn: psycopg.Connection) -> datetime:
    """Current exercise time, in UTC."""
    return conn.execute("SELECT business_now() AS now").fetchone()["now"]


def day_key(moment: datetime) -> str:
    return moment.astimezone(ISRAEL).strftime("%Y-%m-%d")


def month_key(moment: datetime) -> str:
    return moment.astimezone(ISRAEL).strftime("%Y-%m")


def year_key(moment: datetime) -> str:
    return moment.astimezone(ISRAEL).strftime("%Y")


def set_clock(conn: psycopg.Connection, user_id: str, target: datetime) -> datetime:
    """Move the exercise clock forward. Administrators only; time never goes back."""
    if target.tzinfo is None:
        raise InvalidInput("the target time must include a time zone")
    with conn.transaction():
        require_role(conn, user_id, "ADMIN")
        conn.execute("SELECT 1 FROM exercise_clock FOR UPDATE")
        before = business_now(conn)
        if target < before:
            raise InvalidInput("the exercise clock cannot go back")
        conn.execute("UPDATE exercise_clock SET clock_offset = %s - clock_timestamp()", (target,))
        add_audit(conn, occurred_at=target, actor_id=user_id, action="CLOCK_ADVANCED",
                  entity_type="CLOCK", entity_id="exercise", correlation_id="clock",
                  details={"from": before.isoformat(), "to": target.isoformat()})
    return target
