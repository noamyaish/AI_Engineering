"""Connection point to the fraud service.

The fraud service stores its result in fraud_risk_assessments and returns the assessment_id.
The financial core reads the decision from the database and checks that it belongs to this operation.
"""

import logging
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Protocol

import psycopg

from financial_core.clock import business_now

log = logging.getLogger(__name__)

# An ALLOW is only valid for a short time. After that the operation is assessed again.
ALLOW_VALID_FOR = timedelta(minutes=5)


@dataclass(frozen=True)
class RiskRequest:
    operation_id: str
    operation_type: str
    operation_version: int
    assessment_phase: str  # INITIATION or PRE_COMMIT
    correlation_id: str
    idempotency_key: str


class RiskService(Protocol):
    def assess(self, request: RiskRequest) -> str:
        """Store an assessment and return its assessment_id."""


def _latest(conn, request: RiskRequest) -> dict | None:
    return conn.execute(
        """SELECT * FROM fraud_risk_assessments
           WHERE operation_id = %s AND operation_version = %s AND assessment_phase = %s
           ORDER BY evaluated_at DESC, assessment_id DESC LIMIT 1""",
        (request.operation_id, request.operation_version, request.assessment_phase),
    ).fetchone()


def assess(
    conn: psycopg.Connection, service: RiskService, *, operation_id: str, operation_type: str,
    operation_version: int, phase: str, correlation_id: str,
) -> dict:
    """Return an assessment row. Call this outside a transaction: the model may be slow.

    If the service fails or returns something that does not match, the result is REVIEW.
    """
    count = conn.execute(
        "SELECT count(*) AS n FROM fraud_risk_assessments WHERE operation_id = %s", (operation_id,)
    ).fetchone()["n"]
    request = RiskRequest(operation_id, operation_type, operation_version, phase, correlation_id,
                          f"{operation_id}:{operation_version}:{phase}:{count + 1}")
    existing = _latest(conn, request)
    if existing and is_current(existing, business_now(conn)):
        return existing
    try:
        assessment_id = service.assess(request)
        row = conn.execute(
            """SELECT * FROM fraud_risk_assessments WHERE assessment_id = %s AND operation_id = %s
                 AND operation_version = %s AND assessment_phase = %s""",
            (assessment_id, operation_id, operation_version, phase),
        ).fetchone()
        if row is None:
            raise LookupError("the returned assessment does not belong to this operation")
        return row
    except Exception:
        existing = _latest(conn, request)
        if existing and is_current(existing, business_now(conn)):
            return existing  # a parallel retry of the same request already stored the result
        log.exception("fraud service failed for %s; sending it to human review", operation_id)
        return _store_unavailable(conn, request)


def is_current(assessment: dict, now: datetime) -> bool:
    return assessment["decision"] != "ALLOW" or now - assessment["evaluated_at"] < ALLOW_VALID_FOR


def _store_unavailable(conn, request: RiskRequest) -> dict:
    conn.execute(
        """INSERT INTO fraud_risk_assessments (assessment_id, operation_id, operation_type, operation_version,
               assessment_phase, evaluated_at, policy_version, decision, reason_codes_json, correlation_id, idempotency_key)
           VALUES (%s, %s, %s, %s, %s, business_now(), 'FALLBACK', 'REVIEW', '["RISK_SERVICE_UNAVAILABLE"]', %s, %s)
           ON CONFLICT DO NOTHING""",
        (f"RA-{request.idempotency_key}:fallback", request.operation_id, request.operation_type,
         request.operation_version, request.assessment_phase, request.correlation_id,
         request.idempotency_key + ":fallback"),
    )
    return _latest(conn, request)


def review_unsupported(
    conn: psycopg.Connection, *, operation_id: str, operation_type: str, operation_version: int,
    correlation_id: str, at: datetime,
) -> None:
    """The model was trained on transfers only, so other operations go to a person with no score."""
    assessment = conn.execute(
        """INSERT INTO fraud_risk_assessments (assessment_id, operation_id, operation_type, operation_version,
               assessment_phase, evaluated_at, policy_version, decision, reason_codes_json, correlation_id, idempotency_key)
           VALUES (%s, %s, %s, %s, 'INITIATION', %s, 'HUMAN_REVIEW_ONLY', 'REVIEW', '["UNSUPPORTED_OPERATION"]', %s, %s)
           RETURNING *""",
        (f"RA-{operation_id}:{operation_version}", operation_id, operation_type, operation_version, at,
         correlation_id, f"{operation_id}:{operation_version}:UNSUPPORTED"),
    ).fetchone()
    open_review(conn, assessment, at)


def open_review(conn: psycopg.Connection, assessment: dict, at: datetime) -> None:
    """Make sure a human case exists for a REVIEW decision."""
    conn.execute(
        """INSERT INTO fraud_reviews (review_id, assessment_id, operation_id, operation_version, created_at, correlation_id)
           VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (assessment_id) DO NOTHING""",
        (f"RV-{assessment['assessment_id']}", assessment["assessment_id"], assessment["operation_id"],
         assessment["operation_version"], at, assessment["correlation_id"]),
    )


def latest_review(conn: psycopg.Connection, operation_id: str, operation_version: int) -> dict | None:
    """The newest case of the operation, with the reviewer's verified role and the phase it covers."""
    return conn.execute(
        """SELECT r.*, a.assessment_phase, u.role AS reviewer_role, u.active AS reviewer_active
           FROM fraud_reviews r
           JOIN fraud_risk_assessments a USING (assessment_id)
           LEFT JOIN app_users u ON u.user_id = r.reviewer_user_id
           WHERE r.operation_id = %s AND r.operation_version = %s
           ORDER BY a.evaluated_at DESC, a.assessment_id DESC LIMIT 1""",
        (operation_id, operation_version),
    ).fetchone()


class StubRiskService:
    """Stands in for the model in workflow tests and early integration. NOT a fraud model."""

    def __init__(self, conn: psycopg.Connection, *decisions: str):
        self.conn = conn
        self.decisions = list(decisions) or ["ALLOW"]
        self.calls: list[RiskRequest] = []

    def assess(self, request: RiskRequest) -> str:
        decision = self.decisions[min(len(self.calls), len(self.decisions) - 1)]
        self.calls.append(request)
        assessment_id = f"RA-{request.idempotency_key}"
        self.conn.execute(
            """INSERT INTO fraud_risk_assessments (assessment_id, operation_id, operation_type, operation_version,
                   assessment_phase, evaluated_at, policy_version, decision, reason_codes_json, correlation_id,
                   idempotency_key)
               VALUES (%s, %s, %s, %s, %s, business_now(), 'POLICY_STUB', %s, '["STUB_DECISION"]', %s, %s)""",
            (assessment_id, request.operation_id, request.operation_type, request.operation_version,
             request.assessment_phase, decision, request.correlation_id, request.idempotency_key),
        )
        return assessment_id
