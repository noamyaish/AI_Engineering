"""Approvals of an offer, checked again before acting on it. The offers service stores them."""

from financial_core.errors import InvalidState


def require_offer_approvals(conn, offer: dict) -> dict:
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
