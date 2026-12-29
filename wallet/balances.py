"""What a customer sees: balance and history. Read only, and only their own wallet."""

import psycopg

from financial_core.actors import require_customer
from financial_core.errors import InvalidInput


def get_balance(conn: psycopg.Connection, user_id: str) -> dict:
    """Posted, held and available money. Deposits and future interest are shown separately and are not available."""
    return conn.execute(
        """SELECT b.*, coalesce(d.principal, 0)::bigint AS deposits_principal_agorot,
                  coalesce(d.interest, 0)::bigint AS deposits_expected_interest_agorot, business_now() AS as_of
           FROM wallet_balances b
           LEFT JOIN (SELECT customer_id, sum(principal_agorot) AS principal, sum(maturity_interest_agorot) AS interest
                      FROM deposit_positions WHERE status = 'OPEN' GROUP BY customer_id) d USING (customer_id)
           WHERE b.customer_id = %s""", (require_customer(conn, user_id),)).fetchone()


def get_transactions(conn: psycopg.Connection, user_id: str, *, limit: int = 50, offset: int = 0) -> list[dict]:
    """Newest first. Completed movements change the wallet; attempts that did not complete have a change of zero."""
    if not (1 <= limit <= 200 and offset >= 0):
        raise InvalidInput("limit must be 1-200 and offset must not be negative")
    return conn.execute(
        """WITH history AS (
               SELECT t.occurred_at, o.operation_type, o.operation_id, 'POSTED' AS status,
                      abs(sum(e.amount_agorot))::bigint AS amount_agorot,
                      sum(e.amount_agorot)::bigint AS wallet_change_agorot,
                      t.ledger_transaction_id AS reference,
                      CASE r.sender_customer_id WHEN %(c)s THEN r.receiver_customer_id
                                                ELSE r.sender_customer_id END AS other_customer_id
               FROM ledger_entries e
               JOIN ledger_transactions t USING (ledger_transaction_id)
               JOIN operations o USING (operation_id)
               LEFT JOIN transfer_requests r USING (operation_id)
               WHERE e.account_id = 'W-' || %(c)s
               GROUP BY t.ledger_transaction_id, o.operation_id, r.transfer_request_id
             UNION ALL
               SELECT created_at, 'TRANSFER', operation_id, status, amount_agorot, 0, NULL, receiver_customer_id
               FROM transfer_requests WHERE sender_customer_id = %(c)s AND status <> 'POSTED'
             UNION ALL
               SELECT created_at, 'WITHDRAWAL', operation_id, status, amount_agorot, 0, NULL, NULL
               FROM withdrawal_requests WHERE customer_id = %(c)s AND status <> 'POSTED'
             UNION ALL
               SELECT created_at, 'CARD_FUNDING', operation_id, status, amount_agorot, 0, NULL, NULL
               FROM card_funding_requests WHERE customer_id = %(c)s AND status <> 'POSTED')
           SELECT * FROM history ORDER BY occurred_at DESC, operation_id LIMIT %(limit)s OFFSET %(offset)s""",
        {"c": require_customer(conn, user_id), "limit": limit, "offset": offset}).fetchall()
