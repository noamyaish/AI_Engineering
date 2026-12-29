from psycopg import OperationalError

from auth.session import Session
from database.connection import connect
from financial_core.actors import require_customer
from financial_core.errors import NotAuthorized
from .contracts import Balance


def read_wallet(session: Session) -> Balance:
    user_id = session.user_id()
    try:
        with connect(autocommit=True) as conn:
            customer_id = require_customer(conn, user_id)
            row = conn.execute(
                """SELECT w.currency, w.posted_balance_agorot AS posted_agorot,
                          w.held_agorot AS reserved_agorot,
                          w.available_balance_agorot AS available_agorot
                   FROM wallet_balances w
                   JOIN app_users u ON u.customer_id = w.customer_id
                   WHERE u.user_id = %s AND u.active AND u.role = 'CUSTOMER'
                     AND w.customer_id = %s""",
                (user_id, customer_id),
            ).fetchone()
    except OperationalError:
        raise ConnectionError from None
    if row is None:
        raise NotAuthorized("wallet unavailable")
    return Balance.model_validate(row)
