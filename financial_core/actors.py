"""Who is asking. The user_id must come from the server's authentication, never from tool arguments."""

import psycopg

from financial_core.errors import NotAuthorized


def require_role(conn: psycopg.Connection, user_id: str, role: str) -> dict:
    """Return the active user, or refuse."""
    user = conn.execute(
        "SELECT user_id, role, customer_id, representative_id FROM app_users WHERE user_id = %s AND active",
        (user_id,),
    ).fetchone()
    if user is None or user["role"] != role:
        raise NotAuthorized("this user may not perform the action")
    return user


def require_customer(conn: psycopg.Connection, user_id: str) -> str:
    """Return the customer_id that belongs to this user."""
    return require_role(conn, user_id, "CUSTOMER")["customer_id"]
