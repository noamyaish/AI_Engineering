"""Single place that knows how to reach the operational database."""

import os
from pathlib import Path

import psycopg
from dotenv import load_dotenv
from psycopg.rows import dict_row

ENV_FILE = Path(__file__).resolve().parent.parent / ".env"


def connection_settings() -> dict[str, str]:
    """Read settings from the environment; values already set win over .env."""
    load_dotenv(ENV_FILE)
    password = os.environ.get("POSTGRES_PASSWORD")
    if not password:
        raise RuntimeError("POSTGRES_PASSWORD is missing: copy .env.example to .env")
    return {
        "host": os.environ.get("POSTGRES_HOST", "127.0.0.1"),
        "port": os.environ.get("POSTGRES_PORT", "55432"),
        "dbname": os.environ.get("POSTGRES_DB", "bit_wallet"),
        "user": os.environ.get("POSTGRES_USER", "bit_app"),
        "password": password,
    }


def connect(autocommit: bool = False) -> psycopg.Connection:
    """Open a connection in UTC.

    Default: use it as a context manager, and everything commits or rolls back as one unit.
    The financial services need autocommit=True, because they open their own short transactions
    and must not hold locks while waiting for a person or for the fraud model.
    """
    return psycopg.connect(
        **connection_settings(),
        autocommit=autocommit,
        row_factory=dict_row,
        connect_timeout=5,
        options="-c timezone=UTC",
    )
