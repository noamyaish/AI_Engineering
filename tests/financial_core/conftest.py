"""Tests run on a separate database that is recreated each time. Development data is never touched."""

import os

import psycopg
import pytest
from psycopg import sql

from database.connection import connect, connection_settings
from database.migrate import migrate

TEST_DB = "bit_wallet_test"


@pytest.fixture(scope="session", autouse=True)
def test_database():
    settings = {**connection_settings(), "dbname": "postgres"}
    name = sql.Identifier(TEST_DB)
    with psycopg.connect(**settings, autocommit=True, connect_timeout=5) as admin:
        admin.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(name))
        admin.execute(sql.SQL("CREATE DATABASE {}").format(name))
    os.environ["POSTGRES_DB"] = TEST_DB
    with connect() as conn:
        migrate(conn)


@pytest.fixture
def db():
    """A connection whose changes are always rolled back."""
    conn = connect()
    yield conn
    conn.rollback()
    conn.close()
