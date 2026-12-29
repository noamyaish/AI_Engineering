"""Tests run on a separate database that is recreated each time. Development data is never touched."""

import os

import psycopg
import pytest
from psycopg import sql

from database.connection import connect, connection_settings
from database.load_data import load_all
from database.migrate import migrate

TEST_DB = "bit_wallet_test"
LOADED_DB = "bit_wallet_test_loaded"
SERVICE_DB = "bit_wallet_test_service"


def recreate(name: str, template: str = "template1") -> None:
    settings = {**connection_settings(), "dbname": "postgres"}
    with psycopg.connect(**settings, autocommit=True, connect_timeout=5) as admin:
        admin.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name)))
        admin.execute(sql.SQL("CREATE DATABASE {} TEMPLATE {}").format(sql.Identifier(name), sql.Identifier(template)))


@pytest.fixture(scope="session", autouse=True)
def test_database():
    recreate(TEST_DB)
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


@pytest.fixture(scope="session")
def loaded_database(test_database):
    recreate(LOADED_DB)
    os.environ["POSTGRES_DB"] = LOADED_DB
    with connect() as conn:
        migrate(conn)
        load_all(conn)
    os.environ["POSTGRES_DB"] = TEST_DB


@pytest.fixture
def conn(loaded_database, monkeypatch):
    """A service connection to a fresh copy of the loaded data. Commits are real."""
    recreate(SERVICE_DB, LOADED_DB)
    monkeypatch.setenv("POSTGRES_DB", SERVICE_DB)
    connection = connect(autocommit=True)
    # A fixed start time keeps results the same on every real date.
    connection.execute("UPDATE exercise_clock SET clock_offset = '2026-12-27T10:00:00Z' - clock_timestamp()")
    yield connection
    connection.close()
