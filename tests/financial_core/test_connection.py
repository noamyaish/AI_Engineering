import pytest

from database import connection


def test_missing_password_is_reported(monkeypatch, tmp_path):
    monkeypatch.setattr(connection, "ENV_FILE", tmp_path / "missing.env")
    monkeypatch.delenv("POSTGRES_PASSWORD", raising=False)
    with pytest.raises(RuntimeError, match="POSTGRES_PASSWORD"):
        connection.connection_settings()


def test_database_is_reachable_and_uses_utc():
    with connection.connect() as conn:
        row = conn.execute("SELECT current_setting('timezone') AS tz").fetchone()
    assert row["tz"] == "UTC"


def test_failed_transaction_is_rolled_back():
    with pytest.raises(ZeroDivisionError):
        with connection.connect() as conn:
            conn.execute("CREATE TABLE rollback_probe (id int)")
            1 / 0
    with connection.connect() as conn:
        row = conn.execute("SELECT to_regclass('rollback_probe') AS t").fetchone()
    assert row["t"] is None
