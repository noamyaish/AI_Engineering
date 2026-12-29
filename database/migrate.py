"""Apply the SQL files in database/migrations, in order and once each.

    python -m database.migrate            apply what is missing
    python -m database.migrate --reset    DELETE ALL DATA, then apply everything
"""

import argparse
import hashlib
from pathlib import Path

import psycopg

from database.connection import connect

MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"
LOCK_ID = 20261226


def migrate(conn: psycopg.Connection) -> list[str]:
    """Apply missing migrations in one transaction. Return the names that were applied."""
    applied_now = []
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_ID,))
        conn.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            "name text PRIMARY KEY, checksum text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now())"
        )
        done = {r["name"]: r["checksum"] for r in conn.execute("SELECT * FROM schema_migrations")}
        for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
            sql = path.read_text(encoding="utf-8")
            checksum = hashlib.sha256(sql.encode()).hexdigest()
            if path.name not in done:
                conn.execute(sql)
                conn.execute(
                    "INSERT INTO schema_migrations (name, checksum) VALUES (%s, %s)",
                    (path.name, checksum),
                )
                applied_now.append(path.name)
            elif done[path.name] != checksum:
                raise RuntimeError(
                    f"{path.name} changed after it was applied. Add a new migration, "
                    "or use --reset on a local database."
                )
    return applied_now


def reset(conn: psycopg.Connection) -> None:
    """Drop everything in the public schema."""
    with conn.transaction():
        conn.execute("DROP SCHEMA public CASCADE")
        conn.execute("CREATE SCHEMA public")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument("--reset", action="store_true", help="delete all data first")
    args = parser.parse_args()
    with connect() as conn:
        if args.reset:
            reset(conn)
        applied = migrate(conn)
    print("Applied: " + ", ".join(applied) if applied else "Database is up to date")


if __name__ == "__main__":
    main()
