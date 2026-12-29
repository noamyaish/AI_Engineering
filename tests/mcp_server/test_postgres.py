"""Opt-in end-to-end test of the demo CLI, stdio server and PostgreSQL."""

import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import time

import pytest

ROOT = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.skipif(
    os.getenv("BIT_TEST_POSTGRES") != "1",
    reason="Set BIT_TEST_POSTGRES=1 to run the isolated Docker tests",
)


def docker(*args, env=None, timeout=30):
    return subprocess.check_output(
        ["docker", *args], env=env, text=True, timeout=timeout
    ).strip()


def run_module(work, module, *args):
    # Do not let the developer's database or import paths override the test copy.
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("POSTGRES_", "BIT_", "PG", "PYTHONPATH", "PYTHONHOME"))}
    return subprocess.run(
        [sys.executable, "-X", "utf8", "-m", module, *args],
        cwd=work, env=env, capture_output=True, encoding="utf-8", timeout=90,
    )


@pytest.fixture(scope="module")
def postgres_demo(tmp_path_factory):
    work = tmp_path_factory.mktemp("bit_demo")
    for folder in ("auth", "mcp_server", "database", "financial_core", "data"):
        shutil.copytree(
            ROOT / folder, work / folder,
            ignore=shutil.ignore_patterns(".venv", "__pycache__", ".pytest_cache", ".env*"),
        )

    password = secrets.token_hex(32)
    container = docker(
        "run", "--rm", "-d", "-e", "POSTGRES_PASSWORD", "-p", "127.0.0.1::5432",
        "postgres:17.7", env={**os.environ, "POSTGRES_PASSWORD": password}, timeout=300,
    )
    config = work / ".env"
    try:
        port = int(docker("port", container, "5432/tcp").split(":")[-1])
        for _ in range(60):
            try:
                docker("exec", container, "pg_isready", "-q", "-h", "127.0.0.1", "-U", "postgres")
                break
            except subprocess.CalledProcessError:
                time.sleep(1)
        else:
            pytest.fail("Test PostgreSQL did not become ready")

        config.write_text(
            f"POSTGRES_HOST=127.0.0.1\nPOSTGRES_PORT={port}\n"
            f"POSTGRES_USER=postgres\nPOSTGRES_DB=postgres\nPOSTGRES_PASSWORD={password}\n"
            f"BIT_SESSION_KEY={secrets.token_hex(32)}\nBIT_DEMO_USERS=U-C001,U-C002,U-ADMIN-1\n",
            encoding="utf-8",
        )
        load = run_module(work, "database.load_data")
        assert load.returncode == 0, load.stderr
        rows = docker(
            "exec", container, "psql", "-U", "postgres", "-At", "-c",
            "SELECT customer_id, available_balance_agorot FROM wallet_balances",
        )
        yield work, dict(row.split("|") for row in rows.splitlines())
    finally:
        try:
            config.unlink(missing_ok=True)
        finally:
            docker("stop", container)


@pytest.mark.parametrize("customer", ["C001", "C002"])
def test_own_balance(postgres_demo, customer):
    work, balances = postgres_demo
    assert balances["C001"] != balances["C002"]
    result = run_module(work, "auth.demo_login", f"U-{customer}")
    assert result.returncode == 0, result.stderr
    amount = int(balances[customer])
    assert result.stdout.strip() == f"יתרה זמינה: {amount // 100}.{amount % 100:02d} ₪"


@pytest.mark.parametrize(("user", "message"), [
    ("U-ADMIN-1", "אין הרשאה לצפות בארנק"),
    ("U-C003", "הכניסה נדחתה"),
])
def test_denied_access(postgres_demo, user, message):
    work, _ = postgres_demo
    result = run_module(work, "auth.demo_login", user)
    assert result.returncode == 1
    assert message in result.stderr
    assert not result.stdout
