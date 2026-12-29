"""Shared settings for the host-side tools (bootstrap, health, producer, chat).

Values come from assignment3/.env (never committed). Secrets are kept out of
repr() so they do not end up in logs, notebooks or evidence files.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
ENV_FILE = ROOT / ".env"
ENV_EXAMPLE = ROOT / ".env.example"
COMPOSE_FILE = ROOT / "docker-compose.yml"
# A second copy of the stack (the central league) sets COMPOSE_PROJECT_NAME, as Compose itself does.
COMPOSE_PROJECT = os.environ.get("COMPOSE_PROJECT_NAME") or "a3-bank-league"
EVIDENCE_DIR = ROOT / "evidence"
CASES_FILE = ROOT / "assignment_03_bank_service_cases.json"

# Lake layout (Polaris catalog / Iceberg namespace) and Kafka topics.
POLARIS_REALM = "POLARIS"
POLARIS_CATALOG = "league"
LAKE_BUCKET = "league-warehouse"
LAKE_NAMESPACE = "bank_service"
DORIS_CATALOG = "lake"
TOPIC_EVENTS = "bank.service.events"
TOPIC_EVALUATIONS = "bank.service.evaluations"
TOPIC_REJECTED = "bank.service.rejected"
TOPICS = (TOPIC_EVENTS, TOPIC_EVALUATIONS, TOPIC_REJECTED)
TOPIC_PARTITIONS = 3


def _port(name: str, default: int) -> int:
    return int(os.environ.get(name) or default)


@dataclass(frozen=True)
class Settings:
    minio_url: str
    polaris_url: str
    polaris_health_url: str
    kafka_bootstrap: str
    flink_url: str
    flink_gateway_url: str
    doris_http_url: str
    doris_host: str
    doris_mysql_port: int
    cube_url: str
    cube_sql_port: int
    superset_url: str
    minio_user: str
    doris_cube_user: str
    cube_sql_league_user: str
    polaris_root_client_id: str
    minio_password: str = field(repr=False)
    polaris_root_client_secret: str = field(repr=False)
    doris_root_password: str = field(repr=False)
    doris_cube_password: str = field(repr=False)
    cube_api_secret: str = field(repr=False)
    cube_sql_league_password: str = field(repr=False)


def load_settings() -> Settings:
    if not ENV_FILE.exists():
        raise FileNotFoundError(f"{ENV_FILE} is missing; run: uv run python -m league.init_env")
    load_dotenv(ENV_FILE, override=False)
    env = os.environ

    def secret(name: str) -> str:
        value = env.get(name, "")
        if not value or value == "change-me":
            raise ValueError(f"{name} is not set in .env")
        return value

    host = "127.0.0.1"
    return Settings(
        minio_url=f"http://{host}:{_port('A3_MINIO_PORT', 29000)}",
        polaris_url=f"http://{host}:{_port('A3_POLARIS_PORT', 28181)}",
        polaris_health_url=f"http://{host}:{_port('A3_POLARIS_HEALTH_PORT', 28182)}",
        kafka_bootstrap=f"{host}:{_port('A3_KAFKA_PORT', 29092)}",
        flink_url=f"http://{host}:{_port('A3_FLINK_PORT', 28081)}",
        flink_gateway_url=f"http://{host}:{_port('A3_FLINK_GATEWAY_PORT', 28083)}",
        doris_http_url=f"http://{host}:{_port('A3_DORIS_HTTP_PORT', 28030)}",
        doris_host=host,
        doris_mysql_port=_port("A3_DORIS_MYSQL_PORT", 29030),
        cube_url=f"http://{host}:{_port('A3_CUBE_PORT', 24000)}",
        cube_sql_port=_port("A3_CUBE_SQL_PORT", 25432),
        superset_url=f"http://{host}:{_port('A3_SUPERSET_PORT', 28088)}",
        minio_user=secret("A3_MINIO_ROOT_USER"),
        doris_cube_user=env.get("A3_DORIS_CUBE_USER") or "cube_reader",
        cube_sql_league_user=env.get("A3_CUBE_SQL_LEAGUE_USER") or "league_viewer",
        polaris_root_client_id=env.get("A3_POLARIS_ROOT_CLIENT_ID") or "root",
        minio_password=secret("A3_MINIO_ROOT_PASSWORD"),
        polaris_root_client_secret=secret("A3_POLARIS_ROOT_CLIENT_SECRET"),
        doris_root_password=secret("A3_DORIS_ROOT_PASSWORD"),
        doris_cube_password=secret("A3_DORIS_CUBE_PASSWORD"),
        cube_api_secret=secret("A3_CUBE_API_SECRET"),
        cube_sql_league_password=secret("A3_CUBE_SQL_LEAGUE_PASSWORD"),
    )


def update_env_file(values: dict[str, str]) -> None:
    """Set KEY=value lines in .env in place (used for generated principals)."""
    lines = ENV_FILE.read_text(encoding="utf-8").splitlines()
    pending = dict(values)
    for index, line in enumerate(lines):
        key = line.split("=", 1)[0].strip()
        if key in pending and not line.lstrip().startswith("#"):
            lines[index] = f"{key}={pending.pop(key)}"
    lines.extend(f"{key}={value}" for key, value in pending.items())
    ENV_FILE.write_text("\n".join(lines) + "\n", encoding="utf-8")
    os.environ.update(values)
