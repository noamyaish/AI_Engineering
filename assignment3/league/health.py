"""Stage-1 health and connectivity check for every component.

Checks real connections, not just container state, plus two negative checks
(wrong Cube SQL password, unsigned Cube token). Writes
evidence/stage1_health.json without any secret.
Usage: uv run python -m league.health
"""
from __future__ import annotations

import json
import os
import subprocess
import time
from datetime import datetime, timezone

import jwt
import psycopg
import pymysql
import requests
from confluent_kafka.admin import AdminClient

from league import config
from league.bootstrap import Polaris, doris_connect
from league.config import Settings, load_settings


def compose_services() -> dict:
    out = subprocess.run(["docker", "compose", "-f", str(config.COMPOSE_FILE), "ps", "-a", "--format", "json"],
                         check=True, capture_output=True, text=True).stdout
    rows = [json.loads(line) for line in out.splitlines() if line.strip()]
    return {row["Service"]: {"state": row.get("State"), "health": row.get("Health") or None,
                             "exit_code": row.get("ExitCode"), "image": row.get("Image")} for row in rows}


def check_minio(s: Settings) -> dict:
    return {"ok": requests.get(s.minio_url + "/minio/health/ready", timeout=5).ok}


def check_polaris(s: Settings) -> dict:
    polaris = Polaris(s)
    catalog = polaris.call("GET", f"/api/management/v1/catalogs/{config.POLARIS_CATALOG}")
    namespaces = polaris.call("GET", f"/api/catalog/v1/{config.POLARIS_CATALOG}/namespaces")
    principals = [p["name"] for p in polaris.call("GET", "/api/management/v1/principals")["principals"]]
    # The read-only principal must not be able to create a namespace.
    reader = (os.environ["A3_POLARIS_DORIS_CLIENT_ID"], os.environ["A3_POLARIS_DORIS_CLIENT_SECRET"])
    denied = requests.post(
        f"{s.polaris_url}/api/catalog/v1/{config.POLARIS_CATALOG}/namespaces",
        json={"namespace": ["should_not_exist"]}, timeout=10,
        headers={"Authorization": "Bearer " + polaris.token(reader), "Polaris-Realm": config.POLARIS_REALM})
    return {"ok": requests.get(s.polaris_health_url + "/q/health", timeout=5).ok and denied.status_code == 403,
            "catalog": catalog.get("name"),
            "namespaces": [".".join(n) for n in namespaces.get("namespaces", [])],
            "principals": sorted(principals),
            "doris_reader_create_namespace_status": denied.status_code}


def check_kafka(s: Settings) -> dict:
    metadata = AdminClient({"bootstrap.servers": s.kafka_bootstrap}).list_topics(timeout=10)
    topics = {name: len(metadata.topics[name].partitions) for name in config.TOPICS if name in metadata.topics}
    return {"ok": all(topics.get(t) == config.TOPIC_PARTITIONS for t in config.TOPICS),
            "brokers": len(metadata.brokers), "topics": topics}


def check_flink(s: Settings) -> dict:
    overview = requests.get(s.flink_url + "/overview", timeout=5).json()
    gateway = requests.get(s.flink_gateway_url + "/v1/info", timeout=5).json()
    return {"ok": overview.get("taskmanagers", 0) >= 1 and overview.get("slots-total", 0) >= 1,
            "flink_version": overview.get("flink-version"), "taskmanagers": overview.get("taskmanagers"),
            "slots_total": overview.get("slots-total"), "jobs_running": overview.get("jobs-running"),
            "sql_gateway": gateway}


def check_doris(s: Settings) -> dict:
    conn = doris_connect(s)
    with conn.cursor() as cur:
        cur.execute("SHOW FRONTENDS")
        fe = [r for r in cur.fetchall() if str(r.get("Alive")).lower() in {"true", "1"}]
        cur.execute("SHOW BACKENDS")
        be = [r for r in cur.fetchall() if str(r.get("Alive")).lower() in {"true", "1"}]
        cur.execute("SELECT VERSION() AS v")
        version = cur.fetchone()["v"]
    conn.close()
    reader = doris_connect(s, user=s.doris_cube_user, password=s.doris_cube_password)
    with reader.cursor() as cur:
        cur.execute(f"SHOW DATABASES FROM {config.DORIS_CATALOG}")
        visible = sorted(next(iter(r.values())) for r in cur.fetchall())
    reader.close()
    return {"ok": len(fe) == 1 and len(be) >= 1 and config.LAKE_NAMESPACE in visible,
            "version": version, "alive_frontends": len(fe), "alive_backends": len(be),
            "cube_user_sees": visible}


def cube_token(s: Settings, role: str = "competition_admin") -> str:
    now = int(time.time())
    return jwt.encode({"sub": "health_check", "groups": [role], "iat": now, "exp": now + 120},
                      s.cube_api_secret, algorithm="HS256")


def check_cube(s: Settings) -> dict:
    ready = requests.get(s.cube_url + "/readyz", timeout=5)
    meta = requests.get(s.cube_url + "/cubejs-api/v1/meta", timeout=10,
                        headers={"Authorization": cube_token(s)})
    forged = jwt.encode({"sub": "x", "groups": ["competition_admin"], "exp": int(time.time()) + 60},
                        "not-the-real-secret-0123456789abcdef", algorithm="HS256")
    rejected = requests.get(s.cube_url + "/cubejs-api/v1/meta", timeout=10, headers={"Authorization": forged})
    return {"ok": ready.ok and meta.ok and rejected.status_code in (401, 403),
            "meta_status": meta.status_code, "cubes": [c["name"] for c in meta.json().get("cubes", [])] if meta.ok else None,
            "forged_token_status": rejected.status_code}


def check_cube_sql(s: Settings) -> dict:
    params = dict(host="127.0.0.1", port=s.cube_sql_port, dbname="cube", connect_timeout=10)
    with psycopg.connect(user=s.cube_sql_league_user, password=s.cube_sql_league_password, **params) as conn:
        value = conn.execute("SELECT 1 AS ok").fetchone()[0]
    try:
        psycopg.connect(user=s.cube_sql_league_user, password="wrong-password", **params).close()
        wrong_rejected = False
    except psycopg.OperationalError:
        wrong_rejected = True
    return {"ok": value == 1 and wrong_rejected, "select_1": value, "wrong_password_rejected": wrong_rejected}


def check_superset(s: Settings) -> dict:
    return {"ok": requests.get(s.superset_url + "/health", timeout=5).ok}


CHECKS = {"minio": check_minio, "polaris": check_polaris, "kafka": check_kafka, "flink": check_flink,
          "doris": check_doris, "cube": check_cube, "cube_sql": check_cube_sql, "superset": check_superset}


def main() -> int:
    settings = load_settings()
    report = {"step": "health", "checked_at": datetime.now(timezone.utc).isoformat(),
              "compose_project": config.COMPOSE_PROJECT, "services": compose_services(), "checks": {}}
    for name, check in CHECKS.items():
        try:
            report["checks"][name] = check(settings)
        except Exception as exc:  # report every component, then fail overall
            report["checks"][name] = {"ok": False, "error": f"{type(exc).__name__}: {exc}"[:400]}
        print(f"{'OK  ' if report['checks'][name]['ok'] else 'FAIL'} {name}")
    report["all_ok"] = all(c["ok"] for c in report["checks"].values())
    config.EVIDENCE_DIR.mkdir(exist_ok=True)
    out = config.EVIDENCE_DIR / "stage1_health.json"
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"\nall_ok={report['all_ok']}  ->  {out.relative_to(config.ROOT)}")
    return 0 if report["all_ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
