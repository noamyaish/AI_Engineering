"""Idempotent one-time setup after `docker compose up`.

1. MinIO bucket for the Iceberg warehouse.
2. Polaris catalog `league` and namespace `bank_service`.
3. Two Polaris service principals with separate catalog roles:
   flink_writer (manage content) and doris_reader (read only).
   Their generated credentials are written to .env, never printed.
4. Doris: root password, external Iceberg catalog `lake` (as doris_reader)
   and a SELECT-only Doris user for Cube.

Re-running changes nothing that is already correct.
Usage: uv run python -m league.bootstrap
"""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import time
from datetime import datetime, timezone
from urllib.parse import urlsplit

import pymysql
import requests

from league import config
from league.config import Settings, load_settings, update_env_file

MGMT = "/api/management/v1"
READ_PRIVILEGES = [
    "CATALOG_READ_PROPERTIES", "NAMESPACE_LIST", "NAMESPACE_READ_PROPERTIES",
    "TABLE_LIST", "TABLE_READ_PROPERTIES", "TABLE_READ_DATA",
]
SERVICE_PRINCIPALS = {
    # principal: (principal role, catalog role, privileges, .env prefix)
    "flink_writer": ("league_writer_pr", "league_writer", ["CATALOG_MANAGE_CONTENT"], "A3_POLARIS_FLINK"),
    "doris_reader": ("league_reader_pr", "league_reader", READ_PRIVILEGES, "A3_POLARIS_DORIS"),
}


class Polaris:
    def __init__(self, settings: Settings):
        self.base = settings.polaris_url
        self.client = (settings.polaris_root_client_id, settings.polaris_root_client_secret)
        self._token: str | None = None

    def token(self, client: tuple[str, str] | None = None) -> str:
        if client is None and self._token:
            return self._token
        cid, secret = client or self.client
        response = requests.post(
            self.base + "/api/catalog/v1/oauth/tokens",
            data={"grant_type": "client_credentials", "client_id": cid,
                  "client_secret": secret, "scope": "PRINCIPAL_ROLE:ALL"},
            headers={"Polaris-Realm": config.POLARIS_REALM}, timeout=30)
        response.raise_for_status()
        token = response.json()["access_token"]
        if client is None:
            self._token = token
        return token

    def call(self, method: str, path: str, payload=None, *, ok=(200, 201, 204), token=None):
        response = requests.request(
            method, self.base + path, json=payload, timeout=30,
            headers={"Authorization": "Bearer " + (token or self.token()),
                     "Polaris-Realm": config.POLARIS_REALM})
        if response.status_code not in ok:
            raise RuntimeError(f"Polaris {method} {path} -> {response.status_code}: {response.text[:300]}")
        if response.status_code == 404:
            return None  # "not found" (allowed by ok=...), even though Polaris sends an error body
        return response.json() if response.content else {}


def wait_http(url: str, timeout: float = 300) -> None:
    deadline = time.monotonic() + timeout
    while True:
        try:
            if requests.get(url, timeout=5).ok:
                return
        except requests.RequestException:
            pass
        if time.monotonic() > deadline:
            raise TimeoutError(f"{url} did not become ready")
        time.sleep(2)


def create_bucket(settings: Settings) -> str:
    """One signed S3 PUT (AWS SigV4) - adapted from the course polaris_stack lab."""
    endpoint, region = settings.minio_url, "us-east-1"
    now = datetime.now(timezone.utc)
    date, stamp = now.strftime("%Y%m%d"), now.strftime("%Y%m%dT%H%M%SZ")
    path, host = "/" + config.LAKE_BUCKET, urlsplit(endpoint).netloc
    digest = hashlib.sha256(b"").hexdigest()
    headers_text = f"host:{host}\nx-amz-content-sha256:{digest}\nx-amz-date:{stamp}\n"
    signed = "host;x-amz-content-sha256;x-amz-date"
    canonical = "\n".join(["PUT", path, "", headers_text, signed, digest])
    scope = f"{date}/{region}/s3/aws4_request"
    to_sign = "\n".join(["AWS4-HMAC-SHA256", stamp, scope, hashlib.sha256(canonical.encode()).hexdigest()])
    key = ("AWS4" + settings.minio_password).encode()
    for part in (date, region, "s3", "aws4_request"):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    signature = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()
    response = requests.put(endpoint + path, data=b"", timeout=30, headers={
        "x-amz-content-sha256": digest, "x-amz-date": stamp,
        "Authorization": (f"AWS4-HMAC-SHA256 Credential={settings.minio_user}/{scope}, "
                          f"SignedHeaders={signed}, Signature={signature}")})
    if response.status_code == 200:
        return "created"
    if response.status_code == 409 and "BucketAlreadyOwnedByYou" in response.text:
        return "exists"
    raise RuntimeError(f"MinIO bucket creation failed: {response.status_code} {response.text[:300]}")


def ensure_catalog(polaris: Polaris) -> str:
    location = f"s3://{config.LAKE_BUCKET}/"
    status = "exists"
    existing = polaris.call("GET", f"{MGMT}/catalogs/{config.POLARIS_CATALOG}", ok=(200, 404))
    if not existing:
        polaris.call("POST", f"{MGMT}/catalogs", {"catalog": {
            "name": config.POLARIS_CATALOG, "type": "INTERNAL",
            "properties": {"default-base-location": location},
            "storageConfigInfo": {
                "storageType": "S3", "allowedLocations": [location],
                "endpoint": "http://minio:9000", "endpointInternal": "http://minio:9000",
                "pathStyleAccess": True, "region": "us-east-1", "stsUnavailable": True}}})
        status = "created"
    else:
        current = existing.get("catalog", existing).get("properties", {}).get("default-base-location", "")
        if current.rstrip("/") != location.rstrip("/"):
            raise RuntimeError(f"Catalog {config.POLARIS_CATALOG} points to {current}; refusing to change it")
    # Root (service_admin) manages content, so it can create namespaces.
    polaris.call("PUT", f"{MGMT}/catalogs/{config.POLARIS_CATALOG}/catalog-roles/catalog_admin/grants",
                 {"grant": {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}})
    polaris.call("PUT", f"{MGMT}/principal-roles/service_admin/catalog-roles/{config.POLARIS_CATALOG}",
                 {"catalogRole": {"name": "catalog_admin"}})
    return status


def ensure_namespace(polaris: Polaris) -> str:
    path = f"/api/catalog/v1/{config.POLARIS_CATALOG}/namespaces"
    found = polaris.call("GET", f"{path}/{config.LAKE_NAMESPACE}", ok=(200, 404))
    if found:
        return "exists"
    polaris.call("POST", path, {"namespace": [config.LAKE_NAMESPACE], "properties": {}})
    return "created"


def ensure_principal(polaris: Polaris, name: str) -> dict:
    principal_role, catalog_role, privileges, prefix = SERVICE_PRINCIPALS[name]
    cat = config.POLARIS_CATALOG
    status = "exists"
    credentials = None
    if not polaris.call("GET", f"{MGMT}/principals/{name}", ok=(200, 404)):
        created = polaris.call("POST", f"{MGMT}/principals",
                               {"principal": {"name": name, "properties": {"purpose": "a3 service account"}},
                                "credentialRotationRequired": False})
        credentials, status = created["credentials"], "created"
    elif not (os.environ.get(prefix + "_CLIENT_ID") and os.environ.get(prefix + "_CLIENT_SECRET")):
        # Principal exists but .env lost its secret: rotate to get a usable one.
        credentials, status = polaris.call("POST", f"{MGMT}/principals/{name}/rotate")["credentials"], "rotated"

    if not polaris.call("GET", f"{MGMT}/principal-roles/{principal_role}", ok=(200, 404)):
        polaris.call("POST", f"{MGMT}/principal-roles", {"principalRole": {"name": principal_role, "properties": {}}})
    if not polaris.call("GET", f"{MGMT}/catalogs/{cat}/catalog-roles/{catalog_role}", ok=(200, 404)):
        polaris.call("POST", f"{MGMT}/catalogs/{cat}/catalog-roles",
                     {"catalogRole": {"name": catalog_role, "properties": {}}})
    for privilege in privileges:
        polaris.call("PUT", f"{MGMT}/catalogs/{cat}/catalog-roles/{catalog_role}/grants",
                     {"grant": {"type": "catalog", "privilege": privilege}})
    polaris.call("PUT", f"{MGMT}/principals/{name}/principal-roles", {"principalRole": {"name": principal_role}})
    polaris.call("PUT", f"{MGMT}/principal-roles/{principal_role}/catalog-roles/{cat}",
                 {"catalogRole": {"name": catalog_role}})

    if credentials:
        update_env_file({prefix + "_CLIENT_ID": credentials["clientId"],
                         prefix + "_CLIENT_SECRET": credentials["clientSecret"]})
    return {"principal": name, "status": status, "principal_role": principal_role,
            "catalog_role": catalog_role, "privileges": privileges}


def doris_connect(settings: Settings, user="root", password=None):
    return pymysql.connect(host=settings.doris_host, port=settings.doris_mysql_port, user=user,
                           password=settings.doris_root_password if password is None else password,
                           autocommit=True, connect_timeout=10, cursorclass=pymysql.cursors.DictCursor)


def doris_root(settings: Settings):
    """Connect as root; on a fresh Doris set the root password from .env first."""
    try:
        return doris_connect(settings), "existing"
    except pymysql.err.OperationalError:
        fresh = doris_connect(settings, password="")
        with fresh.cursor() as cur:
            cur.execute("SET PASSWORD FOR 'root'@'%%' = PASSWORD(%s)", (settings.doris_root_password,))
        fresh.close()
        return doris_connect(settings), "set"


def wait_doris(settings: Settings, timeout: float = 420) -> None:
    deadline = time.monotonic() + timeout
    while True:
        try:
            for password in (settings.doris_root_password, ""):
                try:
                    conn = doris_connect(settings, password=password)
                except pymysql.err.OperationalError as exc:
                    if exc.args and exc.args[0] == 1045:  # wrong password: try the other
                        continue
                    raise
                with conn.cursor() as cur:
                    cur.execute("SHOW BACKENDS")
                    if any(str(row.get("Alive")).lower() in {"true", "1"} for row in cur.fetchall()):
                        conn.close()
                        return
                conn.close()
        except pymysql.err.MySQLError:
            pass
        if time.monotonic() > deadline:
            raise TimeoutError("Doris FE/BE did not become ready")
        time.sleep(5)


def catalog_sql(client_id: str, client_secret: str, settings: Settings) -> str:
    def q(value: str) -> str:
        return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
    props = {
        "type": "iceberg",
        "iceberg.catalog.type": "rest",
        "iceberg.rest.uri": "http://polaris:8181/api/catalog",
        "warehouse": config.POLARIS_CATALOG,
        "iceberg.rest.security.type": "oauth2",
        "iceberg.rest.oauth2.credential": f"{client_id}:{client_secret}",
        "iceberg.rest.oauth2.server-uri": "http://polaris:8181/api/catalog/v1/oauth/tokens",
        "iceberg.rest.oauth2.scope": "PRINCIPAL_ROLE:ALL",
        "iceberg.rest.vended-credentials-enabled": "false",
        "s3.endpoint": "http://minio:9000",
        "s3.region": "us-east-1",
        "s3.access_key": settings.minio_user,
        "s3.secret_key": settings.minio_password,
        "use_path_style": "true",
        # Fresh metadata on every query, so a new Iceberg snapshot is visible at once.
        "meta.cache.iceberg.table.ttl-second": "0",
        "meta.cache.iceberg.schema.ttl-second": "0",
    }
    body = ",\n ".join(f"{q(k)} = {q(v)}" for k, v in props.items())
    return f"CREATE CATALOG {config.DORIS_CATALOG} PROPERTIES (\n {body}\n)"


def ensure_doris(settings: Settings, doris_rotated: bool) -> dict:
    wait_doris(settings)
    conn, root_password = doris_root(settings)
    cid = os.environ["A3_POLARIS_DORIS_CLIENT_ID"]
    secret = os.environ["A3_POLARIS_DORIS_CLIENT_SECRET"]
    with conn.cursor() as cur:
        cur.execute("SHOW CATALOGS")
        exists = any(row.get("CatalogName") == config.DORIS_CATALOG for row in cur.fetchall())
        if exists and doris_rotated:
            # External catalog = connection metadata only; no data is dropped.
            cur.execute(f"DROP CATALOG {config.DORIS_CATALOG}")
            exists = False
        catalog_status = "exists"
        if not exists:
            cur.execute(catalog_sql(cid, secret, settings))
            catalog_status = "created"
        cur.execute(f"REFRESH CATALOG {config.DORIS_CATALOG}")
        cur.execute(f"SHOW DATABASES FROM {config.DORIS_CATALOG}")
        databases = sorted(next(iter(row.values())) for row in cur.fetchall())

        user = settings.doris_cube_user
        cur.execute("SHOW ALL GRANTS")
        users = {str(row.get("UserIdentity", "")) for row in cur.fetchall()}
        identity = f"'{user}'@'%'"
        escaped = identity.replace("%", "%%")  # pymysql formats %s placeholders
        if identity not in users:
            cur.execute(f"CREATE USER {escaped} IDENTIFIED BY %s", (settings.doris_cube_password,))
            user_status = "created"
        else:
            cur.execute(f"SET PASSWORD FOR {escaped} = PASSWORD(%s)", (settings.doris_cube_password,))
            user_status = "exists"
        cur.execute(f"GRANT SELECT_PRIV ON {config.DORIS_CATALOG}.{config.LAKE_NAMESPACE}.* TO {identity}")
    conn.close()
    return {"root_password": root_password, "catalog": config.DORIS_CATALOG, "catalog_status": catalog_status,
            "lake_databases": databases, "cube_user": user, "cube_user_status": user_status,
            "cube_user_grant": f"SELECT_PRIV ON {config.DORIS_CATALOG}.{config.LAKE_NAMESPACE}.*"}


def main() -> int:
    settings = load_settings()
    report: dict = {"step": "bootstrap", "started_at": datetime.now(timezone.utc).isoformat()}
    wait_http(settings.minio_url + "/minio/health/ready")
    report["minio_bucket"] = {"bucket": config.LAKE_BUCKET, "status": create_bucket(settings)}

    wait_http(settings.polaris_health_url + "/q/health")
    polaris = Polaris(settings)
    report["polaris"] = {"catalog": config.POLARIS_CATALOG, "catalog_status": ensure_catalog(polaris),
                         "namespace": config.LAKE_NAMESPACE, "namespace_status": ensure_namespace(polaris),
                         "principals": [ensure_principal(polaris, name) for name in SERVICE_PRINCIPALS]}
    doris_rotated = any(p["principal"] == "doris_reader" and p["status"] in {"created", "rotated"}
                        for p in report["polaris"]["principals"])
    report["doris"] = ensure_doris(settings, doris_rotated)
    report["finished_at"] = datetime.now(timezone.utc).isoformat()

    config.EVIDENCE_DIR.mkdir(exist_ok=True)
    out = config.EVIDENCE_DIR / "stage1_bootstrap.json"
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, ensure_ascii=False, indent=2))
    print(f"\nSaved {out.relative_to(config.ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
