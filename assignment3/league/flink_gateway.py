"""Flink 1.20 SQL Gateway REST client.

Adapted from SQLGateway in paulavrahami/kafka-python-lesson @ fe0271c
(iceberg_workshop/polaris_stack/lab.py): same session / statement / result
paging protocol, using requests instead of urllib.
"""
from __future__ import annotations

import time

import requests


class FlinkSQLError(RuntimeError):
    pass


class SQLGateway:
    def __init__(self, base_url: str):
        self.base_url = base_url.rstrip("/")
        self.session_id: str | None = None

    def _request(self, method: str, path: str, payload=None) -> dict:
        if path.startswith("http"):
            raise FlinkSQLError("Absolute result URIs are not followed")
        response = requests.request(method, self.base_url + path, json=payload, timeout=60)
        body = response.json() if response.content else {}
        if not response.ok or body.get("errors"):
            raise FlinkSQLError(f"SQL Gateway {method} {path} -> {response.status_code}: {str(body)[:2000]}")
        return body

    def open(self, name: str, properties: dict[str, str]) -> str:
        body = self._request("POST", "/v1/sessions", {"sessionName": name, "properties": properties})
        self.session_id = body["sessionHandle"]
        return self.session_id

    def execute(self, sql: str, timeout: float = 180) -> dict:
        """Run one statement; return rows, the job id (for INSERT) and the operation id."""
        if not self.session_id:
            raise FlinkSQLError("Open a session first")
        prefix = f"/v1/sessions/{self.session_id}"
        operation = self._request("POST", prefix + "/statements", {"statement": sql})["operationHandle"]
        op = f"{prefix}/operations/{operation}"
        next_result, rows, columns, job_id = op + "/result/0", [], [], None
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            status = self._request("GET", op + "/status").get("status")
            if status == "ERROR":
                try:
                    self._request("GET", op + "/result/0")
                except FlinkSQLError as exc:
                    raise FlinkSQLError(f"Flink SQL failed:\n{sql[:300]}\n{exc}") from None
                raise FlinkSQLError(f"Flink SQL failed:\n{sql[:300]}")
            if status in {"CANCELED", "CLOSED", "TIMEOUT"}:
                raise FlinkSQLError(f"Flink SQL operation ended with {status}")
            if status != "FINISHED":
                time.sleep(0.3)
                continue
            page = self._request("GET", next_result)
            kind = page.get("resultType")
            if kind == "NOT_READY":
                next_result = page.get("nextResultUri") or next_result
                time.sleep(0.3)
                continue
            block = page.get("results", {})
            columns = block.get("columns") or columns
            rows.extend(block.get("data", []))
            job_id = page.get("jobID") or job_id
            if kind == "EOS":
                names = [c["name"] for c in columns]
                return {"rows": [dict(zip(names, r["fields"])) for r in rows],
                        "job_id": job_id, "operation_id": operation}
            next_result = page.get("nextResultUri")
            if not next_result:
                raise FlinkSQLError("Result page without nextResultUri")
        raise TimeoutError(f"Flink SQL exceeded {timeout}s")

    def close(self) -> None:
        if self.session_id:
            try:
                self._request("DELETE", f"/v1/sessions/{self.session_id}")
            finally:
                self.session_id = None

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        self.close()
