"""Minimal signed S3 calls to MinIO (AWS Signature V4, standard library only).

Adapted from the bucket creation in paulavrahami/kafka-python-lesson @ fe0271c
(iceberg_workshop/polaris_stack/lab.py), generalised to GET with a query so
the evidence can list the Iceberg files written to MinIO.
"""
from __future__ import annotations

import hashlib
import hmac
import re
from datetime import datetime, timezone
from urllib.parse import quote, urlsplit

import requests

from league.config import Settings

REGION = "us-east-1"


def s3_request(settings: Settings, method: str, path: str, query: dict[str, str] | None = None,
               timeout: float = 30) -> requests.Response:
    endpoint = settings.minio_url
    now = datetime.now(timezone.utc)
    date, stamp = now.strftime("%Y%m%d"), now.strftime("%Y%m%dT%H%M%SZ")
    host = urlsplit(endpoint).netloc
    canonical_query = "&".join(f"{quote(k, safe='-_.~')}={quote(v, safe='-_.~')}"
                               for k, v in sorted((query or {}).items()))
    digest = hashlib.sha256(b"").hexdigest()
    headers_text = f"host:{host}\nx-amz-content-sha256:{digest}\nx-amz-date:{stamp}\n"
    signed = "host;x-amz-content-sha256;x-amz-date"
    canonical = "\n".join([method, path, canonical_query, headers_text, signed, digest])
    scope = f"{date}/{REGION}/s3/aws4_request"
    to_sign = "\n".join(["AWS4-HMAC-SHA256", stamp, scope, hashlib.sha256(canonical.encode()).hexdigest()])
    key = ("AWS4" + settings.minio_password).encode()
    for part in (date, REGION, "s3", "aws4_request"):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    signature = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()
    url = endpoint + path + ("?" + canonical_query if canonical_query else "")
    return requests.request(method, url, data=b"" if method == "PUT" else None, timeout=timeout, headers={
        "x-amz-content-sha256": digest, "x-amz-date": stamp,
        "Authorization": (f"AWS4-HMAC-SHA256 Credential={settings.minio_user}/{scope}, "
                          f"SignedHeaders={signed}, Signature={signature}")})


def create_bucket(settings: Settings, bucket: str) -> str:
    response = s3_request(settings, "PUT", "/" + bucket)
    if response.status_code == 200:
        return "created"
    if response.status_code == 409 and "BucketAlreadyOwnedByYou" in response.text:
        return "exists"
    raise RuntimeError(f"MinIO bucket creation failed: {response.status_code} {response.text[:300]}")


def list_objects(settings: Settings, bucket: str, prefix: str) -> list[dict]:
    """All objects under prefix (follows continuation tokens)."""
    objects, token = [], None
    while True:
        query = {"list-type": "2", "prefix": prefix}
        if token:
            query["continuation-token"] = token
        response = s3_request(settings, "GET", "/" + bucket, query)
        response.raise_for_status()
        body = response.text
        for block in re.findall(r"<Contents>(.*?)</Contents>", body, re.S):
            key = re.search(r"<Key>(.*?)</Key>", block).group(1)
            size = int(re.search(r"<Size>(\d+)</Size>", block).group(1))
            objects.append({"key": key, "size": size})
        match = re.search(r"<NextContinuationToken>(.*?)</NextContinuationToken>", body)
        if "<IsTruncated>true</IsTruncated>" not in body or not match:
            return objects
        token = match.group(1)
