"""Create assignment3/.env from .env.example with fresh random local secrets.

Refuses to overwrite an existing .env, so running it twice is harmless.
Usage: uv run python -m league.init_env
"""
from __future__ import annotations

import os
import secrets
import sys

from league.config import ENV_EXAMPLE, ENV_FILE

PLACEHOLDER = "change-me"
# The template must define at least these keys, or .env would be unusable.
REQUIRED_KEYS = (
    "A3_MINIO_ROOT_USER", "A3_MINIO_ROOT_PASSWORD", "A3_POLARIS_DB_PASSWORD",
    "A3_POLARIS_ROOT_CLIENT_SECRET", "A3_DORIS_ROOT_PASSWORD", "A3_DORIS_CUBE_PASSWORD",
    "A3_CUBE_API_SECRET", "A3_CUBE_SQL_LEAGUE_PASSWORD", "A3_SUPERSET_SECRET_KEY",
    "A3_SUPERSET_ADMIN_PASSWORD",
)


def missing_keys(template: str) -> list[str]:
    defined = {line.split("=", 1)[0].strip() for line in template.splitlines()
               if "=" in line and not line.lstrip().startswith("#")}
    return [key for key in REQUIRED_KEYS if key not in defined]


def render(template: str) -> str:
    out = []
    for line in template.splitlines():
        key, sep, value = line.partition("=")
        if sep and not line.lstrip().startswith("#") and value.strip() == PLACEHOLDER:
            line = f"{key}={secrets.token_urlsafe(24)}"
        out.append(line)
    return "\n".join(out) + "\n"


def main() -> int:
    if ENV_FILE.exists():
        print(f"{ENV_FILE.name} already exists; left unchanged.")
        return 0
    if not ENV_EXAMPLE.exists():
        print(f"{ENV_EXAMPLE} is missing.", file=sys.stderr)
        return 1
    template = ENV_EXAMPLE.read_text(encoding="utf-8")
    missing = missing_keys(template)
    if missing:
        print(f"{ENV_EXAMPLE.name} is incomplete; missing: {', '.join(missing)}. .env was not created.",
              file=sys.stderr)
        return 1
    ENV_FILE.write_text(render(template), encoding="utf-8")
    os.chmod(ENV_FILE, 0o600)
    print(f"Created {ENV_FILE.name} with random local secrets (mode 600).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
