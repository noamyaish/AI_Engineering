"""Model access for the CrewAI team - the same connection as assignment 1.

Assignment 1 (part-c-chat/agent.py) used the OpenAI SDK with exactly one key:
  * OPENAI_API_KEY  (+ optional OPENAI_MODEL, default gpt-4o-mini), or
  * GEMINI_API_KEY  (+ optional GEMINI_MODEL) through Google's OpenAI-compatible endpoint.

Here the same variables configure a ``crewai.LLM``. Keys are read from
``assignment2/.env``; if that file does not exist, the existing
``part-c-chat/.env`` from assignment 1 is used. Keys are never printed or logged.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

# No anonymous usage telemetry from CrewAI / OpenTelemetry during the assignment runs.
os.environ.setdefault("CREWAI_DISABLE_TELEMETRY", "true")
os.environ.setdefault("OTEL_SDK_DISABLED", "true")

from crewai import LLM  # noqa: E402 - after the telemetry switches

ROOT = Path(__file__).resolve().parent
ENV_FILES = [ROOT / ".env", ROOT.parent / "part-c-chat" / ".env"]
GEMINI_OPENAI_BASE_URL = "https://generativelanguage.googleapis.com/v1beta/openai/"

# Hard limits for one model call (separate from the 3-attempt Critic loop).
LLM_TIMEOUT_SECONDS = float(os.environ.get("SHOPIL_LLM_TIMEOUT", "120"))
LLM_MAX_TOKENS = int(os.environ.get("SHOPIL_LLM_MAX_TOKENS", "4000"))


def load_env() -> Path | None:
    """Load the first .env that exists; real environment variables always win."""
    for path in ENV_FILES:
        if path.exists():
            load_dotenv(path, override=False)
            return path
    return None


def model_settings() -> dict[str, Any]:
    """Which provider/model is configured - without exposing the key."""
    env_file = load_env()
    openai_key = os.getenv("OPENAI_API_KEY", "").strip()
    gemini_key = os.getenv("GEMINI_API_KEY", "").strip()
    if openai_key:
        return {"provider": "openai", "model": os.getenv("OPENAI_MODEL", "gpt-4o-mini").strip(),
                "base_url": None, "env_file": str(env_file.relative_to(ROOT.parent)) if env_file else None}
    if gemini_key:
        return {"provider": "gemini (OpenAI-compatible endpoint)",
                "model": os.getenv("GEMINI_MODEL", "gemini-3.8-flash").strip(),
                "base_url": GEMINI_OPENAI_BASE_URL,
                "env_file": str(env_file.relative_to(ROOT.parent)) if env_file else None}
    raise RuntimeError(
        "חסר מפתח למודל. הגדירו OPENAI_API_KEY או GEMINI_API_KEY ב-assignment2/.env "
        "(ראו .env.example), או השאירו את part-c-chat/.env של מטלה 1."
    )


def build_llm(temperature: float = 0.0) -> LLM:
    """A crewai.LLM over the OpenAI-compatible API, exactly like assignment 1."""
    settings = model_settings()
    if settings["base_url"]:
        api_key = os.environ["GEMINI_API_KEY"].strip()
    else:
        api_key = os.environ["OPENAI_API_KEY"].strip()
    return LLM(
        model="openai/" + settings["model"],
        api_key=api_key,
        base_url=settings["base_url"],
        temperature=temperature,
        timeout=LLM_TIMEOUT_SECONDS,
        max_tokens=LLM_MAX_TOKENS,
    )
