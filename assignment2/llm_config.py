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
LLM_HTTP_RETRIES = int(os.environ.get("SHOPIL_LLM_HTTP_RETRIES", "8"))  # transient 429/503 only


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
        return {"provider": "gemini (CrewAI native provider, google-genai; OpenAI-compatible endpoint as fallback)",
                "model": os.getenv("GEMINI_MODEL", "gemini-3.8-flash").strip(),
                "base_url": GEMINI_OPENAI_BASE_URL,
                "env_file": str(env_file.relative_to(ROOT.parent)) if env_file else None}
    raise RuntimeError(
        "חסר מפתח למודל. הגדירו OPENAI_API_KEY או GEMINI_API_KEY ב-assignment2/.env "
        "(ראו .env.example), או השאירו את part-c-chat/.env של מטלה 1."
    )


def build_llm(temperature: float = 0.0, native_gemini: bool = True, model: str | None = None) -> LLM:
    """A crewai.LLM for the configured key.

    OpenAI key -> OpenAI API. Gemini key -> CrewAI's native Gemini provider (google-genai) by default.
    Reason: Gemini thinking models attach a ``thought_signature`` to every function call, and it must be sent
    back on the next turn. The OpenAI-compatible endpoint used in assignment 1 (plain chat, no tools) works,
    but CrewAI's OpenAI path drops the signature, so tool-using agents fail with HTTP 400. The native provider
    keeps the raw parts. ``native_gemini=False`` restores the assignment-1 route (fine without tools).
    """
    settings = model_settings()
    if model:
        settings["model"] = model
    if settings["base_url"] and native_gemini:
        return LLM(
            model="gemini/" + settings["model"],
            api_key=os.environ["GEMINI_API_KEY"].strip(),
            temperature=temperature,
            max_tokens=LLM_MAX_TOKENS,
            client_params={"http_options": {
                "timeout": int(LLM_TIMEOUT_SECONDS * 1000),
                # bounded transport retry for transient overload only (not for bad output)
                "retry_options": {"attempts": LLM_HTTP_RETRIES, "initial_delay": 5.0, "max_delay": 60.0,
                                  "http_status_codes": [429, 503]},
            }},
        )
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
