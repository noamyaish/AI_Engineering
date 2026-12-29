"""Local test identity selector. Never expose this as an MCP tool."""

import argparse
import asyncio
import sys
import time
from uuid import uuid4

import jwt
from dotenv import dotenv_values
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from psycopg import Error as DatabaseError

from database.connection import ENV_FILE, connect
from mcp_server.contracts import BalanceResult
from .session import ALGORITHM, AUDIENCE, ISSUER, MIN_KEY_BYTES, Unauthenticated

LIFETIME_SECONDS = 300


def login(user_id: str) -> str:
    """Issue a token only for a locally enabled, active demonstration user."""
    settings = dotenv_values(ENV_FILE, interpolate=False)
    key = settings.get("BIT_SESSION_KEY") or ""
    allowed = (settings.get("BIT_DEMO_USERS") or "").split(",")
    if not user_id or user_id not in {item.strip() for item in allowed}:
        raise Unauthenticated
    if len(key.encode()) < MIN_KEY_BYTES:
        raise Unauthenticated

    with connect(autocommit=True) as conn:
        user = conn.execute(
            """SELECT user_id FROM app_users
               WHERE user_id = %s AND active AND role <> 'SYSTEM'""",
            (user_id,),
        ).fetchone()
    if not user:
        raise Unauthenticated

    now = int(time.time())
    return jwt.encode(
        {"sub": user["user_id"], "iss": ISSUER, "aud": AUDIENCE,
         "iat": now, "exp": now + LIFETIME_SECONDS, "jti": str(uuid4())},
        key,
        algorithm=ALGORITHM,
    )


async def get_balance(token: str) -> BalanceResult:
    params = StdioServerParameters(
        command=sys.executable,
        args=["-m", "mcp_server.server"],
        env={"BIT_SESSION_TOKEN": token},
    )
    async with stdio_client(params) as streams, ClientSession(*streams) as client:
        await client.initialize()
        response = await client.call_tool("get_balance", {})
        if response.isError:
            raise RuntimeError("MCP call failed")
        return BalanceResult.model_validate(response.structuredContent)


def main() -> int:
    parser = argparse.ArgumentParser(description="Local demo login and wallet lookup")
    parser.add_argument("user_id", help="Demo user enabled in BIT_DEMO_USERS")
    args = parser.parse_args()
    try:
        token = login(args.user_id)
    except Unauthenticated:
        print("הכניסה נדחתה. יש לבדוק את הגדרות ההדגמה ואת המשתמש.", file=sys.stderr)
        return 1
    except (DatabaseError, RuntimeError, OSError):
        print("לא ניתן להתחבר למסד הנתונים.", file=sys.stderr)
        return 1

    try:
        result = asyncio.run(get_balance(token))
    except Exception:
        # Transport exceptions may contain subprocess parameters. Never print them.
        print("קריאת השרת נכשלה.", file=sys.stderr)
        return 1
    if result.error:
        print(result.error.message_he, file=sys.stderr)
        return 1
    amount = result.data.available_agorot
    print(f"יתרה זמינה: {amount // 100}.{amount % 100:02d} ₪")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
