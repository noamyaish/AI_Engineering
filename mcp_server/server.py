import argparse
import os

from dotenv import dotenv_values
from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.exceptions import ToolError as MCPToolError
from psycopg import Error as DatabaseError
from pydantic import ValidationError

from auth.session import Session, Unauthenticated
from database.connection import ENV_FILE
from financial_core.errors import NotAuthorized
from .contracts import Balance, BalanceResult, Catalog, Product, ToolError
from .wallet import read_wallet


def mock_balance() -> Balance:
    return Balance(posted_agorot=100_000, reserved_agorot=15_000, available_agorot=85_000)


class WalletServer(FastMCP):
    async def call_tool(self, name, arguments):
        # The SDK can ignore unknown arguments on a parameterless tool.
        if name == "get_balance" and arguments:
            raise MCPToolError("get_balance accepts no arguments")
        return await super().call_tool(name, arguments)


def create_server(*, session: Session | None = None, demo: bool = False) -> FastMCP:
    server = WalletServer("Bit Demo" if demo else "Bit Wallet")

    @server.tool()
    def get_balance() -> BalanceResult:
        """Read the current wallet in agorot. No customer selection."""
        if demo:
            return BalanceResult(status="SUCCESS", next_action="NONE", data=mock_balance())
        try:
            if session is None:
                raise Unauthenticated
            balance = read_wallet(session)
        except Unauthenticated:
            error = ToolError(code="UNAUTHENTICATED", message_he="יש להתחבר מחדש.", retryable=False)
            return BalanceResult(source="WALLET", status="ERROR", next_action="SIGN_IN", error=error)
        except NotAuthorized:
            error = ToolError(code="NOT_AUTHORIZED", message_he="אין הרשאה לצפות בארנק.", retryable=False)
            return BalanceResult(source="WALLET", status="ERROR", next_action="STOP", error=error)
        except (OSError, DatabaseError, RuntimeError, ValidationError):
            return BalanceResult(source="WALLET", status="ERROR", next_action="RETRY", error=ToolError())
        return BalanceResult(source="WALLET", status="SUCCESS", next_action="NONE", data=balance)

    @server.resource("bit://catalog/products", mime_type="application/json")
    def products() -> str:
        """Read-only synthetic product catalog."""
        return Catalog(products=(
            Product(product_id="DEMO-01", name_he="העברה דיגיטלית"),
            Product(product_id="DEMO-02", name_he="פיקדון לדוגמה"),
        )).model_dump_json()

    return server


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--demo", action="store_true", help="Use only synthetic data")
    demo = parser.parse_args().demo
    session = None
    if not demo:
        key = dotenv_values(ENV_FILE, interpolate=False).get("BIT_SESSION_KEY")
        session = Session(os.environ.pop("BIT_SESSION_TOKEN", ""), key or "")
    create_server(session=session, demo=demo).run(transport="stdio")
