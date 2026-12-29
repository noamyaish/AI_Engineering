from collections.abc import Callable

from mcp.server.fastmcp import FastMCP

from .contracts import Balance, BalanceResult, Catalog, Product, ToolError


def mock_balance() -> Balance:
    return Balance(posted_agorot=100_000, reserved_agorot=15_000, available_agorot=85_000)


def create_server(read_balance: Callable[[], Balance] = mock_balance) -> FastMCP:
    server = FastMCP("Bit Demo")

    @server.tool()
    def get_balance() -> BalanceResult:
        """Read the fixed demo wallet in agorot. No customer selection."""
        try:
            balance = read_balance()
        except (TimeoutError, ConnectionError):
            return BalanceResult(status="ERROR", next_action="RETRY", error=ToolError())
        return BalanceResult(status="SUCCESS", next_action="NONE", data=balance)

    @server.resource("bit://catalog/products", mime_type="application/json")
    def products() -> str:
        """Read-only synthetic product catalog."""
        return Catalog(products=(
            Product(product_id="DEMO-01", name_he="העברה דיגיטלית"),
            Product(product_id="DEMO-02", name_he="פיקדון לדוגמה"),
        )).model_dump_json()

    return server


if __name__ == "__main__":
    create_server().run(transport="stdio")
