"""Simulated card company. It never charges a real card."""

import psycopg


class SimulatedGateway:
    """`mode` chooses what to simulate: APPROVE, DECLINE, LOSE_RESPONSE (charged, but no answer) or UNREACHABLE."""

    def __init__(self, conn: psycopg.Connection, mode: str = "APPROVE"):
        self.conn, self.mode = conn, mode

    def charge(self, idempotency_key: str, card_token: str, amount_agorot: int) -> dict:
        """Charge once per key. Repeating a key returns the first result."""
        if self.mode == "UNREACHABLE":
            raise TimeoutError("the gateway did not receive the request")
        self.conn.execute(
            """INSERT INTO simulated_gateway_charges VALUES (%s, %s, %s, %s, %s, business_now())
               ON CONFLICT (idempotency_key) DO NOTHING""",
            (idempotency_key, card_token, amount_agorot,
             "DECLINED" if self.mode == "DECLINE" else "CONFIRMED", f"GW-{idempotency_key}"))
        charge = self.conn.execute(
            "SELECT * FROM simulated_gateway_charges WHERE idempotency_key = %s", (idempotency_key,)).fetchone()
        if (charge["card_token"], charge["amount_agorot"]) != (card_token, amount_agorot):
            raise ValueError("the key was already used for another charge")
        if self.mode == "LOSE_RESPONSE":
            raise TimeoutError("the answer was lost")
        return charge
