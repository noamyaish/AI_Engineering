"""Helpers shared by the financial tests."""

import threading

import pytest

from database.connection import connect


def balance(conn, customer):
    row = conn.execute("SELECT * FROM wallet_balances WHERE customer_id = %s", (customer,)).fetchone()
    return row["posted_balance_agorot"], row["held_agorot"], row["available_balance_agorot"]


@pytest.fixture(autouse=True)
def books_stay_balanced(conn):
    """After every test: wallets match the ledger and all accounts together sum to zero."""
    yield
    assert conn.execute("SELECT sum(posted_balance_agorot) AS s FROM accounts").fetchone()["s"] == 0
    assert conn.execute(
        """SELECT account_id FROM accounts a LEFT JOIN ledger_entries e USING (account_id) GROUP BY account_id
           HAVING a.posted_balance_agorot <> coalesce(sum(e.amount_agorot), 0)""").fetchall() == []


def in_parallel(*actions):
    """Run each action on its own connection at the same moment. Return results or errors."""
    results, start = [None] * len(actions), threading.Barrier(len(actions))

    def run(index, action):
        with connect(autocommit=True) as own:
            start.wait()
            try:
                results[index] = action(own)
            except Exception as error:
                results[index] = error

    threads = [threading.Thread(target=run, args=item) for item in enumerate(actions)]
    [t.start() for t in threads]
    [t.join(30) for t in threads]
    assert None not in results, "a thread did not finish"
    return results
