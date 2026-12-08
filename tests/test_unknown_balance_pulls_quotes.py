"""When the balance becomes unknown (empty or incomplete balance_response), resting
quotes are cancelled at once, as for a pause or the mark gate — before, only new quotes
were held back and the resting ones could still fill. A position keeps its stop-loss.
Invented data.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_unknown_balance_pulls_quotes.py
"""
import asyncio

from memory_session import BALANCE, Exchange, end, fresh, kinds, pos_msg, session
from fake_exchange import bbo, run_all

BOOK = bbo(4000, 4000.5)


async def check(bad_balance):
    s, c = fresh()
    ex = Exchange([{"balance_response": dict(BALANCE)}, pos_msg("0")])
    ws, task = await session(c, ex)
    await s._tick(BOOK)
    await asyncio.sleep(0.05)
    assert s.bid_order_id and s.ask_order_id
    ws.push({"balance_response": bad_balance})
    await asyncio.sleep(0.05)
    assert not c.is_balance_known()
    n = len(ex.seen)
    await s._tick(BOOK)                                  # unchanged price: nothing stale
    await asyncio.sleep(0.05)
    assert sorted(kinds(ex, n)) == ["cancel_order", "cancel_order"], kinds(ex, n)
    assert s.bid_order_id is None and s.ask_order_id is None
    n = len(ex.seen)
    await s._tick(BOOK)
    await asyncio.sleep(0.05)
    assert kinds(ex, n) == [], kinds(ex, n)              # and no new ones
    await end(ws, task)


async def test_empty_balance_cancels_resting_quotes():
    await check(None)


async def test_incomplete_balance_cancels_resting_quotes():
    await check({k: v for k, v in BALANCE.items() if k != "position_margin"})


if __name__ == "__main__":
    run_all(globals())
