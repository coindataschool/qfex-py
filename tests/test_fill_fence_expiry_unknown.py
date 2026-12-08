"""A quote filled, and the position_response for it does not come (lost, without
symbol, or late). When the fill fence runs out, the position is unknown, never flat: no
quotes. A balance with position_margin > 0 counts as proof of an open
position; one with position_margin 0 received after the fill lets the fence end as
before (flat). Invented data.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_fill_fence_expiry_unknown.py
"""
import asyncio

from memory_session import BALANCE, SYM, Exchange, end, fresh, kinds, pos_msg, session
from fake_exchange import bbo, run_all

FENCE = 0.3            # stands for FILL_FENCE_S (2.0 s)
BOOK = bbo(4000, 4000.5)


async def filled_bid(after_fill_frames):
    s, c = fresh()
    s.FILL_FENCE_S = FENCE
    ex = Exchange([{"balance_response": dict(BALANCE)}, pos_msg("0")])
    ws, task = await session(c, ex)
    await s._tick(BOOK)
    await asyncio.sleep(0.05)
    bid = [m for m in ex.seen if m.get("type") == "add_order" and m["params"]["side"] == "BUY"][0]["params"]
    ws.push({"order_response": {"order_id": s.bid_order_id, "client_order_id": bid["client_order_id"], "symbol": SYM,
                                "status": "FILLED", "type": "ALO", "side": "BUY", "quantity": bid["quantity"],
                                "quantity_remaining": 0, "price": bid["price"], "trade_id": "T1"}})
    for f in after_fill_frames:
        ws.push(f)
    await asyncio.sleep(0.05)
    return s, c, ex, ws, task, bid


async def check_unknown(after_fill_frames):
    s, c, ex, ws, task, bid = await filled_bid(after_fill_frames)
    await asyncio.sleep(FENCE + 0.05)                                     # the fence runs out
    n = len(ex.seen)
    for _ in range(3):
        await s._tick(BOOK)
        await asyncio.sleep(0.05)
    assert not any(k.startswith("add_order:ALO") for k in kinds(ex, n)), kinds(ex, n)   # no quotes
    await end(ws, task)


async def test_position_response_missing_margin_shows_a_position():
    await check_unknown([{"balance_response": dict(BALANCE, position_margin=8)}])


async def test_position_response_without_symbol():
    await check_unknown([{"position_response": {"position": "0.01", "average_price": "4000"}},
                                       {"balance_response": dict(BALANCE, position_margin=8)}])


async def test_no_balance_after_the_fill_is_unknown_too():
    await check_unknown([])


async def test_balance_without_position_margin_after_the_fill_ends_the_fence_flat():
    s, c, ex, ws, task, bid = await filled_bid([{"balance_response": dict(BALANCE)}])
    await asyncio.sleep(FENCE + 0.05)
    n = len(ex.seen)
    for _ in range(3):
        await s._tick(BOOK)
        await asyncio.sleep(0.05)
    assert any(k.startswith("add_order:ALO") for k in kinds(ex, n)), kinds(ex, n)       # flat: quotes again
    await end(ws, task)


if __name__ == "__main__":
    run_all(globals())
