"""An {"err": ...} envelope with RateLimited never puts the trade receive loop to
sleep. Before, each one held receiving for 0.25 to 0.75 s, so fills, position reports
and stop answers behind it came late (three in a row: about 1.7 s). Whoever was rate
limited retries in its own task (the next tick), never in the receive loop. Invented data.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_rate_limited_never_blocks_receive.py
"""
import asyncio
import time
from decimal import Decimal

from memory_session import BALANCE, SYM, Exchange, end, fresh, pos_msg, session
from fake_exchange import run_all


async def test_position_behind_three_rate_limited_envelopes_arrives_at_once():
    s, c = fresh()
    ws, task = await session(c, Exchange([{"balance_response": dict(BALANCE)}, pos_msg("0")]))
    t0 = time.monotonic()
    for i in range(3):
        ws.push({"err": {"error_code": "RateLimited", "message": "slow down",
                         "incoming_message": {"type": "cancel_order", "params": {"order_id": "x%d" % i, "symbol": SYM}}}})
    ws.push(pos_msg("0.01"))
    while c.get_position(SYM).position != Decimal("0.01") and time.monotonic() - t0 < 3:
        await asyncio.sleep(0.005)
    dt = time.monotonic() - t0
    assert dt < 0.1, dt
    await end(ws, task)


if __name__ == "__main__":
    run_all(globals())
