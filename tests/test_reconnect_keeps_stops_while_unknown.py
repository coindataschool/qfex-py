"""After a reconnect the re-check of the native stops waits until the position of
the new session is known. While it is unknown (no position_response yet, or an
incomplete one) no native stop is cancelled; the tick places and cancels nothing then,
so a cancelled stop would leave the position without any protection. Once a complete
position_response arrives, the stops are re-checked as before and re-placed if gone.
Invented data.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_reconnect_keeps_stops_while_unknown.py
"""
import asyncio

from memory_session import BALANCE, SYM, Exchange, end, fresh, kinds, pos_msg, session
from fake_exchange import bbo, run_all

BOOK = bbo(4000, 4000.5)


async def run(second_session_frames):
    s, c = fresh()
    ws, task = await session(c, Exchange([{"balance_response": dict(BALANCE, position_margin=8)}, pos_msg("0.01")]))
    await s._tick(BOOK)
    await s._wait_work()
    sl, tp = s.stop_loss_order_id, s.take_profit_order_id
    assert sl is not None and tp is not None, (sl, tp)
    await end(ws, task)
    ex = Exchange(second_session_frames)
    ex.n = 100                                              # its order ids differ from the first session's
    ws, task = await session(c, ex)                        # reconnect: the re-check starts
    await asyncio.sleep(0.1)
    for _ in range(3):
        await s._tick(BOOK)
        await asyncio.sleep(0.02)
    assert not c.is_position_known(SYM)
    assert "cancel_stop_order" not in kinds(ex), kinds(ex)  # no stop cancelled while unknown
    assert (s.stop_loss_order_id, s.take_profit_order_id) == (sl, tp)
    ws.push(pos_msg("0.01"))                                # complete position_response: now re-checked
    await asyncio.sleep(0.1)
    for _ in range(3):
        await s._tick(BOOK)
        await asyncio.sleep(0.05)
    cancelled = [m["params"]["stop_order_id"] for m in ex.seen if m.get("type") == "cancel_stop_order"]
    assert sorted(cancelled) == sorted([sl, tp]), cancelled
    placed = [k for k in kinds(ex) if k.startswith("add_order:STOP_LOSS") or k.startswith("add_order:TAKE_PROFIT")]
    assert len(placed) == 2, kinds(ex)                      # both re-placed for the known position
    assert s.stop_loss_order_id not in (None, sl) and s.take_profit_order_id not in (None, tp)
    await end(ws, task)


async def test_no_position_response_after_reconnect():
    await run([{"balance_response": dict(BALANCE, position_margin=8)}])


if __name__ == "__main__":
    run_all(globals())
