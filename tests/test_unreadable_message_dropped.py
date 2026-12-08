"""A single trade message of an unexpected shape is dropped on its own with a
WARNING; the trade session goes on (before, an ack or err that was not an object raised
inside the receive loop and ended the session: positions unknown, reconnect,
cancel_on_disconnect). Exchange answers are foreign data. Invented data.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_unreadable_message_dropped.py
"""
import asyncio

from memory_session import BALANCE, SYM, Capture, Exchange, end, fresh, pos_msg, session
from fake_exchange import run_all

FRAMES = ({"ack": None}, {"ack": "ok"}, {"ack": {"incoming_message": None}}, {"err": "text"}, {"err": None},
          {"user_leverage_response": None}, {"order_response": {"status": None}},
          {"order_response": {"order_id": "X1", "client_order_id": "c1", "symbol": SYM, "status": "ACK",
                              "type": "ALO", "side": "BUY", "quantity": None, "quantity_remaining": None,
                              "price": None, "trade_id": None}})


async def test_each_unreadable_message_is_dropped_and_the_session_goes_on():
    for frame in FRAMES:
        s, c = fresh()
        cap = Capture()
        c.log.addHandler(cap)
        ws, task = await session(c, Exchange([{"balance_response": dict(BALANCE, position_margin=8)},
                                              pos_msg("0.01")]))
        assert c.is_position_known(SYM)
        n = len(cap.lines)
        ws.push(frame)
        await asyncio.sleep(0.05)
        assert not task.done(), (frame, task.exception() if task.done() else None)   # the session goes on
        assert c.is_position_known(SYM), frame                                        # nothing was lost
        assert any(l.startswith("WARNING") for l in cap.lines[n:]), (frame, cap.lines[n:])
        ws.push(pos_msg("0.02"))                                                      # the next message is read
        await asyncio.sleep(0.05)
        assert str(c.get_position(SYM).position) == "0.02", frame
        await end(ws, task)


if __name__ == "__main__":
    run_all(globals())
