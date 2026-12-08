"""Bounded memory: _quote_cancel_failures is cleared at every end of a quote (fill,
confirmed cancel, late gone answer) and bounded to the quotes still tracked:
10,001 quotes with a cancel timeout each, then a fill, leave no entry.

Run from the repo root:  PYTHONPATH=src:tests python tests/test_quote_cancel_failures_cleared.py
"""
import asyncio
from decimal import Decimal

from fake_exchange import SYM, quiet, run_all, set_position, settle
from test_orphan_fix import make_strategy
from qfex2.models import Side

N = 10_001


def make():
    s, c = make_strategy()
    quiet(s)
    set_position(c, "0")
    c.answer = "timeout"
    async def cancel_order(order_id, symbol):
        if c.answer == "timeout":
            raise asyncio.TimeoutError()
        return {"final_order_response": {"status": c.answer}}
    c.cancel_order = cancel_order
    return s, c


def fill(oid, side="BUY"):
    return {"order_id": oid, "client_order_id": None, "symbol": SYM, "filled_qty_delta": Decimal("0.01"),
            "order_response": {"order_id": oid, "symbol": SYM, "side": side, "status": "FILLED",
                               "type": "ALO", "quantity": "0.01", "quantity_remaining": "0",
                               "price": "3999", "trade_id": "t-" + oid}}


async def test_timeouts_then_fill_leave_no_entry():
    s, c = make()
    for i in range(N):
        s.bid_order_id, s.bid_price = "Q%d" % i, Decimal("3999")
        await s._cancel_side(Side.BUY)                       # times out: counted
        await s.on_fill(fill("Q%d" % i))                     # then it fills: the quote ended
        assert len(s._quote_cancel_failures) <= 2, (i, len(s._quote_cancel_failures))
    assert s._quote_cancel_failures == {}, len(s._quote_cancel_failures)


async def test_every_end_of_a_quote_clears_it():
    for end in ("fill", "cancel_confirmed", "late_gone"):
        for side, attr in ((Side.BUY, "bid_order_id"), (Side.SELL, "ask_order_id")):
            s, c = make()
            setattr(s, attr, "Q1")
            await s._cancel_side(side)
            assert s._quote_cancel_failures == {"Q1": 1}
            if end == "fill":
                await s.on_fill(fill("Q1", "BUY" if side == Side.BUY else "SELL"))
            elif end == "cancel_confirmed":
                c.answer = "CANCELLED"
                await s._cancel_side(side)
            else:
                await s.on_order_gone("Q1", {"order_id": "Q1", "symbol": SYM, "status": "NO_SUCH_ORDER"})
            assert getattr(s, attr) is None and s._quote_cancel_failures == {}, (end, side)


if __name__ == "__main__":
    run_all(globals())
