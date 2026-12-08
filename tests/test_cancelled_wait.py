"""A placement whose wait is cancelled (task cancelled, e.g. on shutdown) is treated
like a timeout: its late ACK is recognized as late, a resting ALO from it is cancelled as
an orphan, and a late stop ACK goes to the strategy's take-over check.

Run from the repo root:  PYTHONPATH=src:tests python tests/test_cancelled_wait.py
"""
import asyncio
from decimal import Decimal

from fake_exchange import SYM, run_all, set_position, settle
from test_orphan_fix import make_strategy
from qfex2.models import Side

STATES = ("flat", "long", "short", "order_open", "unknown")


def make(state):
    s, c = make_strategy()
    if state == "unknown":
        c.positions.clear()
    else:
        set_position(c, {"flat": "0", "long": "0.01", "short": "-0.01", "order_open": "0"}[state])
    if state == "order_open":
        s.bid_order_id = "B1"
    c.sent, c.orphans = [], []
    async def enqueue(msg):
        c.sent.append(msg)
    c._enqueue_trade = enqueue
    c._schedule_orphan_cancel = lambda order_id, symbol, client_oid, order_type="ALO": c.orphans.append(
        (order_id, order_type in ("STOP_LOSS", "TAKE_PROFIT")))
    return s, c


async def place_and_cancel(c, send):
    task = asyncio.create_task(send())
    await settle()
    coid = c.sent[-1]["params"]["client_order_id"]
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    return coid


async def test_cancelled_alo_wait_late_ack_is_orphan_cancelled():
    for state in STATES:
        s, c = make(state)
        coid = await place_and_cancel(c, lambda: c.send_gtc_alo(SYM, Side.BUY, Decimal("0.01"), Decimal("3999")))
        await c._handle_order_response({"order_id": "LATE", "client_order_id": coid, "symbol": SYM,
                                        "status": "ACK", "type": "ALO", "quantity": "0.01",
                                        "quantity_remaining": "0.01", "price": "3999"})
        await settle()
        assert c.orphans == [("LATE", False)], (state, c.orphans)
        assert not c.is_order_outstanding(coid), state


async def test_cancelled_stop_wait_late_ack_goes_to_takeover_or_cancel():
    for state in STATES:
        s, c = make(state)
        coid = await place_and_cancel(c, lambda: c.send_stop_loss(SYM, Side.SELL, Decimal("0.01"), Decimal("3900")))
        await c._handle_order_response({"order_id": "LATE-S", "client_order_id": coid, "symbol": SYM,
                                        "status": "ACK", "type": "STOP_LOSS", "quantity": "0.01",
                                        "quantity_remaining": "0.01"})
        await settle()
        # not the strategy's own attempt -> not taken over -> cancelled as a stop orphan
        assert c.orphans == [("LATE-S", True)], (state, c.orphans)


if __name__ == "__main__":
    run_all(globals())
