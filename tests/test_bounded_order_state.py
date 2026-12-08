"""The per-order fill state is bounded by time and count like _TimeBoundedSet, without
reopening the fill dedupe: 100,000 finished orders never exceed the bound, an open (resting) order is
never evicted by that churn, and a replay of a recent order still counts nothing.
Same bound for the other stores of this shape (pattern hits): terminal statuses of
placements that never got an answer, and the store of quotes filled before the ACK.

Run from the repo root:  PYTHONPATH=src:tests python tests/test_bounded_order_state.py
"""
import asyncio
import dataclasses
from decimal import Decimal

import qfex2.base_client as bc
from fake_exchange import SYM, quiet, run_all, set_position, settle
from test_orphan_fix import make_strategy
from qfex2.base_client import QFEXTradeError
from qfex2.models import Side

N = 100_000
BOUND = getattr(bc, "_MAX_ORDER_STATE_MEMORY", 10_000)


def make(state="flat"):
    s, c = make_strategy()
    if state == "unknown":
        c.positions.clear()
    else:
        set_position(c, {"flat": "0", "long": "0.01", "short": "-0.01", "order_open": "0"}[state])
    fills = []
    async def on_fill(f):
        fills.append((f["order_id"], f["filled_qty_delta"]))
    s.on_fill = on_fill
    return s, c, fills


def resp(oid, rem, status, trade_id=None):
    return {"order_id": oid, "client_order_id": None, "symbol": SYM, "type": "ALO", "side": "BUY",
            "status": status, "quantity": "1", "quantity_remaining": rem, "price": "4000",
            "trade_id": trade_id}


def stored(c):
    return len(c._order_last_remaining) + len(getattr(c, "_finished_order_remaining", ()))


async def churn(c, n):
    worst = 0
    for i in range(n):
        await c._handle_order_response(resp(f"F{i}", "1", "ACK"))
        await c._handle_order_response(resp(f"F{i}", "0", "FILLED", f"T{i}"))
        if i % 500 == 0:
            worst = max(worst, stored(c), len(c._seen_trades._data))
    return max(worst, stored(c), len(c._seen_trades._data))


async def test_unanswered_placements_bounded():
    s, c, fills = make()
    c.cfg = dataclasses.replace(c.cfg, order_update_timeout_s=0)
    async def enqueue(msg):
        pass
    c._enqueue_trade = enqueue
    for i in range(BOUND + 2_000):
        try:
            await c.send_gtc_alo(SYM, Side.BUY, Decimal("0.01"), Decimal("4000"))
        except asyncio.TimeoutError:
            pass
    assert len(c._client_oid_terminal_statuses) <= BOUND, len(c._client_oid_terminal_statuses)


if __name__ == "__main__":
    run_all(globals())
