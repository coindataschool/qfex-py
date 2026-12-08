"""When a message cannot be enqueued (client stopping, queue full) every entry made
for it is removed again: placement (future, terminal statuses, outstanding set), cancel,
stop cancel and leverage. A retry of the same cancel is then possible.

Run from the repo root:  PYTHONPATH=src:tests python tests/test_enqueue_failure_cleanup.py
"""
import asyncio
from decimal import Decimal

from fake_exchange import SYM, run_all, set_position
from test_orphan_fix import make_strategy
from qfex2.models import Side


def make(state, failure):
    s, c = make_strategy()
    del c._send_cancel_and_wait          # the real cancel path, not the fixture fake
    if state == "unknown":
        c.positions.clear()
    else:
        set_position(c, {"flat": "0", "long": "0.01", "short": "-0.01", "order_open": "0"}[state])
    if failure == "stopping":
        c._stop.set()
    else:
        while not c._trade_out_q.full():
            c._trade_out_q.put_nowait({"filler": 1})
    return c


def tables(c):
    return (dict(c._client_oid_to_fut), dict(c._client_oid_terminal_statuses._data),
            dict(c._outstanding_client_oids._data), dict(c._cancel_oid_to_fut), c._leverage_fut)


async def expect_fail(coro):
    try:
        await coro
    except RuntimeError:
        return
    raise AssertionError("enqueue failure not raised")


async def test_every_kind_cleans_up():
    for state in ("flat", "long", "short", "order_open", "unknown"):
        for failure in ("stopping", "queue_full"):
            c = make(state, failure)
            if failure == "queue_full" and c._trade_out_q.maxsize <= 0:
                continue          # unbounded queue: cannot be full
            before = tables(c)
            await expect_fail(type(c).send_gtc_alo(c, SYM, Side.BUY, Decimal("0.01"), Decimal("4000")))
            await expect_fail(type(c).send_stop_loss(c, SYM, Side.SELL, Decimal("0.01"), Decimal("3900")))
            await expect_fail(type(c).cancel_order(c, "O1", SYM))
            await expect_fail(type(c).cancel_order(c, "O1", SYM))            # retry possible, not "in flight"
            await expect_fail(type(c).cancel_stop_order(c, "S1"))
            await expect_fail(type(c).cancel_stop_order(c, "S1"))
            await expect_fail(type(c).set_user_leverage(c, SYM, 5))
            assert tables(c) == before, (state, failure, tables(c))


if __name__ == "__main__":
    run_all(globals())
