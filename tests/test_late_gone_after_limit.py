"""CANCELLED, CANCELLED_STP, NO_SUCH_ORDER and CANNOT_MODIFY_NO_SUCH_ORDER clear a
quote or stop at any time, also after the cancel retry limit, also as an {"err"} envelope.

Run from the repo root:  PYTHONPATH=src:tests python tests/test_late_gone_after_limit.py
"""
import asyncio
from decimal import Decimal

from fake_exchange import SYM, bbo, quiet, reply, run_all, set_position, settle, wire
from test_orphan_fix import make_strategy
from qfex2.models import Side

BOOK = bbo(4000, 4000.5)
GONE = ("CANCELLED", "CANCELLED_STP", "NO_SUCH_ORDER", "CANNOT_MODIFY_NO_SUCH_ORDER")


def make(pos):
    s, c = make_strategy()
    quiet(s)
    object.__setattr__(c.cfg, "order_update_timeout_s", 0.01)
    object.__setattr__(c.cfg, "stop_cancel_verify_delay_s", 3600)
    set_position(c, pos)

    def answer(m):
        if m["type"] == "add_order":
            return [reply(m, "ACK", order_id="new-%d" % len(c.sent))]
        return None                                         # every cancel times out
    wire(c, answer)
    del c._send_cancel_and_wait                             # the real cancel path
    return s, c


def late(order_id, status, how, typ):
    if how == "err":
        kind = "cancel_stop_order" if typ != "ALO" else "cancel_order"
        key = "stop_order_id" if typ != "ALO" else "order_id"
        return ("err", {"error_code": status, "incoming_message": {"type": kind, "params": {key: order_id}}})
    return {"order_id": order_id, "client_order_id": "", "symbol": SYM, "status": status, "type": typ,
            "quantity": 0.01, "quantity_remaining": 0.01, "trade_id": None}


async def deliver(c, r):
    if isinstance(r, tuple):
        await c._handle_trade_error(r[1])
    else:
        await c._handle_order_response(r)


async def test_quote_cleared_after_limit_then_new_quotes():
    for status in GONE:
        for how in ("order_response", "err"):
            if how == "err" and status.startswith("CANCELLED"):
                continue
            s, c = make("0")
            s.bid_order_id, s.bid_price = "B1", Decimal("3999")
            for _ in range(c.cfg.max_stop_cancel_failures):
                await s._cancel_side(Side.BUY)
            assert s.bid_order_id == "B1"                  # limit reached, still tracked
            await deliver(c, late("B1", status, how, "ALO"))
            assert s.bid_order_id is None and "B1" not in s._quote_cancel_failures, (status, how)
            await s._tick(BOOK); await settle()
            assert any(m["type"] == "add_order" and m["params"]["side"] == "BUY" for m in c.sent), (status, how)


async def test_stop_cleared_after_limit_next_tick_places_stop_loss():
    for pos in ("0.01", "-0.01"):
        for status in GONE:
            for how in ("order_response", "err"):
                if how == "err" and status.startswith("CANCELLED"):
                    continue
                s, c = make(pos)
                await s._tick(BOOK); await settle()           # both legs placed
                sl = s.stop_loss_order_id
                assert sl is not None
                for _ in range(c.cfg.max_stop_cancel_failures):
                    await s._cancel_stop_orders_if_any()
                assert s.stop_loss_order_id == sl
                await deliver(c, late(sl, status, how, "STOP_LOSS"))
                assert s.stop_loss_order_id is None and sl not in s._stop_cancel_failures, (pos, status, how)
                n = len(c.sent)
                await s._tick(BOOK); await settle()
                assert any(m["type"] == "add_order" and m["params"]["order_type"] == "STOP_LOSS"
                           for m in c.sent[n:]), (pos, status, how)
                for t in [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]:
                    t.cancel()


if __name__ == "__main__":
    run_all(globals())
