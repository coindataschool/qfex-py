"""Only CANCELLED, CANCELLED_STP, NO_SUCH_ORDER and CANNOT_MODIFY_NO_SUCH_ORDER mean
"the order is gone". Any other cancel outcome keeps the order tracked, and the cancel is
retried a bounded number of times. One test each for quote, stop, reconnect and orphan.

Run from the repo root:  PYTHONPATH=src:tests python tests/test_cancel_outcomes.py
"""
import asyncio
from decimal import Decimal

from qfex2.base_client import QFEXTradeError
from qfex2.models import Side
from fake_exchange import SYM, bbo, quiet, run_all, set_position, settle
from test_orphan_fix import make_client, make_strategy

BOOK = bbo(4000, 4000.5)
NOT_GONE = ("REJECTED", "RATE_LIMITED", "ServerError")
GONE = ("CANCELLED", "CANCELLED_STP", "NO_SUCH_ORDER", "CANNOT_MODIFY_NO_SUCH_ORDER")


def outcome(kind):
    if kind == "ServerError":
        raise QFEXTradeError({"error_code": "ServerError", "message": "unexpected error"})
    return {"final_order_response": {"status": kind}}


def make(pos, kind):
    s, c = make_strategy()
    quiet(s)
    object.__setattr__(c.cfg, "max_stop_cancel_failures", 3)
    object.__setattr__(c.cfg, "stop_cancel_verify_delay_s", 0.01)
    set_position(c, pos)
    c.cancel_calls, c.placed = [], []

    async def cancel_order(order_id, symbol):
        c.cancel_calls.append(order_id); return outcome(kind)

    async def cancel_stop_order(order_id):
        c.cancel_calls.append(order_id); return outcome(c.stop_kind)

    def placer(kind_):
        async def place(symbol, side, quantity, price=None, trigger_price=None, client_order_id=None):
            c.placed.append((kind_, side))
            return {"final_order_response": {"status": "ACK", "order_id": "new"}}
        return place
    c.stop_kind = kind
    c.cancel_order, c.cancel_stop_order = cancel_order, cancel_stop_order
    c.send_gtc_alo = placer("quote")
    c.send_stop_loss = c.send_take_profit = placer("stop")
    return s, c


async def test_quote_cancel_not_gone_keeps_tracking_bounded():
    for kind in NOT_GONE:
        for pos in ("0", "0.01", "-0.01"):              # flat (stale requote) and in position
            s, c = make(pos, kind)
            s.bid_order_id, s.bid_price = "bid-1", Decimal("3000")    # far from desired -> stale
            for _ in range(6):
                await s._tick(BOOK); await settle()
            assert s.bid_order_id == "bid-1", (kind, pos)
            assert ("quote", Side.BUY) not in c.placed, (kind, pos, c.placed)   # no second bid
            assert c.cancel_calls.count("bid-1") == 3, (kind, pos, c.cancel_calls)


async def test_quote_cancel_gone_clears():
    for kind in GONE:
        s, c = make("0", kind)
        s.bid_order_id, s.bid_price = "bid-1", Decimal("3000")
        await s._cancel_side(Side.BUY)
        assert s.bid_order_id is None, kind


async def test_stop_cancel_not_gone_keeps_tracking_bounded():
    for kind in NOT_GONE:
        for pos in ("0", "0.02"):                     # leftover when flat; stale leg on resize
            s, c = make(pos, kind)
            s.stop_loss_order_id, s.take_profit_order_id = "SL-1", "TP-1"
            s._stop_leg_placed_for = {"stop_loss_order_id": (Decimal("0.01"), Decimal("4000")),
                                      "take_profit_order_id": (Decimal("0.01"), Decimal("4000"))}
            for _ in range(6):
                await s._tick(BOOK); await settle()
            await asyncio.sleep(0.05)                 # final verification also fails
            assert s.stop_loss_order_id == "SL-1" and s.take_profit_order_id == "TP-1", (kind, pos)
            assert [p for p in c.placed if p[0] == "stop"] == [], (kind, pos, c.placed)  # no 2nd stop
            assert c.cancel_calls.count("SL-1") == 4, (kind, pos, c.cancel_calls)   # 3 + verification


async def test_stop_verification_confirms_gone():
    s, c = make("0", "REJECTED")
    s.stop_loss_order_id = "SL-1"
    for _ in range(3):
        await s._tick(BOOK); await settle()
    c.stop_kind = "NO_SUCH_ORDER"
    await asyncio.sleep(0.05)
    assert s.stop_loss_order_id is None


async def test_reconnect_not_gone_keeps_tracking():
    for kind in NOT_GONE:
        for pos in ("0.01", "-0.01"):
            s, c = make(pos, kind)
            s.stop_loss_order_id, s.take_profit_order_id = "SL-1", "TP-1"
            s._stop_leg_placed_for = {"stop_loss_order_id": (Decimal(pos.lstrip("-")), Decimal("4000")),
                                      "take_profit_order_id": (Decimal(pos.lstrip("-")), Decimal("4000"))}
            await s.on_trade_reconnected()
            assert s.stop_loss_order_id == "SL-1" and s.take_profit_order_id == "TP-1", (kind, pos)
            await s._tick(BOOK); await settle()
            assert [p for p in c.placed if p[0] == "stop"] == [], (kind, pos, c.placed)


async def test_orphan_cancel_retried_until_gone():
    for kind in NOT_GONE:
        c = make_client()
        calls = []
        seq = [kind, kind, "CANCELLED"]
        async def cancel(order_id, symbol):
            calls.append(order_id); return outcome(seq[len(calls) - 1])
        c._send_cancel_and_wait = cancel
        await c._cancel_orphan("oid-9", SYM)
        assert calls == ["oid-9"] * 3, (kind, calls)


async def test_orphan_cancel_bounded():
    c = make_client()
    calls = []
    async def cancel(order_id, symbol):
        calls.append(order_id); return outcome("REJECTED")
    c._send_cancel_and_wait = cancel
    await c._cancel_orphan("oid-9", SYM)
    assert calls == ["oid-9"] * 3, calls


if __name__ == "__main__":
    run_all(globals())
