"""The hard-stop shutdown after the order-error breaker trips runs in its own
task, never inside the trade receive loop — it waits for answers (cancel, market close)
that only that loop can deliver. Real _trade_session over an in-memory socket.

Three rejections, then the stop-loss cancel and the market close are answered through
the receive loop: no timeout, exactly one market order, the closed position is flat.

Run from the repo root:  PYTHONPATH=src:tests python tests/test_hard_stop_not_in_receive.py
"""
import asyncio
import dataclasses
import time
from decimal import Decimal

from fake_exchange import SYM, MemoryWS, run_all, run_memory_session, settle
from test_orphan_fix import make_strategy
from qfex2.models import Side

TIMEOUT = 2.0


def exchange(pos):
    """Answers like QFEX: placements rejected, cancels confirmed, the market close
    filled and followed by a flat position_response."""
    side_close = "SELL" if pos > 0 else "BUY"
    def respond(msg):
        t, p = msg.get("type"), msg.get("params", {})
        if t == "add_order" and p.get("order_type") == "MARKET":
            return [{"order_response": {"order_id": "M1", "client_order_id": p["client_order_id"],
                                        "symbol": SYM, "status": "FILLED", "type": "MARKET",
                                        "side": side_close, "quantity": p["quantity"],
                                        "quantity_remaining": 0, "price": 4000, "trade_id": "TM1"}},
                    {"position_response": {"symbol": SYM, "position": "0", "average_price": "0",
                                           "open_orders": "0", "leverage": "5"}}]
        if t == "add_order":
            return [{"order_response": {"order_id": "", "client_order_id": p["client_order_id"],
                                        "symbol": SYM, "status": "INVALID_QUANTITY",
                                        "type": p["order_type"], "side": p["side"],
                                        "quantity": p["quantity"], "quantity_remaining": p["quantity"]}}]
        if t == "cancel_stop_order":
            return [{"order_response": {"order_id": p["stop_order_id"], "symbol": SYM,
                                        "status": "CANCELLED", "type": "STOP_LOSS",
                                        "quantity": float(abs(pos)), "quantity_remaining": float(abs(pos))}}]
        if t == "cancel_order":
            return [{"order_response": {"order_id": p["order_id"], "symbol": SYM,
                                        "status": "CANCELLED", "type": "ALO",
                                        "quantity": 0.01, "quantity_remaining": 0.01}}]
        return []
    return respond


async def test_breaker_shutdown_completes_through_receive_loop():
    for pos in (Decimal("0.01"), Decimal("-0.01")):
        s, c = make_strategy()
        del c.send_market                                    # the real market close
        del c._send_cancel_and_wait
        c.cfg = dataclasses.replace(c.cfg, order_update_timeout_s=TIMEOUT)
        s.cfg = dataclasses.replace(s.cfg, breaker_hard_stop=True)
        s.on_trade_reconnected = _noop
        ws = MemoryWS(exchange(pos))
        session = run_memory_session(c, ws)
        await asyncio.wait_for(c._trade_ready.wait(), 2)
        ws.push({"position_response": {"symbol": SYM, "position": str(pos), "average_price": "4000",
                                       "open_orders": "0", "leverage": "5"}})
        await settle()
        s.stop_loss_order_id, s.stop_loss_trigger_price = "S1", Decimal("3900")
        t0 = time.monotonic()
        rejects = [asyncio.create_task(c.send_stop_loss(SYM, Side.SELL, Decimal("0.01"), Decimal("3900")))
                   for _ in range(3)]
        await asyncio.gather(*rejects, return_exceptions=True)
        await asyncio.wait_for(c._stop.wait(), TIMEOUT)      # hard stop reached, no timeout on the way
        elapsed = time.monotonic() - t0
        markets = [m for m in ws.sent if m.get("type") == "add_order"
                   and m["params"]["order_type"] == "MARKET"]
        ws.close()
        await asyncio.wait_for(session, 2)
        assert elapsed < TIMEOUT, (pos, elapsed)
        assert len(markets) == 1, (pos, markets)
        assert s.stop_loss_order_id is None, pos             # the cancel answer was processed
        assert c.get_position(SYM).position == 0, pos        # the closed position is flat


async def _noop():
    return None


if __name__ == "__main__":
    run_all(globals())
