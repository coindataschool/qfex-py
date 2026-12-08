"""Shared helpers for tests that run the client's real _trade_session over MemoryWS
(no network): an in-memory exchange that answers subscribe, add_order and cancels,
and a fresh strategy with an unknown position and balance, as right after connecting.
Keys and data are invented."""
import asyncio
import dataclasses
import logging
from decimal import Decimal

from fake_exchange import SYM, MemoryWS, bbo, quiet, run_memory_session, settle
from test_orphan_fix import make_strategy

BALANCE = {"deposit": 1000, "realised_pnl": 0, "order_margin": 0, "position_margin": 0,
           "unrealised_pnl": 0, "net_funding": 0, "available_balance": 1000, "fees": 0}


def pos_msg(pos, **change):
    """A position_response; a change to None leaves that field out."""
    p = {"symbol": SYM, "position": pos, "average_price": "4000", "open_orders": "0", "leverage": "5"}
    p.update(change)
    return {"position_response": {k: v for k, v in p.items() if v is not None}}


class Exchange:
    """Answers subscribe with `on_subscribe` (a list of frames), add_order with an
    ACK, cancel_order/cancel_stop_order with CANCELLED. Every message sent is in
    .seen; message types in .silent get no answer."""

    def __init__(self, on_subscribe):
        self.on_subscribe, self.seen, self.n = on_subscribe, [], 0
        self.silent = set()

    def __call__(self, msg):
        self.seen.append(msg)
        t, p = msg.get("type"), msg.get("params", {})
        if t in self.silent:
            return []
        if t == "subscribe":
            return [{"subscribed": ch} for ch in p["channels"]] + list(self.on_subscribe)
        if t == "add_order":
            self.n += 1
            return [{"order_response": {"order_id": "%s-%d" % (p["order_type"], self.n),
                     "client_order_id": p["client_order_id"], "symbol": p["symbol"], "status": "ACK",
                     "type": p["order_type"], "side": p["side"], "quantity": p["quantity"],
                     "quantity_remaining": p["quantity"], "price": p.get("price", 0), "trade_id": None}}]
        if t == "cancel_stop_order":
            return [{"order_response": {"order_id": p["stop_order_id"], "symbol": SYM, "status": "CANCELLED",
                     "type": "STOP_LOSS", "quantity": 0.01, "quantity_remaining": 0.01}}]
        if t == "cancel_order":
            return [{"order_response": {"order_id": p["order_id"], "symbol": SYM, "status": "CANCELLED",
                     "type": "ALO", "quantity": 0.01, "quantity_remaining": 0.01}}]
        return []


def fresh(timeout=0.2, maker=False):
    """A strategy ready to trade, but with position and balance unknown and the
    trade session down, as before the first session; real send_market and cancels."""
    s, c = make_strategy()
    quiet(s)
    c.cfg = dataclasses.replace(c.cfg, order_update_timeout_s=timeout)
    s.cfg = dataclasses.replace(s.cfg, take_profit_spread=Decimal("0.001"), stop_loss_spread=Decimal("0.001"),
                                **({"take_profit_maker": True} if maker else {}))   # opt-in, off by default
    s.trading_enabled.set()
    c.positions.clear()
    getattr(c, "_mark_positions_unknown", c._forget_position_snapshots)()   # without the unknown-not-zero change: PR 1's
    c._trade_ready.clear()
    c._balance_known = False
    for name in ("send_market", "_send_cancel_and_wait"):
        c.__dict__.pop(name, None)       # the real methods, not the stand-ins of make_strategy
    return s, c


async def session(c, exchange):
    ws = MemoryWS(exchange)
    task = run_memory_session(c, ws)
    await asyncio.wait_for(c._trade_ready.wait(), 2)
    await asyncio.sleep(0.05)
    return ws, task


async def end(ws, task):
    ws.close()
    await asyncio.wait_for(task, 2)
    await settle()


def kinds(ex, start=0):
    out = []
    for m in ex.seen[start:]:
        t, p = m.get("type"), m.get("params", {})
        out.append("%s:%s:%s" % (t, p.get("order_type"), p.get("side")) if t == "add_order" else t)
    return out


class Capture(logging.Handler):
    def __init__(self, level=logging.WARNING):
        super().__init__()
        self.lines, self.min = [], level

    def emit(self, r):
        if r.levelno >= self.min:
            self.lines.append("%s %s" % (r.levelname, r.getMessage()))
