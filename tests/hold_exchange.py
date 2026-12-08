"""Exchange in memory for tests that need an answer to stay out: every order goes
through the client's real _enqueue_trade path and is answered at once, except the
kinds in .hold, which wait for release(). .resting holds the stop orders the
exchange has acknowledged and not cancelled. Invented ids and prices.
"""
import asyncio
import dataclasses
import logging
import time
from decimal import Decimal

from fake_exchange import SYM, quiet, reply, set_position, settle
from test_orphan_fix import make_strategy


class Ex:
    def __init__(self, c):
        self.c, self.sent, self.msgs, self.hold, self.held, self.n = c, [], [], set(), [], 0
        self.market_status = "FILLED"
        self.resting = set()
        c._enqueue_trade = self.enqueue

    @staticmethod
    def kind(m):
        p = m.get("params", {})
        if m["type"] == "add_order":
            return p["order_type"] + ("_EXIT" if p["order_type"] == "ALO" and p.get("reduce_only") else "")
        return m["type"]

    def answer(self, m):
        p, t = m.get("params", {}), m["type"]
        if t == "add_order":
            self.n += 1
            if p["order_type"] == "MARKET":
                return [reply(m, self.market_status, order_id="MK%d" % self.n, quantity_remaining=0,
                              price="3990", trade_id="T%d" % self.n)]
            oid = "%s%d" % (p["order_type"][:2], self.n)
            if p["order_type"] in ("STOP_LOSS", "TAKE_PROFIT"):
                self.resting.add(oid)
            return [reply(m, "ACK", order_id=oid)]
        if t == "cancel_stop_order":
            self.resting.discard(p["stop_order_id"])
            return [{"order_id": p["stop_order_id"], "symbol": SYM, "status": "CANCELLED", "type": "STOP_LOSS",
                     "quantity": 0.01, "quantity_remaining": 0.01}]
        if t == "cancel_order":
            return [{"order_id": p["order_id"], "symbol": SYM, "status": "CANCELLED", "type": "ALO",
                     "quantity": 0.01, "quantity_remaining": 0.01}]
        return []

    async def enqueue(self, m):
        if self.c._stop.is_set():
            raise RuntimeError("client is stopping; cannot send")
        self.sent.append(self.kind(m))
        self.msgs.append(m)
        if self.kind(m) in self.hold:
            self.held.append(m)
            return
        asyncio.get_running_loop().create_task(self.deliver(self.answer(m)))

    async def deliver(self, replies):
        for r in replies:
            await self.c._handle_order_response(r)

    async def release(self):
        held, self.held = self.held, []
        for m in held:
            await self.deliver(self.answer(m))
        await settle()


def make(pos="0.01", maker=False, join=False, timeout=1.0, sl="0.001", tp="0.001"):
    """Strategy and client with the real send_market and cancel path, wired to Ex."""
    s, c = make_strategy()
    quiet(s)
    s.cfg = dataclasses.replace(s.cfg, take_profit_maker=maker, exit_join_best=join,
                                take_profit_spread=Decimal(tp), stop_loss_spread=Decimal(sl))
    c.cfg = dataclasses.replace(c.cfg, order_update_timeout_s=timeout)
    s.trading_enabled.set()
    if pos is not None:
        set_position(c, pos)
    for name in ("send_market", "_send_cancel_and_wait"):
        c.__dict__.pop(name, None)
    return s, c, Ex(c)


async def tick(c, book, n=1, pause=0.02):
    for _ in range(n):
        c._dispatch_bbo(book)
        await asyncio.sleep(pause)


def fresh_mark(c, price):
    c.mark_price_by_symbol[SYM] = Decimal(str(price))
    c._mark_price_at[SYM] = time.monotonic()


class Cap(logging.Handler):
    def __init__(self, level=logging.WARNING):
        super().__init__()
        self.lines, self.min = [], level

    def emit(self, r):
        if r.levelno >= self.min:
            self.lines.append("%s %s" % (r.levelname, r.getMessage()))
