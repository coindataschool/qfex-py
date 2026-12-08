"""An answer to get_user_leverage confirms only the query it belongs to. The answer
carries no request id (observed live: only the list of symbols), so answers are matched
to queries in send order: after a query ran into its timeout, its late answer is
consumed and only the answer after it confirms. Test: the first query times out, then
its old answer (15x) and the new one (40x) arrive — the decision uses 40x only.
Unreadable answers still count as an answer (nothing reported, unknown, never 0).

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_leverage_answer_order.py
"""
import asyncio
import dataclasses
from decimal import Decimal

from qfex2.cli_helpers import run_leverage_gate
from fake_exchange import SYM, MemoryWS, quiet, run_all, run_memory_session
from test_orphan_fix import make_strategy

BALANCE = {"deposit": 1000, "realised_pnl": 0, "order_margin": 0, "position_margin": 0,
           "unrealised_pnl": 0, "net_funding": 0, "available_balance": 1000, "fees": 0}


def lev(value):
    return {"user_leverage_response": [{"id": "00000000-0000-4000-8000-000000000001", "symbol": SYM,
                                        "initial_margin": 0.025, "maintenance_margin": 0.0125, "leverage": value}]}


class Exchange:
    """Holds back the answer to the first get_user_leverage; the second query is
    answered by the held (old) answer first, then by its own. `old`/`new` are frames."""

    def __init__(self, old, new, later=None):
        self.old, self.new, self.later, self.queries = old, new, later, 0

    def __call__(self, msg):
        t, p = msg.get("type"), msg.get("params", {})
        if t == "subscribe":
            return [{"subscribed": ch} for ch in p["channels"]] + [{"balance_response": dict(BALANCE)}]
        if t == "get_user_leverage":
            self.queries += 1
            if self.queries == 1:
                return []                                   # no answer in time
            if self.queries == 2:
                return [self.old, self.new]                 # the late answer, then the new one
            return [self.later or self.new]
        if t == "set_user_leverage":
            return [{"ack": {"incoming_message": msg}}]
        return []


async def start(exchange):
    s, c = make_strategy()
    quiet(s)
    c.cfg = dataclasses.replace(c.cfg, order_update_timeout_s=0.1)
    c.positions.clear()
    getattr(c, "_position_unknown", set()).update(c.cfg.symbol_list)
    c._position_seen.clear()
    c._trade_ready.clear()
    c._balance_known = False
    ws = MemoryWS(exchange)
    task = run_memory_session(c, ws)
    await asyncio.wait_for(c._trade_ready.wait(), 2)
    return s, c, ws, task


async def stop(ws, task):
    ws.close()
    await asyncio.wait_for(task, 2)


async def test_old_answer_after_a_timeout_never_confirms_the_new_query():
    s, c, ws, task = await start(Exchange(lev("15"), lev("40")))
    try:
        await c.get_user_leverage()
        raise AssertionError("first query answered")
    except asyncio.TimeoutError:
        pass
    got = await c.get_user_leverage()
    assert got == {SYM: Decimal(40)}, got                   # the new answer, not the old 15x
    await stop(ws, task)


async def test_gate_trades_only_after_the_new_answer():
    # wanted 15: the old answer says 15, the new one 40 -> no trading
    s, c, ws, task = await start(Exchange(lev("15"), lev("40")))
    assert await run_leverage_gate(c, SYM, 15, s.trading_enabled, connect_timeout_s=0.6) is False
    assert not s.trading_enabled.is_set()
    await stop(ws, task)
    # counter-check: the new answer says 15 -> trading
    s, c, ws, task = await start(Exchange(lev("40"), lev("15")))
    assert await run_leverage_gate(c, SYM, 15, s.trading_enabled, connect_timeout_s=0.6) is True
    await stop(ws, task)


async def test_unreadable_or_missing_answer_is_unknown_and_still_consumed():
    for bad in ({"user_leverage_response": None}, {"user_leverage_response": "x"}, lev(None), lev("NaN"),
                {"user_leverage_response": [{"symbol": SYM}]}):
        s, c, ws, task = await start(Exchange(bad, bad, later=lev("40")))
        try:
            await c.get_user_leverage()
        except asyncio.TimeoutError:
            pass
        got = await c.get_user_leverage()                   # the second answer, unreadable or without a value
        assert got.get(SYM) is None, (bad, got)             # unknown, never 0, never the old one
        got = await c.get_user_leverage()                   # the next readable one still matches its query
        assert got == {SYM: Decimal(40)}, (bad, got)
        await stop(ws, task)


if __name__ == "__main__":
    run_all(globals())
