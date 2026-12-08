"""The client can ask for the leverage in force (get_user_leverage, read-only), and
run_leverage_gate uses the answer: it skips set_user_leverage when the query already
reports the requested leverage, and after the ack it releases trading as soon as a
position_response OR a user_leverage_response reports it for the symbol. A missing
symbol, a non-finite or a different leverage keeps trading off (never read as 0).

The real _trade_session runs over an in-memory socket; message shapes as measured on
2026-12-05 (fresh account: no position_response at all), identifiers invented.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_leverage_query.py
"""
import asyncio
from decimal import Decimal

from qfex2.cli_helpers import run_leverage_gate
from fake_exchange import SYM, MemoryWS, bbo, quiet, run_all, run_memory_session
from test_orphan_fix import make_strategy

WANT = 15
BOOK = bbo(4000, 4000.5)
BALANCE = {"deposit": 1000, "realised_pnl": 0, "order_margin": 0, "position_margin": 0,
           "unrealised_pnl": 0, "net_funding": 0, "available_balance": 1000, "fees": 0}
MISSING = object()


def lev(value, sym=SYM):
    item = {"id": "00000000-0000-4000-8000-000000000001", "symbol": sym,
            "initial_margin": 0.025, "maintenance_margin": 0.0125, "leverage": value}
    if value is MISSING:
        del item["leverage"]
    return item


class Exchange:
    """A fresh account: confirms each subscription, sends one balance, never a
    position_response. `items` answers get_user_leverage; `after_set` replaces
    them once a set_user_leverage is acked (None: the ack changes nothing)."""

    def __init__(self, items, after_set=None):
        self.items, self.after_set = items, after_set

    def __call__(self, msg):
        t, p = msg.get("type"), msg.get("params", {})
        if t == "subscribe":
            return [{"subscribed": ch} for ch in p["channels"]] + [{"balance_response": dict(BALANCE)}]
        if t == "get_user_leverage":
            return [{"user_leverage_response": self.items}]
        if t == "set_user_leverage":
            if self.after_set is not None:
                self.items = self.after_set
            return [{"ack": {"incoming_message": msg}}]
        if t == "add_order":
            return [{"order_response": {"order_id": "Q-" + p["side"], "client_order_id": p["client_order_id"],
                                        "symbol": p["symbol"], "status": "ACK", "type": p["order_type"],
                                        "side": p["side"], "quantity": p["quantity"],
                                        "quantity_remaining": p["quantity"], "price": p.get("price", 0),
                                        "trade_id": None}}]
        return []


async def start(exchange):
    s, c = make_strategy()
    quiet(s)
    c.positions.clear()
    c._trade_ready.clear()
    c._balance_known = False                     # nothing known before the session says so
    ws = MemoryWS(exchange)
    task = run_memory_session(c, ws)
    await asyncio.wait_for(c._trade_ready.wait(), 2)
    return s, c, ws, task


async def stop(ws, task):
    ws.close()
    await asyncio.wait_for(task, 2)


def types(ws):
    return [m["type"] for m in ws.sent]


async def gate(s, c, timeout=0.3):
    return await run_leverage_gate(c, SYM, WANT, s.trading_enabled, connect_timeout_s=timeout)


async def test_query_message_and_answer():
    items = [lev("40"), lev(None, "A-USD"), lev("abc", "B-USD"), lev("NaN", "C-USD"),
             lev(MISSING, "D-USD"), {"leverage": "7"}, "junk"]
    s, c, ws, task = await start(Exchange(items))
    got = await c.get_user_leverage()
    assert ws.sent[-1] == {"type": "get_user_leverage", "params": {"limit": 1000, "offset": 0}}, ws.sent[-1]
    assert got == {SYM: Decimal(40), "A-USD": None, "B-USD": None, "C-USD": None, "D-USD": None}, got
    await stop(ws, task)


async def test_reported_leverage_releases_without_setting():
    s, c, ws, task = await start(Exchange([lev("3", "OTHER-USD"), lev("15")]))
    assert await gate(s, c) is True and s.trading_enabled.is_set()
    assert "set_user_leverage" not in types(ws), types(ws)
    await stop(ws, task)


async def test_other_leverage_locks_until_the_query_reports_the_requested_one():
    s, c, ws, task = await start(Exchange([lev("40")]))             # the ack changes nothing: stays 40
    assert await gate(s, c) is False and not s.trading_enabled.is_set()
    assert types(ws).count("set_user_leverage") == 1, types(ws)
    await stop(ws, task)

    s, c, ws, task = await start(Exchange([lev("40")], after_set=[lev("15")]))
    assert await gate(s, c) is True and s.trading_enabled.is_set()
    assert ws.sent[4] == {"type": "set_user_leverage", "params": {"symbol": SYM, "leverage": WANT}}, ws.sent[4]
    await stop(ws, task)


async def test_case11_21_missing_or_unreadable_leverage_locks():
    cases = {"missing symbol": [lev("15", "OTHER-USD")], "null": [lev(None)], "abc": [lev("abc")],
             "NaN": [lev("NaN")], "Infinity": [lev("Infinity")], "no field": [lev(MISSING)],
             "empty list": [], "not a list": {"symbol": SYM, "leverage": "15"}}
    for name, items in cases.items():
        s, c, ws, task = await start(Exchange(items))
        assert await gate(s, c, timeout=0.15) is False, name
        assert not s.trading_enabled.is_set(), name
        await stop(ws, task)
    s, c, ws, task = await start(Exchange([lev(None)], after_set=[lev("15")]))   # counter-check
    assert await gate(s, c) is True and s.trading_enabled.is_set()
    await stop(ws, task)


async def test_position_response_after_the_ack_still_releases():
    ex = Exchange([lev("40")])
    s, c, ws, task = await start(ex)
    asyncio.get_running_loop().call_later(0.1, ws.push, {"position_response": {
        "symbol": SYM, "position": "0", "average_price": "0", "open_orders": "0", "leverage": "15"}})
    assert await gate(s, c, timeout=1.5) is True and s.trading_enabled.is_set()
    await stop(ws, task)


if __name__ == "__main__":
    run_all(globals())
