"""An empty balance (balance_response null, not an object, or without the needed
fields) makes the balance unknown and holds back new quotes until a valid one arrives;
it is never read as 0 and never as the last balance. An unreadable trade frame is
dropped on its own, the session goes on.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_empty_balance_unknown.py
"""
import json
from decimal import Decimal

from fake_exchange import bbo, quiet, reply, run_all, set_position, settle, wire
from test_orphan_fix import make_strategy

BOOK = bbo(4000, 4000.5)
FULL = {"deposit": 1000, "realised_pnl": 0, "unrealised_pnl": 0, "net_funding": 0,
        "order_margin": 0, "position_margin": 0, "available_balance": 1000}


def make():
    s, c = make_strategy()
    quiet(s)
    set_position(c, "0")
    s.trading_enabled.set()
    wire(c, lambda m: [reply(m, "ACK", order_id="Q%d" % len(c.sent))] if m["type"] == "add_order" else None)
    return s, c


def orders(c):
    return [m for m in c.sent if m["type"] == "add_order"]


async def feed(c, *frames):
    for f in frames:
        await c._handle_trade_message(f if isinstance(f, str) else json.dumps(f))


async def test_empty_balance_holds_back_quotes_until_a_valid_one():
    empties = [{"balance_response": None}, {"balance_response": []}, {"balance_response": "x"},
               {"balance_response": 0}, {"balance_response": {}},
               {"balance_response": dict(FULL, available_balance=None)},
               {"balance_response": {k: v for k, v in FULL.items() if k != "order_margin"}},
               {"balance_response": dict(FULL, deposit="NaN")}]
    for empty in empties:
        s, c = make()
        await feed(c, {"balance_response": dict(FULL)})       # valid
        assert c.is_balance_known() and c.balance.deposit == Decimal(1000), empty
        await feed(c, empty)                                  # then empty
        assert not c.is_balance_known(), empty
        await s._tick(BOOK); await settle()
        assert orders(c) == [], (empty, orders(c))            # no new quote
        await feed(c, "{not json", {"balance_response": dict(FULL)})   # an unreadable frame alone drops
        assert c.is_balance_known(), empty
        await s._tick(BOOK); await settle()
        assert len(orders(c)) == 2, (empty, orders(c))        # valid again: quoting


if __name__ == "__main__":
    run_all(globals())
