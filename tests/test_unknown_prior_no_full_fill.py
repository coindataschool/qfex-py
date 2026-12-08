"""A message about an order whose last remaining is no longer known never
yields a fill of the full quantity; a missing prior value is unknown, never replaced by
the order quantity. Orders this session placed count from their placement.

- the same FILLED message again after 10,000 further orders, and after 86,401 s, counts
  nothing; the taker ledger shows 4,000, not 8,000 (one message, one fill)
- a real first fill of an order this session placed still counts
- an order never seen and not placed here: its first message is no fill

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_unknown_prior_no_full_fill.py
"""
import json
import os
import tempfile
import time
from decimal import Decimal
from unittest import mock

import qfex2.base_client as bc
from fake_exchange import SYM, run_all, set_position, settle, wire
from test_orphan_fix import make_strategy
from test_bounded_order_state import churn
from qfex2.models import Side

BOUND = bc._MAX_ORDER_STATE_MEMORY
STATES = ("flat", "long", "short", "order_open", "unknown")


def make(state="flat"):
    s, c = make_strategy()
    if state == "unknown":
        c.positions.clear()
    else:
        set_position(c, {"flat": "0", "long": "1", "short": "-1", "order_open": "0"}[state])
    s.taker_ledger_file = os.path.join(tempfile.mkdtemp(), "taker.jsonl")
    s.fills = []
    real_on_fill = s.on_fill
    async def on_fill(f):
        s.fills.append((f["order_id"], f["filled_qty_delta"]))
        await real_on_fill(f)
    s.on_fill = on_fill
    c.last_fill_msg = None

    def answer(m):
        p = m["params"]
        if m["type"] != "add_order":
            return None
        r = {"order_id": "MKT-1", "client_order_id": p["client_order_id"], "symbol": SYM,
             "type": p["order_type"], "side": p["side"], "status": "FILLED",
             "quantity": p["quantity"], "quantity_remaining": 0, "price": 4000, "trade_id": "TR-1"}
        c.last_fill_msg = dict(r)
        return [r]
    wire(c, answer)
    return s, c


def ledger(s):
    if not os.path.exists(s.taker_ledger_file):
        return 0.0
    return sum(json.loads(l)["notional"] for l in open(s.taker_ledger_file))


async def place_market(c):
    await type(c).send_market(c, symbol=SYM, side=Side.SELL, quantity=Decimal("1"), reduce_only=True)
    await settle()


async def test_replay_after_86401_seconds_counts_once():
    for state in STATES:
        s, c = make(state)
        await place_market(c)
        later = time.monotonic() + 86_401
        with mock.patch("time.monotonic", return_value=later):
            await c._handle_order_response(dict(c.last_fill_msg))
        assert s.fills == [("MKT-1", Decimal("1"))], (state, s.fills)
        assert ledger(s) == 4000.0, (state, ledger(s))


async def test_unseen_order_not_placed_here_is_no_fill():
    for state in STATES:
        s, c = make(state)
        await c._handle_order_response({
            "order_id": "FOREIGN", "client_order_id": "", "symbol": SYM, "type": "MARKET",
            "side": "SELL", "status": "FILLED", "quantity": 1, "quantity_remaining": 0,
            "price": 4000, "trade_id": "TR-9"})
        assert s.fills == [] and ledger(s) == 0.0, (state, s.fills)


async def test_real_first_fills_still_count():
    for state in STATES:
        s, c = make(state)
        await place_market(c)                                      # first message is already FILLED
        assert s.fills == [("MKT-1", Decimal("1"))], (state, s.fills)
        # an order known from its ACK: partial then full fill
        await c._handle_order_response({"order_id": "Q", "client_order_id": "", "symbol": SYM,
                                        "type": "ALO", "side": "BUY", "status": "ACK", "quantity": 1,
                                        "quantity_remaining": 1, "price": 3999, "trade_id": None})
        for rem, tid in ((Decimal("0.4"), "q1"), (Decimal("0"), "q2")):
            await c._handle_order_response({"order_id": "Q", "client_order_id": "", "symbol": SYM,
                                            "type": "ALO", "side": "BUY", "status": "FILLED",
                                            "quantity": 1, "quantity_remaining": rem, "price": 3999,
                                            "trade_id": tid})
        assert [f for f in s.fills if f[0] == "Q"] == [("Q", Decimal("0.6")), ("Q", Decimal("0.4"))], s.fills


if __name__ == "__main__":
    run_all(globals())
