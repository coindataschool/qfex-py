"""A missing or non-finite value from QFEX never becomes 0. An incomplete
position_response keeps the last state and makes the position UNKNOWN: no protective
order is cancelled and no quote is placed until a complete one arrives. Same for
balances, order_response quantities, the taker ledger and the account check display.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_incomplete_exchange_data.py
"""
import json
import os
import tempfile
from decimal import Decimal

from fake_exchange import SYM, bbo, quiet, run_all, set_position, settle
from test_orphan_fix import make_strategy
import account_check

BOOK = bbo(4000, 4000.5)
BAD = [None, "NaN", "Infinity", "-Infinity", "abc", "", [], {}]


def full(pos="0.01", avg="4000", **kw):
    pr = {"symbol": SYM, "position": pos, "average_price": avg, "margin_alloc": "1",
          "realised_pnl": "0", "unrealised_pnl": "0", "net_funding": "0", "open_orders": "0",
          "open_quantity": "0", "leverage": "5", "initial_margin": "1", "maintenance_margin": "1"}
    pr.update(kw)
    return pr


def make(pos):
    s, c = make_strategy()
    quiet(s)
    c._update_position(full(pos))
    c.calls = []
    async def cancel_order(order_id, symbol):
        c.calls.append(("cancel", order_id)); return {"final_order_response": {"status": "CANCELLED"}}
    async def cancel_stop_order(order_id):
        c.calls.append(("cancel_stop", order_id)); return {"final_order_response": {"status": "CANCELLED"}}
    async def place(symbol, side, quantity, price=None, trigger_price=None, client_order_id=None):
        c.calls.append(("place", side)); return {"final_order_response": {"status": "ACK", "order_id": "n"}}
    c.cancel_order, c.cancel_stop_order = cancel_order, cancel_stop_order
    c.send_gtc_alo = c.send_stop_loss = c.send_take_profit = place
    return s, c


async def test_incomplete_position_is_unknown_and_blocks_actions():
    # flat with a resting quote, long and short with resting stops (a stale leg would be renewed)
    for pos in ("0", "0.01", "-0.01"):
        for field in ("position", "average_price"):
            for bad in BAD:
                if field == "position" and bad is None:
                    continue   # a missing position field skips the message (test_report_fixes)
                s, c = make(pos)
                s.bid_order_id, s.bid_price = "bid-1", Decimal("3000")
                s.stop_loss_order_id, s.take_profit_order_id = "SL-1", "TP-1"
                pr = full("0.02", "4100")                    # would change the position...
                if bad is None:
                    del pr[field]
                else:
                    pr[field] = bad
                c._update_position(pr)                       # ...but is incomplete
                ps = c.get_position(SYM)
                assert ps.position == Decimal(pos) and ps.average_price == Decimal("4000"), (pos, field, bad)
                assert not c.is_position_known(SYM), (pos, field, bad)
                await s._tick(BOOK); await settle()
                assert c.calls == [], (pos, field, bad, c.calls)
                c._update_position(full(pos))                # complete again -> acts
                assert c.is_position_known(SYM)


async def test_never_seen_position_is_unknown():
    s, c = make_strategy()
    quiet(s)
    assert not c.is_position_known(SYM)
    c.calls = []
    async def place(**k):
        c.calls.append(k); return {"final_order_response": {"status": "ACK", "order_id": "n"}}
    c.send_gtc_alo = place
    await s._tick(BOOK); await settle()
    assert c.calls == []


async def test_position_without_symbol_dropped():
    s, c = make("0.01")
    c._update_position({"position": "1", "average_price": "1"})     # no exception
    assert c.get_position(SYM).position == Decimal("0.01")


async def test_optional_position_field_missing_is_not_zero():
    s, c = make("0.01")
    pr = full("0.01")
    del pr["open_orders"]
    pr["leverage"] = "NaN"
    c._update_position(pr)
    ps = c.get_position(SYM)
    assert ps.open_orders is None and ps.leverage is None, (ps.open_orders, ps.leverage)
    assert c.is_position_known(SYM)


async def test_incomplete_balance_keeps_last_and_skips_hook():
    s, c = make("0")
    seen = []
    s.on_balance = lambda br: seen.append(br)
    good = {"deposit": "100", "realised_pnl": "1", "unrealised_pnl": "0", "net_funding": "0",
            "order_margin": "0", "position_margin": "0", "available_balance": "100"}
    c._update_balance(good)
    assert c.balance.deposit == Decimal("100") and c.is_balance_known() and len(seen) == 1
    for field in good:
        for bad in BAD:
            br = dict(good, deposit="50")
            if bad is None:
                del br[field]
            else:
                br[field] = bad
            n = len(seen)
            c._update_balance(br)
            assert c.balance.deposit == Decimal("100"), (field, bad)
            assert not c.is_balance_known(), (field, bad)
            assert len(seen) == n, (field, bad)              # hook not fed an incomplete balance
            c._update_balance(good)


async def test_order_response_missing_remaining_is_no_fill():
    s, c = make("0")
    fills = []
    async def on_fill(f): fills.append(f)
    c.strategy.on_fill = on_fill
    base = {"order_id": "o1", "client_order_id": "c1", "symbol": SYM, "status": "ACK",
            "type": "ALO", "side": "BUY", "quantity": "1", "quantity_remaining": "1", "price": "4000"}
    await c._handle_order_response(base)
    for bad in BAD:
        r = dict(base, status="FILLED", trade_id="t1")
        if bad is None:
            del r["quantity_remaining"]
        else:
            r["quantity_remaining"] = bad
        await c._handle_order_response(r)
    assert fills == [], fills
    # a missing quantity on the very first message is not read as 0 either
    await c._handle_order_response({"order_id": "o2", "client_order_id": "c2", "symbol": SYM,
                                    "status": "FILLED", "trade_id": "t2", "quantity_remaining": "0"})
    assert fills == [], fills
    # unknown price: the fill counts, its notional is unknown (None), never 0
    await c._handle_order_response(dict(base, status="FILLED", trade_id="t3",
                                        quantity_remaining="0.5", price="NaN"))
    assert len(fills) == 1 and fills[0]["filled_notional_delta"] is None, fills


async def test_unreadable_trade_message_dropped():
    s, c = make("0.01")
    for raw in ("not json", "[1,2]", '{"position_response": "x"}', '{"balance_response": 5}',
                '{"order_response": null}'):
        await c._handle_trade_message(raw)           # must not raise
    assert c.get_position(SYM).position == Decimal("0.01")


async def test_taker_ledger_skips_unknown_price():
    s, c = make("0")
    path = os.path.join(tempfile.mkdtemp(), "taker.jsonl")
    s.taker_ledger_file = path
    for px in (None, "NaN", "Infinity", "abc"):
        s._record_taker_fill({"order_response": {"status": "FILLED", "type": "MARKET", "price": px,
                                                 "symbol": SYM}, "filled_qty_delta": Decimal("1")})
    assert not os.path.exists(path) or open(path).read() == ""


def test_account_check_shows_unknown_not_zero():
    out = account_check.summarize([
        {"balance_response": {"deposit": "100", "realised_pnl": None, "unrealised_pnl": "0",
                              "net_funding": "0", "fees": "0", "available_balance": "NaN"}},
        {"position_response": {"symbol": SYM, "average_price": "4000"}},   # no position field
    ])
    assert "unknown" in out.split("OPEN POSITIONS")[0], out
    assert "$0.00" not in out.split("OPEN POSITIONS")[0], out
    assert "OPEN POSITIONS (0)" not in out and SYM in out, out


if __name__ == "__main__":
    run_all(globals())
