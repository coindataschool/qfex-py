"""The strategy acts only on messages for its own symbol. A BBO, fill, order result
or resolved stop of another symbol (even with a matching order id) changes nothing.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_symbol_checks.py
"""
from decimal import Decimal

from fake_exchange import SYM, bbo, quiet, run_all, set_position, settle
from test_orphan_fix import make_strategy

OTHER = "SILVER-USD"
STATES = ("flat", "long", "short", "order_open", "unknown")


def make(state):
    s, c = make_strategy()
    quiet(s)
    s.trading_enabled.set()
    if state == "unknown":
        c.positions.clear()
    else:
        set_position(c, {"flat": "0", "long": "0.01", "short": "-0.01", "order_open": "0"}[state])
    s.bid_order_id, s.bid_price = "Q1", Decimal("3999")
    s.stop_loss_order_id, s.stop_loss_trigger_price = "S1", Decimal("3900")
    c.calls = []
    async def any_call(*a, **k):
        c.calls.append((a, k)); return {"final_order_response": {"status": "ACK", "order_id": "n"}}
    c.send_gtc_alo = c.send_stop_loss = c.send_take_profit = c.send_market = any_call
    c.cancel_order = c.cancel_stop_order = any_call
    return s, c


def snapshot(s):
    return (s.bid_order_id, s.stop_loss_order_id, s._fill_fence_pos, s._order_error_streak)


async def test_other_symbol_bbo_ignored():
    for state in STATES:
        s, c = make(state)
        before = snapshot(s)
        await s.on_bbo(bbo(10, 10.5, sym=OTHER)); await settle()
        assert c.calls == [] and snapshot(s) == before, (state, c.calls)


async def test_other_symbol_fill_ignored():
    for state in STATES:
        s, c = make(state)
        before = snapshot(s)
        orsp = {"order_id": "Q1", "symbol": OTHER, "side": "BUY", "status": "FILLED",
                "type": "ALO", "price": "10", "quantity": "1", "quantity_remaining": "0"}
        await s.on_fill({"order_response": orsp, "filled_qty_delta": Decimal("1"),
                         "filled_notional_delta": Decimal("10"), "symbol": OTHER,
                         "client_order_id": "c", "order_id": "Q1"})
        assert snapshot(s) == before, (state, snapshot(s))


async def test_other_or_missing_symbol_stop_resolution_ignored():
    for state in STATES:
        for sym in (OTHER, None):
            s, c = make(state)
            await s.on_stop_order_resolved("S1", {"order_id": "S1", "symbol": sym, "status": "FILLED"})
            assert s.stop_loss_order_id == "S1", (state, sym)


async def test_simple_maker_ignores_other_symbol_bbo():
    import simple_maker
    s, c = make("flat")
    m = simple_maker.ExampleMaker(c, SYM, Decimal("0.01"))
    m.trading_enabled.set()
    await m.on_bbo(bbo(10, 10.5, sym=OTHER)); await settle()
    assert c.calls == [] and not m._placed.is_set(), c.calls


if __name__ == "__main__":
    run_all(globals())
