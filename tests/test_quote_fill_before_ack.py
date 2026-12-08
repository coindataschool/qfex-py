"""A fill of a quote that arrives before the placement call has returned (the ACK
and the fill are processed before the strategy resumes) is matched by client_order_id:
the fill fence is armed, and a completely filled quote is not stored as resting.

Run from the repo root:  PYTHONPATH=src:tests python tests/test_quote_fill_before_ack.py
"""
from decimal import Decimal

from fake_exchange import SYM, quiet, run_all, set_position, settle
from test_orphan_fix import make_strategy
from qfex2.models import Side


def make(state, fill_qty):
    s, c = make_strategy()
    quiet(s)
    if state == "unknown":
        c.positions.clear()
    else:
        set_position(c, {"flat": "0", "long": "0.01", "short": "-0.01", "order_open": "0"}[state])
    if state == "order_open":
        s.ask_order_id, s.ask_price = "A1", Decimal("4001")
    sent = []
    async def send_gtc_alo(symbol, side, quantity, price, client_order_id=None):
        sent.append(client_order_id)
        rem = quantity - fill_qty
        orsp = {"order_id": "Q-NEW", "client_order_id": client_order_id, "symbol": SYM,
                "side": side.value, "status": "FILLED" if rem == 0 else "ACK", "type": "ALO",
                "price": str(price), "quantity": str(quantity), "quantity_remaining": str(rem)}
        if fill_qty:
            await s.on_fill({"order_response": orsp, "filled_qty_delta": fill_qty,
                             "filled_notional_delta": fill_qty * price, "symbol": SYM,
                             "client_order_id": client_order_id, "order_id": "Q-NEW"})
        return {"final_order_response": {**orsp, "status": "ACK", "quantity_remaining": str(quantity)}}
    c.send_gtc_alo = send_gtc_alo
    return s, c, sent


async def place(s):
    await s._place_quote(Side.BUY, Decimal("3999"), "bid_order_id", "bid_price")
    await settle()


async def test_partial_fill_before_return_stored_and_fence_armed():
    s, c, sent = make("flat", Decimal("0.004"))
    await place(s)
    assert s.bid_order_id == "Q-NEW"
    assert s._fill_fence_pos == Decimal("0.004"), s._fill_fence_pos


async def test_no_fill_unchanged():
    s, c, sent = make("flat", Decimal("0"))
    await place(s)
    assert s.bid_order_id == "Q-NEW" and s._fill_fence_pos is None


async def test_other_states_place_nothing():
    for state in ("long", "short"):
        s, c, sent = make(state, Decimal("0.01"))
        await place(s)
        assert sent == [] and s.bid_order_id is None, state
    s, c, sent = make("order_open", Decimal("0.01"))     # flat with the ask resting
    await place(s)
    assert s.bid_order_id is None and s.ask_order_id == "A1" and s._fill_fence_pos == Decimal("0.01")


if __name__ == "__main__":
    run_all(globals())
