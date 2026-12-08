"""An order's remaining quantity only ever decreases, and a trade_id already seen for
an order never counts again. Duplicate, late or swapped order_responses give the same
fills as the right order.

Run from the repo root:  PYTHONPATH=src:tests python tests/test_fill_dedupe.py
"""
from decimal import Decimal

from fake_exchange import SYM, run_all, set_position, settle
from test_orphan_fix import make_strategy

STATES = ("flat", "long", "short", "order_open", "unknown")


def make(state):
    s, c = make_strategy()
    if state == "unknown":
        c.positions.clear()
    else:
        set_position(c, {"flat": "0", "long": "0.01", "short": "-0.01", "order_open": "0"}[state])
    fills = []
    async def on_fill(f):
        fills.append(f["filled_qty_delta"])
    s.on_fill = on_fill
    return c, fills


def resp(rem, trade_id=None, status=None, oid="O1"):
    return {"order_id": oid, "client_order_id": "c1", "symbol": SYM, "type": "ALO", "side": "BUY",
            "status": status or ("ACK" if trade_id is None else "FILLED" if Decimal(rem) == 0 else "ACK"),
            "quantity": "1", "quantity_remaining": rem, "price": "4000", "trade_id": trade_id}


async def feed(c, msgs):
    for m in msgs:
        await c._handle_order_response(m)
    await settle()


async def test_finding_sequence_counts_once():
    for state in STATES:
        c, fills = make(state)
        await feed(c, [resp("1"), resp("0.5", "T1"), resp("1", "T1"), resp("0.5", "T1")])
        assert fills == [Decimal("0.5")], (state, fills)


async def test_duplicate_and_late_messages():
    for state in STATES:
        c, fills = make(state)
        await feed(c, [resp("1"), resp("0.5", "T1"), resp("0.5", "T1"), resp("1")])   # dup + late ACK
        assert fills == [Decimal("0.5")], (state, fills)
        await feed(c, [resp("0.2", "T2")])
        assert fills == [Decimal("0.5"), Decimal("0.3")], (state, fills)


async def test_swapped_order_same_total():
    for state in STATES:
        c1, right = make(state)
        await feed(c1, [resp("1"), resp("0.8", "T1"), resp("0.5", "T2")])
        c2, swapped = make(state)
        await feed(c2, [resp("1"), resp("0.5", "T2"), resp("0.8", "T1")])
        assert sum(right) == sum(swapped) == Decimal("0.5"), (state, right, swapped)
        await feed(c2, [resp("0.8", "T1"), resp("0.5", "T2")])                       # replays
        assert sum(swapped) == Decimal("0.5"), (state, swapped)


if __name__ == "__main__":
    run_all(globals())
