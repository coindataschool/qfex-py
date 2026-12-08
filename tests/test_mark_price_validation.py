"""A mark_price/underlier message whose price is missing, not a number, NaN,
infinite, zero or negative is dropped (logged); the last good price stays and the feed
keeps running. Same check for /refdata (pattern hit): an unusable value refuses the
refdata instead of storing it (no network: urlopen is replaced in memory).

Run from the repo root:  PYTHONPATH=src:tests python tests/test_mark_price_validation.py
"""
import io
import json
import urllib.request
from decimal import Decimal

from fake_exchange import SYM, run_all, set_position, settle
from test_orphan_fix import make_strategy

BAD = [None, "abc", "", "NaN", "Infinity", "-Infinity", "0", "-1", [], {}, True]
STATES = ("flat", "long", "short", "order_open", "unknown")


def make(state):
    s, c = make_strategy()
    if state == "unknown":
        c.positions.clear()
    else:
        set_position(c, {"flat": "0", "long": "0.01", "short": "-0.01", "order_open": "0"}[state])
    if state == "order_open":
        s.bid_order_id = "B1"
    return s, c


async def test_bad_mark_and_underlier_prices_dropped():
    for state in STATES:
        for mtype, store in (("mark_price", "mark_price_by_symbol"), ("underlier", "underlier_price_by_symbol")):
            s, c = make(state)
            await c._handle_mds_message(json.dumps({"type": mtype, "symbol": SYM, "price": "4000"}))
            for bad in BAD:
                msg = {"type": mtype, "symbol": SYM}
                if bad is not None:
                    msg["price"] = bad
                await c._handle_mds_message(json.dumps(msg))        # must not raise
                assert getattr(c, store)[SYM] == Decimal("4000"), (state, mtype, bad)
            await c._handle_mds_message(json.dumps({"type": mtype, "symbol": SYM, "price": "4001.5"}))
            assert getattr(c, store)[SYM] == Decimal("4001.5"), (state, mtype)


GOOD_REF = {"symbol": SYM, "tick_size": "0.1", "lot_size": "0.01", "min_price": "1",
            "max_price": "100000", "min_quantity": "0.01", "max_quantity": "100"}


def serve(entry):
    body = json.dumps({"data": [entry]}).encode()
    class R(io.BytesIO):
        def __enter__(self): return self
        def __exit__(self, *a): return False
    urllib.request.urlopen = lambda url, timeout=None: R(body)


async def test_refdata_rejects_unusable_values():
    orig = urllib.request.urlopen
    try:
        for field in ("tick_size", "lot_size", "max_price", "min_quantity", "max_quantity", "min_price"):
            for bad in ("NaN", "Infinity", "abc", None, "-1") + (() if field == "min_price" else ("0",)):
                s, c = make("flat")
                serve({**GOOD_REF, field: bad})
                try:
                    await c.fetch_refdata(SYM)
                    raise AssertionError(("accepted", field, bad))
                except ValueError:
                    pass
                assert SYM not in c.refdata_by_symbol, (field, bad)
        s, c = make("flat")
        serve(GOOD_REF)
        r = await c.fetch_refdata(SYM)
        assert r.tick_size == Decimal("0.1") and c.refdata_by_symbol[SYM] is r
    finally:
        urllib.request.urlopen = orig


if __name__ == "__main__":
    run_all(globals())
