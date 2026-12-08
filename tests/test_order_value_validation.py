"""Quantity, price and trigger price are checked before anything is sent: finite,
> 0 and carried exactly by the float the wire format uses. Otherwise ValueError, nothing
sent and no table entry (future, terminal statuses, outstanding set).

Run from the repo root:  PYTHONPATH=src:tests python tests/test_order_value_validation.py
"""
import asyncio
import dataclasses
from decimal import Decimal

from fake_exchange import SYM, run_all, set_position
from test_orphan_fix import make_strategy
from qfex2.models import Side

BAD = [Decimal("NaN"), Decimal("sNaN"), Decimal("Infinity"), Decimal("-Infinity"), Decimal("0"),
       Decimal("-0.01"), Decimal("0.1000000000000000000001"), Decimal("1e400"), Decimal("1e-400"),
       None, "abc", True, float("nan")]
OK = Decimal("0.01")
PX = Decimal("4000.5")


def make(state):
    s, c = make_strategy()
    if state == "unknown":
        c.positions.clear()
    else:
        set_position(c, {"flat": "0", "long": "0.01", "short": "-0.01", "order_open": "0"}[state])
    c.cfg = dataclasses.replace(c.cfg, order_update_timeout_s=0.01)   # an accepted call fails fast
    c.sent = []
    async def enqueue(msg):
        c.sent.append(msg)
    c._enqueue_trade = enqueue
    return c


def tables(c):
    return (dict(c._client_oid_to_fut), dict(c._client_oid_terminal_statuses._data),
            dict(c._outstanding_client_oids._data))


def calls(c, bad):
    """(name, coroutine factory) for every value of every send method."""
    return [
        ("alo qty", lambda: c.send_gtc_alo(SYM, Side.BUY, bad, PX)),
        ("alo px", lambda: c.send_gtc_alo(SYM, Side.BUY, OK, bad)),
        ("ioc qty", lambda: c.send_ioc_limit(SYM, Side.BUY, bad, PX)),
        ("ioc px", lambda: c.send_ioc_limit(SYM, Side.BUY, OK, bad)),
        ("market qty", lambda: type(c).send_market(c, SYM, Side.BUY, bad)),   # make_strategy fakes c.send_market
        ("sl qty", lambda: c.send_stop_loss(SYM, Side.SELL, bad, PX)),
        ("sl trigger", lambda: c.send_stop_loss(SYM, Side.SELL, OK, bad)),
        ("tp qty", lambda: c.send_take_profit(SYM, Side.SELL, bad, PX)),
        ("tp trigger", lambda: c.send_take_profit(SYM, Side.SELL, OK, bad)),
    ]


async def test_bad_values_raise_before_sending():
    for state in ("flat", "long", "short", "order_open", "unknown"):
        for bad in BAD:
            c = make(state)
            before = tables(c)
            for name, call in calls(c, bad):
                try:
                    await call()
                    raise AssertionError(("accepted", state, name, bad))
                except ValueError:
                    pass
                except asyncio.TimeoutError:
                    raise AssertionError(("sent", state, name, bad))
                assert c.sent == [], (state, name, bad)
                assert tables(c) == before, (state, name, bad)


async def test_good_values_still_sent():
    c = make("flat")
    try:
        await c.send_gtc_alo(SYM, Side.BUY, OK, PX)
    except asyncio.TimeoutError:
        pass
    assert len(c.sent) == 1
    p = c.sent[0]["params"]
    assert p["quantity"] == 0.01 and p["price"] == 4000.5


if __name__ == "__main__":
    run_all(globals())
