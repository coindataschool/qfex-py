"""One common reject list for every order type, so a rejection QFEX sends for any
type resolves the wait at once instead of running into the timeout. Example cases from
the finding: INVALID_QUANTITY and INVALID_PRICE on ALO, INVALID_TICK_SIZE_PRECISION_PRICE
on IOC; plus every listed reject on every type.

Run from the repo root:  PYTHONPATH=src:tests python tests/test_common_reject_list.py
"""
import asyncio
import dataclasses
from decimal import Decimal

import qfex2.trader_client as T
from fake_exchange import SYM, reply, run_all, set_position, wire
from test_orphan_fix import make_strategy
from qfex2.models import Side

ALL_REJECTS = sorted(set(T._ALO_REJECT_STATUSES) | set(T._STOP_REJECT_STATUSES)
                     | (set(T._FILL_OR_REJECT_TERMINAL_STATUSES) - {"CANCELLED"}))


def make(state, status):
    s, c = make_strategy()
    if state == "unknown":
        c.positions.clear()
    else:
        set_position(c, {"flat": "0", "long": "0.01", "short": "-0.01", "order_open": "0"}[state])
    c.cfg = dataclasses.replace(c.cfg, order_update_timeout_s=0.3)
    wire(c, lambda msg: [reply(msg, status)])
    return c


def senders(c):
    q, px = Decimal("0.01"), Decimal("4000")
    return {
        "ALO": lambda: c.send_gtc_alo(SYM, Side.BUY, q, px),
        "IOC": lambda: c.send_ioc_limit(SYM, Side.BUY, q, px),
        "MARKET": lambda: type(c).send_market(c, SYM, Side.BUY, q),
        "STOP_LOSS": lambda: c.send_stop_loss(SYM, Side.SELL, q, px),
        "TAKE_PROFIT": lambda: c.send_take_profit(SYM, Side.SELL, q, px),
    }


async def resolves(c, kind, status):
    try:
        r = await senders(c)[kind]()
    except asyncio.TimeoutError:
        return False
    return r["final_order_response"]["status"] == status


async def test_finding_examples():
    for state in ("flat", "long", "short", "order_open", "unknown"):
        for kind, status in (("ALO", "INVALID_QUANTITY"), ("ALO", "INVALID_PRICE"),
                             ("IOC", "INVALID_TICK_SIZE_PRECISION_PRICE")):
            c = make(state, status)
            assert await resolves(c, kind, status), (state, kind, status)


async def test_every_reject_on_every_type():
    for status in ALL_REJECTS:
        for kind in ("ALO", "IOC", "MARKET", "STOP_LOSS", "TAKE_PROFIT"):
            c = make("flat", status)
            assert await resolves(c, kind, status), (kind, status)
            assert not c._client_oid_terminal_statuses and not c._outstanding_client_oids._data, (kind, status)


if __name__ == "__main__":
    run_all(globals())
