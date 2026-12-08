"""On a one-sided book the bot's stop-loss closes only when a mark price younger
than 10 s has crossed the stop too; without a fresh mark the native stop decides.
Short position, bid side empty, a single ask 2.5 % above the entry. Invented prices.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_one_sided_book_needs_fresh_mark.py
"""
import asyncio
from decimal import Decimal

from fake_exchange import SYM, bbo, run_all
from hold_exchange import fresh_mark, make, tick
from qfex2.models import BBO

ONE_SIDED = BBO(symbol=SYM, bid_px=None, bid_qty=None, ask_px=Decimal("4100"), ask_qty=Decimal("1"))


async def closes_after(mark):
    s, c, ex = make("-0.01")                         # stop-loss 4004
    await tick(c, bbo(4000, 4000.5), n=2)
    mark(c)
    n = len(ex.sent)
    await tick(c, ONE_SIDED, n=2)
    return "MARKET" in ex.sent[n:]


async def test_mark_at_the_entry_no_market():
    assert not await closes_after(lambda c: fresh_mark(c, 4000))


async def test_no_mark_no_market():
    assert not await closes_after(lambda c: None)


async def test_mark_over_the_stop_but_stale_no_market():
    def stale(c):
        fresh_mark(c, 4010)
        c._mark_price_at[SYM] -= 11
    assert not await closes_after(stale)


async def test_fresh_mark_over_the_stop_market():
    assert await closes_after(lambda c: fresh_mark(c, 4010))


if __name__ == "__main__":
    run_all(globals())
