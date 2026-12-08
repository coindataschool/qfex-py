"""With a broken book (spread over bbo_close_max_spread) the bot's stop-loss asks the
mark price — and now only a mark price younger than MARK_GATE_MAX_AGE_S (10 s), as the
mark gate does. An older mark counts as no mark: it neither triggers the close (a stale
value under the stop) nor is it read as a fair price; without a usable mark the native
stop-loss stays in charge, as already decided for a missing mark (test_broken_book.py).
Invented prices.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_broken_book_fresh_mark_only.py
"""
import time
from decimal import Decimal

from fake_exchange import SYM, bbo, run_all
import test_take_profit_maker as tp_maker

WIDE = bbo(3900, 3960)          # bid 2.5 % under entry 4000, spread 1.5 % (> 0.5 %)


async def run(mark, age_s):
    s, c = tp_maker.make("0.01")
    await tp_maker.tick(s)
    await s._wait_work()
    c.mark_price_by_symbol[SYM] = mark
    c._mark_price_at[SYM] = time.monotonic() - age_s
    await tp_maker.tick(s, WIDE, 3)
    return c.markets


async def test_only_a_mark_younger_than_10_s_decides():
    assert await run(Decimal("3950"), 3600) == []              # an hour old under the stop: no proof
    assert await run(Decimal("3950"), 10.5) == []              # just over 10 s, as the mark gate
    assert len(await run(Decimal("3950"), 0)) == 1             # fresh and under the stop: closes
    assert await run(Decimal("4000"), 0) == []                 # fresh and above the stop: guard holds


if __name__ == "__main__":
    run_all(globals())
