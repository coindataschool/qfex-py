"""The bot's stop-loss also fires on a one-sided book, as soon as the side the
position is closed on has run through the stop (long: the bid; short: the ask). Before,
a one-sided tick never reached the stop-loss check. The other side missing changes
nothing about the close; a missing closing side never fires. The close also
needs a fresh mark price through the stop (see test_one_sided_book_needs_fresh_mark). Invented prices.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_one_sided_book_stop_loss.py
"""
import dataclasses
from decimal import Decimal

from fake_exchange import SYM, bbo, run_all, settle
from hold_exchange import fresh_mark
import test_take_profit_maker as tp_maker


async def feed(s, book):
    await s.on_bbo(book)
    await settle()


async def test_long_bid_under_the_stop_without_an_ask_closes():
    s, c = tp_maker.make("0.01")
    await tp_maker.tick(s)
    await s._wait_work()
    fresh_mark(c, 3990)
    await feed(s, dataclasses.replace(bbo(3990, 3990.5), ask_px=None, ask_qty=None))
    assert len(c.markets) == 1 and c.markets[0][0] == "SELL" and c.markets[0][2] is True, c.markets


async def test_short_ask_over_the_stop_without_a_bid_closes():
    s, c = tp_maker.make("-0.01")
    await tp_maker.tick(s)
    await s._wait_work()
    fresh_mark(c, 4010)
    await feed(s, dataclasses.replace(bbo(4010, 4010.5), bid_px=None, bid_qty=None))
    assert len(c.markets) == 1 and c.markets[0][0] == "BUY" and c.markets[0][2] is True, c.markets


async def test_missing_closing_side_or_price_not_through_does_not_close():
    s, c = tp_maker.make("0.01")
    await tp_maker.tick(s)
    await s._wait_work()
    await feed(s, dataclasses.replace(bbo(3990, 3990.5), bid_px=None, bid_qty=None))   # only an ask
    await feed(s, dataclasses.replace(bbo(3999, 3999.5), ask_px=None, ask_qty=None))   # bid above the stop
    assert c.markets == [], c.markets


if __name__ == "__main__":
    run_all(globals())
