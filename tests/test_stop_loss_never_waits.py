"""The stop-loss never waits for a cancel. When it fires, the reduce_only MARKET
close goes out at once; the cancel of any exit ALO (the take-profit ALO of the maker exit or
the best-price exit) runs in parallel. A cancel without an answer, or one refused
any number of times, never switches the stop-loss off — neither the BBO trigger nor the
native stop. The same holds for the take-profit MARKET close of the way before. If the
MARKET close and the exit ALO both fill and leave a counter position, it is closed
through _trim_excess_position with one WARNING line that names both fills.

This takes back an earlier version of the best-price exit (cancel confirmed first), which could leave a position
without its BBO stop-loss. Prices and identifiers are invented.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_stop_loss_never_waits.py
"""
import asyncio
import dataclasses
import logging
from decimal import Decimal

from fake_exchange import SYM, bbo, run_all, set_position, settle
import test_take_profit_maker as tp_maker
import test_exit_join_best as join_best
from test_take_profit_maker import fill_exit, sent, tick

# (position, exit side, book beyond the take-profit, book moved back, stop-loss book,
#  crossed book: take-profit reached but the own side not in profit)
CASES = (("0.01", "SELL", bbo(4004, 4004.5), bbo(4002, 4002.5), bbo(3995.5, 3996), bbo(4004, 3999.5)),
         ("-0.01", "BUY", bbo(3995.5, 3996), bbo(3997.5, 3998), bbo(4004, 4004.5), bbo(4000.5, 3996)))
KINDS = ("take_profit_alo", "best_price_exit")


async def holding(pos, kind, join=True):
    """A position with a resting exit ALO of the given kind."""
    s, c = join_best.make(pos, join=join)
    c.cfg = dataclasses.replace(c.cfg, max_stop_cancel_failures=8)
    case = [x for x in CASES if x[0] == pos][0]
    await tick(s, case[2] if kind == "best_price_exit" else tp_maker.BOOK)
    assert s.tp_alo_order_id is not None and s.stop_loss_order_id is not None
    return s, c, case


def hang_cancels(c):
    """Cancels get no answer until the returned event is set."""
    release = asyncio.Event()

    async def cancel(order_id, symbol):
        c.cancels.append((order_id, symbol))
        await release.wait()
        raise asyncio.TimeoutError()
    c._send_cancel_and_wait = cancel
    return release


def closes(c, side, qty="0.01"):
    return [m for m in c.markets if m[0] == side and Decimal(str(m[1])) == Decimal(qty) and m[2] is True]


# ---------- item 2 ----------

async def test_stop_loss_market_close_goes_out_while_the_cancel_has_no_answer():
    for pos, side, _, _, sl_book, _ in CASES:
        for kind in KINDS:
            s, c, _ = await holding(pos, kind)
            tp = s.tp_alo_order_id
            release = hang_cancels(c)
            t = asyncio.create_task(s._tick(sl_book))
            await settle(30)
            assert len(closes(c, side)) == 1 and len(c.markets) == 1, (pos, kind, c.markets)   # sent at once
            assert (tp, SYM) in c.cancels, (pos, kind, c.cancels)                              # the cancel runs too
            await asyncio.wait_for(t, 1)                              # and the tick did not wait for it
            release.set(); await settle(30)
            assert s.tp_alo_order_id == tp, (pos, kind)               # no answer is no confirmation: still tracked


async def test_partial_fill_of_the_exit_then_stop_loss_closes_the_rest_at_once():
    for pos, side, _, _, sl_book, _ in CASES:
        for kind in KINDS:
            s, c, case = await holding(pos, kind)
            await fill_exit(c, s, 0.006, None)
            set_position(c, "0.006" if side == "SELL" else "-0.006")
            await tick(s, case[2] if kind == "best_price_exit" else tp_maker.BOOK)
            release = hang_cancels(c)
            t = asyncio.create_task(s._tick(sl_book))
            await settle(30)
            assert len(closes(c, side, "0.006")) == 1 and len(c.markets) == 1, (pos, kind, c.markets)
            release.set(); await asyncio.wait_for(t, 1)


async def test_native_stop_loss_fill_starts_the_cancel_of_the_exit():
    for pos, side, _, _, _, _ in CASES:
        for kind in KINDS:
            s, c, _ = await holding(pos, kind)
            tp, stop = s.tp_alo_order_id, s.stop_loss_order_id
            await s.on_stop_order_resolved(stop, {"order_id": stop, "symbol": SYM, "status": "FILLED",
                                                  "type": "STOP_LOSS"})
            await settle(30)
            assert (tp, SYM) in c.cancels and s.tp_alo_order_id is None, (pos, kind, c.cancels)
            assert c.markets == [], (pos, kind)                       # the exchange closed it, not the bot


# ---------- item 3 ----------

async def test_eight_refused_cancels_never_switch_the_stop_loss_off():
    for pos, side, _, back, sl_book, _ in CASES:
        for answer in ("REJECTED", None):                             # refused, or no answer at all
            s, c, _ = await holding(pos, "best_price_exit")
            tp = s.tp_alo_order_id
            c.cancel_answer = answer
            await tick(s, back, n=12)                                 # following: every cancel fails
            assert len(c.cancels) == 8 and s.tp_alo_order_id == tp, (pos, answer, len(c.cancels))
            assert s.stop_loss_order_id is not None and len(sent(c, "STOP_LOSS")) == 1, (pos, answer)   # native stop rests
            await tick(s, sl_book)
            assert len(closes(c, side)) == 1, (pos, answer, c.markets)   # the BBO stop-loss still fires

    for pos, side, _, _, sl_book, _ in CASES:                         # and for the next position of the session
        s, c, _ = await holding(pos, "take_profit_alo")
        c.cancel_answer = "REJECTED"
        set_position(c, "0")                                          # closed; the ALO cannot be cancelled
        await tick(s, tp_maker.BOOK, n=12)
        assert len(c.cancels) == 8 and sent(c, "ALO", False) == [], (pos, len(c.cancels))   # no quotes: it may rest
        set_position(c, pos)                                          # a position again (e.g. a late fill)
        s._exit_guard_pos = None
        await tick(s, tp_maker.BOOK)
        assert s.stop_loss_order_id is not None, pos                  # native stop placed
        await tick(s, sl_book)
        assert len(closes(c, side)) == 1, (pos, c.markets)


# ---------- item 4 ----------

async def test_counter_position_from_both_fills_is_closed_with_one_warning():
    for pos, side, _, _, sl_book, _ in CASES:
        for kind in KINDS:
            s, c, _ = await holding(pos, kind)
            tp = s.tp_alo_order_id
            warnings = []

            class Capture(logging.Handler):
                def emit(self, record):
                    if record.levelno == logging.WARNING and "counter position" in record.getMessage():
                        warnings.append(record.getMessage())

            capture = Capture()
            c.log.addHandler(capture); c.log.setLevel(logging.DEBUG)
            c.cancel_answer = None
            await tick(s, sl_book)                                    # the MARKET close fills ...
            assert len(closes(c, side)) == 1, (pos, kind)
            await fill_exit(c, s, 0, None)                            # ... and so does the exit ALO
            counter = "-0.01" if side == "SELL" else "0.01"
            set_position(c, counter)
            await tick(s, tp_maker.BOOK, n=3)
            back = "BUY" if side == "SELL" else "SELL"
            assert len(closes(c, back)) == 1 and len(c.markets) == 2, (pos, kind, c.markets)   # closed once, reduce_only
            assert len(warnings) == 1, (pos, kind, warnings)
            assert "MARKET" in warnings[0] and tp in warnings[0] and counter in warnings[0], warnings
            assert s.stop_loss_order_id is None, (pos, kind)        # never managed like a normal position (no new stop)
            set_position(c, "0")
            await tick(s, tp_maker.BOOK)
            assert len(c.markets) == 2, (pos, kind)
            c.log.removeHandler(capture)                              # the logger is shared between clients


async def test_ordinary_opposite_position_is_not_a_counter_position():
    for pos, side, _, _, sl_book, _ in CASES:
        s, c, _ = await holding(pos, "take_profit_alo")
        await tick(s, sl_book)                                        # stop-loss close, the ALO did NOT fill
        set_position(c, "0"); await tick(s, tp_maker.BOOK)
        set_position(c, "-0.01" if side == "SELL" else "0.01")        # a new entry on the other side
        s._fill_fence_pos = None
        await tick(s, tp_maker.BOOK, n=2)
        assert len(c.markets) == 1, (pos, c.markets)                  # managed as a position, not trimmed


# ---------- item 5 ----------

async def test_take_profit_market_close_of_the_way_before_does_not_wait_either():
    for pos, side, crossed, _, _, broken in CASES:
        s, c, _ = await holding(pos, "best_price_exit")
        tp = s.tp_alo_order_id
        release = hang_cancels(c)
        t = asyncio.create_task(s._tick(broken))                      # take-profit reached, own side not in profit
        await settle(30)
        assert len(closes(c, side)) == 1 and len(c.markets) == 1, (pos, c.markets)
        assert (tp, SYM) in c.cancels, (pos, c.cancels)
        await asyncio.wait_for(t, 1)
        release.set(); await settle(30)

        s, c, _ = await holding(pos, "take_profit_alo")               # resting AT the take-profit price
        await tick(s, crossed, n=2)
        assert c.markets == [], (pos, c.markets)                      # it does the exit itself, as before


# ---------- item 6 ----------

async def test_following_still_places_only_after_a_confirmed_cancel():
    for pos, side, _, back, _, _ in CASES:
        s, c, _ = await holding(pos, "best_price_exit")
        c.cancel_answer = None
        await tick(s, back, n=3)
        assert len(sent(c, "ALO", True)) == 1 and c.markets == [], (pos, c.markets)
        c.cancel_answer = "CANCELLED"
        await tick(s, back, n=2)   # this tick's own cancel task confirms it, the next one places
        assert len(sent(c, "ALO", True)) == 2, pos


if __name__ == "__main__":
    run_all(globals())
