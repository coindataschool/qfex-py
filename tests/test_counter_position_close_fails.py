"""Closing a counter position (the MARKET close and the exit ALO both filled) can
fail: refused (INVALID_QUANTITY, REJECTED, no status) or no answer. The bot then keeps
the counter-position state and its evidence (both fills), places no quote and tries
again. Meanwhile it is protected like any position (native stop-loss, the bot's
stop-loss). After three failed attempts trading ends with an ERROR line and exit code 5;
no cancel goes out, so the protection the position has stays as it is.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_counter_position_close_fails.py
"""
import asyncio
import logging

from qfex2.perpetual_market_making import COUNTER_POSITION_RC
from fake_exchange import run_all, set_position, settle
import test_take_profit_maker as tp_maker
import test_stop_loss_never_waits as never_waits
from test_take_profit_maker import fill_exit, sent, tick


async def counter(pos, kind, answers):
    """A position whose MARKET close and exit ALO both filled; `answers` are the
    exchange's answers to the closes of the counter position (a status, None for
    no status, "timeout")."""
    _, side, _, _, sl_book, _ = [x for x in never_waits.CASES if x[0] == pos][0]
    s, c, _ = await never_waits.holding(pos, kind)
    c.cancel_answer = None
    await tick(s, sl_book)                                   # the MARKET close fills ...
    await fill_exit(c, s, 0, None)                           # ... and so does the exit ALO
    set_position(c, "-0.01" if side == "SELL" else "0.01")
    plan = list(answers)
    orig = c.send_market

    async def send_market(symbol, side, quantity, reduce_only=None, client_order_id=None):
        await orig(symbol, side, quantity, reduce_only, client_order_id)    # recorded in c.markets
        a = plan.pop(0) if plan else "FILLED"
        if a == "timeout":
            raise asyncio.TimeoutError()
        return {"final_order_response": {} if a is None else {"status": a}}
    c.send_market = send_market
    errors = []

    class Capture(logging.Handler):
        def emit(self, record):
            if record.levelno >= logging.ERROR:
                errors.append(record.getMessage())
    h = Capture(); c.log.addHandler(h)
    return s, c, side, errors, h


async def attempt(s, n=1):
    for _ in range(n):
        s._last_trim_at = 0.0                                # the 5 s cooldown has passed
        await tick(s, tp_maker.BOOK)


async def test_refused_once_then_closed():
    for pos in ("0.01", "-0.01"):
        for kind in never_waits.KINDS:
            for first in ("INVALID_QUANTITY", "timeout", None):
                s, c, side, errors, h = await counter(pos, kind, [first, "FILLED"])
                stops, markets = len(sent(c, "STOP_LOSS")), len(c.markets)
                await attempt(s)
                await s._wait_work()
                assert len(c.markets) == markets + 1, (pos, kind, first)   # one close, refused
                assert sent(c, "ALO", False) == [], (pos, kind, first)    # no quotes
                counter_exit = "BUY" if side == "SELL" else "SELL"
                assert sent(c, "STOP_LOSS")[stops:] and all(                # a stop for the counter position
                    p["side"] == counter_exit for p in sent(c, "STOP_LOSS")[stops:]), (pos, kind, first)
                stops = len(sent(c, "STOP_LOSS"))
                assert s._counter_position is not None and s._exit_market_fill is not None   # state and evidence kept
                await attempt(s)
                assert len(c.markets) == markets + 2 and s.exit_code is None, (pos, kind, first)
                await attempt(s, n=2)                            # filled: waits for the position update
                assert len(c.markets) == markets + 2 and len(sent(c, "STOP_LOSS")) == stops, (pos, kind, first)
                set_position(c, "0")
                await attempt(s, n=2)
                assert s._counter_position is None and len(c.markets) == markets + 2, (pos, kind, first)
                assert not c._stop.is_set(), (pos, kind, first)
                c.log.removeHandler(h)


async def test_three_failures_end_trading_with_an_error():
    for pos in ("0.01", "-0.01"):
        for kind in never_waits.KINDS:
            s, c, side, errors, h = await counter(pos, kind, ["INVALID_QUANTITY", "timeout", None])
            await attempt(s, n=3)
            await s._wait_work()
            stops, cancels = len(sent(c, "STOP_LOSS")), len([m for m in c.sent if "cancel" in m["type"]])
            assert c._stop.is_set() and s.exit_code == COUNTER_POSITION_RC, (pos, kind)
            assert any("stopping trading" in e for e in errors), errors
            markets = len(c.markets)
            await attempt(s, n=2)                                # nothing more is sent
            assert len(c.markets) == markets and sent(c, "ALO", False) == [], (pos, kind)
            assert len(sent(c, "STOP_LOSS")) == stops, (pos, kind)
            assert len([m for m in c.sent if "cancel" in m["type"]]) == cancels, (pos, kind)   # no cancel either
            c.log.removeHandler(h)


if __name__ == "__main__":
    run_all(globals())
