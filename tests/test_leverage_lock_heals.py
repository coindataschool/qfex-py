"""The leverage lock of the long-running bot heals itself. While it holds, the bot
places no quotes; it checks (and sets) the leverage again after a delay, and the first
current confirmation of the requested leverage lifts it, removes the lock file and
writes one INFO line. A late answer to an earlier query that failed never lifts it:
answers are matched to queries in send order, so the late one is consumed by its own,
timed-out query. A lock file left by the previous run lifts the same way at start.
Invented data.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_leverage_lock_heals.py
"""
import asyncio
import dataclasses
import logging
import os
import tempfile
from decimal import Decimal

from qfex2.base_client import QFEXTradeError
from qfex2.cli_helpers import check_leverage_lock, heal_leverage_lock
from fake_exchange import SYM, bbo, quiet, run_all, settle
from test_orphan_fix import make_strategy

WANT = 5
RETRY = 0.05


class Lines(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records = []

    def emit(self, record):
        self.records.append(record)

    def info(self, text):
        return [r for r in self.records if r.levelno == logging.INFO and text in r.getMessage()]


def make(answers):
    """A flat client at 3x whose get_user_leverage queries are answered in turn from
    `answers` (a leverage string, or None for no answer at all); set_user_leverage is
    refused. `late` holds answers to deliver later by hand."""
    s, c = make_strategy()
    quiet(s)
    c.cfg = dataclasses.replace(c.cfg, order_update_timeout_s=0.1)
    c.positions.clear()
    c._update_position({"symbol": SYM, "position": "0", "average_price": "4000",
                        "open_orders": "0", "leverage": "3"})
    c.queries = 0
    c.on_query = None          # optional hook, called with the query number

    async def enqueue(msg):
        if msg.get("type") != "get_user_leverage":
            return
        c.queries += 1
        if c.on_query is not None:
            c.on_query(c.queries)
        value = answers[c.queries - 1] if c.queries <= len(answers) else None
        if value is not None:
            asyncio.get_running_loop().call_soon(
                c._handle_user_leverage, [{"symbol": SYM, "leverage": value}])
    c._enqueue_trade = enqueue

    async def refuse(symbol, leverage):
        raise QFEXTradeError({"error_code": "ERROR"})
    c.set_user_leverage = refuse
    lines = Lines()
    c.log.addHandler(lines)
    c.log.setLevel(logging.DEBUG)
    flag = os.path.join(tempfile.mkdtemp(), "logs", "leverage_failed.flag")
    return s, c, flag, lines


async def until(cond, limit=3.0):
    for _ in range(int(limit / 0.01)):
        if cond():
            return
        await asyncio.sleep(0.01)


async def check(c, flag):
    return await check_leverage_lock(c, SYM, WANT, connect_timeout_s=0.2, flag_path=flag)


async def heal(c, flag, lifted):
    return asyncio.create_task(heal_leverage_lock(
        c, SYM, WANT, 0.2, RETRY, lambda: lifted.append(True), flag_path=flag))


async def test_no_lock_when_the_leverage_is_confirmed():
    s, c, flag, lines = make(["5"])
    assert await check(c, flag) is True
    assert not os.path.exists(flag) and not lines.info("leverage lock lifted")


async def test_lock_then_confirmation_lifts_it():
    s, c, flag, lines = make(["3", "5"])
    assert await check(c, flag) is False and os.path.exists(flag)    # locked, visible
    lifted = []
    task = await heal(c, flag, lifted)
    await asyncio.wait_for(task, 2)
    assert lifted == [True] and not os.path.exists(flag)
    assert len(lines.info("leverage lock lifted")) == 1


async def test_lock_then_another_failure_keeps_it():
    s, c, flag, lines = make(["3", "3", "4"])
    assert await check(c, flag) is False
    lifted = []
    task = await heal(c, flag, lifted)
    await until(lambda: c.queries >= 3 or task.done())
    await asyncio.sleep(0.3)                                          # third check done, also refused
    assert lifted == [] and os.path.exists(flag) and not lines.info("leverage lock lifted")
    errors = [r for r in lines.records if r.levelno == logging.ERROR and "still not confirmed" in r.getMessage()]
    assert len(errors) >= 2, [r.getMessage() for r in lines.records]
    task.cancel()


async def test_late_answer_to_a_failed_query_never_lifts_it():
    # query 1 (start): 3x -> locked. Query 2 (first retry): no answer in time.
    # Query 3: the late answer of query 2 (5x) arrives while query 3 waits, and
    # nothing else — query 3 must not take it.
    s, c, flag, lines = make(["3", None, None, None])

    def late(n):
        if n == 3:
            asyncio.get_running_loop().call_soon(c._handle_user_leverage, [{"symbol": SYM, "leverage": "5"}])
    c.on_query = late
    assert await check(c, flag) is False
    lifted = []
    task = await heal(c, flag, lifted)
    await until(lambda: c.queries >= 4 or task.done())
    await asyncio.sleep(0.05)
    assert lifted == [] and os.path.exists(flag) and not lines.info("leverage lock lifted")
    task.cancel()


async def test_lock_file_of_the_last_run_at_start():
    s, c, flag, lines = make(["5"])
    os.makedirs(os.path.dirname(flag))
    open(flag, "w").close()                                           # left by the previous run
    assert await check(c, flag) is True
    assert not os.path.exists(flag) and len(lines.info("leverage lock lifted")) == 1
    s, c, flag2, lines = make(["3"])
    os.makedirs(os.path.dirname(flag2))
    open(flag2, "w").close()
    assert await check(c, flag2) is False and os.path.exists(flag2)  # still not confirmed: stays


async def test_locked_strategy_places_no_quotes_and_pulls_resting_ones():
    s, c = make_strategy()
    quiet(s)
    c.placed, c.cancelled = [], []
    async def place(symbol, side, quantity, price, client_order_id=None):
        c.placed.append(side)
        return {"final_order_response": {"status": "ACK", "order_id": "q-%d" % len(c.placed)}}
    async def cancel(order_id, symbol):
        c.cancelled.append(order_id)
        return {"final_order_response": {"status": "CANCELLED"}}
    c.send_gtc_alo, c.cancel_order = place, cancel
    c._update_position({"symbol": SYM, "position": "0", "average_price": "0"})
    s.trading_enabled.set()
    s.bid_order_id, s.bid_price = "old-bid", Decimal("3999")
    s.leverage_locked = True
    await s._tick(bbo(4000, 4000.5)); await settle()
    assert c.placed == [] and c.cancelled == ["old-bid"] and s.bid_order_id is None
    s.leverage_locked = False                                         # lifted: quotes again
    await s._tick(bbo(4000, 4000.5)); await settle()
    assert len(c.placed) == 2, c.placed


if __name__ == "__main__":
    run_all(globals())
