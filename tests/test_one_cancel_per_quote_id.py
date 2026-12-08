"""The same quote id is never cancelled twice at once, neither from the tick nor
from the flat work. The flat work cancels a stale bid (answer still out), the ask fills,
and the tick with the position starts the background cancel of the quotes: the second
request for the bid is skipped — no second cancel_order sent, no "cancel_order failed"
in the log, no failed attempt counted. Invented prices.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_one_cancel_per_quote_id.py
"""
import logging

from fake_exchange import bbo, run_all, set_position
from hold_exchange import Cap, make, tick


async def test_second_cancel_of_the_same_quote_is_skipped():
    s, c, ex = make("0")
    cap = Cap(logging.ERROR)
    c.log.addHandler(cap)
    await tick(c, bbo(4000, 4000.5), n=2)
    bid = s.bid_order_id
    assert bid is not None and s.ask_order_id is not None
    ex.hold.add("cancel_order")
    await tick(c, bbo(4010, 4010.5))                 # price runs away: the flat work cancels the bid, answer held
    assert not s._work_task.done()
    set_position(c, "-0.01", "4001.2")               # the ask filled, position reported
    await tick(c, bbo(4010, 4010.5))
    bid_cancels = [m for m in ex.msgs if m["type"] == "cancel_order" and m["params"]["order_id"] == bid]
    assert len(bid_cancels) == 1, len(bid_cancels)
    assert not any("cancel_order failed" in l for l in cap.lines), cap.lines
    assert bid not in s._quote_cancel_failures, s._quote_cancel_failures
    await ex.release()                               # the first cancel is answered: the bid is gone
    await s._wait_work()
    assert s.bid_order_id is None


if __name__ == "__main__":
    run_all(globals())
