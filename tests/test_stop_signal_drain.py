"""SIGINT/SIGTERM with an open position first drains (protective orders stay until
flat, then exit); a second signal stops at once as before; flat, the first signal stops
at once as before.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_stop_signal_drain.py
"""
import asyncio

from fake_exchange import SYM, run_all, set_position, settle
from test_orphan_fix import make_strategy
import perpetual_maker as PM


def make(pos, known=True):
    s, c = make_strategy()
    if pos is not None:
        set_position(c, pos)
    if not known:
        c._position_seen.setdefault(SYM, asyncio.Event()).clear()
    calls = []
    handler = PM.make_stop_signal_handler(
        c, SYM, start_drain=lambda: calls.append("drain"),
        cleanup_and_stop=lambda: _record(calls, "stop"))
    return s, c, calls, handler


async def _record(calls, what):
    calls.append(what)


async def test_open_position_first_signal_drains_second_stops():
    for pos in ("0.01", "-0.01"):
        s, c, calls, handler = make(pos)
        handler(); await settle()
        assert calls == ["drain"], (pos, calls)        # stops/take-profits are not cancelled
        handler(); await settle()
        assert calls == ["drain", "stop"], (pos, calls)


async def test_unknown_position_counts_as_open():
    s, c, calls, handler = make("0", known=False)
    handler(); await settle()
    assert calls == ["drain"], calls


async def test_flat_first_signal_stops_as_before():
    s, c, calls, handler = make("0")
    handler(); await settle()
    assert calls == ["stop"], calls


async def test_drain_keeps_protective_orders_until_flat():
    s, c, calls, handler = make("0.01")
    s.stop_loss_order_id, s.take_profit_order_id = "SL-1", "TP-1"
    stopped = []
    task = asyncio.create_task(PM.drain_until_flat(c, s, SYM, lambda: stopped.append(1),
                                                   poll_s=0.01, confirm_s=0.01))
    await asyncio.sleep(0.1)
    assert not stopped and s.stop_loss_order_id == "SL-1" and s.take_profit_order_id == "TP-1"
    set_position(c, "0")
    await asyncio.wait_for(task, 2)
    assert stopped == [1]


if __name__ == "__main__":
    run_all(globals())
