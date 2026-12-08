"""Ctrl+C while the fill fence is active (a quote filled, the position_response for
it not there yet) counts as an open position: the first signal takes the drain way, so
the stops stay; it does not cancel everything and exit. Invented data.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_ctrl_c_during_fill_fence.py
"""
from fake_exchange import SYM, reply, run_all, settle
import perpetual_maker as PM
import test_take_profit_maker as tp_maker


async def test_signal_after_a_fill_before_the_position_report_drains():
    s, c = tp_maker.make("0")
    await tp_maker.tick(s)
    await s._wait_work()
    bid = [m for m in c.sent if m["type"] == "add_order" and m["params"]["side"] == "BUY"][0]
    await c._handle_order_response(reply(bid, "FILLED", order_id=s.bid_order_id, quantity_remaining=0, trade_id="T1"))
    await settle()
    assert c.get_position(SYM).position == 0 and s._fill_fence_active()     # exchange has not reported it yet
    calls = []

    async def stop():
        calls.append("stop at once")
    handler = PM.make_stop_signal_handler(c, SYM, start_drain=lambda: calls.append("drain"), cleanup_and_stop=stop)
    handler()
    await settle()
    assert calls == ["drain"], calls


async def test_flat_without_a_fill_still_stops_at_once():
    s, c = tp_maker.make("0")
    calls = []

    async def stop():
        calls.append("stop at once")
    handler = PM.make_stop_signal_handler(c, SYM, start_drain=lambda: calls.append("drain"), cleanup_and_stop=stop)
    handler()
    await settle()
    assert calls == ["stop at once"], calls


if __name__ == "__main__":
    run_all(globals())
