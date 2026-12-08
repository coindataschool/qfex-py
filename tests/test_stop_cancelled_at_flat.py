"""QFEX cancels the native stop-loss itself once the position is 0. That answer
("resolved externally") is expected when the position is 0 at that moment or the exit
has just filled: INFO. In every other state it stays a WARNING. The tracking is cleared
either way.

Live finding 2026-12-06 03:00:08: the exit ALO filled, 54 ms later the exchange
cancelled the stop-loss; logged as WARNING. Identifiers are invented.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_stop_cancelled_at_flat.py
"""
import logging

from fake_exchange import SYM, run_all, set_position
import test_take_profit_maker as tp_maker
from test_take_profit_maker import fill_exit, tick


async def make(pos, maker=True):
    s, c = tp_maker.make(pos, maker=maker)
    await tick(s)                                          # stop-loss (and the exit) placed
    assert s.stop_loss_order_id is not None
    c.log.setLevel(logging.DEBUG)
    for h in list(c.log.handlers):                         # tp_maker runs quiet; these tests read the level
        c.log.removeHandler(h)
    records = []

    class Capture(logging.Handler):
        def emit(self, record):
            if "resolved externally" in record.getMessage():
                records.append(record.levelname)

    c.log.addHandler(Capture())
    return s, c, records


def cancelled(order_id, status="CANCELLED", sym=SYM):
    return {"order_id": order_id, "symbol": sym, "status": status, "type": "STOP_LOSS"}


async def test_cancel_at_position_zero_is_info():
    for pos in ("0.01", "-0.01"):
        s, c, rec = await make(pos)
        stop = s.stop_loss_order_id
        set_position(c, "0")                               # closed; the exchange removes the stop
        await s.on_stop_order_resolved(stop, cancelled(stop))
        assert rec == ["INFO"] and s.stop_loss_order_id is None, (pos, rec)


async def test_cancel_right_after_the_exit_filled_is_info():
    for pos in ("0.01", "-0.01"):
        s, c, rec = await make(pos)
        stop = s.stop_loss_order_id
        await fill_exit(c, s, 0, "0")                      # the position_response is not here yet
        await s.on_stop_order_resolved(stop, cancelled(stop))
        assert rec == ["INFO"] and s.stop_loss_order_id is None, (pos, rec)


async def test_cancel_with_an_open_position_stays_a_warning():
    for pos in ("0.01", "-0.01"):
        s, c, rec = await make(pos)
        stop = s.stop_loss_order_id
        await s.on_stop_order_resolved(stop, cancelled(stop))
        assert rec == ["WARNING"] and s.stop_loss_order_id is None, (pos, rec)

        s, c, rec = await make(pos)                        # a partial fill of the exit is not a close
        stop = s.stop_loss_order_id
        await fill_exit(c, s, 0.006, None)
        await s.on_stop_order_resolved(stop, cancelled(stop))
        assert rec == ["WARNING"], (pos, rec)


async def test_case11_21_unknown_position_or_other_status_stays_a_warning():
    s, c, rec = await make("0.01")
    stop = s.stop_loss_order_id
    c._forget_position_snapshots()                            # unknown is not 0
    await s.on_stop_order_resolved(stop, cancelled(stop))
    assert rec == ["WARNING"], rec
    for status in ("FILLED", None, "", "REJECTED"):        # triggered, or not a cancel at all
        s, c, rec = await make("0.01")
        stop = s.stop_loss_order_id
        set_position(c, "0")
        await s.on_stop_order_resolved(stop, cancelled(stop, status))
        assert rec == ["WARNING"] and s.stop_loss_order_id is None, (status, rec)


if __name__ == "__main__":
    run_all(globals())
