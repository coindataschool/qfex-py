"""The bot closes by MARKET while the order work still waits for the exchange's
answer to its native STOP_LOSS. The cancel of the native stops is not skipped: it runs
right after that work. A stop the exchange acknowledges after the close is cancelled
once the position is flat, without waiting for a later tick. Invented prices.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_stop_cancel_after_running_work.py
"""
import asyncio

from fake_exchange import bbo, run_all, set_position, settle
from hold_exchange import make, tick


async def test_stop_acked_after_the_close_is_cancelled_right_after_the_work():
    s, c, ex = make("0.01")
    ex.hold.add("STOP_LOSS")
    await tick(c, bbo(4000, 4000.5))                 # work places STOP_LOSS (answer held) and TAKE_PROFIT
    assert not s._work_task.done()
    await tick(c, bbo(3990, 3990.5))                 # stop-loss 3996 crossed: MARKET close
    assert "MARKET" in ex.sent, ex.sent
    set_position(c, "0")
    await ex.release()                               # the exchange acknowledges the STOP_LOSS only now
    await s._wait_work()
    await settle()
    assert s.stop_loss_order_id is None and s.take_profit_order_id is None, (s.stop_loss_order_id, s.take_profit_order_id)
    assert ex.resting == set(), ex.resting


async def test_stop_acked_after_its_timeout_is_cancelled_while_flat():
    s, c, ex = make("0.01", timeout=0.3)
    ex.hold.add("STOP_LOSS")
    await tick(c, bbo(4000, 4000.5))
    await tick(c, bbo(3990, 3990.5))
    assert "MARKET" in ex.sent, ex.sent
    set_position(c, "0")
    await s._wait_work()                             # the placement runs into its timeout
    await ex.release()                               # late ACK while flat
    await asyncio.sleep(0.05)
    await settle()
    assert s.stop_loss_order_id is None and s.take_profit_order_id is None, (s.stop_loss_order_id, s.take_profit_order_id)
    assert ex.resting == set(), ex.resting


if __name__ == "__main__":
    run_all(globals())
