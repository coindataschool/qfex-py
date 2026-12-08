"""A counter position is protected from the moment it is found: the bot's stop-loss
works for it and a native stop-loss is placed for it while it exists. After three failed
closes trading ends with exit code 5 without cancelling that stop, and the log line says
truthfully whether a native stop-loss rests for it. From then on the client is
stopped and the bot sends nothing, not even its stop-loss. Invented data.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_counter_position_protected.py
"""

from qfex2.models import Side
from qfex2.perpetual_market_making import COUNTER_POSITION_RC
from fake_exchange import bbo, run_all
import test_take_profit_maker as tp_maker
import test_stop_loss_never_waits as never_waits
import test_counter_position_close_fails as close_fails
from test_take_profit_maker import sent


async def test_counter_position_gets_a_stop_and_nothing_is_sent_after_exit():
    for pos in ("0.01", "-0.01"):
        for kind in never_waits.KINDS:
            s, c, side, errors, h = await close_fails.counter(pos, kind, ["REJECTED", "REJECTED", "REJECTED"])
            counter_exit = "BUY" if side == "SELL" else "SELL"       # the side that closes the counter position
            await close_fails.attempt(s, n=3)                                # three refused closes
            await s._wait_work()
            assert s.exit_code == COUNTER_POSITION_RC and c._stop.is_set(), (pos, kind)
            stops = [p for p in sent(c, "STOP_LOSS") if p["side"] == counter_exit]
            assert stops, (pos, kind, sent(c, "STOP_LOSS"))           # a native stop for the counter position
            assert s.stop_loss_order_id is not None, (pos, kind)
            placed = s._stop_leg_side.get("stop_loss_order_id")
            assert placed == Side(counter_exit), (pos, kind, placed)
            stop_cancels = [m for m in c.sent if m["type"] == "cancel_stop_order"
                            and m["params"]["stop_order_id"] == s.stop_loss_order_id]
            assert stop_cancels == [], (pos, kind)                    # not cancelled
            line = [e for e in errors if "stopping trading" in e][-1]
            assert s.stop_loss_order_id in line and "NO native" not in line, line   # names the stop that rests
            # after the halt nothing is sent, also when the price runs through the stop
            n, m = len(c.markets), len(c.sent)
            through = bbo(3950, 3950.5) if counter_exit == "SELL" else bbo(4050, 4050.5)
            await tp_maker.tick(s, through)
            assert c.markets[n:] == [] and c.sent[m:] == [], (pos, kind, c.markets[n:], c.sent[m:])
            c.log.removeHandler(h)


if __name__ == "__main__":
    run_all(globals())
