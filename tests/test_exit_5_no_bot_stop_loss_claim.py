"""After three refused closes of a counter position the bot ends with exit 5 and
stops its client; from then on nothing can be sent. No log line and no docstring
claims the bot's stop-loss still protects the position: the line says the native stop
stays as far as the exchange keeps it, and that the position must be closed by hand.
A tick after client.stop() logs no "strategy.on_bbo failed". Invented prices.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_exit_5_no_bot_stop_loss_claim.py
"""
import asyncio
import logging
import time

from fake_exchange import bbo, run_all
from hold_exchange import Cap, make, tick
from qfex2.perpetual_market_making import PerpetualMarketMakingStrategy as Strategy


async def halted():
    s, c, ex = make("-0.01")                         # counter short after closing a long
    now = time.monotonic()
    s._exit_market_fill = (now - 0.2, 1, "STOP_LOSS MARKET SELL 0.01 filled at 3996")
    s._exit_alo_fill = (now - 0.1, "exit ALO AL9 filled 0.01 at 4004")
    cap = Cap(logging.ERROR)
    c.log.addHandler(cap)
    ex.market_status = "REJECTED"
    for _ in range(3):
        s._last_trim_at = 0.0                        # the 5 s cooldown is over
        await tick(c, bbo(4000, 4000.5), pause=0.05)
    assert s.exit_code == 5 and c._stop.is_set()
    return s, c, ex, cap


async def test_exit_5_line_names_the_native_stop_and_the_hand_close():
    s, c, ex, cap = await halted()
    line = [l for l in cap.lines if "counter position" in l and "exit code 5" in l]
    assert len(line) == 1, cap.lines
    assert "native stop-loss" in line[0] and "as far as the exchange keeps it" in line[0], line[0]
    assert "close it by hand" in line[0] and "bot's stop-loss" not in line[0], line[0]
    assert "bot's stop-loss still closes" not in Strategy._halt_on_counter_position.__doc__


async def test_no_on_bbo_failure_after_the_client_stopped():
    s, c, ex, cap = await halted()
    n = len(cap.lines)
    await tick(c, bbo(4100, 4100.5), n=3, pause=0.05)   # through the stop of the counter short
    await asyncio.sleep(0.05)
    assert not any("on_bbo failed" in l or "order work" in l for l in cap.lines[n:]), cap.lines[n:]


if __name__ == "__main__":
    run_all(globals())
