"""While the position is unknown, the drain's log line says so and does not claim
that exits are managed. Invented data.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_drain_unknown_position.py
"""
import asyncio
import logging

from qfex2.perpetual_market_making import drain_until_flat
from fake_exchange import SYM, run_all
import test_take_profit_maker as tp_maker


async def test_drain_line_names_an_unknown_position_as_unknown():
    s, c = tp_maker.make("0.01")
    c._position_seen.setdefault(SYM, asyncio.Event()).clear()   # e.g. a trade session that ended
    lines = []

    class H(logging.Handler):
        def emit(self, r):
            if "DRAIN waiting" in r.getMessage():
                lines.append(r.getMessage())
    c.log.addHandler(H())
    t = asyncio.create_task(drain_until_flat(c, s, SYM, lambda: None, poll_s=0.01, confirm_s=0.01))
    await asyncio.sleep(0.1)
    t.cancel()
    await asyncio.gather(t, return_exceptions=True)
    assert lines and "UNKNOWN" in lines[0] and "still managed" not in lines[0], lines
    c._position_seen[SYM].set()
    lines.clear()
    t = asyncio.create_task(drain_until_flat(c, s, SYM, lambda: None, poll_s=0.01, confirm_s=0.01))
    await asyncio.sleep(0.1)
    t.cancel()
    await asyncio.gather(t, return_exceptions=True)
    assert lines and "0.01" in lines[0] and "UNKNOWN" not in lines[0], lines      # a known position as before


if __name__ == "__main__":
    run_all(globals())
