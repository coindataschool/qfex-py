"""An {"err": ...} envelope answering get_user_leverage ends exactly the query it
belongs to (the oldest still waiting), as not confirmed — nothing reported, never 0.
Before, no branch handled it: the query waited out its timeout, kept its place in the
queue and consumed the next, correct answer, so every later query failed as well.
An answer that never comes stays as before (timeout, exit 4 by the gate). Invented data.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_leverage_err_envelope.py
"""
import asyncio
import time
from decimal import Decimal

from memory_session import SYM, Exchange, end, fresh, session
from fake_exchange import run_all
from qfex2.cli_helpers import run_leverage_gate


def lev(value):
    return {"user_leverage_response": [{"symbol": SYM, "initial_margin": 0.025,
                                        "maintenance_margin": 0.0125, "leverage": value}]}


class Lev(Exchange):
    """The first get_user_leverage is answered by an err envelope, every later one by 5x."""

    def __init__(self):
        super().__init__([])
        self.q = 0

    def __call__(self, msg):
        if msg.get("type") == "get_user_leverage":
            self.seen.append(msg)
            self.q += 1
            if self.q == 1:
                return [{"err": {"error_code": "RateLimited", "message": "slow down", "incoming_message": msg}}]
            return [lev("5")]
        if msg.get("type") == "set_user_leverage":
            self.seen.append(msg)
            return [{"ack": {"incoming_message": msg}}]
        return super().__call__(msg)


async def test_err_envelope_ends_its_own_query_and_the_next_answer_confirms_the_next():
    s, c = fresh(timeout=1.0)
    ws, task = await session(c, Lev())
    t0 = time.monotonic()
    first = await c.get_user_leverage()
    assert first == {} and time.monotonic() - t0 < 0.5, (first, time.monotonic() - t0)   # at once, nothing reported
    second = await c.get_user_leverage()
    assert second == {SYM: Decimal("5")}, second                                        # its own answer
    await end(ws, task)


async def test_gate_confirms_after_an_err_envelope():
    s, c = fresh(timeout=1.0)
    ex = Lev()
    ws, task = await session(c, ex)
    ev = asyncio.Event()
    ok = await run_leverage_gate(c, SYM, 5, ev, connect_timeout_s=4.0)
    assert ok is True and ev.is_set(), (ok, ex.q)
    await end(ws, task)


if __name__ == "__main__":
    run_all(globals())
