"""The leverage gate releases trading only once a position_response reports the
requested leverage. Timeout, rejection, a skipped change at another leverage, or no
confirmation leave trading_enabled unset and return False.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_leverage_gate.py
"""
import asyncio
import sys

from qfex2.base_client import QFEXTradeError
from qfex2.cli_helpers import run_leverage_gate
from fake_exchange import SYM, run_all, settle
from test_orphan_fix import make_strategy

WANT = 5


def pos_resp(pos="0", lev="3", open_orders="0"):
    return {"symbol": SYM, "position": pos, "average_price": "4000",
            "open_orders": open_orders, "leverage": lev}


def make(state, lev="3", answer="ack", reported_after=None):
    """state: flat / long / short / order_open / unknown; answer: ack / reject / timeout."""
    s, c = make_strategy()
    c.positions.clear()
    if state != "unknown":
        pos = {"flat": "0", "long": "0.01", "short": "-0.01", "order_open": "0"}[state]
        c._update_position(pos_resp(pos, lev, "1" if state == "order_open" else "0"))
    calls = []
    async def set_user_leverage(symbol, leverage):
        calls.append((symbol, leverage))
        if answer == "timeout":
            raise asyncio.TimeoutError()
        if answer == "reject":
            raise QFEXTradeError({"error_code": "ERROR"})
        if reported_after is not None:          # the exchange reports the new state
            c._update_position(pos_resp("0", reported_after))
        return {"ack": {}}
    c.set_user_leverage = set_user_leverage
    ev = asyncio.Event()
    return c, ev, calls


async def gate(c, ev):
    return await run_leverage_gate(c, SYM, WANT, ev, connect_timeout_s=0.2)


async def test_confirmed_leverage_releases_trading():
    c, ev, calls = make("flat", answer="ack", reported_after=str(WANT))
    assert await gate(c, ev) is True and ev.is_set() and calls == [(SYM, WANT)]


async def test_ack_without_confirmation_keeps_trading_off():
    for state in ("flat", "unknown"):
        c, ev, calls = make(state, answer="ack", reported_after=None)
        assert await gate(c, ev) is False, state
        assert not ev.is_set(), state


async def test_ack_reporting_other_leverage_keeps_trading_off():
    c, ev, calls = make("flat", answer="ack", reported_after="3")
    assert await gate(c, ev) is False and not ev.is_set()


async def test_timeout_and_reject_keep_trading_off():
    for state in ("flat", "unknown"):
        for answer in ("timeout", "reject"):
            c, ev, calls = make(state, answer=answer)
            assert await gate(c, ev) is False, (state, answer)
            assert not ev.is_set(), (state, answer)


async def test_skipped_change_needs_matching_leverage():
    for state in ("long", "short", "order_open"):
        c, ev, calls = make(state, lev="3")
        assert await gate(c, ev) is False and not ev.is_set(), state
        assert calls == [], state                      # QFEX would reject the change anyway
        c, ev, calls = make(state, lev=str(WANT))
        assert await gate(c, ev) is True and ev.is_set(), state


if __name__ == "__main__":
    run_all(globals())
