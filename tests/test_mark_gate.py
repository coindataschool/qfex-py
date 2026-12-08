"""Mark gate. While |mark_price - BBO mid| / mid is above quote_pause_mark_gap the
strategy places no new quotes and cancels resting ones; it opens again only below
quote_resume_mark_gap. The gate is also closed without a usable mark_price: none in
this market-data session yet, older than 10 s, or not readable as a number (a missing
value is never 0 and never a release). It never touches an open position, and it logs
exactly one INFO line per entry and per exit.

Live finding 2026-12-05: mark sat 2 to 12 points above the book, so the native stops
of most rounds could not be placed. Prices and identifiers here are invented.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_mark_gate.py
"""
import dataclasses
import json
import logging
from decimal import Decimal

import qfex2.base_client as bc
from qfex2.perpetual_market_making import PerpetualMarketMakingConfig
from fake_exchange import SYM, bbo, quiet, reply, run_all, set_position, settle, wire
from test_orphan_fix import make_strategy

BOOK = bbo(4000, 4000.5)                      # mid 4000.25
ON_MID, BETWEEN, FAR = "4000.25", "4001.25", "4002"   # gap 0 / 2.5 bps / 4.4 bps


def make(pos="0", pause="0.0003", resume="0.0002"):
    s, c = make_strategy()
    quiet(s)
    s.cfg = dataclasses.replace(
        s.cfg, quote_pause_mark_gap=None if pause is None else Decimal(pause),
        quote_resume_mark_gap=Decimal(resume))
    s.trading_enabled.set()
    set_position(c, pos)
    wire(c, lambda m: [reply(m, "ACK", order_id="O%d" % len(c.sent))] if m["type"] == "add_order" else None)
    lines = []

    class Capture(logging.Handler):
        def emit(self, record):
            if record.levelno == logging.INFO and "MARK GATE" in record.getMessage():
                lines.append(record.getMessage())

    c.log.addHandler(Capture())
    c.log.setLevel(logging.DEBUG)
    return s, c, lines


async def mark(c, price, sym=SYM):
    await c._handle_mds_message(json.dumps(
        {"type": "mark_price", "symbol": sym, "price": price, "time": "2026-12-05T11:00:00.000Z"}))


async def tick(s, n=1):
    for _ in range(n):
        await s._tick(BOOK); await settle()


def placed(c, kind="ALO"):
    return [m for m in c.sent if m["type"] == "add_order" and m["params"]["order_type"] == kind]


def resting(s):
    return s.bid_order_id is not None and s.ask_order_id is not None


async def test_gap_above_pause_stops_quotes_and_cancels_resting_ones():
    s, c, _ = make()
    await mark(c, ON_MID); await tick(s)
    assert resting(s) and len(placed(c)) == 2                 # gate open: both quotes rest
    await mark(c, FAR); await tick(s, 3)
    assert s.bid_order_id is None and s.ask_order_id is None  # resting quotes cancelled
    assert len(c.cancels) == 2 and len(placed(c)) == 2        # and no new one placed
    await mark(c, BETWEEN); await tick(s, 3)                  # below pause, not yet below resume
    assert len(placed(c)) == 2 and not resting(s)
    await mark(c, ON_MID); await tick(s)                      # below resume: quoting again
    assert resting(s) and len(placed(c)) == 4


async def test_between_the_thresholds_an_open_gate_stays_open():
    s, c, _ = make()
    await mark(c, ON_MID); await tick(s)
    await mark(c, BETWEEN); await tick(s, 3)
    assert resting(s) and c.cancels == []
    await mark(c, "3998.5"); await tick(s)                    # mark BELOW the book counts the same
    assert not resting(s)


def test_defaults_and_validation():
    cfg = PerpetualMarketMakingConfig(order_amount=Decimal("0.001"), bid_spread=Decimal("0.0003"),
                                      ask_spread=Decimal("0.0003"))
    assert cfg.quote_pause_mark_gap == Decimal("0.0003") and cfg.quote_resume_mark_gap == Decimal("0.0002")
    for resume in ("0.0003", "0.0004"):
        try:
            dataclasses.replace(cfg, quote_resume_mark_gap=Decimal(resume))
        except ValueError:
            continue
        raise AssertionError("resume %s accepted" % resume)
    dataclasses.replace(cfg, quote_pause_mark_gap=None, quote_resume_mark_gap=Decimal("0.5"))   # off: no check


async def test_none_switches_the_gate_off():
    s, c, lines = make(pause=None)
    await tick(s)                                             # no mark_price at all
    assert resting(s)
    await mark(c, FAR); await tick(s)
    await mark(c, "abc"); await tick(s)
    assert resting(s) and c.cancels == [] and lines == []


async def test_no_mark_price_yet_keeps_the_gate_closed():
    s, c, _ = make()
    await tick(s, 3)                                          # mark unknown
    assert placed(c) == [] and not resting(s)
    await mark(c, ON_MID, sym="OTHER-USD"); await tick(s)     # another symbol's mark is not ours
    assert placed(c) == []
    await mark(c, ON_MID); await tick(s)
    assert resting(s)


async def test_stale_mark_price_closes_the_gate():
    s, c, _ = make()
    await mark(c, ON_MID); await tick(s)
    assert resting(s)
    c._mark_price_at[SYM] -= 10.5                             # the last mark_price is 10.5 s old
    await tick(s)
    assert not resting(s) and len(c.cancels) == 2
    await mark(c, ON_MID); await tick(s)
    assert resting(s)


async def test_case19_20_unreadable_mark_price_closes_the_gate():
    for bad in ("abc", None, "", "NaN", "Infinity", 0, "-5", {"x": 1}):
        s, c, _ = make()
        await mark(c, ON_MID); await tick(s)
        assert resting(s), bad
        await mark(c, bad); await tick(s)                     # never read as 0, never as "no gap"
        assert not resting(s) and len(placed(c)) == 2, bad
        await c._handle_mds_message("{not json")              # an unreadable frame changes nothing
        await tick(s)
        assert not resting(s), bad
        await mark(c, ON_MID); await tick(s)
        assert resting(s), bad


class FakeWS:
    def __init__(self, msgs):
        self.msgs = [json.dumps(m) for m in msgs]

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def send(self, m):
        pass

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self.msgs:
            raise StopAsyncIteration
        return self.msgs.pop(0)


async def test_mark_price_of_an_ended_session_does_not_count():
    s, c, _ = make()
    orig = bc.websockets.connect
    bc.websockets.connect = lambda url, **kw: FakeWS(
        [{"type": "mark_price", "symbol": SYM, "price": ON_MID, "time": "2026-12-05T11:00:00.000Z"}])
    try:
        await c._mds_session()                                # real session: one mark_price, then it ends
    finally:
        bc.websockets.connect = orig
    assert c.mark_price_by_symbol[SYM] == Decimal(ON_MID)     # the value is still stored ...
    await tick(s, 2)
    assert placed(c) == []                                    # ... but it is not this session's
    await mark(c, ON_MID); await tick(s)
    assert resting(s)


async def test_open_position_is_managed_with_the_gate_closed():
    for pos, close_book, close_side in (("0.01", bbo(3950, 3950.5), "SELL"), ("-0.01", bbo(4050, 4050.5), "BUY")):
        for state in ("unknown", "stale", "far"):
            s, c, _ = make(pos)
            if state != "unknown":
                await mark(c, FAR if state == "far" else ON_MID)
            if state == "stale":
                c._mark_price_at[SYM] -= 11
            await tick(s)
            assert s._mark_gate_active, (pos, state)
            assert len(placed(c, "STOP_LOSS")) == 1 and len(placed(c, "TAKE_PROFIT")) == 1, (pos, state)
            assert placed(c) == [], (pos, state)              # no quote while holding
            await s._tick(close_book); await settle()         # the BBO stop-loss still fires
            assert c.markets and c.markets[0][0] == close_side and c.markets[0][2] is True, (pos, state, c.markets)


async def test_drain_is_unchanged_by_the_gate():
    s, c, _ = make()
    await mark(c, ON_MID); await tick(s)
    assert resting(s)
    s.draining = True
    await mark(c, FAR); await tick(s)
    assert not resting(s) and len(placed(c)) == 2
    await mark(c, ON_MID); await tick(s, 2)                   # gate open again, still draining
    assert len(placed(c)) == 2


async def test_one_info_line_per_entry_and_per_exit():
    s, c, lines = make()
    await tick(s, 5)                                          # closed from the start: mark unknown
    assert len(lines) == 1 and "closed" in lines[0] and "unknown" in lines[0], lines
    await mark(c, ON_MID); await tick(s, 5)
    assert len(lines) == 2 and "open" in lines[1] and "0.0 bps" in lines[1], lines
    await mark(c, FAR); await tick(s, 5)
    await mark(c, BETWEEN); await tick(s, 5)
    assert len(lines) == 3 and "closed" in lines[2] and "4.4 bps" in lines[2], lines
    await mark(c, ON_MID); await tick(s, 5)
    assert len(lines) == 4 and "open" in lines[3], lines
    for pos in ("0.01", "-0.01"):                             # same with a position open
        s, c, lines = make(pos)
        await tick(s, 4)
        await mark(c, ON_MID); await tick(s, 4)
        assert len(lines) == 2 and "bps" in lines[1], (pos, lines)


if __name__ == "__main__":
    run_all(globals())
