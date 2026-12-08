"""An unreadable or malformed market-data message is dropped on its own (logged),
never turned into a price, and the feed keeps running; the next good message is used.
A side that is simply absent (empty list) stays a legitimate one-sided book.

Run from the repo root:  PYTHONPATH=src:tests python tests/test_mds_validation.py
"""
import json
from decimal import Decimal

from fake_exchange import SYM, run_all, set_position, settle
from test_orphan_fix import make_strategy

GOOD = {"type": "bbo", "symbol": SYM, "bid": [["4000", "1"]], "ask": [["4000.5", "2"]], "sequence": 1}

BAD_SIDES = ["x", 5, {"a": 1}, ["notalist"], [["4000"]], [[None, "1"]], [["abc", "1"]],
             [["NaN", "1"]], [["Infinity", "1"]], [["-1", "1"]], [["0", "1"]],
             [["4000", "NaN"]], [["4000", "-1"]], [["4000", None]], [[True, "1"]]]

BAD_MESSAGES = (
    ["{not json", b"\xff\xfe", "[]", "5", "null"]
    + [json.dumps({**GOOD, "symbol": s}) for s in (None, 5, "")]
    + [json.dumps({k: v for k, v in GOOD.items() if k != "symbol"})]
    + [json.dumps({**GOOD, "sequence": "abc"})]
)
# a malformed side reads as a missing one (one-sided book), see
# test_report_fixes.test_malformed_bbo_reads_as_missing_side


def make(state):
    s, c = make_strategy()
    if state == "unknown":
        c.positions.clear()
    else:
        set_position(c, {"flat": "0", "long": "0.01", "short": "-0.01", "order_open": "0"}[state])
    if state == "order_open":
        s.bid_order_id = "B1"
    seen = []
    async def on_bbo(b):
        seen.append(b)
    s.on_bbo = on_bbo
    return s, c, seen


async def test_bad_messages_dropped_feed_continues():
    for state in ("flat", "long", "short", "order_open", "unknown"):
        s, c, seen = make(state)
        await c._handle_mds_message(json.dumps(GOOD)); await settle()
        before = c.bbo_by_symbol[SYM]
        for raw in BAD_MESSAGES:
            await c._handle_mds_message(raw); await settle()       # must not raise
            assert c.bbo_by_symbol[SYM] is before, (state, raw)
            assert len(seen) == 1, (state, raw)
        await c._handle_mds_message(json.dumps({**GOOD, "bid": [["4001", "1"]], "sequence": 2}))
        await settle()
        assert c.bbo_by_symbol[SYM].bid_px == Decimal("4001") and len(seen) == 2, state


async def test_empty_side_is_one_sided_book():
    s, c, seen = make("flat")
    await c._handle_mds_message(json.dumps({**GOOD, "bid": []})); await settle()
    b = c.bbo_by_symbol[SYM]
    assert b.bid_px is None and b.ask_px == Decimal("4000.5") and len(seen) == 1


if __name__ == "__main__":
    run_all(globals())
