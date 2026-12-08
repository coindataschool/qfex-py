"""A BBO message with a smaller sequence number than the last one of the same
market-data session is stale: it is dropped after the warning, never stored and never
handed to the strategy. Sequence numbers still start anew with every session. A
message without a sequence number is processed as before.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_stale_bbo_dropped.py
"""
import json
from decimal import Decimal

from fake_exchange import SYM, run_all, settle
from test_orphan_fix import make_strategy


def msg(seq, bid, sym=SYM):
    m = {"type": "bbo", "symbol": sym, "bid": [[str(bid), "1"]], "ask": [[str(bid + 1), "1"]]}
    if seq is not None:
        m["sequence"] = seq
    return m


def make():
    s, c = make_strategy()
    seen = []

    async def on_bbo(b):
        seen.append(b.bid_px)
    s.on_bbo = on_bbo
    return c, seen


async def feed(c, *msgs):
    for m in msgs:
        await c._handle_mds_message(json.dumps(m))
        await settle()


async def test_older_sequence_is_dropped():
    c, seen = make()
    await feed(c, msg(100, 4000), msg(98, 3900))
    assert c.bbo_by_symbol[SYM].bid_px == Decimal(4000), c.bbo_by_symbol[SYM]   # not replaced by the stale one
    assert seen == [Decimal(4000)], seen                                          # not handed on
    await feed(c, msg(101, 4001))                                                 # the next newer one goes on
    assert c.bbo_by_symbol[SYM].bid_px == Decimal(4001) and seen[-1] == Decimal(4001), seen
    await feed(c, msg(99, 3899))                                                  # still older than 101
    assert c.bbo_by_symbol[SYM].bid_px == Decimal(4001) and len(seen) == 2, seen


async def test_new_session_starts_anew_and_missing_sequence_goes_on():
    c, seen = make()
    await feed(c, msg(100, 4000))
    c._mds_seq_last.clear()                                                       # as at the start of a session
    await feed(c, msg(1, 3950))
    assert c.bbo_by_symbol[SYM].bid_px == Decimal(3950), c.bbo_by_symbol[SYM]
    await feed(c, msg(None, 3951))                                                # no sequence: not compared
    assert c.bbo_by_symbol[SYM].bid_px == Decimal(3951)
    await feed(c, msg(5, 4100, "OTHER-USD"))                                      # another symbol has its own count
    assert c.bbo_by_symbol["OTHER-USD"].bid_px == Decimal(4100)


if __name__ == "__main__":
    run_all(globals())
