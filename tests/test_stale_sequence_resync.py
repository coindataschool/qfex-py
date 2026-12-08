"""A BBO message with a smaller sequence number than the last accepted one is
dropped, but three such messages in a row rebuild the market-data session instead of
dropping every later message: one outlier upwards (or a count that starts anew without
a disconnect) must not shut the strategy off the price feed. Prices are invented.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_stale_sequence_resync.py
"""
import asyncio
import dataclasses
import json
from decimal import Decimal

import qfex2.base_client as bc
from fake_exchange import SYM, run_all, settle
from test_orphan_fix import make_strategy


def msg(seq, bid):
    return {"type": "bbo", "symbol": SYM, "bid": [[str(bid), "1"]], "ask": [[str(bid + 0.5), "1"]], "sequence": seq}


class FeedWS:
    """One market-data session: sends `frames`, then stays open until closed."""

    def __init__(self, frames):
        self.q = asyncio.Queue()
        for f in frames:
            self.q.put_nowait(json.dumps(f))

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def send(self, raw):
        pass

    def close(self):
        self.q.put_nowait(None)

    def __aiter__(self):
        return self

    async def __anext__(self):
        raw = await self.q.get()
        if raw is None:
            raise StopAsyncIteration
        return raw


async def test_three_stale_messages_rebuild_the_session_and_the_price_arrives():
    s, c = make_strategy()
    c.cfg = dataclasses.replace(c.cfg, reconnect_base_delay_s=0.01)
    seen = []

    async def on_bbo(b):
        seen.append((b.sequence, b.bid_px))
    s.on_bbo = on_bbo
    sessions = [FeedWS([msg(100, 4000), msg(101, 4000), msg(9000001, 4000), msg(102, 3990), msg(103, 3980),
                        msg(104, 3950)]),
                FeedWS([msg(104, 3950)])]                 # the new session, its count starts anew
    opened = []

    def connect(url, **kw):
        ws = sessions[len(opened)]
        opened.append(ws)
        return ws
    bc.websockets.connect = connect
    loop = asyncio.create_task(c._run_mds_loop())
    for _ in range(100):
        await asyncio.sleep(0.01)
        if seen and seen[-1][1] == Decimal("3950"):
            break
    c.stop()
    for ws in opened:
        ws.close()
    loop.cancel()
    await asyncio.gather(loop, return_exceptions=True)
    assert len(opened) == 2, len(opened)                                       # the session was rebuilt
    assert seen[-1] == (104, Decimal("3950")), seen                            # the price reached the strategy
    assert c.bbo_by_symbol[SYM].bid_px == Decimal("3950"), c.bbo_by_symbol[SYM]


async def test_a_single_stale_message_is_still_dropped():
    s, c = make_strategy()
    seen = []

    async def on_bbo(b):
        seen.append(b.bid_px)
    s.on_bbo = on_bbo
    for m in (msg(100, 4000), msg(98, 3900), msg(101, 4001), msg(99, 3899), msg(102, 4002)):
        await c._handle_mds_message(json.dumps(m))   # two stale ones, never three in a row: no rebuild
        await settle()
    assert seen == [Decimal(4000), Decimal(4001), Decimal(4002)], seen


if __name__ == "__main__":
    run_all(globals())
