"""The sequence check of the market data starts anew with every market-data
session. Before, the first message after a reconnect (sequence 1) was compared with
the last number of the old session and logged "mds out-of-order". A real step back
inside one session still warns.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_mds_sequence_after_reconnect.py
"""
import json
import logging

import qfex2.base_client as bc
from fake_exchange import SYM, run_all
from test_orphan_fix import make_strategy


def bbo_msg(seq, sym=SYM):
    return {"type": "bbo", "symbol": sym, "bid": [["4000", "1"]], "ask": [["4000.5", "2"]], "sequence": seq}


def trade_msg(seq):
    return {"type": "trade", "symbol": SYM, "price": "4000", "quantity": "1", "side": "BUY", "sequence": seq}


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


async def sessions(*batches):
    _, c = make_strategy()
    warnings = []

    class Capture(logging.Handler):
        def emit(self, record):
            if "out-of-order" in record.getMessage():
                warnings.append(record.getMessage())

    c.log.addHandler(Capture()); c.log.setLevel(logging.DEBUG)
    queue = list(batches)
    orig, bc.websockets.connect = bc.websockets.connect, lambda url, **kw: FakeWS(queue.pop(0))
    try:
        for _ in batches:
            await c._mds_session()                      # the real session, until the server drops it
    finally:
        bc.websockets.connect = orig
    return warnings


async def test_first_messages_of_a_new_session_do_not_warn():
    w = await sessions([bbo_msg(76902), bbo_msg(76903), trade_msg(76884)],
                       [bbo_msg(1), trade_msg(9), bbo_msg(2), trade_msg(10)])
    assert w == [], w


async def test_step_back_inside_a_session_still_warns():
    w = await sessions([bbo_msg(5), bbo_msg(3)])
    assert len(w) == 1 and "last=5 now=3" in w[0], w
    w = await sessions([bbo_msg(100)], [bbo_msg(1), bbo_msg(2), bbo_msg(2), bbo_msg(7), trade_msg(4), trade_msg(1)])
    assert len(w) == 2 and "channel=bbo" in w[0] and "last=2 now=2" in w[0] and "channel=trade" in w[1], w


async def test_each_channel_and_symbol_starts_anew():
    w = await sessions([bbo_msg(50), bbo_msg(60, "OTHER-USD"), trade_msg(70)],
                       [trade_msg(1), bbo_msg(1, "OTHER-USD"), bbo_msg(1)])
    assert w == [], w


if __name__ == "__main__":
    run_all(globals())
