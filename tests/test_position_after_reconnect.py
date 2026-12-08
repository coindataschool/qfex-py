"""When a trade session ends, every symbol's position becomes UNKNOWN; trading resumes
only after a position_response of the NEW session (same gate as on first start).

The real _trade_session runs against an in-memory socket (no network, invented keys).

Run from the repo root:  PYTHONPATH=src:tests python tests/test_position_after_reconnect.py
"""
import json
from decimal import Decimal

import qfex2.base_client as bc
from fake_exchange import SYM, bbo, quiet, run_all, settle
from test_orphan_fix import make_strategy

BOOK = bbo(4000, 4000.5)


class FakeWS:
    def __init__(self, msgs):
        self.msgs = [json.dumps(m) for m in msgs]
        self.sent = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def send(self, m):
        self.sent.append(m)

    async def recv(self):
        return json.dumps({"authenticated": True})

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self.msgs:
            raise StopAsyncIteration          # the server closed the connection
        return self.msgs.pop(0)

    async def close(self):
        pass


def pos_msg(pos):
    return {"position_response": {"symbol": SYM, "position": pos, "average_price": "4000",
                                  "open_orders": "0", "leverage": "5"}}


async def session(c, msgs):
    orig = bc.websockets.connect
    bc.websockets.connect = lambda url, **kw: FakeWS(msgs)
    try:
        await c._trade_session()
    finally:
        bc.websockets.connect = orig
    await settle()


def make():
    s, c = make_strategy()
    quiet(s)
    c._trade_ready.clear()
    c.calls = []
    async def cancel_order(order_id, symbol):
        c.calls.append(("cancel", order_id)); return {"final_order_response": {"status": "CANCELLED"}}
    async def cancel_stop_order(order_id):
        c.calls.append(("cancel_stop", order_id)); return {"final_order_response": {"status": "CANCELLED"}}
    async def place(symbol, side, quantity, price=None, trigger_price=None, client_order_id=None):
        c.calls.append(("place", side)); return {"final_order_response": {"status": "ACK", "order_id": "n"}}
    c.cancel_order, c.cancel_stop_order = cancel_order, cancel_stop_order
    c.send_gtc_alo = c.send_stop_loss = c.send_take_profit = place
    s.on_trade_reconnected = _noop        # the reconnect re-check is covered elsewhere
    return s, c


async def _noop():
    return None


async def test_position_unknown_after_session_end_until_new_response():
    for pos in ("0", "0.01", "-0.01"):
        s, c = make()
        await session(c, [pos_msg(pos)])              # first session reports the position, then drops
        assert c.get_position(SYM).position == Decimal(pos)
        assert not c.is_position_known(SYM), pos      # old session's state is no longer confirmed
        await s._tick(BOOK); await settle()
        assert c.calls == [], (pos, c.calls)
        await session(c, [])                          # new session, no position_response yet
        assert not c.is_position_known(SYM), pos
        await s._tick(BOOK); await settle()
        assert c.calls == [], (pos, c.calls)
        c._update_position(pos_msg(pos)["position_response"])   # new session's answer
        c._update_balance({f: 0 for f in ("deposit", "realised_pnl", "unrealised_pnl", "net_funding",
                                          "order_margin", "position_margin", "available_balance")})
        assert c.is_position_known(SYM)   # (flat also needs the balance again)
        await s._tick(BOOK); await settle()
        assert c.calls, pos                           # trading resumes (quotes or stops)


async def test_wait_position_known_blocks_after_session_end():
    s, c = make()
    await session(c, [pos_msg("0")])
    assert not await c.wait_position_known(SYM, timeout=0.05)


async def test_balance_unknown_after_session_end():
    s, c = make()
    bal = {"deposit": "100", "realised_pnl": "0", "unrealised_pnl": "0", "net_funding": "0",
           "order_margin": "0", "position_margin": "0", "available_balance": "100"}
    await session(c, [{"balance_response": bal}])
    assert not c.is_balance_known()


if __name__ == "__main__":
    run_all(globals())
