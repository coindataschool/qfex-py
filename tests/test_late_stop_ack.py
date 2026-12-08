"""A STOP_LOSS/TAKE_PROFIT ACKed after the local timeout is adopted or cancelled,
never left as a second, unmanaged stop for the same leg.

Run from the repo root:  PYTHONPATH=src:tests python tests/test_late_stop_ack.py
"""
import asyncio

from fake_exchange import SYM, bbo, quiet, reply, run_all, set_position, settle, wire
from test_orphan_fix import make_strategy

BOOK = bbo(4000, 4000.5)


def make(pos, margin=10.0):
    s, c = make_strategy()
    quiet(s)
    object.__setattr__(c.cfg, "order_update_timeout_s", 0.05)
    object.__setattr__(c.cfg, "order_outstanding_backstop_margin_s", margin)
    set_position(c, pos)
    c.held, c.stop_cancels = [], []
    c.n_sl = 0

    def answer(m):
        p = m["params"]
        if m["type"] == "add_order" and p["order_type"] == "STOP_LOSS":
            c.n_sl += 1
            if c.n_sl == 1:
                c.held.append(m)                       # first SL: QFEX answers late
                return None
            return [reply(m, "ACK", order_id="SL-%d" % c.n_sl)]
        if m["type"] == "add_order":
            return [reply(m, "ACK", order_id="TP-1")]
        if m["type"] == "cancel_stop_order":
            c.stop_cancels.append(p["stop_order_id"])
            return [{"order_id": p["stop_order_id"], "client_order_id": "", "symbol": SYM,
                     "status": "CANCELLED", "quantity": 0, "quantity_remaining": 0}]
        return None
    wire(c, answer)
    return s, c


def stops_sent(c, typ):
    return [m for m in c.sent if m["type"] == "add_order" and m["params"]["order_type"] == typ]


async def test_late_ack_after_replacement_is_cancelled():
    for pos in ("0.01", "-0.01"):
        s, c = make(pos, margin=0.0)                   # backstop = timeout: retry allowed
        await s._tick(BOOK); await asyncio.sleep(0.1)
        await s._tick(BOOK); await settle()           # second SL placed and ACKed
        assert s.stop_loss_order_id == "SL-2", s.stop_loss_order_id
        await c._handle_order_response(reply(c.held[0], "ACK", order_id="SL-late"))
        await asyncio.sleep(0.05)
        await s._tick(BOOK); await settle()
        assert c.stop_cancels == ["SL-late"], (pos, c.stop_cancels)
        assert s.stop_loss_order_id == "SL-2" and s.take_profit_order_id == "TP-1"


async def test_late_ack_after_flat_is_cancelled():
    s, c = make("0.01")
    await s._tick(BOOK); await asyncio.sleep(0.1)
    set_position(c, "0")
    await s._tick(BOOK); await settle()               # flat: leftovers cleaned up
    await c._handle_order_response(reply(c.held[0], "ACK", order_id="SL-late"))
    await asyncio.sleep(0.05)
    assert "SL-late" in c.stop_cancels, c.stop_cancels
    assert s.stop_loss_order_id is None


if __name__ == "__main__":
    run_all(globals())
