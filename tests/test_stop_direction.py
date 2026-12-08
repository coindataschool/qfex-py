"""A resting stop leg placed for the other direction is stale, even when size and
average price are unchanged (e.g. +1 -> -1 at the same average price).

Run from the repo root:  PYTHONPATH=src:tests python tests/test_stop_direction.py
"""
from fake_exchange import bbo, quiet, run_all, set_position, settle
from test_orphan_fix import make_strategy
from qfex2.models import Side

BOOK = bbo(4000, 4000.5)


def make(pos):
    s, c = make_strategy()
    quiet(s)
    set_position(c, pos)
    c.cancelled, c.placed = [], []
    n = [0]
    async def cancel_stop_order(order_id):
        c.cancelled.append(order_id); return {"final_order_response": {"status": "CANCELLED"}}
    def mk(label):
        async def send(symbol, side, quantity, trigger_price, client_order_id=None):
            n[0] += 1
            c.placed.append((label, side, quantity))
            return {"final_order_response": {"status": "ACK", "order_id": "%s-%d" % (label, n[0])}}
        return send
    c.cancel_stop_order = cancel_stop_order
    c.send_stop_loss, c.send_take_profit = mk("SL"), mk("TP")
    return s, c


async def test_flip_replaces_both_legs():
    for before, after, new_side in (("1", "-1", Side.BUY), ("-1", "1", Side.SELL)):
        s, c = make(before)
        await s._tick(BOOK); await settle()
        old = (s.stop_loss_order_id, s.take_profit_order_id)
        assert all(old), old
        c.placed.clear()
        set_position(c, after)                      # same size, same average price, other side
        await s._tick(BOOK); await settle()
        assert sorted(c.cancelled) == sorted(old), (before, c.cancelled)
        assert sorted(l for l, _, _ in c.placed) == ["SL", "TP"], (before, c.placed)
        assert all(side == new_side for _, side, _ in c.placed), (before, c.placed)


async def test_unchanged_position_keeps_legs():
    for pos in ("1", "-1"):
        s, c = make(pos)
        await s._tick(BOOK); await settle()
        c.placed.clear()
        await s._tick(BOOK); await settle()
        assert c.cancelled == [] and c.placed == [], (pos, c.cancelled, c.placed)


if __name__ == "__main__":
    run_all(globals())
