"""A late stop ACK that arrives after a tick has already chosen to place that
leg anew (the earlier attempt's outstanding backstop elapsed) is taken over, and the new
placement is then dropped right before sending: per leg exactly one stop, both managed,
the taken-over order never overwritten.

Run from the repo root:  PYTHONPATH=src:tests python tests/test_late_ack_vs_new_placement.py
"""
import asyncio

from fake_exchange import SYM, bbo, quiet, reply, run_all, set_position, settle, wire
from test_orphan_fix import make_strategy

BOOK = bbo(4000, 4000.5)


def run_now(coro):
    """Runs a receive-loop step to completion right here (it never suspends)."""
    try:
        coro.send(None)
    except StopIteration:
        return
    raise AssertionError("handler suspended")


def make(pos):
    s, c = make_strategy()
    quiet(s)
    object.__setattr__(c.cfg, "order_update_timeout_s", 0.05)
    set_position(c, pos)
    c.held, c.cancels, c.n = [], [], {"STOP_LOSS": 0, "TAKE_PROFIT": 0}

    def answer(m):
        p = m["params"]
        if m["type"] == "add_order" and p["order_type"] in c.n:
            typ = p["order_type"]
            c.n[typ] += 1
            if c.n[typ] == 1:
                c.held.append(m)                   # first attempt of each leg: answered late
                return None
            return [reply(m, "ACK", order_id="%s-%d" % (typ, c.n[typ]))]
        if m["type"] == "cancel_stop_order":
            c.cancels.append(p["stop_order_id"])
            return [{"order_id": p["stop_order_id"], "client_order_id": "", "symbol": SYM,
                     "status": "CANCELLED", "quantity": 0, "quantity_remaining": 0}]
        return None
    wire(c, answer)
    return s, c


async def test_late_ack_after_tick_chose_new_placement():
    for pos in ("0.01", "-0.01"):
        s, c = make(pos)
        await s._tick(BOOK); await asyncio.sleep(0.1)          # both legs time out locally
        assert s.stop_loss_order_id is None and s.take_profit_order_id is None
        late = {m["params"]["order_type"]: m for m in c.held}
        real = c.is_order_outstanding

        def outstanding(coid):
            # the moment the next tick has decided to place the leg: the late ACK lands
            for typ, m in list(late.items()):
                if m["params"]["client_order_id"] == coid:
                    del late[typ]
                    run_now(c._handle_order_response(reply(m, "ACK", order_id="%s-late" % typ)))
            return False
        c.is_order_outstanding = outstanding
        await s._tick(BOOK); await settle()
        c.is_order_outstanding = real
        await s._tick(BOOK); await settle()
        for typ, attr in (("STOP_LOSS", "stop_loss_order_id"), ("TAKE_PROFIT", "take_profit_order_id")):
            sent = [m for m in c.sent if m["type"] == "add_order" and m["params"]["order_type"] == typ]
            resting = {"%s-late" % typ} | {"%s-%d" % (typ, i) for i in range(2, len(sent) + 1)}
            resting -= set(c.cancels)
            assert resting == {getattr(s, attr)}, (pos, typ, resting, getattr(s, attr), c.cancels)


if __name__ == "__main__":
    run_all(globals())
