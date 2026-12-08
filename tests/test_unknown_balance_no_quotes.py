"""An unknown balance releases no new quotes, exactly like an unknown position:
flat, leverage confirmed, a balance_response with available_balance None (or none yet)
-> no order at all. A complete balance afterwards quotes again.

Pattern hit: examples/simple_maker.py waits for the balance the same way.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_unknown_balance_no_quotes.py
"""
from fake_exchange import bbo, quiet, reply, run_all, set_position, settle, wire
from test_orphan_fix import make_strategy

BOOK = bbo(4000, 4000.5)
FULL = {"deposit": 1000, "realised_pnl": 0, "unrealised_pnl": 0, "net_funding": 0,
        "order_margin": 0, "position_margin": 0, "available_balance": 1000}


def make():
    s, c = make_strategy()
    quiet(s)
    set_position(c, "0")
    s.trading_enabled.set()                                  # leverage confirmed
    wire(c, lambda m: [reply(m, "ACK", order_id="Q%d" % len(c.sent))] if m["type"] == "add_order" else None)
    return s, c


def orders(c):
    return [m for m in c.sent if m["type"] == "add_order"]


async def test_unknown_balance_places_no_order():
    for pre in ("never_seen", "known_then_incomplete", "known_then_missing_field"):
        s, c = make()
        c._balance_known = False
        if pre != "never_seen":
            c._update_balance(dict(FULL))
            bad = dict(FULL)
            if pre == "known_then_incomplete":
                bad["available_balance"] = None
            else:
                del bad["available_balance"]
            c._update_balance(bad)
        await s._tick(BOOK); await settle()
        assert orders(c) == [], (pre, orders(c))
        c._update_balance(dict(FULL))                        # complete again: quoting resumes
        await s._tick(BOOK); await settle()
        assert len(orders(c)) == 2, (pre, orders(c))


async def test_simple_maker_waits_for_balance():
    import simple_maker
    s, c = make()
    c._balance_known = False
    m = simple_maker.ExampleMaker(c, s.symbol, s.cfg.order_amount)
    m.trading_enabled.set()
    await m.on_bbo(BOOK); await settle()
    assert orders(c) == [] and not m._placed.is_set(), orders(c)
    c._update_balance(dict(FULL))
    await m.on_bbo(BOOK); await settle()
    assert len(orders(c)) == 2, orders(c)


if __name__ == "__main__":
    run_all(globals())
