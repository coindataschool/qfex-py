"""Between a quote's fill message and the exchange's position message (the fill
fence), a crossed take-profit sends no MARKET close; only the stop-loss closes in that
window. Invented prices.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_fill_fence_no_take_profit_market.py
"""
from fake_exchange import bbo, reply, run_all
from hold_exchange import make, tick


async def filled_bid(maker):
    s, c, ex = make("0", maker=maker, join=maker)
    await tick(c, bbo(4000, 4000.5), n=2)
    m = [m for m in ex.msgs if m["type"] == "add_order" and m["params"]["side"] == "BUY"][-1]
    await c._handle_order_response(reply(m, "FILLED", order_id=s.bid_order_id, quantity_remaining=0,
                                         price="3998.8", trade_id="TF1"))
    assert s._fill_fence_pos is not None
    return s, c, ex


async def test_take_profit_crossed_in_the_fence_no_market():
    for maker in (True, False):
        s, c, ex = await filled_bid(maker)
        n = len(ex.sent)
        await tick(c, bbo(4004, 4004.5), n=2)       # take-profit 4002.8 crossed, position message still out
        assert "MARKET" not in ex.sent[n:], (maker, ex.sent[n:])


async def test_stop_loss_crossed_in_the_fence_market():
    s, c, ex = await filled_bid(True)
    n = len(ex.sent)
    await tick(c, bbo(3990, 3990.5), n=2)           # stop-loss 3994.8 crossed
    assert "MARKET" in ex.sent[n:], ex.sent[n:]


if __name__ == "__main__":
    run_all(globals())
