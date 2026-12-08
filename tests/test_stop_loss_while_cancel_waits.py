"""No BBO tick at or beyond the stop-loss trigger is lost while the cancel of the
exit ALO waits for its answer. The tick never awaits that cancel (it runs as its own
task), so the market-data path never waits for the exchange: the cancel answer is held
back, a tick through the stop-loss arrives, then a tick back above it — the reduce_only
MARKET close still goes out. Prices and identifiers are invented.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_stop_loss_while_cancel_waits.py
"""
import asyncio
from decimal import Decimal

from fake_exchange import bbo, run_all, set_position, settle
import test_take_profit_maker as tp_maker

# entry 4000, stop-loss 3996 (long) / 4004 (short)
CASES = (("0.004", "0.01", "SELL", bbo(3995.5, 3996), bbo(3999, 3999.5)),
         ("-0.004", "-0.01", "BUY", bbo(4004, 4004.5), bbo(4000.5, 4001)))


async def run_case(first, now, side, through, back, cancel):
    s, c = tp_maker.make(first)
    await tp_maker.tick(s)                                     # stop-loss and exit ALO for the first piece
    assert s.tp_alo_order_id is not None
    release = asyncio.Event()

    async def held(order_id, symbol):                     # the cancel answer is held back
        c.cancels.append((order_id, symbol))
        await release.wait()
        if cancel == "timeout":
            raise asyncio.TimeoutError()
        return {"final_order_response": {"status": cancel, "order_id": order_id}}
    c._send_cancel_and_wait = held
    set_position(c, now)                                  # the rest of the entry filled: the ALO is renewed
    for book in (tp_maker.BOOK, through, back):                # through the market-data path, one after the other
        c._dispatch_bbo(book)
        await settle(20)
    closes = [m for m in c.markets if m[0] == side and Decimal(str(m[1])) == abs(Decimal(now)) and m[2] is True]
    release.set(); await settle(20)
    return closes, c


async def test_stop_loss_tick_is_not_lost_while_the_cancel_waits():
    for first, now, side, through, back in CASES:
        for cancel in ("CANCELLED", "timeout", "REJECTED"):   # answered, no answer, refused
            closes, c = await run_case(first, now, side, through, back, cancel)
            assert len(closes) == 1, (first, cancel, c.markets)
            assert c.cancels, (first, cancel)                 # the renewal's cancel did start


async def test_without_a_stop_loss_tick_nothing_is_closed():
    for first, now, side, through, back in CASES:
        closes, c = await run_case(first, now, side, tp_maker.BOOK, back, "CANCELLED")
        assert closes == [] and c.markets == [], (first, c.markets)


if __name__ == "__main__":
    run_all(globals())
