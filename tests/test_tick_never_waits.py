"""The bot's stop-loss never waits for the exchange's
answer to another order. Placing, cancelling and renewing native stops, the exit ALO,
quotes, the excess trim and every cancel run as their own task; the tick only checks
the stop-loss on the book and sends its MARKET close. One test per place where a tick
used to wait: the exchange leaves exactly that request unanswered (it would time out
after TIMEOUT), the book then falls through the stop-loss, and the MARKET close must
go out at once, through the real BBO dispatch (on_bbo). Invented prices and ids.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_tick_never_waits.py
"""
import asyncio
import dataclasses
import time
from decimal import Decimal

from qfex2.perpetual_market_making import drain_until_flat
from fake_exchange import SYM, bbo, quiet, reply, run_all, set_position, settle, wire
from test_orphan_fix import make_strategy

TIMEOUT = 1.0          # order_update_timeout_s here; an unanswered request waits this long
FAST = 0.3             # the MARKET close must go out well before that
BOOK = bbo(4000, 4000.5)
SL_LONG = bbo(3990, 3990.5)      # long 0.01 at 4000: stop-loss 3996 crossed


def make(pos="0.01", maker=False, silent=(), hang_market_qty=None):
    """`silent`: request kinds left unanswered — add_order by order type
    ("STOP_LOSS", "ALO", "ALO_EXIT"), "cancel_stop_order", "cancel_order".
    hang_market_qty: a MARKET of exactly this size gets no answer."""
    s, c = make_strategy()
    quiet(s)
    s.cfg = dataclasses.replace(s.cfg, take_profit_maker=maker, take_profit_spread=Decimal("0.001"),
                                stop_loss_spread=Decimal("0.001"))
    c.cfg = dataclasses.replace(c.cfg, order_update_timeout_s=TIMEOUT, max_stop_cancel_failures=50)
    s.trading_enabled.set()
    set_position(c, pos)
    c.silent = set(silent)

    def answer(m):
        p = m.get("params", {})
        kind = m["type"]
        if kind == "add_order":
            kind = p["order_type"] + ("_EXIT" if p["order_type"] == "ALO" and p.get("reduce_only") else "")
        if kind in c.silent:
            return None
        if m["type"] == "cancel_stop_order":
            return [{"order_id": p["stop_order_id"], "symbol": SYM, "status": "CANCELLED", "type": "STOP_LOSS",
                     "quantity": 0.01, "quantity_remaining": 0.01}]
        if m["type"] == "add_order":
            return [reply(m, "ACK", order_id="%s%d" % (p["order_type"][:2], len(c.sent)))]
        return None
    wire(c, answer)

    async def cancel(order_id, symbol):
        c.cancels.append((order_id, symbol))
        if "cancel_order" in c.silent:
            await asyncio.sleep(TIMEOUT)
            raise asyncio.TimeoutError()
        return {"final_order_response": {"status": "CANCELLED", "order_id": order_id}}
    c._send_cancel_and_wait = cancel
    c.markets = []

    async def market(symbol, side, quantity, reduce_only=None, client_order_id=None):
        c.markets.append((getattr(side, "value", side), Decimal(str(quantity)), reduce_only, time.monotonic()))
        if hang_market_qty is not None and Decimal(str(quantity)) == Decimal(hang_market_qty):
            await asyncio.sleep(TIMEOUT)
            raise asyncio.TimeoutError()
        return {"final_order_response": {"status": "FILLED", "price": "3990"}}
    c.send_market = market
    return s, c


async def ticks(c, book=BOOK, n=3):
    for _ in range(n):
        c._dispatch_bbo(book)
        await asyncio.sleep(0.02)


async def close_goes_out_at_once(c, qty="0.01", book=SL_LONG, side="SELL"):
    """Feeds the stop-loss book through on_bbo; returns seconds until a reduce_only MARKET
    `side` of `qty` went out (fails the test if it does not within FAST)."""
    n, t0 = len(c.markets), time.monotonic()
    while time.monotonic() - t0 < 2 * TIMEOUT:
        c._dispatch_bbo(book)
        await asyncio.sleep(0.01)
        hits = [m for m in c.markets[n:] if m[0] == side and m[1] == Decimal(qty) and m[2] is True]
        if hits:
            dt = hits[0][3] - t0
            assert dt < FAST, dt
            return dt
    raise AssertionError("no MARKET close within %.1f s: %s" % (2 * TIMEOUT, c.markets))


# ---------- holding a position ----------

async def test_stale_stop_renewal_cancel_unanswered():          # cancel_stop_order without answer
    s, c = make("0.005")
    await ticks(c)                                               # stop-loss for 0.005 rests
    assert s.stop_loss_order_id is not None
    c.silent.add("cancel_stop_order")
    set_position(c, "0.01")                                      # second partial fill: renewal due
    await ticks(c, n=1)
    await close_goes_out_at_once(c)


async def test_stale_stop_renewal_new_stop_unanswered():        # cancel answered, new STOP_LOSS not
    s, c = make("0.005")
    await ticks(c)
    c.silent.add("STOP_LOSS")
    set_position(c, "0.01")
    await ticks(c, n=1)
    await close_goes_out_at_once(c)


async def test_first_stop_placement_unanswered():               # a missing leg is placed
    s, c = make("0.01", silent=("STOP_LOSS",))
    await ticks(c, n=1)
    await close_goes_out_at_once(c)


async def test_renewal_on_changed_qty_cancel_unanswered():      # _maybe_renew_stop_orders
    s, c = make("0.01")
    await ticks(c)
    assert s.stop_loss_order_id is not None
    c.silent.add("cancel_stop_order")
    s._stop_orders_qty = Decimal("0.02")                         # resting pair recorded for another size
    await ticks(c, n=1)
    await close_goes_out_at_once(c)


async def test_exit_alo_placement_unanswered():                 # maker take-profit placement
    s, c = make("0.01", maker=True, silent=("ALO_EXIT",))
    await ticks(c, n=1)
    await close_goes_out_at_once(c)


async def test_excess_trim_market_unanswered():                 # the trim MARKET of the excess
    s, c = make("0.03", hang_market_qty="0.02")
    await ticks(c, n=1)
    assert any(m[1] == Decimal("0.02") for m in c.markets), c.markets
    await close_goes_out_at_once(c, qty="0.03")


async def test_stop_cancel_after_a_close_unanswered():          # cancel of the stops after a filled close
    s, c = make("0.01")
    await ticks(c)
    c.silent.add("cancel_stop_order")
    await close_goes_out_at_once(c)                              # closes, then cancels the stops (no answer)
    set_position(c, "-0.01")                                     # a new short position, stop-loss 4004
    await close_goes_out_at_once(c, book=bbo(4010, 4010.5), side="BUY")


# ---------- flat: the tick used to wait before a position could be managed ----------

async def flat_then_position(c, s):
    set_position(c, "0.01")
    await close_goes_out_at_once(c)


async def test_flat_quote_placement_unanswered():               # ALO quote placement
    s, c = make("0", silent=("ALO",))
    await ticks(c, n=1)
    await flat_then_position(c, s)


async def test_flat_stale_quote_cancel_unanswered():            # _quote cancels a stale quote
    s, c = make("0")
    await ticks(c)
    assert s.bid_order_id is not None
    c.silent.add("cancel_order")
    await ticks(c, bbo(4010, 4010.5), n=1)                       # quotes stale: cancel without answer
    await flat_then_position(c, s)


async def test_flat_pause_cancel_unanswered():                  # pause/drain/mark gate pull the quotes
    s, c = make("0")
    await ticks(c)
    c.silent.add("cancel_order")
    s.draining = True
    await ticks(c, n=1)
    await flat_then_position(c, s)


async def test_flat_leftover_stop_cancel_unanswered():          # a stop left from a closed position
    s, c = make("0.01")
    await ticks(c)
    assert s.stop_loss_order_id is not None
    c.silent.add("cancel_stop_order")
    set_position(c, "0")
    await ticks(c, n=1)
    await flat_then_position(c, s)


async def test_flat_background_quote_cancel_unanswered():       # flat waited for the background quote cancel
    s, c = make("0")
    await ticks(c)
    c.silent.add("cancel_order")
    set_position(c, "0.01")
    await ticks(c, n=1)                                          # position: quotes cancelled in the background
    set_position(c, "0")
    await ticks(c, n=1)                                          # flat: waited for that cancel
    await flat_then_position(c, s)


async def test_one_sided_tick_cancel_unanswered():              # one-sided book, pause mode
    s, c = make("0")
    await ticks(c)
    c.silent.add("cancel_order")
    s._order_error_paused_until = time.monotonic() + 60          # a breaker cause is active
    c._dispatch_bbo(dataclasses.replace(bbo(4000, 4000.5), ask_px=None))
    await asyncio.sleep(0.02)
    await flat_then_position(c, s)


async def test_drain_quote_cancel_unanswered():                 # drain_cancel_quotes from the drain task
    s, c = make("0")
    await ticks(c)
    c.silent.add("cancel_order")
    stopped = []
    t = asyncio.create_task(drain_until_flat(c, s, SYM, lambda: stopped.append(1), poll_s=0.01, confirm_s=0.01))
    await asyncio.sleep(0.05)                                    # the drain is cancelling the quotes
    await flat_then_position(c, s)
    t.cancel()
    await asyncio.gather(t, return_exceptions=True)


# ---------- hard-stop mode ----------

async def test_hard_stop_emergency_close_does_not_wait_for_its_cancels():
    s, c = make("0.01")
    await ticks(c)
    c.silent.add("cancel_stop_order")
    s.cfg = dataclasses.replace(s.cfg, breaker_hard_stop=True)
    s._order_error_paused_until = None
    c._mark_price_deviation_streak[SYM] = c.cfg.mark_price_deviation_streak_required   # mark price broken
    n, t0 = len(c.markets), time.monotonic()
    await ticks(c, n=1)
    for _ in range(int(FAST / 0.01)):
        if c.markets[n:]:
            break
        await asyncio.sleep(0.01)
    assert c.markets[n:] and c.markets[n][3] - t0 < FAST, c.markets[n:]


if __name__ == "__main__":
    run_all(globals())
