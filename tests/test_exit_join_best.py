"""Exit at the best price of the own side. If the take-profit price is already
crossed before the take-profit ALO rests (maker-exit case A), the bot no longer closes at
MARKET: it places a reduce_only ALO at the best price of its own exit side (exit SELL
at the best ask, exit BUY at the best bid) while that price is on the profit side of
the entry, follows it with order_refresh_tolerance (cancel, confirmed, then place) and
retries once one tick further away after a rejection.
Option exit_join_best, default on; off is the behaviour before.

Live finding 2026-12-05/06: 6 of 9 take-profit exits ran as BBO MARKET close because
the price had crossed the take-profit before the ALO stood. Prices are invented.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_exit_join_best.py
"""
import dataclasses
from decimal import Decimal

from qfex2.models import BBO, Side, SymbolRefdata
from qfex2.perpetual_market_making import PerpetualMarketMakingConfig
from fake_exchange import SYM, bbo, reply, run_all, set_position, settle, wire
import test_take_profit_maker as tp_maker
from test_take_profit_maker import fill_exit, sent, stop_cancels, tick

# entry 4000, take-profit 4004 (long) / 3996 (short), stop-loss 3996 / 4004.
# (position, exit side, crossed book, joined price, book moved back, its price, stop-loss book)
CASES = (("0.01", "SELL", bbo(4004, 4004.5), "4004.5", bbo(4002, 4002.5), "4002.5", bbo(3995.5, 3996)),
         ("-0.01", "BUY", bbo(3995.5, 3996), "3995.5", bbo(3997.5, 3998), "3997.5", bbo(4004, 4004.5)))


def make(pos="0.01", join=True, answers=(), tick_size="0.1"):
    """tp_maker.make with exit_join_best; `answers` are the exchange's answers to the
    first exit ALOs in order (then ACK): a status or None for no answer."""
    s, c = tp_maker.make(pos)
    s.cfg = dataclasses.replace(s.cfg, exit_join_best=join)
    if tick_size is not None:
        fields = {f.name: Decimal("1") for f in dataclasses.fields(SymbolRefdata)}
        fields.update(symbol=SYM, tick_size=Decimal(tick_size))
        c.refdata_by_symbol[SYM] = SymbolRefdata(**fields)
    c.alo_answers = list(answers)

    def answer(m):
        p = m.get("params", {})
        if m["type"] == "cancel_stop_order":
            return [{"order_id": p["stop_order_id"], "symbol": SYM, "status": "CANCELLED", "type": "STOP_LOSS",
                     "quantity": 0.01, "quantity_remaining": 0.01}]
        if m["type"] != "add_order":
            return None
        n = len([x for x in c.sent if x["type"] == "add_order"])
        if p["order_type"] == "ALO" and p.get("reduce_only"):
            status = c.alo_answers.pop(0) if c.alo_answers else "ACK"
            if status is None:
                return None
            return [reply(m, status, order_id="TP%d" % n if status == "ACK" else "")]
        return [reply(m, "ACK", order_id="%s%d" % (p["order_type"][:2], n))]

    wire(c, answer)
    return s, c


def exits(c):
    return sent(c, "ALO", True)


def px(p):
    return Decimal(str(p["price"]))


# ---------- item 3 ----------

async def test_crossed_take_profit_joins_the_best_price_of_the_exit_side():
    for pos, side, crossed, joined, _, _, _ in CASES:
        s, c = make(pos)
        await tick(s, crossed, n=3)
        assert c.markets == [], (pos, c.markets)                       # no MARKET close
        assert len(exits(c)) == 1, (pos, exits(c))                     # one ALO, not one per tick
        e = exits(c)[0]
        assert e["side"] == side and px(e) == Decimal(joined) and e["reduce_only"] is True, (pos, e)
        assert Decimal(str(e["quantity"])) == Decimal("0.01") and s.tp_alo_order_id is not None, (pos, e)
        assert len(sent(c, "STOP_LOSS")) == 1 and sent(c, "TAKE_PROFIT") == [], pos


async def test_flat_places_no_exit_order():
    s, c = make("0")
    await tick(s, CASES[0][2], n=2)
    assert exits(c) == [] and c.markets == [] and len(sent(c, "ALO", False)) == 2


# ---------- item 4 ----------

async def test_best_price_not_on_the_profit_side_keeps_the_market_close():
    # only a crossed book can show the take-profit reached and the own side not in profit
    for pos, side, book in (("0.01", "SELL", bbo(4004, 3999.5)), ("-0.01", "BUY", bbo(4000.5, 3996))):
        s, c = make(pos)
        await tick(s, book)
        assert len(c.markets) == 1 and c.markets[0][0] == side and c.markets[0][2] is True, (pos, c.markets)
        assert exits(c) == [], pos


async def test_case19_21_unusable_best_price_is_never_a_join_price():
    s, c = make()
    avg = Decimal("4000")
    for bad in (None, Decimal("0"), Decimal("-1"), Decimal("NaN"), Decimal("Infinity"), "4004.5", 4004.5):
        book = BBO(symbol=SYM, bid_px=bad, bid_qty=Decimal("1"), ask_px=bad, ask_qty=Decimal("1"))
        assert s._exit_join_price(book, Side.SELL, avg) is None, bad
        assert s._exit_join_price(book, Side.BUY, avg) is None, bad
    assert s._exit_join_price(bbo(4004, 4004.5), Side.SELL, avg) == Decimal("4004.5")
    assert s._exit_join_price(bbo(3995.5, 3996), Side.BUY, avg) == Decimal("3995.5")
    assert s._exit_join_price(bbo(3999, 4000), Side.SELL, avg) is None        # at the entry: no profit
    assert s._exit_join_price(bbo(4000, 4001), Side.BUY, avg) is None


async def test_one_sided_or_empty_book_changes_nothing():
    for pos, side, crossed, joined, _, _, _ in CASES:
        s, c = make(pos)
        await tick(s, crossed)
        n = len(c.sent)
        # one-sided prices inside both stops — a closing side through the stop
        # closes (test_one_sided_book_stop_loss.py)
        for bid, ask in ((None, Decimal("4001")), (Decimal("3999"), None), (None, None)):
            await s.on_bbo(BBO(symbol=SYM, bid_px=bid, bid_qty=None if bid is None else Decimal("1"),
                               ask_px=ask, ask_qty=None if ask is None else Decimal("1")))
            await settle()
        assert len(c.sent) == n and c.cancels == [] and c.markets == [], (pos, c.sent[n:])
        assert s.tp_alo_order_id is not None, pos


# ---------- item 5 ----------

async def test_exit_order_follows_the_best_price_after_a_confirmed_cancel():
    for pos, side, crossed, joined, back, back_px, _ in CASES:
        s, c = make(pos)
        await tick(s, crossed)
        first = s.tp_alo_order_id
        near = bbo(crossed.bid_px + Decimal("0.2"), crossed.ask_px + Decimal("0.2"))
        await tick(s, near, n=2)                                       # 0.5 bps: within the tolerance (2 bps)
        assert c.cancels == [] and len(exits(c)) == 1, (pos, c.cancels)
        c.cancel_answer = None                                         # the cancel is not confirmed
        await tick(s, back, n=2)                                       # 5 bps away, still in profit
        assert (first, SYM) in c.cancels and len(exits(c)) == 1, (pos, c.cancels, exits(c))
        c.cancel_answer = "CANCELLED"
        await tick(s, back, n=2)   # this tick's own cancel task confirms it, the next one places
        assert len(exits(c)) == 2 and px(exits(c)[1]) == Decimal(back_px), (pos, exits(c))
        assert exits(c)[1]["side"] == side and s.tp_alo_order_id not in (None, first), pos
        assert c.markets == [], pos


async def test_leaving_the_profit_side_goes_back_to_the_take_profit_price():
    for pos, side, crossed, joined, _, _, _ in CASES:
        s, c = make(pos)
        await tick(s, crossed)
        first = s.tp_alo_order_id
        await tick(s, bbo(3999.3, 3999.8) if side == "SELL" else bbo(4000.2, 4000.7), n=2)
        assert (first, SYM) in c.cancels and c.markets == [], (pos, c.cancels)
        assert len(exits(c)) == 2 and px(exits(c)[1]) == Decimal("4004" if side == "SELL" else "3996"), exits(c)


async def test_partial_fill_keeps_following_for_the_rest():
    for pos, side, crossed, joined, back, back_px, _ in CASES:
        s, c = make(pos)
        await tick(s, crossed)
        first = s.tp_alo_order_id
        await fill_exit(c, s, 0.006, None)
        set_position(c, "0.006" if side == "SELL" else "-0.006")
        await tick(s, crossed, n=2)
        assert s.tp_alo_order_id == first and c.cancels == [] and len(exits(c)) == 1, (pos, c.cancels)
        stops = sent(c, "STOP_LOSS")
        assert len(stops) == 2 and Decimal(str(stops[1]["quantity"])) == Decimal("0.006"), (pos, stops)
        await tick(s, back, n=2)                                       # the rest still follows
        assert len(exits(c)) == 2 and px(exits(c)[1]) == Decimal(back_px), (pos, exits(c))
        assert Decimal(str(exits(c)[1]["quantity"])) == Decimal("0.006") and c.markets == [], pos


# ---------- item 6 ----------

async def test_rejected_join_is_placed_once_one_tick_further_away():
    for pos, side, crossed, joined, _, _, _ in CASES:
        further = Decimal(joined) + (Decimal("0.1") if side == "SELL" else Decimal("-0.1"))
        s, c = make(pos, answers=["REJECTED"])
        await tick(s, crossed, n=3)
        assert [px(e) for e in exits(c)] == [Decimal(joined), further], (pos, exits(c))
        assert s.tp_alo_order_id is not None and c.markets == [], pos

        s, c = make(pos, answers=["REJECTED", "REJECTED"])             # the second one fails too
        await tick(s, crossed)
        assert len(exits(c)) == 2 and c.markets == [] and s.tp_alo_order_id is None, (pos, exits(c))
        await tick(s, crossed, n=2)
        assert len(exits(c)) == 2, pos                                 # no third one
        assert len(c.markets) == 1 and c.markets[0][0] == side and c.markets[0][2] is True, (pos, c.markets)

        s, c = make(pos, answers=["REJECTED"], tick_size=None)         # tick size unknown: no guess
        await tick(s, crossed, n=2)
        assert len(exits(c)) == 1 and len(c.markets) == 1, (pos, exits(c), c.markets)


async def test_unanswered_join_is_not_sent_again_and_not_closed_at_market():
    for pos, side, crossed, joined, _, _, _ in CASES:
        s, c = make(pos, answers=[None])
        await tick(s, crossed, n=3)
        assert len(exits(c)) == 1 and c.markets == [], (pos, exits(c), c.markets)


# item 7 (cancel confirmed before the stop-loss MARKET close) was taken back:
# see test_stop_loss_never_waits.py


# ---------- item 8 ----------

async def test_option_off_closes_at_market_as_before():
    for pos, side, crossed, _, _, _, sl_book in CASES:
        s, c = make(pos, join=False)
        await tick(s, crossed)
        assert len(c.markets) == 1 and c.markets[0][0] == side and exits(c) == [], (pos, c.markets)
        s, c = make(pos, join=False)                                   # and the stop-loss does not wait
        await tick(s, tp_maker.BOOK)
        c.cancel_answer = None
        await tick(s, sl_book)
        assert len(c.markets) == 1, pos


def test_default_command_line_and_supervisor():
    import bot_supervisor
    import perpetual_maker
    cfg = PerpetualMarketMakingConfig(order_amount=Decimal("0.001"), bid_spread=Decimal("0.0003"),
                                      ask_spread=Decimal("0.0003"))
    assert cfg.exit_join_best is True
    base = ["--symbol", SYM, "--order-amount", "0.001", "--log-file", "x.log"]
    conf = lambda extra: perpetual_maker.strategy_config_from_args(
        perpetual_maker.build_parser().parse_args(base + extra))
    assert conf([]).exit_join_best is True and conf(["--exit-join-best"]).exit_join_best is True
    assert conf(["--no-exit-join-best"]).exit_join_best is False
    for name, argv in bot_supervisor.BOTS.items():
        assert perpetual_maker.strategy_config_from_args(
            perpetual_maker.build_parser().parse_args(argv)).exit_join_best is True, name


if __name__ == "__main__":
    run_all(globals())
