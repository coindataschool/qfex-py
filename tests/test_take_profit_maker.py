"""Maker exit. With take_profit_maker (opt-in: --take-profit-maker, default off) the take-profit of an open
position is a resting ALO order on the exit side at the take-profit price, in the size
of the position, reduce_only — instead of the native TAKE_PROFIT stop and instead of
the BBO MARKET close for the take-profit. The stop-loss is unchanged in both settings.

Cases:  A  ALO rejected / price already reached -> the BBO MARKET close closes
        B  stop-loss fires while the ALO rests  -> ALO cancelled and confirmed before new quotes
        C  ALO fills completely                 -> stop-loss cancelled, maker fill, an exit not an entry
        D  ALO fills partially                  -> stop-loss follows the remaining position
        E  late / aborted answer                -> taken over or cancelled, never doubled
        F  Ctrl+C and disconnect                -> handled like the quotes

Live finding 2026-12-05: all 7 exits ran as MARKET (taker share 50 percent). Prices and
identifiers are invented; nothing here talks to the exchange.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_take_profit_maker.py
"""
import asyncio
import dataclasses
import os
import tempfile
from decimal import Decimal

from qfex2.perpetual_market_making import PerpetualMarketMakingConfig, drain_until_flat
from fake_exchange import SYM, bbo, quiet, reply, run_all, set_position, settle, wire
from test_orphan_fix import make_strategy

BOOK = bbo(4000, 4000.5)
# entry 4000, both spreads 0.1 %: long -> stop 3996 / take-profit 4004, short -> 4004 / 3996
CASES = (("0.01", "SELL", "4004", bbo(4004, 4004.5), bbo(3995.5, 3996)),
         ("-0.01", "BUY", "3996", bbo(3995.5, 3996), bbo(4004, 4004.5)))


def make(pos="0.01", maker=True, alo="ACK"):
    """A strategy holding `pos`; `alo` is the exchange's answer to the exit ALO: a
    status, "ACK_NO_ID" (an ACK without order_id), None (no answer: timeout) or a
    dict sent as err envelope."""
    s, c = make_strategy()
    quiet(s)
    s.cfg = dataclasses.replace(s.cfg, take_profit_maker=maker, take_profit_spread=Decimal("0.001"),
                                stop_loss_spread=Decimal("0.001"))
    c.cfg = dataclasses.replace(c.cfg, order_update_timeout_s=0.05, max_stop_cancel_failures=50)
    s.trading_enabled.set()
    set_position(c, pos)
    c.alo_answer = alo
    c.cancel_answer = "CANCELLED"

    def answer(m):
        p = m.get("params", {})
        if m["type"] == "cancel_stop_order":
            return [{"order_id": p["stop_order_id"], "symbol": SYM, "status": "CANCELLED", "type": "STOP_LOSS",
                     "quantity": 0.01, "quantity_remaining": 0.01}]
        if m["type"] != "add_order":
            return None
        n = len([x for x in c.sent if x["type"] == "add_order"])
        if p["order_type"] == "ALO" and p.get("reduce_only"):
            if c.alo_answer is None:
                return None
            if isinstance(c.alo_answer, dict):
                return [("err", dict(c.alo_answer, incoming_message=m))]
            if c.alo_answer == "ACK_NO_ID":
                return [dict(reply(m, "ACK"), order_id=None)]
            return [reply(m, c.alo_answer, order_id="TP%d" % n if c.alo_answer == "ACK" else "")]
        return [reply(m, "ACK", order_id="%s%d" % (p["order_type"][:2], n))]

    wire(c, answer)

    async def cancel(order_id, symbol):
        c.cancels.append((order_id, symbol))
        if c.cancel_answer is None:
            raise asyncio.TimeoutError()
        return {"final_order_response": {"status": c.cancel_answer, "order_id": order_id}}
    c._send_cancel_and_wait = cancel
    return s, c


async def tick(s, book=BOOK, n=1):
    for _ in range(n):
        await s._tick(book); await settle()


def sent(c, kind, exit_only=None):
    out = [m["params"] for m in c.sent if m["type"] == "add_order" and m["params"]["order_type"] == kind]
    if exit_only is not None:
        out = [p for p in out if bool(p.get("reduce_only")) == exit_only]
    return out


def stop_cancels(c):
    return [m["params"]["stop_order_id"] for m in c.sent if m["type"] == "cancel_stop_order"]


async def fill_exit(c, s, remaining, pos_after):
    """The exit ALO fills down to `remaining`; the position_response follows."""
    p = sent(c, "ALO", True)[-1]
    await c._handle_order_response({
        "order_id": s.tp_alo_order_id, "client_order_id": p["client_order_id"], "symbol": SYM,
        "status": "FILLED", "type": "ALO", "side": p["side"], "quantity": p["quantity"],
        "quantity_remaining": remaining, "price": p["price"], "trade_id": "T-%s" % remaining})
    await settle()


# ---------- items 8, 9, 10 ----------

async def test_take_profit_is_a_resting_reduce_only_alo_on_the_exit_side():
    for pos, side, price, tp_book, _ in CASES:
        s, c = make(pos)
        await tick(s, n=3)
        exits = sent(c, "ALO", True)
        assert len(exits) == 1, (pos, exits)                          # placed once, not every tick
        assert exits[0]["side"] == side and Decimal(str(exits[0]["price"])) == Decimal(price), (pos, exits)
        assert Decimal(str(exits[0]["quantity"])) == Decimal("0.01") and exits[0]["reduce_only"] is True, exits
        assert exits[0]["order_time_in_force"] == "GTC", exits
        assert s.tp_alo_order_id is not None and sent(c, "TAKE_PROFIT") == [], pos   # no native take-profit
        assert sent(c, "ALO", False) == [], pos                       # and no quotes while holding
        await tick(s, tp_book, n=2)                                   # the BBO reaches the take-profit
        assert c.markets == [], (pos, c.markets)                      # no MARKET close: the ALO does the exit


async def test_option_off_keeps_the_native_take_profit_and_the_bbo_close():
    for pos, side, price, tp_book, _ in CASES:
        s, c = make(pos, maker=False)
        await tick(s, n=2)
        assert len(sent(c, "TAKE_PROFIT")) == 1 and sent(c, "ALO") == [] and s.tp_alo_order_id is None, pos
        await tick(s, tp_book)
        assert len(c.markets) == 1 and c.markets[0][0] == side and c.markets[0][2] is True, (pos, c.markets)


async def test_stop_loss_is_unchanged_in_both_settings():
    for maker in (True, False):
        for pos, side, _, _, sl_book in CASES:
            s, c = make(pos, maker=maker)
            await tick(s)
            stops = sent(c, "STOP_LOSS")
            assert len(stops) == 1 and stops[0]["side"] == side and "reduce_only" not in stops[0], (maker, pos, stops)
            await tick(s, sl_book)                                    # BBO through the stop-loss
            assert len(c.markets) == 1 and c.markets[0][0] == side and c.markets[0][2] is True, (maker, pos)


def test_default_off_and_opt_in_flag():
    import bot_supervisor
    import perpetual_maker
    cfg = PerpetualMarketMakingConfig(order_amount=Decimal("0.001"), bid_spread=Decimal("0.0003"),
                                      ask_spread=Decimal("0.0003"))
    assert cfg.take_profit_maker is False
    base = ["--symbol", SYM, "--order-amount", "0.001", "--log-file", "x.log"]
    conf = lambda extra: perpetual_maker.strategy_config_from_args(
        perpetual_maker.build_parser().parse_args(base + extra))
    assert conf([]).take_profit_maker is False and conf(["--take-profit-maker"]).take_profit_maker is True
    for name, argv in bot_supervisor.BOTS.items():                    # the supervisor's lines start without it
        assert perpetual_maker.strategy_config_from_args(
            perpetual_maker.build_parser().parse_args(argv)).take_profit_maker is False, name


async def test_without_the_flag_the_exit_is_as_on_main():
    # the config the command line gives without --take-profit-maker; on main a
    # position gets a native STOP_LOSS and TAKE_PROFIT, and the BBO crossing the
    # take-profit (or the stop-loss) closes with a reduce_only MARKET order — no ALO
    import perpetual_maker
    argv = ["--symbol", SYM, "--order-amount", "0.01", "--log-file", "x.log"]
    cli = perpetual_maker.strategy_config_from_args(perpetual_maker.build_parser().parse_args(argv))
    for pos, side, price, tp_book, sl_book in CASES:
        for book in (tp_book, sl_book):
            s, c = make(pos)
            s.cfg = dataclasses.replace(cli, take_profit_spread=Decimal("0.001"), stop_loss_spread=Decimal("0.001"),
                                        mid_price_underlier_weight=Decimal("0"))
            await tick(s, n=2)
            assert [p["side"] for p in sent(c, "STOP_LOSS")] == [side], (pos, sent(c, "STOP_LOSS"))
            assert [p["side"] for p in sent(c, "TAKE_PROFIT")] == [side], (pos, sent(c, "TAKE_PROFIT"))
            assert sent(c, "ALO") == [] and s.tp_alo_order_id is None, pos
            await tick(s, book)
            assert len(c.markets) == 1 and c.markets[0][0] == side and c.markets[0][2] is True, (pos, c.markets)
            assert sent(c, "ALO") == [], pos


# ---------- case A ----------

async def test_case_a_rejected_alo_falls_back_to_the_bbo_market_close():
    # an ACK without order_id is no refusal (it may rest) — test_exit_alo_ack_without_id.py
    answers = ("REJECTED", {"error_code": "InvalidRequest"})
    for pos, side, _, tp_book, _ in CASES:
        for alo in answers:
            s, c = make(pos, alo=alo)
            await tick(s, n=4)
            assert len(sent(c, "ALO", True)) == 1, (pos, alo)         # not retried every tick
            assert s.tp_alo_order_id is None, (pos, alo)              # nothing counts as resting
            assert len(sent(c, "TAKE_PROFIT")) == 1, (pos, alo)       # the native take-profit is back
            await tick(s, tp_book)
            assert len(c.markets) == 1 and c.markets[0][0] == side and c.markets[0][2] is True, (pos, alo, c.markets)


async def test_case_a_price_already_reached_closes_at_market_without_an_alo():
    for pos, side, _, tp_book, _ in CASES:
        s, c = make(pos)
        await tick(s, tp_book)                                        # first tick: already at the take-profit
        assert len(c.markets) == 1 and c.markets[0][0] == side and c.markets[0][2] is True, (pos, c.markets)
        assert sent(c, "ALO", True) == [], pos


# ---------- case B ----------

async def test_case_b_stop_loss_cancels_the_alo_and_confirms_before_new_quotes():
    for way in ("bbo_close", "native_stop"):
        for pos, side, _, _, sl_book in CASES:
            s, c = make(pos)
            await tick(s)
            tp = s.tp_alo_order_id
            assert tp is not None
            c.cancel_answer = None                                    # the cancel is not confirmed yet
            if way == "bbo_close":
                await tick(s, sl_book)
                assert len(c.markets) == 1, (way, pos)
            set_position(c, "0")                                      # the stop-loss closed the position
            s._exit_guard_pos = None
            await tick(s, n=3)
            assert (tp, SYM) in c.cancels, (way, pos, c.cancels)
            assert sent(c, "ALO", False) == [] and s.tp_alo_order_id == tp, (way, pos)   # no quote before the confirmation
            c.cancel_answer = "CANCELLED"
            await tick(s, n=2)   # this tick's own cancel task confirms it, the next one places
            assert s.tp_alo_order_id is None and len(sent(c, "ALO", False)) == 2, (way, pos)
            assert sent(c, "ALO", True)[-1]["side"] == side and len(sent(c, "ALO", True)) == 1, (way, pos)


async def test_case_b_no_such_order_counts_as_gone_and_other_answers_do_not():
    s, c = make()
    await tick(s)
    set_position(c, "0")
    for answer in ("REJECTED", "RATE_LIMITED", None):
        c.cancel_answer = answer
        await tick(s)
        assert s.tp_alo_order_id is not None and sent(c, "ALO", False) == [], answer
    c.cancel_answer = "NO_SUCH_ORDER"                                 # it filled or is gone
    await tick(s)
    assert s.tp_alo_order_id is None


# ---------- case C ----------

async def test_case_c_full_fill_is_a_maker_exit():
    for pos, side, _, _, _ in CASES:
        s, c = make(pos)
        ledger = os.path.join(tempfile.mkdtemp(), "taker.jsonl")
        s.taker_ledger_file = ledger
        await tick(s)
        stop_id = s.stop_loss_order_id
        await fill_exit(c, s, 0, "0")
        assert s.tp_alo_order_id is None, pos
        assert not os.path.exists(ledger), pos                        # a maker fill: not in the taker ledger
        assert s._fill_fence_pos is None, pos                         # an exit, not a new entry
        await tick(s, n=2)                                            # position_response not here yet
        assert len(sent(c, "ALO", True)) == 1 and c.markets == [], pos   # no second exit meanwhile
        set_position(c, "0")
        await tick(s)
        assert stop_cancels(c) == [stop_id] and s.stop_loss_order_id is None, (pos, stop_cancels(c))
        assert len(sent(c, "ALO", False)) == 2, pos                   # quoting again at once, no fill fence


# ---------- case D ----------

async def test_case_d_partial_fill_moves_the_stop_loss_to_the_remaining_position():
    for pos, side, _, _, _ in CASES:
        s, c = make(pos)
        await tick(s)
        stop_id, tp = s.stop_loss_order_id, s.tp_alo_order_id
        await fill_exit(c, s, 0.006, None)
        await tick(s)                                                 # position_response not here yet: wait
        assert stop_cancels(c) == [] and len(sent(c, "STOP_LOSS")) == 1, pos
        set_position(c, "0.006" if side == "SELL" else "-0.006")
        await tick(s, n=2)
        stops = sent(c, "STOP_LOSS")
        assert stop_cancels(c) == [stop_id] and len(stops) == 2, (pos, stop_cancels(c), stops)
        assert Decimal(str(stops[1]["quantity"])) == Decimal("0.006") and stops[1]["side"] == side, stops
        assert s.tp_alo_order_id == tp and c.cancels == [] and len(sent(c, "ALO", True)) == 1, pos   # the ALO stays


async def test_position_change_replaces_the_alo():
    s, c = make("0.004")                                              # first piece of the entry
    await tick(s)
    tp = s.tp_alo_order_id
    set_position(c, "0.01")                                           # the rest of the entry filled
    await tick(s, n=2)
    exits = sent(c, "ALO", True)
    assert (tp, SYM) in c.cancels and len(exits) == 2, (c.cancels, exits)
    assert Decimal(str(exits[1]["quantity"])) == Decimal("0.01") and s.tp_alo_order_id != tp


# ---------- case E ----------

async def test_case_e_late_ack_is_taken_over_never_doubled():
    for pos, side, _, _, _ in CASES:
        s, c = make(pos, alo=None)                                    # no answer: the placement times out
        await tick(s, n=3)
        assert len(sent(c, "ALO", True)) == 1 and s.tp_alo_order_id is None, pos   # outstanding: not sent again
        p = sent(c, "ALO", True)[0]
        await c._handle_order_response(dict(reply({"params": p}, "ACK", order_id="LATE1")))
        await settle()
        assert s.tp_alo_order_id == "LATE1" and c.cancels == [], (pos, c.cancels)   # taken over, not cancelled
        c.alo_answer = "ACK"
        await tick(s, n=3)
        assert len(sent(c, "ALO", True)) == 1, pos                    # and never a second one


async def test_case_e_late_ack_after_the_position_closed_is_cancelled():
    s, c = make(alo=None)
    await tick(s)
    p = sent(c, "ALO", True)[0]
    set_position(c, "0")                                              # closed meanwhile (stop-loss)
    await tick(s, n=2)
    assert sent(c, "ALO", False) == []                                # its answer is still open: no quotes yet
    await c._handle_order_response(dict(reply({"params": p}, "ACK", order_id="LATE2")))
    await settle(); await tick(s, n=2)
    assert ("LATE2", SYM) in c.cancels and s.tp_alo_order_id is None, c.cancels   # never left resting unmanaged
    assert len(sent(c, "ALO", False)) == 2


async def test_case_e_aborted_wait_and_foreign_late_ack():
    s, c = make(alo=None)
    c.cfg = dataclasses.replace(c.cfg, order_update_timeout_s=5)
    t = asyncio.create_task(s._tick(BOOK))
    await settle(30)
    t.cancel()                                                        # the wait is aborted
    await asyncio.gather(t, return_exceptions=True)
    p = sent(c, "ALO", True)[0]
    await tick(s, n=2)
    assert len(sent(c, "ALO", True)) == 1                             # outstanding: not sent again
    # an ALO that is not the latest exit attempt is cancelled by the client as before
    c._recently_timed_out_oids.insert("foreign")
    await c._handle_order_response({"order_id": "F1", "client_order_id": "foreign", "symbol": SYM,
                                    "status": "ACK", "type": "ALO", "side": "SELL", "quantity": 0.01,
                                    "quantity_remaining": 0.01, "price": 4004, "trade_id": None})
    await settle()
    assert ("F1", SYM) in c.cancels and s.tp_alo_order_id is None
    await c._handle_order_response(dict(reply({"params": p}, "ACK", order_id="LATE3")))
    await settle()
    assert s.tp_alo_order_id == "LATE3" and ("LATE3", SYM) not in c.cancels


async def test_case_e_fill_before_the_ack_is_not_tracked_as_resting():
    s, c = make()
    orig = c._enqueue_trade

    async def enqueue(m):                                             # the fill overtakes the ACK
        if m["type"] == "add_order" and m["params"].get("reduce_only"):
            c.sent.append(m)
            fill = dict(reply(m, "FILLED", order_id="TPF"), quantity_remaining=0, trade_id="T1")
            asyncio.get_running_loop().create_task(c._handle_order_response(fill))
            return
        await orig(m)
    c._enqueue_trade = enqueue
    await tick(s)
    assert s.tp_alo_order_id is None and c.cancels == []
    await tick(s, n=2)
    assert len(sent(c, "ALO", True)) == 1                             # the position update is awaited, no second exit


# ---------- case F ----------

async def test_case_f_stop_cancels_the_alo_like_the_quotes():
    s, c = make()
    await tick(s)
    tp = s.tp_alo_order_id
    assert ("TAKE_PROFIT_ALO", tp) in s.resting_alo_orders()          # what Ctrl+C cancels with cancel_order
    s.draining = True                                                 # first signal with a position: drain
    await tick(s, n=2)
    assert s.tp_alo_order_id == tp and c.cancels == []                # the position keeps its exits
    set_position(c, "0")
    stopped = []
    task = asyncio.create_task(drain_until_flat(c, s, SYM, lambda: stopped.append(1), poll_s=0.01, confirm_s=0.01))
    c.cancel_answer = None
    await asyncio.sleep(0.1)
    assert not stopped and (tp, SYM) in c.cancels                     # not done while the ALO may still rest
    c.cancel_answer = "CANCELLED"
    await asyncio.wait_for(task, 2)
    assert stopped and s.tp_alo_order_id is None


async def test_case_f_reconnect_rechecks_the_alo_and_places_it_again():
    for pos, side, _, _, _ in CASES:
        s, c = make(pos)
        await tick(s)
        tp = s.tp_alo_order_id
        c.cancel_answer = "NO_SUCH_ORDER"                             # cancel_on_disconnect removed it
        await s.on_trade_reconnected()
        assert (tp, SYM) in c.cancels and s.tp_alo_order_id is None, pos
        c.cancel_answer = "CANCELLED"
        await tick(s)
        assert len(sent(c, "ALO", True)) == 2 and s.tp_alo_order_id not in (None, tp), pos   # the position is as before
    s, c = make()
    await tick(s)
    tp = s.tp_alo_order_id
    c.cancel_answer = None                                            # the re-check gets no answer
    await s.on_trade_reconnected()
    await tick(s, n=2)
    assert s.tp_alo_order_id == tp and len(sent(c, "ALO", True)) == 1   # stays tracked, no duplicate


async def test_late_gone_answer_clears_the_alo():
    s, c = make()
    await tick(s)
    tp = s.tp_alo_order_id
    await s.on_order_gone(tp, {"order_id": tp, "status": "CANCELLED", "symbol": SYM})
    assert s.tp_alo_order_id is None
    await tick(s)
    assert len(sent(c, "ALO", True)) == 2


if __name__ == "__main__":
    run_all(globals())
