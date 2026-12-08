"""Regression tests for a batch of reported issues: order-error breaker
inputs, late/abandoned orders, cancel answers, reconnect state, fill
accounting, leverage answers and malformed input.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_report_fixes.py
"""
import argparse
import asyncio
import datetime as dt
import importlib
import json
import logging
import os
import tempfile
import time
import types
from decimal import Decimal

from test_orphan_fix import make_client, make_strategy, orsp, settle

import qfex2.base_client as base_client_module
from qfex2.base_client import QFEXTradeError
from qfex2.models import BBO, PositionState, Side

SYM = "GOLD-USD"
QUIET = BBO(symbol=SYM, bid_px=Decimal("3999.5"), bid_qty=Decimal("1"),
            ask_px=Decimal("4000.5"), ask_qty=Decimal("1"))


def resp(oid, status, rem, qty=0.01, typ="ALO", coid="", symbol=SYM, trade_id="t1"):
    return {"order_id": oid, "client_order_id": coid, "symbol": symbol, "status": status,
            "type": typ, "quantity": qty, "quantity_remaining": rem, "price": 4000.0,
            "side": "BUY", "trade_id": trade_id}


class _FillRecorder:
    def __init__(self):
        self.fills = []

    async def on_fill(self, f):
        self.fills.append(f["filled_qty_delta"])

    async def on_stop_order_resolved(self, oid, o):
        pass


# ---------- 1. order-error breaker sees rejections ----------

async def test_breaker_counts_rejected_order_responses():
    s, c = make_strategy()
    for i in range(c.cfg.order_error_streak_required):
        # a quote that would have crossed the book: routine, not counted
        await c._handle_order_response(resp(f"alo-{i}", "REJECTED", 0.0, coid=f"a{i}"))
    assert s._order_error_streak == 0
    for i in range(c.cfg.order_error_streak_required):
        await c._handle_order_response(resp(f"oid-{i}", "REJECTED", 0.0, typ="MARKET", coid=f"c{i}"))
    assert s._order_error_paused_until is not None, s._order_error_streak


async def test_breaker_counts_err_envelopes_and_ignores_other_symbols():
    s, c = make_strategy()
    err = {"error_code": "ServerError", "message": "unexpected error",
           "incoming_message": {"type": "cancel_stop_order", "params": {"stop_order_id": "x"}}}
    other = {"error_code": "ServerError", "message": "unexpected error",
             "incoming_message": {"type": "add_order", "params": {"symbol": "OTHER-USD"}}}
    await c._handle_trade_error(other)
    await c._handle_order_response(resp("o9", "REJECTED", 0.0, symbol="OTHER-USD"))
    await c._handle_order_response(resp("o8", "NO_SUCH_ORDER", 0.0))      # neutral
    assert s._order_error_streak == 0
    for _ in range(c.cfg.order_error_streak_required):
        await c._handle_trade_error(err)
    assert s._order_error_paused_until is not None
    await c._handle_order_response(resp("o7", "ACK", 0.01))
    assert s._order_error_streak == 0


async def test_breaker_hard_stop_runs_shutdown_off_the_reader():
    s, c = make_strategy()
    object.__setattr__(s.cfg, "breaker_hard_stop", True)
    calls = []
    async def fake_shutdown():
        calls.append(1)
    s._handle_order_error_streak_broken = fake_shutdown
    for i in range(c.cfg.order_error_streak_required + 2):
        await c._handle_order_response(resp(f"oid-{i}", "INVALID_QUANTITY", 0.0))
    await settle()
    assert calls == [1], calls                       # once, even with more rejections after
    assert s._price_feed_circuit_breaker_tripped


# ---------- 2. late stop-order ACK is cancelled ----------

async def test_late_stop_ack_is_cancelled_via_stop_registry():
    c = make_client()
    c.stop_cancels = []
    async def fake_stop_cancel(order_id):
        c.stop_cancels.append(order_id)
        return {"final_order_response": {"status": "CANCELLED"}}
    c._send_stop_cancel_and_wait = fake_stop_cancel
    for typ in ("STOP_LOSS", "TAKE_PROFIT"):
        c._recently_timed_out_oids.insert("coid-" + typ)
        await c._handle_order_response(orsp("coid-" + typ, typ=typ, oid="oid-" + typ))
    await settle()
    assert c.stop_cancels == ["oid-STOP_LOSS", "oid-TAKE_PROFIT"], c.stop_cancels
    assert c.cancels == []


async def test_orphan_cancel_retries_on_rejected_answer():
    c = make_client()
    answers = ["REJECTED", "CANCELLED"]
    async def cancel(order_id, symbol):
        return {"final_order_response": {"status": answers.pop(0)}}
    c._send_cancel_and_wait = cancel
    sleeps = []
    real_sleep = asyncio.sleep
    async def fast_sleep(d):
        sleeps.append(d)
        await real_sleep(0)
    base_client_module.asyncio.sleep = fast_sleep
    try:
        await c._cancel_orphan("oid-1", SYM)
    finally:
        base_client_module.asyncio.sleep = real_sleep
    assert answers == [], answers                    # asked again after REJECTED


# ---------- 3. INVALID_QUANTITY / INVALID_PRICE resolve an ALO wait ----------

async def test_alo_invalid_quantity_resolves_immediately():
    c = make_client()
    for status in ("INVALID_QUANTITY", "INVALID_PRICE"):
        task = asyncio.create_task(c.send_gtc_alo(SYM, Side.BUY, Decimal("0.01"), Decimal("4000")))
        await settle()
        coid = c._trade_out_q.get_nowait()["params"]["client_order_id"]
        await c._handle_order_response(resp("", status, 0.0, coid=coid))
        result = await asyncio.wait_for(task, timeout=1.0)
        assert result["final_order_response"]["status"] == status


# ---------- 4. --quote-pause-spread none ----------

def test_quote_pause_spread_accepts_none():
    import perpetual_maker
    parse = perpetual_maker.decimal_or_none
    assert parse("none") is None and parse("None") is None
    assert parse("0.003") == Decimal("0.003")
    for bad in ("abc", "nan", "inf"):
        try:
            parse(bad)
        except argparse.ArgumentTypeError:
            continue
        raise AssertionError(f"accepted {bad!r}")


# ---------- 5. finished orders are dropped from fill tracking ----------

async def test_finished_order_tracking_is_swept():
    c = make_client()
    await c._handle_order_response(resp("done", "ACK", 0.01, trade_id=None))
    await c._handle_order_response(resp("done", "FILLED", 0.0))
    await c._handle_order_response(resp("live", "ACK", 0.01, trade_id=None))
    assert "done" in c._order_last_remaining
    real = time.monotonic
    base_client_module.time.monotonic = lambda: real() + 3 * 3600
    try:
        await c._handle_order_response(resp("other", "ACK", 0.01, trade_id=None))
    finally:
        base_client_module.time.monotonic = real
    assert "done" not in c._order_last_remaining
    assert "live" in c._order_last_remaining          # still resting: kept


# ---------- 6. a cancel that wasn't done keeps the order tracked ----------

async def test_rejected_quote_cancel_keeps_tracking():
    s, c = make_strategy()
    s.bid_order_id, s.bid_price = "bid-1", Decimal("3999")
    async def reject(order_id, symbol):
        return {"final_order_response": {"status": "REJECTED"}}
    c.cancel_order = reject
    status = await s._cancel_side(Side.BUY)
    assert status == "REJECTED"
    assert s.bid_order_id == "bid-1" and s.bid_price == Decimal("3999")


async def test_rejected_stop_cancel_keeps_tracking():
    s, c = make_strategy()
    s.stop_loss_order_id, s.stop_loss_trigger_price = "sl-1", Decimal("3990")
    async def reject(order_id):
        return {"final_order_response": {"status": "REJECTED"}}
    c.cancel_stop_order = reject
    await s._cancel_stop_orders_if_any()
    assert s.stop_loss_order_id == "sl-1"


async def test_rate_limited_recheck_after_reconnect_keeps_tracking():
    s, c = make_strategy()
    s.stop_loss_order_id, s.stop_loss_trigger_price = "sl-1", Decimal("3990")
    async def limited(order_id):
        raise QFEXTradeError({"error_code": "RateLimited", "message": "slow down"})
    c.cancel_stop_order = limited
    await s._reverify_stops_after_reconnect()
    assert s.stop_loss_order_id == "sl-1"


# ---------- 7. position snapshots don't survive a reconnect ----------

class _FakeWS:
    def __init__(self, messages):
        self._messages = list(messages)
        self.sent = []

    async def send(self, m):
        self.sent.append(m)

    async def recv(self):
        return json.dumps({"authenticated": True})

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self._messages:
            raise StopAsyncIteration
        return json.dumps(self._messages.pop(0))


class _FakeConnect:
    def __init__(self, ws):
        self.ws = ws

    async def __aenter__(self):
        return self.ws

    async def __aexit__(self, *a):
        return False


async def test_session_end_forgets_position_snapshots():
    c = make_client()
    c._trade_ready.clear()
    pos = {"position_response": {"symbol": SYM, "position": 0.01, "average_price": 4000}}
    real = base_client_module.websockets
    base_client_module.websockets = types.SimpleNamespace(connect=lambda *a, **k: _FakeConnect(_FakeWS([pos])))
    try:
        await c._trade_session()
    finally:
        base_client_module.websockets = real
    assert c.get_position(SYM).position == Decimal("0.01")      # cached value kept
    assert not c._position_seen[SYM].is_set()                    # but no longer "known"


async def test_tick_waits_for_fresh_position_after_reconnect():
    s, c = make_strategy()
    c.positions[SYM] = PositionState(symbol=SYM, position=Decimal("0.01"), average_price=Decimal("4000"))
    c._position_seen[SYM] = asyncio.Event()
    c._position_seen[SYM].set()
    managed = []
    async def manage(bbo, qty, avg):
        managed.append(qty)
    s._manage_position = manage
    await s._tick(QUIET)
    assert managed == [Decimal("0.01")]
    c._position_seen[SYM].clear()                  # a trade session ended
    await s._tick(QUIET)
    assert managed == [Decimal("0.01")], managed    # old snapshot not acted on
    c._position_seen[SYM].set()                    # fresh position_response
    await s._tick(QUIET)
    assert len(managed) == 2


# ---------- 8. a cancelled placement's late ACK is an orphan ----------

async def test_cancelled_placement_late_ack_is_cancelled():
    c = make_client()
    task = asyncio.create_task(c.send_gtc_alo(SYM, Side.BUY, Decimal("0.01"), Decimal("4000")))
    await settle()
    coid = c._trade_out_q.get_nowait()["params"]["client_order_id"]
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    await c._handle_order_response(orsp(coid, oid="oid-late"))
    await settle()
    assert c.cancels == [("oid-late", SYM)], c.cancels


# ---------- 9. a fill that lands before _place_quote records the order ----------

async def test_fill_before_place_quote_resumes_arms_fence():
    s, c = make_strategy()
    c.positions[SYM] = PositionState(symbol=SYM, position=Decimal("0"), average_price=Decimal("0"))
    async def alo(symbol, side, quantity, price):
        # the ACK and a complete fill are both processed before this call returns
        await s.on_fill({"order_response": resp("new-1", "FILLED", 0.0), "filled_qty_delta": 0.01,
                         "order_id": "new-1", "symbol": SYM})
        return {"final_order_response": {"status": "ACK", "order_id": "new-1", "price": float(price),
                                         "quantity": float(quantity)}}
    c.send_gtc_alo = alo
    await s._place_quote(Side.BUY, Decimal("3999"), "bid_order_id", "bid_price")
    assert s._fill_fence_pos == Decimal("0.01"), s._fill_fence_pos
    assert s.bid_order_id is None                   # filled: nothing resting to track


# ---------- 10. no P&L snapshots doesn't read as zero cost ----------

def test_post_target_pauses_without_pnl_snapshots():
    import bot_supervisor as S
    importlib.reload(S)
    p = os.path.join(tempfile.mkdtemp(), "l.jsonl")
    S.TAKER_LEDGER, S.PNL_LEDGER = p, p + ".pnl"
    S.WEEKLY_TARGET_FROM = None
    now = dt.datetime(2026, 11, 4, 14, 0)
    S.local_now = lambda: now
    S.notify = lambda msg: None
    sup = S.Supervisor()
    t = S.local_to_epoch(dt.datetime(2026, 11, 4, 13, 0))
    with open(p, "w") as fh:
        fh.write(json.dumps({"t": t, "notional": 101_000}) + "\n")
    assert sup.apply_weekly_target("US500") is None and sup.mode == "paused"
    with open(S.PNL_LEDGER, "w") as fh:
        fh.write(json.dumps({"t": t - 3600, "realised": 0.0, "fees": 0.0, "funding": 0.0}) + "\n")
    sup.taker_checked_at = -1e9
    assert sup.apply_weekly_target("US500") == "US500" and sup.mode == "post"


# ---------- 11. an older response can't count a fill twice ----------

async def test_out_of_order_ack_does_not_double_count_fill():
    c = make_client()
    c.strategy = rec = _FillRecorder()
    c._placed_qty.insert("c1", Decimal("0.01"))        # placed by this session
    await c._handle_order_response(resp("o1", "FILLED", 0.0, coid="c1"))
    await c._handle_order_response(resp("o1", "ACK", 0.01, coid="c1", trade_id=None))   # older, arrives late
    await c._handle_order_response(resp("o1", "FILLED", 0.0, coid="c1"))               # duplicate
    assert rec.fills == [Decimal("0.01")], rec.fills


# ---------- 12. a late leverage answer doesn't resolve the next call ----------

async def test_late_leverage_ack_for_other_params_is_ignored():
    c = make_client()
    task = asyncio.create_task(c.set_user_leverage(SYM, 5))
    await settle()
    late = {"ack": {"incoming_message": {"type": "set_user_leverage",
                                         "params": {"symbol": SYM, "leverage": 3}}}}
    await c._handle_trade_message(json.dumps(late))
    await settle()
    assert not task.done()
    late_err = {"err": {"error_code": "X", "message": "m", "incoming_message": {
        "type": "set_user_leverage", "params": {"symbol": SYM, "leverage": 3}}}}
    await c._handle_trade_message(json.dumps(late_err))
    await settle()
    assert not task.done()
    mine = {"ack": {"incoming_message": {"type": "set_user_leverage",
                                         "params": {"symbol": SYM, "leverage": 5}}}}
    await c._handle_trade_message(json.dumps(mine))
    result = await asyncio.wait_for(task, timeout=1.0)
    assert result["ack"]["incoming_message"]["params"]["leverage"] == 5


# ---------- 13. a position_response without a size isn't "flat" ----------

async def test_position_response_without_position_is_ignored():
    c = make_client()
    c._update_position({"symbol": SYM, "position": 0.01, "average_price": 4000})
    c._update_position({"symbol": SYM, "average_price": 4000})
    assert c.get_position(SYM).position == Decimal("0.01")
    c._update_position({"symbol": "OTHER-USD", "average_price": 1})
    assert not ("OTHER-USD" in c._position_seen and c._position_seen["OTHER-USD"].is_set())


# ---------- 14. a flip to the same size replaces the stops ----------

async def test_flip_to_same_size_replaces_wrong_side_stops():
    s, c = make_strategy()
    object.__setattr__(s.cfg, "stop_loss_spread", Decimal("0.0008"))
    object.__setattr__(s.cfg, "take_profit_spread", Decimal("0.0008"))
    s._quantize_to_tick = lambda p, sym, round_up: p
    s._mark_price_makes_trigger_unplaceable = lambda *a: False
    c.placed, c.stop_cancels = [], []
    n = [0]
    def mk(label):
        async def send(symbol, side, quantity, trigger_price, client_order_id=None):
            n[0] += 1
            c.placed.append((label, side))
            return {"final_order_response": {"status": "ACK", "order_id": f"{label}-{n[0]}"}}
        return send
    c.send_stop_loss, c.send_take_profit = mk("SL"), mk("TP")
    async def cancel_stop(order_id):
        c.stop_cancels.append(order_id)
        return {"final_order_response": {"status": "CANCELLED"}}
    c.cancel_stop_order = cancel_stop
    await s._manage_position(QUIET, Decimal("0.01"), Decimal("4000"))      # long
    await s._wait_work()                                                  # order work runs as its own task
    assert sorted(c.placed) == [("SL", Side.SELL), ("TP", Side.SELL)], c.placed
    c.placed.clear()
    await s._manage_position(QUIET, Decimal("-0.01"), Decimal("4000"))     # flipped short
    await s._wait_work()                                                  # order work runs as its own task
    assert sorted(c.stop_cancels) == ["SL-1", "TP-2"], c.stop_cancels
    assert sorted(c.placed) == [("SL", Side.BUY), ("TP", Side.BUY)], c.placed


# ---------- 15. trade errors are logged redacted ----------

async def test_trade_error_log_is_redacted():
    c = make_client()
    records = []
    class H(logging.Handler):
        def emit(self, r):
            records.append(r.getMessage())
    h = H()
    c.log.addHandler(h)
    try:
        await c._handle_trade_error({"error_code": "X", "message": "m", "incoming_message": {
            "type": "auth", "params": {"hmac": {"nonce": "N0NCE", "signature": "S1GNATURE"}}}})
    finally:
        c.log.removeHandler(h)
    assert records and not any("S1GNATURE" in r or "N0NCE" in r for r in records), records


# ---------- 16. on_bbo ignores other symbols ----------

async def test_on_bbo_ignores_other_symbols():
    s, _ = make_strategy()
    s.trading_enabled.set()
    ticks, one_sided = [], []
    async def tick(bbo):
        ticks.append(bbo.symbol)
    async def one():
        one_sided.append(1)
    s._tick, s._on_one_sided_tick = tick, one
    await s.on_bbo(BBO(symbol="OTHER-USD", bid_px=Decimal("1"), bid_qty=Decimal("1"),
                       ask_px=Decimal("2"), ask_qty=Decimal("1")))
    await s.on_bbo(BBO(symbol="OTHER-USD", bid_px=None, bid_qty=None, ask_px=None, ask_qty=None))
    assert ticks == [] and one_sided == []
    await s.on_bbo(QUIET)
    assert ticks == [SYM]


# ---------- 17. malformed book levels / non-finite mark price ----------

def test_malformed_bbo_reads_as_missing_side():
    c = make_client()
    b = c._parse_bbo({"symbol": SYM, "bid": [5], "ask": [["NaN", "1"]]})
    assert b.bid_px is None and b.ask_px is None
    b = c._parse_bbo({"symbol": SYM, "bid": [["abc", "1"]], "ask": [["4000", "-1"]]})
    assert b.bid_px is None and b.ask_px is None
    b = c._parse_bbo({"symbol": SYM, "bid": [["3999", "1"]], "ask": [["4000", "2"]]})
    assert b.bid_px == Decimal("3999") and b.ask_qty == Decimal("2")


def test_non_finite_mark_price_is_dropped():
    c = make_client()
    for bad in ("NaN", "Infinity", "0", "-5", "abc"):
        assert c._parse_mark_price({"type": "mark_price", "symbol": SYM, "price": bad}) is None, bad
    assert c._parse_mark_price({"type": "mark_price", "symbol": SYM, "price": "4000.5"}) == Decimal("4000.5")


if __name__ == "__main__":
    tests = [v for k, v in dict(globals()).items() if k.startswith("test_")]
    for t in tests:
        if asyncio.iscoroutinefunction(t):
            asyncio.run(t())
        else:
            t()
        print("PASS", t.__name__)
