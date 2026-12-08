"""Rejected placement answers must reach the order-error breaker.

Run from the repo root:  PYTHONPATH=src:tests python tests/test_order_error_streak.py
"""
import asyncio

from fake_exchange import SYM, bbo, quiet, reply, run_all, set_position, settle, wire
from test_orphan_fix import make_strategy

BOOK = bbo(4000, 4000.5)


def make(pos, status="INVALID_PRICE", hard_stop=False, required=4):
    s, c = make_strategy()
    quiet(s)
    object.__setattr__(c.cfg, "order_error_streak_required", required)
    object.__setattr__(s.cfg, "breaker_hard_stop", hard_stop)
    set_position(c, pos)

    def answer(m):
        if m["type"] == "add_order":
            return [reply(m, status)]
        return None
    wire(c, answer)
    return s, c


async def test_stop_rejections_trip_breaker_long_and_short():
    for pos in ("0.01", "-0.01"):
        s, c = make(pos)
        await s._tick(BOOK); await settle()            # SL + TP rejected: 2 of 4
        assert len(c.sent) == 2, c.sent
        assert s._active_breaker_reason() is None, (pos, s._order_error_streak)
        await s._tick(BOOK); await settle()            # 4 of 4 -> threshold from config
        assert s._order_error_streak == 4, (pos, s._order_error_streak)
        assert s._active_breaker_reason() == "order_error_streak", pos


async def test_stop_rejections_hard_stop_mode():
    s, c = make("0.01", hard_stop=True)
    s._execute_emergency_shutdown = _noop
    await s._tick(BOOK); await settle()
    await s._tick(BOOK); await settle()
    assert s._price_feed_circuit_breaker_tripped


async def test_err_envelope_rejection_counts():
    s, c = make("0.01")
    def answer(m):
        if m["type"] == "add_order":
            return [("err", {"error_code": "InvalidPrice", "message": "bad",
                             "incoming_message": m})]
        return None
    wire(c, answer)
    await s._tick(BOOK); await settle()
    assert s._order_error_streak == 2, s._order_error_streak


async def test_ack_resets_cancelled_neutral_cancel_answers_ignored():
    s, c = make("0.01")
    await s._tick(BOOK); await settle()
    assert s._order_error_streak == 2
    # a CANCELLED answer to a placement leaves the streak alone
    m = {"type": "add_order", "params": {"client_order_id": "x1", "symbol": SYM, "order_type": "LIMIT",
                                         "side": "BUY", "quantity": 0.01, "price": 1.0}}
    c._client_oid_terminal_statuses.insert("x1", ("CANCELLED", "REJECTED"))
    await c._handle_order_response(reply(m, "CANCELLED"))
    assert s._order_error_streak == 2
    # an answer to a cancel (not a pending placement) does not count
    await c._handle_order_response({"order_id": "q", "client_order_id": "", "symbol": SYM,
                                    "status": "NO_SUCH_ORDER", "quantity": 0, "quantity_remaining": 0})
    assert s._order_error_streak == 2
    # an ACK of a placement resets
    c._client_oid_terminal_statuses.insert("x2", ("ACK", "REJECTED"))
    m["params"]["client_order_id"] = "x2"
    await c._handle_order_response(reply(m, "ACK"))
    assert s._order_error_streak == 0


async def test_unknown_outcome_does_not_count():
    s, c = make("0.01")
    object.__setattr__(c.cfg, "order_update_timeout_s", 0.05)
    wire(c, lambda m: None)                          # no answer: order state unknown
    await s._tick(BOOK); await settle()
    assert s._order_error_streak == 0


async def _noop(*a, **k):
    return None


if __name__ == "__main__":
    run_all(globals())
