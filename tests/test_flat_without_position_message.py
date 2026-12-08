"""QFEX sends no position_response for a symbol that never had a position
(measured 2026-12-05 on an account without trades). Such a symbol is known and flat
once the current trade session has both proofs: {"subscribed": "positions"} and a
complete balance_response with position_margin 0 and order_margin 0. Any
position_response for the symbol takes precedence; a session end withdraws it.

Message shapes as measured, identifiers and amounts invented.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_flat_without_position_message.py
"""
import json
from decimal import Decimal

from fake_exchange import SYM, run_all, settle
from test_position_after_reconnect import BOOK, make, session

SUB_POSITIONS = {"subscribed": "positions"}


def balance(**change):
    b = {"deposit": 1000, "realised_pnl": 0, "order_margin": 0, "position_margin": 0,
         "unrealised_pnl": 0, "net_funding": 0, "available_balance": 1000, "fees": 0}
    b.update(change)
    return {"balance_response": {k: v for k, v in b.items() if v is not None}}


def position(pos, **change):
    p = {"symbol": SYM, "position": pos, "average_price": "4000", "open_orders": "0", "leverage": "5"}
    p.update(change)
    return {"position_response": {k: v for k, v in p.items() if v is not None}}


def fresh():
    s, c = make()
    c.positions.clear()
    c._mark_positions_unknown()          # as at the start of a session: nothing confirmed yet
    return s, c


async def feed(c, *msgs):
    for m in msgs:
        await c._handle_trade_message(json.dumps(m))


async def quotes(s, c):
    await s._tick(BOOK); await settle()
    return [x for x in c.calls if x[0] == "place"]


async def test_fresh_account_with_zero_margin_releases_quotes():
    for order in ((SUB_POSITIONS, balance()), (balance(), SUB_POSITIONS)):
        s, c = fresh()
        await feed(c, {"subscribed": "order_responses"}, {"subscribed": "balances"}, order[0])
        assert not c.is_position_known(SYM), order       # one proof alone is not enough
        assert await quotes(s, c) == [], order
        await feed(c, order[1])
        assert c.is_position_known(SYM) and c.get_position(SYM).position == 0, order
        assert c.get_position(SYM).leverage is None, order          # not reported: unknown, never 0
        assert await c.wait_position_known(SYM, timeout=0.05), order
        assert await quotes(s, c), order


async def test_position_margin_without_position_message_stays_unknown():
    for change in ({"position_margin": 12.5}, {"order_margin": 3}):
        s, c = fresh()
        await feed(c, SUB_POSITIONS, balance(**change))
        assert not c.is_position_known(SYM), change
        assert not await c.wait_position_known(SYM, timeout=0.05), change
        assert await quotes(s, c) == [], change
        await feed(c, balance())                          # counter-check: the margin is released
        assert c.is_position_known(SYM) and await quotes(s, c), change


async def test_case19_missing_margin_field_stays_unknown():
    for field in ("position_margin", "order_margin"):
        s, c = fresh()
        await feed(c, SUB_POSITIONS, balance(**{field: None}))
        assert not c.is_position_known(SYM) and not c.is_balance_known(), field
        assert await quotes(s, c) == [], field
        await feed(c, balance())                          # counter-check: a complete balance
        assert c.is_position_known(SYM) and await quotes(s, c), field


async def test_position_response_takes_precedence():
    s, c = fresh()
    await feed(c, SUB_POSITIONS, balance())
    assert c.is_position_known(SYM) and c.get_position(SYM).position == 0
    await feed(c, position("0.01"))                       # a later message for the symbol
    assert c.is_position_known(SYM) and c.get_position(SYM).position == Decimal("0.01")
    await feed(c, balance())                              # the balance never flattens it again
    assert c.get_position(SYM).position == Decimal("0.01")

    s, c = fresh()
    await feed(c, SUB_POSITIONS, position("0.01", average_price=None), balance())
    assert not c.is_position_known(SYM)                   # incomplete message for the symbol stays unknown
    assert await quotes(s, c) == []


async def test_own_resting_quotes_do_not_withdraw_the_proof():
    s, c = fresh()
    await feed(c, SUB_POSITIONS, balance(), balance(order_margin=3, available_balance=997))
    assert c.is_position_known(SYM) and c.get_position(SYM).position == 0


async def test_unknown_after_reconnect_until_both_proofs_are_new():
    s, c = make()
    c.positions.clear()
    await session(c, [SUB_POSITIONS, balance()])          # real _trade_session, then the server drops
    assert not c.is_position_known(SYM)
    assert await quotes(s, c) == []
    await feed(c, balance())                              # new session: balance alone
    assert not c.is_position_known(SYM)
    await feed(c, SUB_POSITIONS)                          # and the subscribe confirmation
    assert c.is_position_known(SYM) and c.get_position(SYM).position == 0
    assert await quotes(s, c)

    s, c = make()
    c.positions.clear()
    await session(c, [position("0.01")])                  # a position of the old session
    await feed(c, SUB_POSITIONS, balance(position_margin=12.5))
    assert not c.is_position_known(SYM)                   # no message, margin in use: unknown, not 0.01, not flat
    await feed(c, position("0.01"))
    assert c.is_position_known(SYM) and c.get_position(SYM).position == Decimal("0.01")


if __name__ == "__main__":
    run_all(globals())
