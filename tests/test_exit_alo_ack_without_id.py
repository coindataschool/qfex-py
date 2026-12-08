"""An exit ALO whose ACK carries no order_id may rest, so it stays managed by
its client_order_id: no second exit ALO and never a native TAKE_PROFIT next to it. A later
ACK with the id (same client_order_id) is taken over; at a flat position it is cancelled.
If no id ever comes, get_user_orders finds it by its client_order_id (then it is
cancelled) or shows it is not open (then it is forgotten). Invented data.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_exit_alo_ack_without_id.py
"""
from fake_exchange import SYM, reply, run_all, set_position, settle
import test_take_profit_maker as tp_maker
from test_take_profit_maker import sent


async def holding_without_id(pos):
    s, c = tp_maker.make(pos, alo="ACK_NO_ID")
    for _ in range(4):
        await tp_maker.tick(s)
        await s._wait_work()
    return s, c


async def test_no_second_alo_and_no_native_take_profit():
    for pos, side, _, tp_book, _ in tp_maker.CASES:
        s, c = await holding_without_id(pos)
        assert len(sent(c, "ALO", True)) == 1, pos                    # not placed again
        assert sent(c, "TAKE_PROFIT") == [], pos                      # never a native take-profit next to it
        assert s.tp_alo_order_id is None and s._tp_alo_outstanding(), pos   # managed as outstanding


async def test_late_ack_with_id_is_taken_over_and_cancelled_at_flat():
    for pos, side, _, tp_book, _ in tp_maker.CASES:
        s, c = await holding_without_id(pos)
        p = sent(c, "ALO", True)[0]
        await c._handle_order_response(dict(reply({"params": p}, "ACK"), order_id="TP-LATE"))
        await settle()
        assert s.tp_alo_order_id == "TP-LATE", (pos, s.tp_alo_order_id)
        set_position(c, "0")
        for _ in range(3):
            await tp_maker.tick(s)
            await s._wait_work()
        assert ("TP-LATE", SYM) in c.cancels, (pos, c.cancels)


async def test_no_id_ever_found_by_client_order_id_or_forgotten():
    for pos, side, _, tp_book, _ in tp_maker.CASES:
        for listed in (True, False):
            s, c = await holding_without_id(pos)
            coid = sent(c, "ALO", True)[0]["client_order_id"]

            async def get_user_orders():
                return [{"order_id": "TP-FOUND", "client_order_id": coid, "symbol": SYM}] if listed else []
            c.get_user_orders = get_user_orders
            s.TP_ALO_LOOKUP_S = 0.0                                   # no 2 s spacing between lookups here
            set_position(c, "0")
            for _ in range(4):
                await tp_maker.tick(s)
                await s._wait_work()
            if listed:
                assert ("TP-FOUND", SYM) in c.cancels, (pos, c.cancels)
            else:
                assert not s._tp_alo_outstanding() and c.cancels == [], (pos, c.cancels)
            assert sent(c, "ALO", False), (pos, listed)              # then quoting goes on


if __name__ == "__main__":
    run_all(globals())
