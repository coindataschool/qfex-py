"""Following the best price, the cancel of the exit ALO can stay without a final
answer. After the cancel attempts are used up, the bot asks get_user_orders: if the
order is not listed it is gone (tracking cleared, the exit goes on); if it is listed it
still rests and the cancel is tried again. An unreadable or missing answer changes
nothing (unknown is never "gone"). The client part: get_user_orders matches answers to
queries in send order; an entry that cannot be read makes the whole answer unknown.
Invented data.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_exit_alo_cancel_reconciled.py
"""
import asyncio
import dataclasses

from memory_session import SYM, Exchange, end, fresh, session
from fake_exchange import run_all, settle
import test_take_profit_maker as tp_maker
import test_exit_join_best as join_best


async def lost_cancel(pos, listed):
    """Exit ALO follows the best price; its cancel never gets an answer; get_user_orders
    answers with `listed` (a function of the order id, or an exception to raise)."""
    s, c = join_best.make(pos)
    c.cfg = dataclasses.replace(c.cfg, max_stop_cancel_failures=3)
    case = [x for x in join_best.CASES if x[0] == pos][0]
    await tp_maker.tick(s, case[2])                        # take-profit crossed: exit ALO at the best price
    await s._wait_work()
    first = s.tp_alo_order_id
    assert first is not None
    c.cancel_answer = None                            # the cancels get no answer (timeout)
    queries = []

    async def get_user_orders():
        queries.append(1)
        if isinstance(listed, Exception):
            raise listed
        return listed(first)
    c.get_user_orders = get_user_orders
    for _ in range(8):
        await tp_maker.tick(s, case[4])                    # the best price moved: following is due
        await s._wait_work()
        await settle()
    return s, c, first, queries


async def test_not_listed_means_gone_and_the_exit_goes_on():
    for pos in ("0.01", "-0.01"):
        s, c, first, queries = await lost_cancel(pos, lambda oid: [])
        assert queries, pos
        assert s.tp_alo_order_id != first, (pos, s.tp_alo_order_id)     # forgotten, a new exit placed
        assert len(join_best.exits(c)) >= 2, pos


async def test_listed_means_it_rests_and_the_cancel_is_tried_again():
    for pos in ("0.01", "-0.01"):
        s, c, first, queries = await lost_cancel(pos, lambda oid: [{"order_id": oid, "symbol": SYM}])
        assert queries and s.tp_alo_order_id == first, pos
        assert len([x for x in c.cancels if x[0] == first]) > 3, (pos, c.cancels)   # tried again after the check


async def test_no_answer_changes_nothing():
    for pos in ("0.01", "-0.01"):
        s, c, first, queries = await lost_cancel(pos, asyncio.TimeoutError())
        assert queries and s.tp_alo_order_id == first and len(join_best.exits(c)) == 1, pos


class Orders(Exchange):
    def __init__(self, answers):
        super().__init__([])
        self.answers = list(answers)

    def __call__(self, msg):
        if msg.get("type") == "get_user_orders":
            self.seen.append(msg)
            return [self.answers.pop(0)] if self.answers else []
        return super().__call__(msg)


async def test_client_get_user_orders_reads_answers_in_order():
    s, c = fresh(timeout=0.3)
    ws, task = await session(c, Orders([
        {"all_orders_response": {"orders": [{"order_id": "A1", "symbol": SYM}]}},
        {"all_orders_response": {"orders": [{"order_id": "A1"}, {"symbol": SYM}]}},    # an entry without id
        {"err": {"error_code": "RateLimited", "message": "slow down",
                 "incoming_message": {"type": "get_user_orders"}}},
        {"all_orders_response": None}]))
    assert [o["order_id"] for o in await c.get_user_orders()] == ["A1"]
    assert await c.get_user_orders() is None          # one unreadable entry: the answer is unknown
    assert await c.get_user_orders() is None          # err envelope: unknown, at once
    assert await c.get_user_orders() is None          # not an object: unknown
    await end(ws, task)


if __name__ == "__main__":
    run_all(globals())
