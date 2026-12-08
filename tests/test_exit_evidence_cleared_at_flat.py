"""The evidence of a double exit fill (the MARKET close and the exit ALO) is cleared
with every confirmed flat position. Before, it was cleared only when a counter position
had been detected: if both exits filled partly and together closed exactly the position,
a new regular position on the other side within 10 s was closed as a "counter position".
Invented data.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_exit_evidence_cleared_at_flat.py
"""
from fake_exchange import run_all, set_position
import test_take_profit_maker as tp_maker
import test_stop_loss_never_waits as never_waits


async def test_partial_exits_then_flat_then_new_opposite_position_is_not_a_counter_position():
    for pos, new_pos in (("0.01", "-0.01"), ("-0.01", "0.01")):
        _, side, _, _, sl_book, _ = [x for x in never_waits.CASES if x[0] == pos][0]
        s, c, _ = await never_waits.holding(pos, "take_profit_alo")
        c.cancel_answer = None                        # the cancel of the exit ALO is still out
        await tp_maker.tick(s, sl_book)                    # stop-loss: MARKET close goes out and fills
        await tp_maker.fill_exit(c, s, "0.005", None)      # the exit ALO had half filled just before
        set_position(c, "0")                          # together exactly the position: flat
        await tp_maker.tick(s, tp_maker.BOOK, 3)
        assert s._exit_market_fill is None and s._exit_alo_fill is None, pos
        n = len(c.markets)
        set_position(c, new_pos)                      # a new quote of the other side fills
        s._exit_guard_pos = None
        await tp_maker.tick(s, tp_maker.BOOK)
        assert len(c.markets) == n and s._counter_position is None, (pos, c.markets[n:])


if __name__ == "__main__":
    run_all(globals())
