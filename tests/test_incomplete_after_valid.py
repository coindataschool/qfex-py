"""An incomplete cost snapshot after a valid one makes the cost unknown; the
supervisor never silently falls back to the older snapshot. Whole chain: strategy
on_balance writes the ledger, the supervisor reads it and decides.

realised 0 / fees 0, weekly target reached, then realised -10 / fees None -> paused, not
post with cost 0. Same for one field missing either way and both missing; all known
-> post with the real cost; a complete snapshot afterwards resumes.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_incomplete_after_valid.py
"""
import datetime as dt
import os
from unittest import mock

import bot_supervisor as S
from test_orphan_fix import make_strategy
from test_weekly_target import _post_setup, _refresh

D = dt.datetime


def balance(s, at, realised, fees):
    br = {"net_funding": "0"}
    if realised is not None:
        br["realised_pnl"] = realised
    if fees is not None:
        br["fees"] = fees
    with mock.patch("time.time", return_value=at):
        s.on_balance(br)


def setup():
    now = [D(2026, 11, 4, 14, 0)]
    p, sup, t = _post_setup(now)
    os.remove(S.PNL_LEDGER)
    s, c = make_strategy()
    s.pnl_ledger_file = S.PNL_LEDGER
    balance(s, t - 3600, "0", "0")                       # valid snapshot before the target
    return s, sup, t


def test_incomplete_snapshot_after_valid_pauses():
    for realised, fees in (("-10", None), (None, "0.5"), (None, None)):
        s, sup, t = setup()
        balance(s, t + 1800, realised, fees)
        _refresh(sup)
        assert sup.apply_weekly_target("US500") is None, (realised, fees, sup.mode, sup.post_cost)
        assert sup.mode == "paused" and sup.post_cost is None, (realised, fees, sup.mode, sup.post_cost)
        balance(s, t + 2400, "-0.3", "0.2")              # complete again: post, with the real cost
        _refresh(sup)
        assert sup.apply_weekly_target("US500") == "US500" and sup.mode == "post", (realised, fees, sup.mode)
        assert round(sup.post_cost, 2) == 0.5, sup.post_cost


def test_all_known_is_post_with_cost():
    s, sup, t = setup()
    balance(s, t + 1800, "-0.3", "0.2")
    _refresh(sup)
    assert sup.apply_weekly_target("US500") == "US500" and round(sup.post_cost, 2) == 0.5


if __name__ == "__main__":
    from fake_exchange import run_all
    run_all(globals())
