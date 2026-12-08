"""Unknown trading costs stay unknown, never 0. A P&L snapshot without a usable
realised P&L or fees is written as unknown (a failed write is retried); the supervisor computes no cost
across a time without a snapshot or from an incomplete one, and does not keep trading
after the weekly target on unknown costs. Late snapshots give the same end state.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_unknown_costs.py
"""
import datetime as dt
import json
import os
import tempfile

import bot_supervisor as S
from test_orphan_fix import make_strategy
from test_weekly_target import _post_setup, _refresh, _write

D = dt.datetime
BAL = {"realised_pnl": "-1.5", "fees": "0.25", "net_funding": "0.01"}


def test_pnl_at_and_cost_between_unknown_is_none():
    snaps = [{"t": 10, "realised": 1.0, "fees": 0.5}, {"t": 20, "realised": 0.0, "fees": 0.7}]
    assert S.pnl_at(snaps, 5) is None                          # nothing at or before t
    assert S.cost_between(snaps, 5, 25) is None
    assert S.cost_between([], 0, 1) is None
    for bad in ({"t": 10}, {"t": 10, "realised": None, "fees": 0.5}, {"t": 10, "realised": "x", "fees": 0.5},
                {"t": 10, "realised": 1.0, "fees": "NaN"}):
        assert S.pnl_at([bad], 15) is None, bad
        assert S.cost_between([bad, snaps[1]], 15, 25) is None, bad
    assert round(S.cost_between(snaps, 10, 25), 2) == 1.2


def test_on_balance_skips_unknown_and_retries_failed_write():
    s, c = make_strategy()
    p = os.path.join(tempfile.mkdtemp(), "pnl.jsonl")
    s.pnl_ledger_file = p
    for field in ("realised_pnl", "fees"):
        for bad in (None, "", "abc", "NaN", "Infinity", [], {}):
            br = dict(BAL)
            if bad is None:
                br.pop(field)
            else:
                br[field] = bad
            s.on_balance(br)
            rows = [json.loads(l) for l in open(p)]
            # written once as unknown (both null), never as 0 or skipped
            assert [(r["realised"], r["fees"]) for r in rows] == [(None, None)], (field, bad, rows)
    s.on_balance({**BAL, "net_funding": "abc"})               # funding unknown: written as unknown
    rows = [json.loads(l) for l in open(p)]
    assert rows[-1]["realised"] == -1.5 and rows[-1]["fees"] == 0.25 and rows[-1]["funding"] is None
    # a failed write does not count as written
    s2, c2 = make_strategy()
    s2.pnl_ledger_file = os.path.join(tempfile.mkdtemp(), "missing-dir", "pnl.jsonl")
    s2.on_balance(BAL)
    s2.pnl_ledger_file = p
    before = len([l for l in open(p)])
    s2.on_balance(BAL)
    assert len([l for l in open(p)]) == before + 1


def test_post_target_unknown_cost_does_not_trade_then_resumes():
    now = [D(2026, 11, 4, 14, 0)]
    p, sup, t = _post_setup(now)
    os.remove(S.PNL_LEDGER)                                   # no P&L snapshot at all
    _refresh(sup)
    assert sup.apply_weekly_target("US500") is None and sup.mode != "post", sup.mode
    assert sup.mode != "capped"                               # not stuck for the week
    _write(S.PNL_LEDGER, [{"t": t - 3600, "realised": 0.0, "fees": 0.0, "funding": 0.0}])   # late snapshot
    _refresh(sup)
    assert sup.apply_weekly_target("US500") == "US500" and sup.mode == "post"


def test_post_target_incomplete_snapshot_is_unknown():
    now = [D(2026, 11, 4, 14, 0)]
    p, sup, t = _post_setup(now)
    _write(S.PNL_LEDGER, [{"t": t + 1800, "realised": None, "fees": 0.2, "funding": 0.0}])
    _refresh(sup)
    assert sup.apply_weekly_target("US500") is None and sup.mode != "post"


if __name__ == "__main__":
    from fake_exchange import run_all
    run_all(globals())
