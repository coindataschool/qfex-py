"""`--quote-pause-spread none` disables the spread gate; any other invalid value of a
decimal argument (in every script under examples/) is the normal argparse error (exit 2,
message naming the argument), never a traceback. NaN/Infinity count as invalid.

The scripts are only ever started with an invalid argument and without credentials, so
they stop while parsing arguments, before any connection.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_decimal_args.py
"""
import contextlib
import glob
import io
import os
import re
import subprocess
import sys
from decimal import Decimal

from fake_exchange import run_all
import perpetual_maker as PM

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BAD = ["abc", "NaN", "inf", "-Infinity", "", "1e", "0x10", "sNaN"]
BASE = ["--symbol", "GOLD-USD", "--order-amount", "0.01", "--log-file", "x.log"]


def parse(extra):
    err = io.StringIO()
    with contextlib.redirect_stderr(err):
        try:
            return PM.build_parser().parse_args(BASE + extra), None
        except SystemExit as e:
            return e.code, err.getvalue()


def test_quote_pause_spread_none_disables():
    for word in ("none", "None", "NONE"):
        args, _ = parse(["--quote-pause-spread", word])
        assert args.quote_pause_spread is None, word
    args, _ = parse(["--quote-pause-spread", "0.003"])
    assert args.quote_pause_spread == Decimal("0.003")
    args, _ = parse([])
    assert args.quote_pause_spread == Decimal("0.002")


def test_every_decimal_arg_of_perpetual_maker_rejects_invalid():
    flags = [a.option_strings[0] for a in PM.build_parser()._actions
             if getattr(a.type, "__name__", "") in ("decimal_arg", "decimal_or_none")]
    assert "--order-amount" in flags and "--quote-pause-spread" in flags, flags
    for flag in flags:
        for bad in BAD:
            code, err = parse([flag, bad])
            assert code == 2 and flag in err and "Traceback" not in err, (flag, bad, code, err)
    code, err = parse(["--order-amount", "none"])           # 'none' only where it means off
    assert code == 2, err


def test_no_plain_decimal_type_left_in_examples():
    for path in glob.glob(os.path.join(ROOT, "examples", "*.py")):
        assert not re.search(r"^\s*type\s*=\s*Decimal\b", open(path).read(), re.M), path


def test_other_scripts_reject_invalid_decimal():
    env = {"PATH": os.environ.get("PATH", ""), "PYTHONPATH": os.path.join(ROOT, "src")}
    cases = [
        ("simple_maker.py", ["--symbol", "GOLD-USD", "--quantity", "{}"]),
        ("simple_taker_limit_ioc.py", ["--symbol", "GOLD-USD", "--price", "{}"]),
        ("simple_taker_limit_ioc.py", ["--symbol", "GOLD-USD", "--quantity", "{}"]),
        ("simple_taker_market.py", ["--symbol", "GOLD-USD", "--quantity", "{}"]),
    ]
    for script, argv in cases:
        flag = argv[-2]
        for bad in ("abc", "NaN"):
            r = subprocess.run([sys.executable, os.path.join(ROOT, "examples", script)]
                               + [a.format(bad) for a in argv],
                               capture_output=True, text=True, env=env, cwd=ROOT, timeout=30)
            assert r.returncode == 2 and flag in r.stderr and "Traceback" not in r.stderr, \
                (script, bad, r.returncode, r.stderr[-300:])


if __name__ == "__main__":
    run_all(globals())
