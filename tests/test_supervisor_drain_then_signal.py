"""Under the supervisor its SIGUSR1 counts as the first stop signal; the next
SIGINT/SIGTERM stops at once (cleanup). Both real handlers, as main() installs them.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_supervisor_drain_then_signal.py
"""
import asyncio
import signal

from fake_exchange import SYM, run_all, set_position, settle
from test_orphan_fix import make_strategy
import perpetual_maker as PM


class FakeLoop:
    def __init__(self):
        self.handlers = {}

    def add_signal_handler(self, sig, fn):
        self.handlers[sig] = fn


async def _record(calls, what):
    calls.append(what)


def install(pos, known=True):
    s, c = make_strategy()
    set_position(c, pos)
    if not known:
        c._position_seen.setdefault(SYM, asyncio.Event()).clear()
    calls = []
    loop = FakeLoop()
    drain, stop = (lambda: calls.append("drain")), (lambda: _record(calls, "stop"))
    if hasattr(PM, "install_stop_signals"):
        PM.install_stop_signals(loop, c, SYM, start_drain=drain, cleanup_and_stop=stop)
    else:   # the wiring main() had before the fix, for the red run
        loop.add_signal_handler(signal.SIGUSR1, drain)
        h = PM.make_stop_signal_handler(c, SYM, drain, stop)
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, h)
    return loop.handlers, calls


async def test_supervisor_drain_then_second_signal_stops():
    for pos, known in (("0.01", True), ("-0.01", True), ("0", True), ("0", False)):
        for second in (signal.SIGINT, signal.SIGTERM):
            h, calls = install(pos, known)
            h[signal.SIGUSR1](); await settle()
            assert calls == ["drain"], (pos, known, calls)
            h[second](); await settle()
            assert calls == ["drain", "stop"], (pos, known, second, calls)


async def test_own_signal_then_supervisor_drain_then_signal():
    h, calls = install("0.01")
    h[signal.SIGINT](); await settle()
    h[signal.SIGUSR1](); await settle()
    assert calls == ["drain", "drain"], calls                 # drain itself starts only once (main)
    h[signal.SIGTERM](); await settle()
    assert calls[-1] == "stop", calls


if __name__ == "__main__":
    run_all(globals())
