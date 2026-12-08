"""Every log line that carries an exchange answer goes through _redact_for_log.
An echoed auth message (nonce, signature) must not appear at any log level.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_redaction.py
"""
import json
import logging

from qfex2.base_client import QFEXTradeError
from fake_exchange import SYM, bbo, quiet, run_all, set_position, settle
from test_orphan_fix import make_strategy
import simple_maker

NONCE, SIG, TS = "n0nce-feedc0ffee", "s1gnature-5eed", 1767225600
AUTH = {"type": "auth", "params": {"hmac": {"public_key": "k", "nonce": NONCE,
                                            "unix_ts": TS, "signature": SIG}}}


class Capture(logging.Handler):
    def __init__(self):
        super().__init__(logging.DEBUG)
        self.lines = []

    def emit(self, record):
        self.lines.append(logging.Formatter("%(message)s").format(record))


def capture():
    h = Capture()
    root = logging.getLogger()
    root.addHandler(h)
    root.setLevel(logging.DEBUG)
    return h


def leaked(h):
    text = "\n".join(h.lines)
    return [x for x in (NONCE, SIG, str(TS)) if x in text]


async def test_trade_error_with_echoed_auth():
    h = capture()
    s, c = make_strategy()
    await c._handle_trade_message(json.dumps({"err": {"error_code": "AuthFailed", "incoming_message": AUTH}}))
    c._resolved_stop_order_ids.insert("S1")
    await c._handle_trade_message(json.dumps({"err": {
        "error_code": "X", "echo": AUTH,
        "incoming_message": {"type": "cancel_stop_order", "params": {"stop_order_id": "S1"}}}}))
    assert h.lines and not leaked(h), leaked(h)


async def test_late_response_and_leverage_ack():
    h = capture()
    s, c = make_strategy()
    c._recently_timed_out_oids.insert("coid")
    await c._handle_order_response({"order_id": "o", "client_order_id": "coid", "symbol": SYM,
                                    "status": "REJECTED", "quantity": 1, "quantity_remaining": 1,
                                    "echo": AUTH})
    await c._handle_trade_message(json.dumps({"ack": {"incoming_message": {
        "type": "set_user_leverage", "params": {"symbol": SYM, "leverage": 5}, "echo": AUTH}}}))
    assert h.lines and not leaked(h), leaked(h)


def test_trade_error_text_redacted():
    e = QFEXTradeError({"incoming_message": AUTH})        # no message, no error_code
    assert NONCE not in str(e) and SIG not in str(e), str(e)


async def test_strategy_not_resting_lines():
    h = capture()
    s, c = make_strategy()
    quiet(s)
    set_position(c, "0")
    echo = {"status": "REJECTED", "order_id": "x", "echo": AUTH}
    async def send(**k):
        return {"final_order_response": dict(echo)}
    c.send_gtc_alo = c.send_stop_loss = c.send_take_profit = send
    await s._tick(bbo(4000, 4000.5)); await settle()      # quotes not resting
    set_position(c, "0.01")
    await s._tick(bbo(4000, 4000.5)); await settle()      # stops not resting
    async def market(**k):
        return {"final_order_response": dict(echo)}
    c.send_market = market
    await s._tick(bbo(3000, 3000.5)); await settle()      # BBO stop-loss close not filled
    assert h.lines and not leaked(h), leaked(h)


def test_simple_maker_not_resting_line():
    h = capture()
    s, c = make_strategy()
    m = simple_maker.ExampleMaker(c, SYM, 1)
    m._log_placement_result("BID", {"final_order_response": {"status": "REJECTED", "echo": AUTH}})
    assert h.lines and not leaked(h), leaked(h)


if __name__ == "__main__":
    run_all(globals())
