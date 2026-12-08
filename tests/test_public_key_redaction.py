"""The public key never reaches a log line. It was written as api_key=... in the
INFO line "connecting trade" and, at DEBUG, in the websockets handshake line
("> GET /?api_key=...") and in the logged auth frame. _redact_for_log now also masks
it — in dicts (public_key, api_key) and in text — and setup_logging passes every
record of every logger through it.

The key below is invented. Nothing here opens a connection.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_public_key_redaction.py
"""
import json
import logging
import os
import tempfile

import qfex2.base_client as bc
from qfex2.base_client import _redact_for_log
from qfex2.config import QFEXConfig
from qfex2.logging_setup import setup_logging
from qfex2.trader_client import QFEXTraderClient
from fake_exchange import run_all

KEY = "PUBKEY-INVENTED-0123456789"


def test_redact_for_log_masks_the_key_in_dicts_and_text():
    auth = {"type": "auth", "params": {"hmac": {"public_key": KEY, "nonce": "n", "unix_ts": 1, "signature": "s"}}}
    for value in (auth, [auth], {"api_key": KEY}, "wss://trade.example?api_key=%s" % KEY,
                  "> GET /?api_key=%s HTTP/1.1" % KEY, "> GET /?x=1&api_key=%s&y=2 HTTP/1.1" % KEY,
                  "> TEXT '%s' [120 bytes]" % json.dumps(auth), "resp=%r" % (auth,)):
        assert KEY not in str(_redact_for_log(value)), value
    assert _redact_for_log("order_id=O1 px=4000") == "order_id=O1 px=4000"      # other text is untouched
    assert "&y=2" in _redact_for_log("/?api_key=%s&y=2" % KEY)
    assert _redact_for_log({"order_id": "O1", "n": 5, "x": None}) == {"order_id": "O1", "n": 5, "x": None}


async def test_connecting_trade_line_carries_no_key():
    c = QFEXTraderClient(QFEXConfig(is_prod=False, symbol_list=["GOLD-USD"], public_key=KEY, secret_key="s"),
                         type("S", (), {})())
    lines = []

    class Capture(logging.Handler):
        def emit(self, record):
            lines.append(record.getMessage())

    c.log.addHandler(Capture()); c.log.setLevel(logging.DEBUG)

    def connect(url, **kw):
        assert KEY in url                         # the key still goes to the exchange
        raise RuntimeError("no connection in a test")

    orig, bc.websockets.connect = bc.websockets.connect, connect
    try:
        try:
            await c._trade_session()
        except RuntimeError:
            pass
    finally:
        bc.websockets.connect = orig
    line = [x for x in lines if "connecting trade" in x]
    assert len(line) == 1 and "api_key=" in line[0] and KEY not in line[0], line
    assert all(KEY not in x for x in lines), lines


def test_log_file_carries_no_key_from_any_logger():
    path = os.path.join(tempfile.mkdtemp(), "t.log")
    root = logging.getLogger()
    before = (root.level, root.handlers[:])
    try:
        setup_logging("DEBUG", log_file=path, console=False)
        ws = logging.getLogger("websockets.client")
        ws.debug("> GET /?api_key=%s HTTP/1.1", KEY)                       # as websockets logs the handshake
        ws.debug("> TEXT '%s' [%d bytes]", json.dumps({"params": {"hmac": {"public_key": KEY}}}), 99)
        logging.getLogger("qfex.trader").info("connecting trade: %s", "wss://trade.example?api_key=" + KEY)
        try:
            raise ValueError("failed for wss://trade.example?api_key=" + KEY)
        except ValueError:
            logging.getLogger("x").exception("session ended")                # tracebacks too
        logging.getLogger("x").info("BID ACK order_id=%s px=%s", "O1", 4000)
        for h in root.handlers:
            h.flush()
        text = open(path).read()
    finally:
        for h in root.handlers:
            h.close()
        root.handlers[:] = before[1]; root.setLevel(before[0])
    assert KEY not in text, text
    assert text.count("api_key=<redacted>") == 3, text       # handshake, connecting line, exception text
    assert "BID ACK order_id=O1 px=4000" in text and "Traceback" in text, text


if __name__ == "__main__":
    run_all(globals())
