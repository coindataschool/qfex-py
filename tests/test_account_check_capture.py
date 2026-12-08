"""account_check as a read-only capture: --listen, --raw, --account-id, --symbol,
LEVERAGE and MESSAGES. The real main runs against a socket in memory; nothing
here touches the exchange and every key, id and symbol is invented.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_account_check_capture.py
"""
import asyncio
import contextlib
import io
import itertools
import json
import os
import re
import tempfile

import websockets

import account_check
from fake_exchange import MemoryWS, run_all

os.environ.pop("QFEX_ACCOUNT_ID", None)          # the test never reads a real account id

PK, SK = "pub-feedc0ffee-invented", "sec-invented"
ACCOUNT = "11111111-2222-4333-8444-555555555555"
SYM = "TEST-USD"
OK = {"authenticated": True}
ALLOWED = ["auth", "subscribe", "get_user_orders", "get_user_leverage"]
FORBIDDEN = {"cancel_on_disconnect", "add_order", "cancel_order", "modify_order",
             "cancel_stop_order", "set_user_leverage"}


class Sock(MemoryWS):
    """Hands out `frames` in order (dict -> JSON, str -> as is, callable -> called
    with the socket); afterwards the connection is closed, or silent with hang."""

    def __init__(self, frames, hang=False):
        super().__init__(lambda msg: None)
        self.frames, self.hang = list(frames), hang

    async def recv(self):
        if not self.frames:
            if self.hang:
                await asyncio.sleep(3600)
            raise websockets.ConnectionClosedOK(None, None)
        f = self.frames.pop(0)
        f = f(self) if callable(f) else f
        return f if isinstance(f, str) else json.dumps(f)


def run(argv, frames, hang=False):
    """-> (report, socket, parsed lines of the raw capture)."""
    sock = Sock([OK] + list(frames), hang)
    websockets.connect = lambda url, **kw: sock
    with tempfile.TemporaryDirectory() as tmp:
        account_check.LOG_DIR = tmp
        report = asyncio.run(account_check.main(argv, public_key=PK, secret_key=SK))
        raw = [json.loads(l) for name in os.listdir(tmp) for l in open(os.path.join(tmp, name))]
    return report, sock, raw


def test_only_read_types_sent_for_every_option_combination():
    options = (["--listen", "1"], ["--raw"], ["--account-id", ACCOUNT], ["--symbol", SYM])
    seen = set()
    for picked in itertools.product((False, True), repeat=len(options)):
        argv = [a for on, opt in zip(picked, options) if on for a in opt]
        _, sock, _ = run(argv, [{"position_response": {"symbol": SYM}}])
        types = [m["type"] for m in sock.sent]
        assert types == ALLOWED, (argv, types)
        seen.update(types)
        params = sock.sent[0]["params"]
        want = {"hmac", "account_id"} if "--account-id" in argv else {"hmac"}
        assert set(params) == want and set(params["hmac"]) == {"public_key", "nonce", "unix_ts", "signature"}, (argv, params)
        assert params.get("account_id") in (None, ACCOUNT)
    assert seen == set(ALLOWED) and not seen & FORBIDDEN, seen


def test_requests_have_documented_shape():
    _, sock, _ = run([], [])
    assert sock.sent[1] == {"type": "subscribe", "params": {
        "channels": ["balances", "positions", "stop_orders", "order_responses"]}}, sock.sent[1]
    assert sock.sent[3] == {"type": "get_user_leverage", "params": {"limit": 1000, "offset": 0}}, sock.sent[3]


def test_account_id_from_environment():
    os.environ["QFEX_ACCOUNT_ID"] = ACCOUNT
    try:
        _, sock, _ = run([], [])
    finally:
        del os.environ["QFEX_ACCOUNT_ID"]
    assert sock.sent[0]["params"]["account_id"] == ACCOUNT
    assert [m["type"] for m in sock.sent] == ALLOWED


def test_listen_and_account_id_arguments():
    parse = account_check.build_parser().parse_args
    assert parse([]).listen == 6 and parse(["--listen", "600"]).listen == 600 and parse(["--listen", "1"]).listen == 1
    for bad in (["--listen", "0"], ["--listen", "601"], ["--listen", "1.5"], ["--listen", "x"],
                ["--account-id", "not-a-uuid"]):
        with contextlib.redirect_stderr(io.StringIO()):
            try:
                parse(bad)
            except SystemExit as e:
                assert e.code == 2, bad
            else:
                raise AssertionError(f"accepted {bad}")


def test_case19_missing_field_is_unknown_and_capture_goes_on():
    report, _, raw = run(["--raw", "--symbol", SYM], [
        {"position_response": {"symbol": SYM}},                     # no leverage, no position
        {"position_response": None},
        {"user_leverage_response": [{"symbol": SYM}, {"symbol": "OTHER-USD", "leverage": "20"}, "junk"]},
        {"balance_response": {"available_balance": 12.5}},
    ])
    assert f"POSITION {SYM}: first position_response after" in report, report
    assert "1 received, last leverage unknown, last position unknown" in report, report
    lev = report[report.index("LEVERAGE"):report.index("MESSAGES")]
    assert re.search(rf"{SYM}\s+unknown", lev) and re.search(r"OTHER-USD\s+20\b", lev) and " 0" not in lev, lev
    assert "available         $12.50" in report, report            # the message after the gaps was still read
    assert len(raw) == 5, raw


def test_case20_non_json_message_drops_alone():
    text = "<<not json: invented-payload>>"
    report, _, raw = run(["--raw"], [{"subscribed": "balances"}, text, [1, 2],
                                     {"balance_response": {"available_balance": 7}}])
    bad = [l for l in raw if "msg" not in l]
    assert [(l["unreadable"], l["length"]) for l in bad] == [(True, len(text)), (True, 6)], raw
    assert all(set(l) == {"t", "since_subscribe_s", "unreadable", "length"} for l in bad), bad
    assert "invented-payload" not in json.dumps(raw) and "invented-payload" not in report
    msgs = report[report.index("MESSAGES"):]
    assert re.search(r"unreadable\s+2\b", msgs) and re.search(r"subscribed\s+1\b", msgs), msgs
    assert "available         $7.00" in report, report


def test_echoed_auth_is_redacted_in_raw_and_summary():
    echo = lambda sock: {"err": {"error_code": "InvalidRequest", "incoming_message": sock.sent[0]}}
    report, sock, raw = run(["--raw", "--account-id", ACCOUNT], [echo, {"err": {"message": "no code"}}])
    hmac_sent = sock.sent[0]["params"]["hmac"]
    text = json.dumps(raw) + report
    for secret in (hmac_sent["nonce"], hmac_sent["signature"], PK, SK, ACCOUNT):
        assert secret not in text, secret
    assert raw[1]["msg"]["err"]["error_code"] == "InvalidRequest", raw[1]
    msgs = report[report.index("MESSAGES"):]
    assert re.search(r"err InvalidRequest\s+1\b", msgs) and re.search(r"err unknown\s+1\b", msgs), msgs


def test_symbol_summary_and_raw_line_format():
    report, _, raw = run(["--raw", "--symbol", SYM], [
        {"position_response": {"symbol": SYM, "leverage": 3, "position": 0}},
        {"position_response": {"symbol": "OTHER-USD", "leverage": 9, "position": 4}},
        {"position_response": {"symbol": SYM, "leverage": "5", "position": "0.01"}},
    ])
    assert "2 received, last leverage 5, last position +0.01" in report, report
    assert raw[0]["msg"] == OK and raw[0]["since_subscribe_s"] is None, raw[0]      # before the subscribe
    for line in raw[1:]:
        assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z", line["t"]), line
        assert isinstance(line["since_subscribe_s"], float) and line["since_subscribe_s"] >= 0, line
    assert re.search(r"position_response\s+3\s+first \S+Z\s+last \S+Z", report), report


def test_no_position_for_symbol_after_listen_time():
    report, _, raw = run(["--listen", "1", "--symbol", SYM],
                         [{"position_response": {"symbol": "OTHER-USD", "position": 1}}], hang=True)
    assert f"no position_response for {SYM} in 1 s" in report, report
    assert raw == [] and "RAW" not in report                    # no --raw, no file


if __name__ == "__main__":
    run_all(globals())
