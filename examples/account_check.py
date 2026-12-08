"""
account_check.py — READ-ONLY snapshot of your QFEX account. Added 2026-11-05.

Connects to the trade websocket, authenticates, asks for balances, positions,
open orders and stop orders, prints a summary and exits. It never places,
modifies or cancels anything, and it does NOT turn on cancel_on_disconnect
(so running it cannot cancel your manual orders).

Run from the repo root (keys come from the environment, like the bots); the
report is printed and also saved as logs/account_check_<time>.txt:
    .venv/bin/python examples/account_check.py

It only ever sends auth, subscribe, get_user_orders and get_user_leverage.
Options (capture, added 2026-12-05):
    --listen <s>        how long to listen, 1 to 600 seconds (default 6)
    --raw               every received message as one JSON line in
                        logs/account_check_raw_<time>.jsonl (redacted)
    --account-id <uuid> subaccount for the session (or QFEX_ACCOUNT_ID);
                        without it the primary account is used
    --symbol <name>     report the position_response messages of this symbol
"""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import hashlib
import hmac
import json
import math
import os
import secrets
import sys
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

try:
    from qfex2.base_client import _redact_for_log
except ImportError:
    # qfex2 not installed in this interpreter: use the checkout, so the call above keeps working
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), os.pardir, "src"))
    from qfex2.base_client import _redact_for_log

LOG_DIR = "logs"
TRADE_URL = "wss://trade.qfex.com?api_key={pk}"


def auth_message(public_key: str, secret_key: str, account_id: Optional[str] = None) -> Dict[str, Any]:
    nonce = secrets.token_hex(16)
    ts = int(time.time())
    sig = hmac.new(secret_key.encode(), f"{nonce}:{ts}".encode(), hashlib.sha256).hexdigest()
    msg = {"type": "auth", "params": {"hmac": {"public_key": public_key, "nonce": nonce,
                                               "unix_ts": ts, "signature": sig}}}
    if account_id:
        # optional per the QFEX docs; without it the session uses the primary account
        msg["params"]["account_id"] = account_id
    return msg


def _listen_seconds(v: str) -> int:
    n = int(v)
    if not 1 <= n <= 600:
        raise argparse.ArgumentTypeError("must be a whole number from 1 to 600")
    return n


def _uuid(v: str) -> str:
    uuid.UUID(v)
    return v


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Read-only snapshot and capture of a QFEX account.")
    p.add_argument("--listen", type=_listen_seconds, default=6, metavar="SECONDS",
                   help="how long to listen, 1 to 600 (default 6)")
    p.add_argument("--raw", action="store_true",
                   help="write every received message, redacted, to logs/account_check_raw_<time>.jsonl")
    p.add_argument("--account-id", type=_uuid, default=os.environ.get("QFEX_ACCOUNT_ID") or None, metavar="UUID",
                   help="subaccount for the session (default: QFEX_ACCOUNT_ID, else the primary account)")
    p.add_argument("--symbol", metavar="NAME", help="report the position_response messages of this symbol")
    return p


def _d(v: Any) -> Dict[str, Any]:
    """v if it is an object, else an empty one: a malformed message never stops the report."""
    return v if isinstance(v, dict) else {}


def _num(v: Any):
    """float of a value QFEX sent, or None if missing, not a number, NaN or infinite."""
    if v is None or isinstance(v, (bool, dict, list)):
        return None
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def _amt(x, spec: str = ".2f") -> str:
    return "unknown" if x is None else format(x, spec)


def _money(x) -> str:
    return "unknown" if x is None else f"${x:,.2f}"


def summarize(msgs: List[Dict[str, Any]]) -> str:
    bal = None
    bal_seen = False   # a balance_response arrived (readable or not)
    positions: Dict[str, Dict[str, Any]] = {}
    positions_known = False   # no position_response is unknown, never 0 positions
    orders: Dict[str, Dict[str, Any]] = {}
    orders_known = False   # only an answer with a readable order list says how many there are
    stops: Dict[str, Dict[str, Any]] = {}
    for m in msgs:
        if "balance_response" in m:
            bal_seen, bal = True, _d(m["balance_response"])
        elif "position_response" in m:
            positions_known = True
            p = _d(m["position_response"])
            # an entry without a symbol keeps its own key
            sym = p.get("symbol")
            positions[sym if isinstance(sym, str) and sym else "?%d" % len(positions)] = p
        elif "all_orders_response" in m:
            listed = _d(m["all_orders_response"]).get("orders")
            if isinstance(listed, list):
                orders_known = True
                for o in listed:
                    oid = _d(o).get("order_id")
                    orders[oid if isinstance(oid, str) and oid else "?%d" % len(orders)] = _d(o)
        elif "stop_order_response" in m:
            s = _d(m["stop_order_response"])
            stops[s.get("stop_order_id") or s.get("order_id") or "?"] = s
    out = []
    if bal:
        # a missing or non-numeric value is shown as unknown, never as 0
        f = lambda k: _num(bal.get(k))
        parts = [f("deposit"), f("realised_pnl"), f("unrealised_pnl"), f("net_funding"), f("fees")]
        equity = None if None in parts else parts[0] + parts[1] + parts[2] + parts[3] - parts[4]
        out.append("BALANCE")
        out.append(f"  equity (approx)   {_money(equity)}   = deposit {_amt(f('deposit'))} + realised {_amt(f('realised_pnl'))}"
                   f" + unrealised {_amt(f('unrealised_pnl'))} + funding {_amt(f('net_funding'))} - fees {_amt(f('fees'))}")
        out.append(f"  available         {_money(f('available_balance'))}")
        out.append(f"  position margin   {_money(f('position_margin'))}")
        out.append(f"  order margin      {_money(f('order_margin'))}")
    elif bal_seen:
        out.append("BALANCE: invalid (the last balance_response was empty or not an object)")
    else:
        out.append("BALANCE: no balance message received")
    # a position whose size is unknown is listed, not hidden as flat
    open_pos = {s: p for s, p in positions.items()
                if _num(p.get("position")) is None or abs(_num(p.get("position"))) > 1e-12}
    if positions_known:
        out.append(f"OPEN POSITIONS ({len(open_pos)})")
    else:
        out.append("OPEN POSITIONS: unknown (no position_response received)")
    for s, p in sorted(open_pos.items()):
        s = p.get("symbol") if isinstance(p.get("symbol"), str) else "?"
        size = _num(p.get("position"))
        out.append(f"  {s:12s} size {'unknown' if size is None else format(size, '+g')}  avg {p.get('average_price', p.get('avg_price', '?'))}"
                   f"  unrealised {_amt(_num(p.get('unrealised_pnl')), '+.2f')}  margin {_amt(_num(p.get('margin_alloc')))}"
                   f"  open_orders(count, excl. stops) {p.get('open_orders', '?')}")
    if orders_known:
        out.append(f"OPEN ORDERS ({len(orders)})")
    else:
        out.append("OPEN ORDERS: unknown (no readable answer to get_user_orders)")
    # a missing remaining is shown as unknown, never as the order quantity
    for o in sorted(orders.values(), key=lambda o: (o.get("symbol", ""), o.get("type", ""))):
        out.append(f"  {o.get('symbol','?'):12s} {o.get('type','?'):12s} {o.get('side','?'):4s} remaining {_amt(_num(o.get('quantity_remaining')), 'g')}"
                   f" @ {o.get('price')}  status {o.get('status')}  id {o.get('order_id')}")
    out.append(f"STOP ORDERS SEEN ({len(stops)})")
    for s in stops.values():
        out.append(f"  {s.get('symbol','?'):12s} {s.get('stop_order_type', s.get('type','?')):12s} {s.get('direction', s.get('side','?'))}"
                   f" qty {s.get('quantity')} trigger {s.get('price')}  id {s.get('stop_order_id') or s.get('order_id')}")
    if not stops:
        out.append("  (QFEX doesn't document a stop-order snapshot, so 'none' here is NOT proof there are none —"
                   " check stop orders on the website)")
    return "\n".join(out)


def _kind(m: Optional[Dict[str, Any]]) -> str:
    if m is None:
        return "unreadable"
    if "err" in m:
        code = _d(m["err"]).get("error_code")
        return f"err {code if isinstance(code, str) else 'unknown'}"
    return next(iter(m), "empty")


# one received message: (UTC receive time, seconds since the subscribe or None
# before it, the message or None if it was not a JSON object)
Event = Tuple[str, Optional[float], Optional[Dict[str, Any]]]


def summarize_capture(events: List[Event], symbol: Optional[str] = None, listened: float = 0) -> str:
    """POSITION <symbol> (if asked), LEVERAGE and MESSAGES; a missing value is unknown, never 0."""
    out = []
    if symbol:
        hits = [(since, _d(m["position_response"])) for _, since, m in events
                if m and _d(m.get("position_response")).get("symbol") == symbol]
        if hits:
            last = hits[-1][1]
            out.append(f"POSITION {symbol}: first position_response after {_amt(hits[0][0], 'g')} s, {len(hits)} received,"
                       f" last leverage {_amt(_num(last.get('leverage')), 'g')},"
                       f" last position {_amt(_num(last.get('position')), '+g')}")
        else:
            out.append(f"POSITION {symbol}: no position_response for {symbol} in {listened:g} s")
    leverage: Dict[str, Any] = {}
    for _, _, m in events:
        if m and "user_leverage_response" in m:
            v = m["user_leverage_response"]                  # documented as a list, one entry per symbol
            for item in v if isinstance(v, list) else [v]:
                if isinstance(item, dict):
                    leverage[str(item.get("symbol", "?"))] = _num(item.get("leverage"))
    out.append(f"LEVERAGE ({len(leverage)})")
    for sym, lev in sorted(leverage.items()):
        out.append(f"  {sym:12s} {_amt(lev, 'g')}")
    if not leverage:
        out.append("  no user_leverage_response received")
    kinds: Dict[str, list] = {}
    for t, _, m in events:
        k = kinds.setdefault(_kind(m), [0, t, t])
        k[0] += 1
        k[2] = t
    out.append(f"MESSAGES ({len(events)})")
    for kind, (n, first, last) in sorted(kinds.items()):
        out.append(f"  {kind:28s} {n:5d}  first {first}  last {last}")
    return "\n".join(out)


async def main(argv: Optional[List[str]] = None, url: str = None, public_key: str = None,
               secret_key: str = None) -> str:
    import websockets
    args = build_parser().parse_args(argv)
    pk = public_key or os.environ.get("QFEX_PUBLIC_KEY")
    sk = secret_key or os.environ.get("QFEX_SECRET_KEY")
    if not pk or not sk:
        sys.exit("QFEX_PUBLIC_KEY / QFEX_SECRET_KEY are not set in this terminal")
    url = url or TRADE_URL.format(pk=pk)
    events: List[Event] = []
    subscribed_at = None
    raw_path = os.path.join(LOG_DIR, time.strftime("account_check_raw_%Y%m%d_%H%M%S.jsonl"))
    if args.raw:
        os.makedirs(LOG_DIR, exist_ok=True)

    def take(raw) -> Optional[Dict[str, Any]]:
        """Record one received frame (only received ones: our own auth message is never written)."""
        now = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        since = None if subscribed_at is None else round(time.monotonic() - subscribed_at, 3)
        try:
            m = json.loads(raw)
        except ValueError:
            m = None
        if not isinstance(m, dict):
            m = None
        events.append((now, since, m))
        if raw_fh:
            body = {"unreadable": True, "length": len(raw)} if m is None else {"msg": _redact_for_log(m)}
            line = json.dumps({"t": now, "since_subscribe_s": since, **body})
            # _redact_for_log keeps public_key by design; here neither it nor the account id is written
            for value, mark in ((pk, "<public_key>"), (args.account_id, "<account_id>")):
                if value:
                    line = line.replace(value, mark)
            raw_fh.write(line + "\n")
            raw_fh.flush()                                   # a killed run keeps what it received
        return m

    closed_after = None
    with (open(raw_path, "w") if args.raw else contextlib.nullcontext()) as raw_fh:
        async with websockets.connect(url, open_timeout=15) as ws:
            await ws.send(json.dumps(auth_message(pk, sk, args.account_id)))
            first = take(await asyncio.wait_for(ws.recv(), 15))
            if not (first or {}).get("authenticated"):
                raise SystemExit("authentication failed (response withheld)")
            await ws.send(json.dumps({"type": "subscribe", "params": {
                "channels": ["balances", "positions", "stop_orders", "order_responses"]}}))
            subscribed_at = time.monotonic()
            await ws.send(json.dumps({"type": "get_user_orders", "params": {"limit": 1000, "offset": 0}}))
            await ws.send(json.dumps({"type": "get_user_leverage", "params": {"limit": 1000, "offset": 0}}))
            deadline = subscribed_at + args.listen
            while True:
                left = deadline - time.monotonic()
                if left <= 0:
                    break
                try:
                    take(await asyncio.wait_for(ws.recv(), left))
                except asyncio.TimeoutError:
                    break
                except websockets.ConnectionClosed:
                    closed_after = round(time.monotonic() - subscribed_at, 1)
                    break
    out = [summarize([m for _, _, m in events if m]),
           summarize_capture(events, args.symbol, args.listen if closed_after is None else closed_after)]
    if closed_after is not None:
        out.append(f"CONNECTION closed by the exchange after {closed_after:g} s of {args.listen} s")
    if args.raw:
        out.append(f"RAW {raw_path} ({len(events)} lines)")
    return "\n".join(out)


if __name__ == "__main__":
    report = asyncio.run(main())
    print(report)
    # also saved under logs/ so it can be reviewed later
    os.makedirs(LOG_DIR, exist_ok=True)
    path = os.path.join(LOG_DIR, time.strftime("account_check_%Y%m%d_%H%M%S.txt"))
    with open(path, "w") as fh:
        fh.write(report + "\n")
    print(f"\nsaved to {path}")
