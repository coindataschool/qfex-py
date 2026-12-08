"""In-memory stand-in for the QFEX trade socket, shared by the tests below.

No network: every outgoing trade message is captured in c.sent and answered by a
test-supplied function with invented order_responses. Keys are invented ("k"/"s").
"""
import asyncio
from decimal import Decimal

from qfex2.models import BBO, PositionState

SYM = "GOLD-USD"


def wire(c, answer):
    """Route c's outgoing trade messages through answer(msg) -> list of replies.

    A reply is either an order_response dict or ("err", err_dict) for the
    {"err": ...} envelope. answer may return None for "no reply" (a timeout).
    Replies are delivered in order on a separate task, like the receive loop.
    """
    c.sent = []
    c._fake_tasks = set()

    async def deliver(replies):
        for r in replies:
            if isinstance(r, tuple) and r[0] == "err":
                await c._handle_trade_error(r[1])
            else:
                await c._handle_order_response(r)

    async def enqueue(msg):
        if c._stop.is_set():
            raise RuntimeError("client is stopping; cannot send")
        c.sent.append(msg)
        replies = answer(msg) or []
        t = asyncio.get_running_loop().create_task(deliver(replies))
        c._fake_tasks.add(t)
        t.add_done_callback(c._fake_tasks.discard)

    c._enqueue_trade = enqueue


def reply(msg, status, order_id="oid", **extra):
    """An order_response answering add_order `msg` with `status`."""
    p = msg["params"]
    r = {"order_id": order_id, "client_order_id": p["client_order_id"], "symbol": p["symbol"],
         "status": status, "type": p["order_type"], "side": p["side"],
         "quantity": p["quantity"], "quantity_remaining": p["quantity"],
         "price": p.get("price", 0), "trade_id": None}
    r.update(extra)
    return r


def set_position(c, pos, avg="4000", sym=SYM):
    c.positions[sym] = PositionState(symbol=sym, position=Decimal(pos), average_price=Decimal(avg))


def bbo(bid, ask, sym=SYM):
    return BBO(symbol=sym, bid_px=Decimal(str(bid)), bid_qty=Decimal("1"),
               ask_px=Decimal(str(ask)), ask_qty=Decimal("1"))


async def settle(n=10):
    for _ in range(n):
        await asyncio.sleep(0)


def run_all(namespace):
    """Run every test_* in namespace (async or plain), print PASS/FAIL each, exit 1 on any failure."""
    import inspect, sys, traceback
    bad = 0
    for k, v in list(namespace.items()):
        if not k.startswith("test_"):
            continue
        try:
            asyncio.run(v()) if inspect.iscoroutinefunction(v) else v()
            print("PASS", k)
        except Exception as e:
            bad += 1
            print("FAIL", k, "-", type(e).__name__, str(e)[:200])
            traceback.print_exc(limit=-1)
    sys.exit(1 if bad else 0)


def quiet(s):
    """Disable the two helpers that need refdata/mark price, as the existing tests do."""
    s._quantize_to_tick = lambda p, sym, round_up: p
    s._mark_price_makes_trigger_unplaceable = lambda *a: False
    object.__setattr__(s.cfg, "mid_price_underlier_weight", Decimal("0"))


class MemoryWS:
    """In-memory trade socket for the real _trade_session (no network): every frame
    the client sends goes to respond(msg) -> list of frames (dicts) the "exchange"
    sends back, delivered through the client's own receive loop. close() ends it."""

    def __init__(self, respond):
        self.respond = respond
        self.sent = []
        self.incoming = asyncio.Queue()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def send(self, raw):
        import json
        msg = json.loads(raw)
        self.sent.append(msg)
        for frame in self.respond(msg) or []:
            self.incoming.put_nowait(json.dumps(frame))

    async def recv(self):
        import json
        return json.dumps({"authenticated": True})

    def push(self, frame):
        import json
        self.incoming.put_nowait(json.dumps(frame))

    def close(self):
        self.incoming.put_nowait(None)

    def __aiter__(self):
        return self

    async def __anext__(self):
        raw = await self.incoming.get()
        if raw is None:
            raise StopAsyncIteration
        return raw


def run_memory_session(c, ws):
    """Start c's real _trade_session over `ws` as a task; returns the task."""
    import qfex2.base_client as bc
    bc.websockets.connect = lambda url, **kw: ws
    return asyncio.get_running_loop().create_task(c._trade_session())
