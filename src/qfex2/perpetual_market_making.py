"""
PerpetualMarketMakingStrategy

A port of Hummingbot's perpetual_market_making strategy onto qfex2.
Single symbol, single order level (one resting bid, one resting ask) —
simpler than Hummingbot's version, which supports multiple levels,
inventory skew, and an external price source; none of that is ported.

State machine, same shape as Hummingbot's tick():
    position == 0   -> QUOTING: rest a bid and ask around BBO midpoint,
                        refresh if the market moves past a tolerance band.
    position != 0   -> POSITION-MANAGING: cancel resting quotes (no fresh
                        quoting while holding a position), manage the exit
                        via a resting stop-loss and take-profit order.

Driven by on_bbo, not a clock — each BBO tick is this strategy's tick().
guard_reentrant() (strategy.py) prevents overlapping ticks.

Differences from Hummingbot:

1. Exits are native QFEX STOP_LOSS/TAKE_PROFIT orders, not Hummingbot's
   manual poll-and-chase. QFEX's stop orders trigger server-side against
   mark price and convert to an immediate MARKET order — guaranteed to
   fire (modulo book liquidity), unlike Hummingbot's limit order which
   can sit unfilled with no escalation.

2. The native legs are Stop MARKET orders — QFEX has no native "stop
   limit" order type. With take_profit_maker (opt-in, off by default,
   see item 8) the take-profit is a resting reduce_only ALO order instead.

3. Renew-if-stale is ported, but purely time-based: re-place at a fresh
   price after enough time has passed, not Hummingbot's local
   breach-detection-and-chase (which QFEX's native trigger replaces).

4. No order_levels, inventory skew, external price source, order
   optimization, or budget/margin pre-check — QFEX's own
   FAILED_MARGIN_CHECK rejection is relied on instead. Minimal viable
   port, not feature-complete.

5. Quoting reference price is a configurable blend of underlier price
   and BBO midpoint (see _compute_mid), not pure BBO midpoint and not
   mark price. Mark price is still what stop orders trigger against.

6. Circuit breakers (mark_price / underlier_price / one-sided book /
   order-error streak) PAUSE new quoting instead of shutting the process
   down: resting quotes are cancelled, no new ones are placed, and
   quoting resumes on its own once the trigger has stayed clear for
   PerpetualMarketMakingConfig.breaker_resume_healthy_ticks consecutive
   ticks (order-error breaker: once its cooldown has elapsed). A position
   that is already open keeps being managed the whole time (BBO-
   triggered close + native stop orders). The original one-shot
   cancel-everything / force-close / client.stop() behavior is still
   available via breaker_hard_stop=True — see _tick.

7. Spread gate: a separate, always-soft pause on the live BBO spread —
   quoting pauses when the spread stays above quote_pause_spread for
   quote_pause_spread_bad_ticks consecutive ticks and the gate clears
   once it drops below quote_resume_spread (then the usual
   breaker_resume_healthy_ticks countdown applies). Needs no underlier
   feed, so it works at mid_price_underlier_weight == 0, where the
   underlier breaker is skipped. Added after the 2026-09-18 16:31 GOLD-USD
   incident (thin book, ask jumped 4392 -> 4440, BBO mid ~0.6% above the
   underlier; three bids placed off that mid were filled within seconds
   for ~140 bps). Unlike the breakers above it never triggers the
   breaker_hard_stop shutdown — see _update_spread_gate.

8. Maker exit (cfg.take_profit_maker, opt-in, default off): after an entry
   fill the take-profit is a resting ALO order on the exit side at the
   take-profit price, in the size of the position, reduce_only — instead
   of the native TAKE_PROFIT stop and instead of the BBO MARKET close for
   the take-profit. The stop-loss is unchanged (native stop + BBO MARKET
   close). Added after the 2026-12-05 live run, where every exit was a
   MARKET order. See _manage_tp_alo for the cases (rejected, stop-loss
   first, full and partial fill, late answer, shutdown and reconnect).

9. Exit at the best own-side price (cfg.exit_join_best, default
   on, only with take_profit_maker): if the BBO has already crossed the take-profit price before the
   exit ALO rests, the exit is a reduce_only ALO at the best price of the
   own exit side (SELL at the best ask, BUY at the best bid) instead of
   a MARKET close, as long as that price is on the profit side of the
   entry; it follows that price with order_refresh_tolerance. Added
   after the 2026-12-05/06 live run: 6 of 9 take-profit exits were
   MARKET closes for exactly this reason. See _exit_join.

10. A MARKET close never waits for a cancel: when the stop-loss
   fires, or the take-profit closes at market, the reduce_only MARKET
   order goes out at once and the cancel of a resting exit ALO runs in
   parallel. No number of failed cancels switches the stop-loss off.
   Should both the MARKET close and the exit ALO fill and leave a
   counter position, it is closed through _trim_excess_position — see
   _close_counter_position.
"""

from __future__ import annotations

import asyncio
import logging
import secrets
import json
import time
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Callable, Dict, Optional, Tuple

from .base_client import _CANCEL_GONE_STATUSES, QFEXTradeError, _finite_decimal, _redact_for_log, cancel_outcome_is_gone
from .trader_client import QFEXTraderClient
from .models import BBO, Side
from .strategy import TraderStrategy
from .trigger_logger import TriggerLogger

# _MAX_STOP_CANCEL_FAILURES / _MARK_PRICE_BREAK_MARKET_CLOSE_MAX_ATTEMPTS
# used to be fixed module constants here; they're now
# self.client.cfg.max_stop_cancel_failures /
# mark_price_break_market_close_max_attempts — see QFEXConfig
# (config.py) for defaults and the reasoning for living there: both are
# strategy-agnostic retry policy, not something specific to this
# strategy's design, even though this strategy is their only consumer
# today.

# Per-reason pieces for _handle_price_feed_broken's CRITICAL log line —
# keyed by the `reason` string each is_*_broken() check reports (see
# _tick). Each entry is (is_deviation, value_getter, streak_required_
# getter):
#   is_deviation: True for the two magnitude checks (mark_price,
#     underlier_price), which share "has deviated from BBO midpoint"
#     phrasing; False for one_sided_book, worded differently since
#     there's no midpoint to have deviated from.
#   value_getter: given the strategy instance, returns the broken feed's
#     current reading to report — None for one_sided_book (no such
#     value).
#   streak_required_getter: given the strategy instance, returns the
#     confirmation-window count to cite in the log — all three read
#     this from strat.client.cfg (see QFEXConfig), since all three are
#     per-instance configurable, not fixed. Wrapped in a lambda uniformly
#     across all three entries even though a plain attribute lookup
#     would do, so the table's third slot always has one shape
#     (a callable) rather than mixing callables with bare values.
# A new circuit-breaker cause later means adding one entry here, not a
# branch in _log_price_feed_broken to keep in sync with the others.
# (Also reused by _log_quoting_paused for the pause-mode log line.)
_PRICE_FEED_BROKEN_REASONS: Dict[str, tuple] = {
    "mark_price": (
        True,
        lambda strat: strat.client.mark_price_by_symbol.get(strat.symbol),
        lambda strat: strat.client.cfg.mark_price_deviation_streak_required,
    ),
    "underlier_price": (
        True,
        lambda strat: strat.client.underlier_price_by_symbol.get(strat.symbol),
        lambda strat: strat.client.cfg.underlier_price_deviation_streak_required,
    ),
    "one_sided_book": (
        False,
        None,
        lambda strat: strat.client.cfg.one_sided_book_streak_required,
    ),
}


# Process exit code when a counter position could not be closed (see
# PerpetualMarketMakingStrategy._halt_on_counter_position); the supervisor
# does not restart a bot that exits with it.
COUNTER_POSITION_RC = 5

@dataclass(frozen=True)
class PerpetualMarketMakingConfig:
    """
    Tunable parameters for PerpetualMarketMakingStrategy. A frozen
    dataclass (same pattern as QFEXConfig in config.py) rather than loose
    constructor args, since there are enough of these that keyword-only
    construction with named fields is meaningfully more readable at the
    call site than a long positional/keyword arg list on the strategy's
    own __init__.

    Spread/price fields are fractions, not percentages — 0.001 means
    0.1%, matching how Hummingbot's start.py divides its config map's
    percentage inputs by Decimal('100') before constructing the strategy
    (see perpetual_market_making/start.py) rather than working in raw
    percentage points internally. Keeping qfex2's config in the same
    post-conversion units avoids a second implicit unit change at a
    different layer.
    """

    order_amount: Decimal
    # Quoting (only used while position == 0)
    bid_spread: Decimal  # fraction below mid, e.g. Decimal("0.001") = 0.1%
    ask_spread: Decimal  # fraction above mid
    order_refresh_tolerance: Decimal = Decimal("0.0002")  # fraction; see _quotes_are_stale
    price_ceiling: Optional[Decimal] = None  # None = no ceiling (Hummingbot default -1)
    price_floor: Optional[Decimal] = None  # None = no floor

    # Reference ("mid") price for quoting is a weighted blend of underlier
    # price and BBO midpoint:
    #   mid = mid_price_underlier_weight * underlier_price
    #       + (1 - mid_price_underlier_weight) * (bbo.bid_px + bbo.ask_px) / 2
    # rather than pure BBO midpoint. Default (0.8) weights underlier
    # heavily — underlier is a slower-moving index/reference price, less
    # susceptible to momentary BBO noise/thin-book spikes than raw BBO
    # midpoint alone.
    #
    # Only ONE weight is a field; the BBO weight is derived as
    # `1 - mid_price_underlier_weight` (see mid_price_bbo_weight property
    # below), not a second independent field. Two independently-settable
    # weights that are supposed to sum to 1 is a representable-but-
    # invalid state (nothing stops underlier_weight=0.8, bbo_weight=0.8)
    # — collapsing to one field makes that state unrepresentable rather
    # than validated after the fact. This gives up the ability to shrink
    # mid toward zero or amplify it beyond the blended price, which was
    # possible before this change — deliberately, in favor of "weights
    # always sum to 1" being structurally guaranteed.
    mid_price_underlier_weight: Decimal = Decimal("0.8")

    # Position exit (only used while position != 0)
    stop_loss_spread: Decimal = Decimal("0.01")  # fraction beyond entry, adverse direction
    take_profit_spread: Decimal = Decimal("0.01")  # fraction beyond entry, favorable direction
    # True = the take-profit is a resting reduce_only ALO order at the
    # take-profit price (a maker exit); False (the default) = native
    # TAKE_PROFIT stop plus BBO MARKET close, as before. Opt-in. The
    # stop-loss is the same either way.
    take_profit_maker: bool = False
    # Needs take_profit_maker. True = a take-profit price the BBO has
    # already crossed is exited with a reduce_only ALO at the best price of
    # the own exit side; False = MARKET close in that case, as before.
    exit_join_best: bool = True

    # Consecutive BBO ticks the stop-loss trigger must stay crossed
    # before _maybe_bbo_triggered_close actually fires the close — a
    # confirmation window, same shape as the circuit breakers'
    # *_streak_required fields, but scoped to this one mechanism and
    # exposed via --bbo-stop-loss-confirm-streak in perpetual_maker.py
    # (unlike QFEXConfig's circuit-breaker fields, which are deliberately
    # code-only) — this one's a trading parameter under active
    # iteration, not an infrequently-tuned reliability knob, so it
    # belongs with the other CLI-exposed strategy parameters here.
    # Default 1 means "fire on the very first crossing tick" — today's
    # original behavior, unchanged unless explicitly configured higher.
    #
    # Deliberately does NOT apply to take-profit: raised at the user's
    # request (2026-08-02) specifically to make stop-loss less reactive
    # to a brief BBO wick that might reverse before a real move is
    # confirmed — asymmetric because a slow take-profit only costs some
    # unrealized gain (bounded, gradual), while a slow stop-loss means
    # staying in a position actively moving against you for longer (cost
    # compounds the longer confirmation takes) — the two failure modes
    # aren't symmetric, so there's no case made yet for slowing down
    # take-profit the same way.
    bbo_stop_loss_confirm_streak: int = 1

    # Added 2026-10-19 (GOLD, Sun 08:38 UTC): QFEX's GOLD book emptied to
    # bid 4084 / ask 4784 while mark stayed at 4161. The BBO stop-loss saw
    # the 4084 bid and kept trying to MARKET-sell into the hole. When the
    # spread is wider than this, the book is treated as broken and the BBO
    # stop-loss only fires if mark_price agrees the stop is hit; otherwise
    # the exchange-side (mark-triggered) STOP_LOSS is left to do the job.
    # 0.005 = 50 bps; normal GOLD/US500 spreads are 1-5 bps.
    bbo_close_max_spread: Decimal = Decimal("0.005")

    # Circuit-breaker RESPONSE (what to do once a breaker in QFEXConfig has
    # detected a problem — the detection thresholds/streaks themselves
    # stay on QFEXConfig, code-only, as before). These three live here
    # rather than on QFEXConfig because they describe how THIS strategy
    # reacts (pause quoting vs. shut down), not how a feed is judged
    # broken; and defaults here mean perpetual_maker.py needs no change.
    #
    # breaker_hard_stop=False (default): a tripped breaker only PAUSES new
    # quoting — resting quotes are cancelled, no new ones are placed, an
    # open position keeps being managed, and quoting resumes by itself
    # (see _update_pause_state). True restores the original one-shot
    # behavior: cancel everything, force-close any position, client.stop(),
    # manual restart required (_handle_price_feed_broken /
    # _handle_order_error_streak_broken / _execute_emergency_shutdown).
    breaker_hard_stop: bool = False
    # Consecutive evaluated ticks with NO breaker condition active before
    # a paused strategy resumes quoting. The price-feed breakers' streaks
    # reset to 0 on the very first healthy tick, so without this a feed
    # hovering around its threshold would flap pause/resume every other
    # tick; 20 ticks is ~10s at the ~0.5s BBO cadence seen in the logs.
    breaker_resume_healthy_ticks: int = 20
    # Order-error breaker only: how long quoting stays paused after
    # order_error_streak_required consecutive failures (any further
    # failure while the streak is still >= required re-arms the timer).
    # Needed because that streak is reset only by an ACK/FILLED response
    # — and a paused, flat strategy places nothing, so no ACK could ever
    # arrive to clear it. On resume the streak is reset to 0, so a
    # still-broken exchange re-trips after order_error_streak_required
    # fresh failures rather than being forgiven silently.
    order_error_pause_cooldown_s: float = 30.0

    # Spread gate (see module docstring item 7 and _update_spread_gate).
    # Fractions of BBO mid, like every other spread field here — 0.002 is
    # 20 bps. Calibrated on GOLD-USD logs 2026-09-15..18: normal spread
    # median ~4-5 bps, 99.9th percentile ~7.5 bps, versus 35-120 bps
    # during the 16:31 incident — so 20 bps sits ~4x above normal. THE
    # RIGHT VALUE IS SYMBOL-SPECIFIC: on a symbol whose ordinary spread is
    # anywhere near this, the gate would pause constantly — check that
    # symbol's spread distribution before running it. None disables the
    # gate entirely.
    quote_pause_spread: Optional[Decimal] = Decimal("0.002")
    # Consecutive two-sided ticks above quote_pause_spread before pausing.
    # Default 1 = pause on the first blown-out tick. Chosen from the four
    # days of GOLD-USD logs (2026-09-15..18): requiring 2 ticks would
    # have let the first bad tick of an episode through, and a quote
    # placed off a blown-out mid is exactly what got filled at 16:31 —
    # while 1 tick only adds ~5 extra ~10-second pauses across all four
    # days (~17 min total paused out of 96h, vs ~16 min at 2 ticks).
    # Raise it if a symbol's book flickers wide for a single tick often.
    quote_pause_spread_bad_ticks: int = 1
    # The gate clears the first tick the spread is back below this
    # (hysteresis: strictly below quote_pause_spread, so a spread hovering
    # around the pause threshold can't flap the gate), after which
    # breaker_resume_healthy_ticks must still elapse before quoting resumes.
    quote_resume_spread: Decimal = Decimal("0.0012")

    def __post_init__(self) -> None:
        if (
            self.quote_pause_spread is not None
            and self.quote_resume_spread >= self.quote_pause_spread
        ):
            raise ValueError(
                "quote_resume_spread (%s) must be below quote_pause_spread "
                "(%s), otherwise the spread gate has no hysteresis"
                % (self.quote_resume_spread, self.quote_pause_spread)
            )

    @property
    def mid_price_bbo_weight(self) -> Decimal:
        """
        Derived, not stored — always `1 - mid_price_underlier_weight`, so
        the two weights sum to exactly 1 by construction. See
        mid_price_underlier_weight's comment above for why this isn't a
        second independent field.
        """
        return Decimal("1") - self.mid_price_underlier_weight


class PerpetualMarketMakingStrategy(TraderStrategy):
    """
    See module docstring for the full design. Single symbol per instance
    — construct one of these per symbol you want to quote.
    """

    def __init__(
        self,
        client: QFEXTraderClient,
        symbol: str,
        cfg: PerpetualMarketMakingConfig,
        trigger_log_file: Optional[str] = None,
        taker_ledger_file: Optional[str] = None,
        pnl_ledger_file: Optional[str] = None,
    ) -> None:
        super().__init__(client)
        self.symbol = symbol
        self.cfg = cfg
        # Added 2026-10-31: one JSON line per TAKER fill (every non-ALO fill = the bot's
        # exits), read by bot_supervisor.py for the weekly taker-volume cap / pace.
        # None = don't record (tests, ad-hoc runs).
        self.taker_ledger_file = taker_ledger_file
        # Added 2026-11-13: account realised P&L + fees, one JSON line whenever either
        # changes; the supervisor uses it to judge recent cost per $10k.
        self.pnl_ledger_file = pnl_ledger_file
        self._pnl_last: Optional[Tuple[float, float]] = None

        # Appends one JSONL record per successfully-ACKed STOP_LOSS/
        # TAKE_PROFIT placement — trigger_price, order_id, side, and
        # which leg it is are all known with certainty here, unlike
        # trying to recover them after the fact from QFEX's
        # historic-orders/trade endpoints (both collapse either leg into
        # an indistinguishable STOP_MARKET execution once triggered —
        # confirmed by inspecting real historic-orders responses). See
        # _place_one_stop_leg for the write call.
        #
        # trigger_log_file is caller-supplied (see perpetual_maker.py,
        # where it's derived from --log-file's directory as
        # "triggers_<run_started_at>.jsonl" — no separate CLI flag) —
        # not hardcoded here, matching how this file has no opinion on
        # log paths generally. Required (not Optional in practice): the
        # only current caller (perpetual_maker.py) always supplies one,
        # so a None here means a direct/programmatic construction forgot
        # it — worth failing loudly rather than silently writing to a
        # hardcoded default path.
        # 2026-11-28: optional. None (now the default from perpetual_maker.py)
        # writes no trigger file — the main log already records every stop /
        # take-profit ACK (order_id, trigger) and QFEX's triggered fills carry
        # client_order_id "stop-order-<that order_id>", so exits can be matched
        # to their leg without it.
        self.trigger_logger: Optional[TriggerLogger] = (
            TriggerLogger(out_path=trigger_log_file) if trigger_log_file else None
        )

        # --- Quoting-mode state (position == 0) ---
        self.bid_order_id: Optional[str] = None
        self.ask_order_id: Optional[str] = None
        self.bid_price: Optional[Decimal] = None
        self.ask_price: Optional[Decimal] = None

        # --- Position-managing-mode state (position != 0) ---
        self.stop_loss_order_id: Optional[str] = None
        self.stop_loss_trigger_price: Optional[Decimal] = None
        self.take_profit_order_id: Optional[str] = None
        self.take_profit_trigger_price: Optional[Decimal] = None
        # exit_qty / average_price the CURRENTLY RESTING stop orders were
        # sized/triggered against — compared against the live position
        # each tick so a partial fill (which changes exit_qty and usually
        # average_price together) triggers an immediate renewal. See
        # _maybe_renew_stop_orders.
        self._stop_orders_qty: Optional[Decimal] = None
        self._stop_orders_avg_price: Optional[Decimal] = None
        # Added 2026-10-27: what each resting leg was actually placed for, keyed by
        # its order-id attribute name -> (exit_side, qty, average_price) — the
        # direction too, so a flip at the same size/price is stale. _stop_orders_qty above
        # is per PAIR and gets overwritten when only one leg is (re)placed, which hid
        # a stale-sized leg (US500 2026-10-26 20:51: STOP_LOSS sized 0.014 after the
        # first partial fill stayed at 0.014 when the position grew to 0.07, because
        # the TAKE_PROFIT leg was placed later for 0.07).
        self._stop_leg_placed_for: Dict[str, Tuple[Decimal, Decimal]] = {}
        # Exit side each resting leg was placed with, same keys. Qty and
        # average_price alone can't tell a long from a short of the same
        # size at the same entry price (a fill that flips the position
        # straight through zero), and a leg left on the old side is the
        # wrong exit for the new position. A leg with no entry here isn't
        # judged on side.
        self._stop_leg_side: Dict[str, Side] = {}
        # Consecutive cancel_stop_order failure count, keyed by
        # stop_order_id — see _cancel_stop_orders_if_any /
        # _note_stop_cancel_failure. Popped once the order is confirmed
        # gone. At self.client.cfg.max_stop_cancel_failures the order
        # stays tracked (it may still rest) and is not retried further.
        self._stop_cancel_failures: Dict[str, int] = {}
        # same bound for quote (ALO) cancels, keyed by order_id.
        self._quote_cancel_failures: Dict[str, int] = {}
        self._alo_cancels_in_flight: set = set()   # order ids whose cancel runs now
        # Monotonic timestamp of the most recent send_stop_loss/
        # send_take_profit ATTEMPT for this leg — set on every attempt
        # (success, reject, or timeout). Used only for logging/
        # diagnostics now; the actual retry gate is
        # client.is_order_outstanding() below, not this timestamp. See
        # _place_stop_orders. None until the first attempt for that leg.
        self._stop_loss_last_attempt_at: Optional[float] = None
        self._take_profit_last_attempt_at: Optional[float] = None
        # client_order_id used for the most recent attempt at this leg —
        # explicitly generated here (rather than left to
        # _send_order_and_wait's auto-generation) so _place_stop_orders
        # can ask client.is_order_outstanding(this_id) on a later tick
        # before sending a new one. None until the first attempt; cleared
        # alongside stop_loss_order_id/take_profit_order_id once the leg
        # is confirmed resting or its retry history is no longer relevant
        # (see _cancel_stop_orders_if_any).
        self._stop_loss_last_client_oid: Optional[str] = None
        self._take_profit_last_client_oid: Optional[str] = None

        # --- Maker take-profit — see _manage_tp_alo ---
        # The resting exit ALO. _tp_alo_for / _tp_alo_remaining say what it
        # was placed for (exit_side, average_price) and how much of it is
        # still open; both only mean something while tp_alo_order_id is set.
        self.tp_alo_order_id: Optional[str] = None
        self.tp_alo_price: Optional[Decimal] = None
        self._tp_alo_for: Optional[Tuple[Side, Decimal]] = None
        self._tp_alo_remaining: Optional[Decimal] = None
        # Latest placement attempt (client_oid, exit_side, qty, price,
        # average_price): gates a retry while its answer is open and lets a
        # late ACK be taken over (adopt_late_alo_ack).
        self._tp_alo_attempt: Optional[Tuple[str, Side, Decimal, Decimal, Decimal]] = None
        # client_order_id of the placement still awaiting its answer, and
        # what a fill told us about it before that answer.
        self._tp_alo_pending_coid: Optional[str] = None
        self._tp_alo_pending_rem: Optional[Decimal] = None
        self._tp_alo_filled_pending = False
        # Position state (exit_side, qty, average_price) for which QFEX
        # refused the exit ALO: for exactly that state the take-profit goes
        # back to the native TAKE_PROFIT + BBO close (case A), with no retry
        # every tick.
        self._tp_maker_failed_for: Optional[Tuple[Side, Decimal, Decimal]] = None
        # client_order_id of an exit ALO ACKed without an order_id — it
        # may rest, so it is managed by that id until its order_id is known
        self._tp_alo_id_missing: Optional[str] = None
        self._tp_alo_lookup_at = 0.0
        # (exit_side, average_price) of the position whose exit ALO
        # follows the best own-side price — see _exit_join.
        self._tp_join_for: Optional[Tuple[Side, Decimal]] = None
        # the running background cancel of the exit ALO, if any, and the
        # last exit fills of either kind — see _cancel_tp_alo_in_background
        # and _close_counter_position.
        self._tp_alo_cancel_task: Optional[asyncio.Task] = None
        self._exit_market_fill: Optional[Tuple[float, int, str]] = None   # (sent at, sign of the closed position, text)
        self._exit_alo_fill: Optional[Tuple[float, str]] = None           # (at, text)
        # A detected counter position (the two exit fills), held until the
        # exchange reports flat — see _close_counter_position.
        self._counter_position: Optional[Tuple[Any, Any]] = None
        self._counter_close_failures = 0
        # Process exit code requested by the strategy (COUNTER_POSITION_RC), or None.
        self.exit_code: Optional[int] = None
        # time.monotonic() until which "the exit has just filled" holds
        # (set when the exit ALO fills completely or a BBO close fills) — see
        # on_stop_order_resolved.
        self._exit_filled_until = 0.0

        # trigger_price this leg last skipped placing because mark_price
        # was already on the wrong side of it (see
        # _mark_price_makes_trigger_unplaceable / _place_one_stop_leg).
        # None means: not currently suppressing this leg. Keyed by the
        # trigger_price itself, not just a bool, so a genuinely NEW
        # trigger_price (a new position, or a renewal after a partial
        # fill changes average_price) is never silently suppressed by a
        # stale reason that applied to a different price. Confirmed live
        # (2026-08-02, CL-USD): before this existed, an unplaceable
        # trigger (mark_price already past it, so QFEX correctly rejects
        # every attempt as INVALID_PRICE) was retried every tick with a
        # fresh client_order_id regardless — 480 identical rejections
        # over ~80 seconds in that incident, all for a price BBO itself
        # never actually reached (only mark_price had drifted past it) —
        # see that method's docstring for why this suppresses the retry
        # rather than force-closing the position.
        self._stop_loss_suppressed_trigger: Optional[Decimal] = None
        self._take_profit_suppressed_trigger: Optional[Decimal] = None

        # Consecutive BBO ticks the stop-loss trigger has been seen
        # crossed, toward self.cfg.bbo_stop_loss_confirm_streak — see
        # _maybe_bbo_triggered_close. Reset to 0 the instant a tick shows
        # it NOT crossed (this is a sustained-streak counter, not a
        # cumulative total — same shape as the circuit breakers'
        # deviation streaks in base_client.py). Also reset whenever
        # _manage_position computes a trigger_price different from the
        # one this streak was counting against, so a stale streak from a
        # previous position/trigger can never carry over — see
        # _maybe_bbo_triggered_close.
        self._stop_loss_confirm_streak = 0
        self._stop_loss_confirm_streak_trigger: Optional[Decimal] = None
        # throttles the 'skipping BBO close' warnings (broken book / trade
        # connection down) to one per BBO_CLOSE_SKIP_LOG_S
        self._bbo_close_skip_logged_at: float = 0.0

        # HARD-STOP MODE ONLY (cfg.breaker_hard_stop=True): set once
        # _handle_price_feed_broken / _handle_order_error_streak_broken has
        # run — makes that breaker a one-shot: even after guard_reentrant()
        # releases (e.g. between awaits inside the breaker sequence
        # itself), a later on_bbo must never start a second bailout, and
        # _tick must never resume normal quoting/position-management after
        # this fires. There is deliberately no path that clears this —
        # recovery is a manual restart, not something this strategy
        # attempts itself. Shared by both trigger causes (price-feed,
        # order-error) — whichever fires first trips this once, for good.
        # In the default pause mode this is never set; see _pause_reason
        # below for that mode's state.
        self._price_feed_circuit_breaker_tripped = False
        self._breaker_task: Optional[asyncio.Task] = None   # hard-stop shutdown, own task

        # --- Pause-mode state (cfg.breaker_hard_stop=False, the default) ---
        # Which cause put quoting on hold ("mark_price",
        # "underlier_price", "one_sided_book", "order_error_streak" or
        # "wide_spread"), or None when quoting is allowed. Reasons are re-derived from live
        # client state every tick (_active_breaker_reason), so this only
        # remembers that a pause is in progress, for logging and for the
        # resume countdown — see _update_pause_state.
        self._pause_reason: Optional[str] = None
        # Consecutive evaluated ticks with no breaker condition active
        # while paused, toward cfg.breaker_resume_healthy_ticks.
        self._pause_healthy_ticks = 0
        # time.monotonic() deadline before which the order-error breaker
        # counts as still active — set/re-armed by _note_order_outcome
        # when the failure streak reaches order_error_streak_required (see
        # cfg.order_error_pause_cooldown_s for why this is time-based
        # rather than clearing on the first healthy response).
        self._order_error_paused_until: Optional[float] = None
        # Spread-gate state — see _update_spread_gate. Unlike the breaker
        # causes above (re-derived from client state every tick), the gate
        # is stateful because it has hysteresis: pauses above
        # quote_pause_spread, clears only below quote_resume_spread.
        self._spread_gate_active = False
        self._spread_bad_ticks = 0
        # Most recent two-sided BBO spread as a fraction of mid, for
        # logging only.
        self._last_spread: Optional[Decimal] = None

        # Set the first time underlier_price_by_symbol[symbol] is seen
        # non-None (checked in _quote, not cleared afterward) — gates
        # quoting specifically, not the whole strategy: stop-loss/
        # take-profit management (_manage_position) doesn't use underlier
        # at all, so a position you're already holding stays fully
        # protected regardless of whether underlier has arrived yet. Only
        # _quote() checks this. A one-way "seen at least once" flag, same
        # pattern as trading_enabled — not a live "is currently present"
        # check, since a momentary gap in the underlier feed should be
        # caught by the deviation/staleness breaker (is_underlier_price_
        # broken), not by silently pausing quoting again here.
        self.underlier_price_confirmed = asyncio.Event()

        # Non-price circuit breaker state — see
        # self.client.cfg.order_error_streak_required's docstring in
        # config.py (on QFEXConfig, alongside the other three circuit
        # breaker thresholds — NOT on PerpetualMarketMakingConfig/
        # self.cfg, matching how mark_price/underlier_price/one_sided_
        # book's thresholds are all accessed via self.client.cfg too).
        # Tracks CONSECUTIVE genuine-failure terminal order responses
        # seen via _note_order_outcome, regardless of which specific order/action
        # they belong to — deliberately not scoped to one
        # client_order_id, since the 2026-08-13/14 incident this is
        # built from involved a RETRY LOOP generating a fresh
        # client_order_id each attempt, all rejected the same way; a
        # per-client_order_id counter would never accumulate past 1 for
        # any single id and would miss the pattern entirely. Reset to 0
        # by ACK/FILLED; CANCELLED is neutral (neither resets nor
        # increments) — see _note_order_outcome's docstring for why,
        # including the 2026-08-20 false-positive this was added to
        # avoid repeating. Also reset to 0 by _update_pause_state when a
        # pause caused by this breaker ends.
        self._order_error_streak = 0
        # Position-snapshot gate after a trade reconnect — see
        # _position_snapshot_current.
        self._position_was_known = False
        self._position_unknown_since: Optional[float] = None
        self._position_unknown_logged = False
        # Hard-stop mode: the shutdown task started by _note_order_outcome
        # (kept here so it isn't garbage-collected while it runs).
        self._breaker_shutdown_task: Optional[asyncio.Task] = None

        # Monotonic time of the last _trim_excess_position MARKET order —
        # a short cooldown so a lagging position update can't trigger a
        # second trim before the first one is reflected.
        self._last_trim_at: float = 0.0

        # Exit guard (added 2026-10-13). After this strategy closes a
        # position with a MARKET order (or learns it is already closed),
        # the exchange's position_response arrives a few ms later. Until
        # then get_position() still shows the old size, and the next BBO
        # tick would fire a SECOND close (seen live on US500-USD, 6 of 11
        # trips, ~6 ms apart; only reduce_only stopped it flipping the
        # position) and re-place stop orders for a position that no longer
        # exists. While armed, position management is skipped as long as
        # the position still equals the pre-close value; it disarms as soon
        # as the position changes, or after EXIT_GUARD_S as a fallback.
        self._exit_guard_pos: Optional[Decimal] = None
        self._exit_guard_until: float = 0.0

        # Fill fence (added 2026-11-22). QFEX sends the position_response
        # 10-215 ms after a fill (looks like a ~200 ms timer). Until it arrives
        # get_position() still shows the old position, so a flat strategy could
        # re-place the quote that just filled and double the position (live:
        # US500 Nov 18 22:36 and Nov 21 00:10 — position 0.14 with order_amount
        # 0.07, then trimmed with a MARKET order). When one of our quotes fills,
        # the strategy records the position it now expects; until the exchange's
        # position equals it (or FILL_FENCE_S passes) it places no quotes.
        self._fill_fence_pos: Optional[Decimal] = None
        self._fill_fence_base: Decimal = Decimal("0")   # exchange position when armed
        self._fill_fence_until: float = 0.0
        # order_ids of quotes that filled completely before _place_quote had
        # recorded them (see _note_quote_fill); _place_quote doesn't record
        # those as resting.
        self._filled_before_tracked: set = set()
        # _place_quote calls currently waiting for their ACK.
        self._quote_placements_in_flight = 0
        # the signed size and cost of the fills since the fence was armed
        # (cost None once a fill price is unknown) — the position the bot's
        # stop-loss manages while the exchange has not reported it
        self._fill_fence_qty: Decimal = Decimal("0")
        self._fill_fence_cost: Optional[Decimal] = Decimal("0")
        # 2026-11-23: the fence lifts as soon as the exchange position moves away
        # from its value at arming (not only when it equals the expected value),
        # and it is checked on every tick. Before, a trip that opened and closed
        # within 2 s left the fence up after the exit (position back to the old
        # value), blocking new quotes until the 2 s fallback (26 of 35 trips).

        # Drain mode (added 2026-10-14). Set by drain_until_flat() when the
        # runner receives SIGUSR1 (sent by examples/bot_supervisor.py at a
        # scheduled switch). While draining, a FLAT strategy cancels its
        # quotes and places no new ones; a strategy holding a position keeps
        # managing the exit exactly as usual. The process then exits once
        # flat with no open orders, so a switch never leaves a position
        # without its exchange-side stop.
        self.draining: bool = False

        # Background quote cancel (added 2026-10-14): when a position opens,
        # cancelling the leftover quotes no longer blocks exit management —
        # see _cancel_quotes_in_background.
        self._bg_quote_cancel: Optional[asyncio.Task] = None
        # the order work of a tick (placing, cancelling, renewing quotes,
        # native stops, the exit ALO, the excess trim) runs as this one task —
        # one at a time, never awaited by a tick; see _start_work.
        self._work_task: Optional[asyncio.Task] = None
        self._stops_cancel_due = False   # see _run_work
        self._reconnects = 0   # count of trade reconnects, see on_trade_reconnected
        self._stops_rechecked = 0   # the reconnect whose native stops were re-checked

    # ---------- Callback entry point ----------

    async def on_bbo(self, bbo: BBO) -> None:
        # A client subscribed to several symbols delivers every symbol's
        # BBO to its strategy; only this instance's symbol may drive its
        # quotes and exits.
        if bbo.symbol != self.symbol:
            return
        self.log_bbo(bbo)

        if not self.trading_enabled.is_set():
            return
        if self.exit_code is not None:
            return   # trading has ended and the client is stopped; nothing can be sent
        if not self.has_two_sided_book(bbo):
            # _tick only ever runs for two-sided ticks, and base_client
            # resets the one-sided streak to 0 on the first two-sided
            # tick — so the is_one_sided_book_broken() check could never
            # be True from inside _tick (it was unreachable there).
            # One-sided ticks are the only place it CAN be True, so it
            # is evaluated here instead.
            await self._on_one_sided_tick()
            await self._one_sided_stop_loss(bbo)
            return

        async with self.guard_reentrant() as acquired:
            if not acquired:
                # A previous tick's order calls are still in flight —
                # skip this one rather than racing it.
                return
            await self._tick(bbo)

    async def on_trade(self, trade_msg: Dict[str, Any]) -> None:
        return

    def _record_taker_fill(self, fill: Dict[str, Any]) -> None:
        """Append a taker fill to the weekly ledger (see taker_ledger_file). Only real
        fills of non-ALO orders count (market closes and triggered stops); a status other
        than FILLED (e.g. the CANCELLED response of a take-profit QFEX resized) is skipped.
        Never raises: a ledger problem must not affect trading. Added 2026-10-31."""
        if not self.taker_ledger_file:
            return
        try:
            orsp = fill["order_response"]
            otype = orsp.get("type")
            if orsp.get("status") != "FILLED" or otype in (None, "ALO"):
                return
            qty = float(fill["filled_qty_delta"])
            px = float(orsp.get("price") or 0.0)
            if qty <= 0 or px <= 0:
                return
            rec = {
                "t": round(time.time(), 3),
                "symbol": orsp.get("symbol"),
                "type": otype,
                "side": orsp.get("side"),
                "qty": qty,
                "px": px,
                "notional": round(qty * px, 4),
                "order_id": orsp.get("order_id"),
            }
            with open(self.taker_ledger_file, "a") as fh:
                fh.write(json.dumps(rec) + "\n")
        except Exception:
            self.client.log.exception("taker ledger write failed (trading unaffected)")

    def on_balance(self, br: Dict[str, Any]) -> None:
        """Append an account P&L snapshot (realised P&L, fees, funding) to
        pnl_ledger_file when realised P&L or fees changed. Never raises. Added 2026-11-13."""
        if not self.pnl_ledger_file:
            return
        try:
            realised = float(br.get("realised_pnl") or 0.0)
            fees = float(br.get("fees") or 0.0)
            if self._pnl_last == (realised, fees):
                return
            self._pnl_last = (realised, fees)
            rec = {"t": round(time.time(), 3), "realised": realised, "fees": fees,
                   "funding": float(br.get("net_funding") or 0.0)}
            with open(self.pnl_ledger_file, "a") as fh:
                fh.write(json.dumps(rec) + "\n")
        except Exception:
            self.client.log.exception("pnl ledger write failed (trading unaffected)")

    async def on_fill(self, fill: Dict[str, Any]) -> None:
        if fill.get("symbol") != self.symbol:   # only our own symbol
            return
        self.log_fill(fill)
        self._record_taker_fill(fill)
        self._note_quote_fill(fill)
        self._note_tp_alo_fill(fill)
        # No bookkeeping beyond logging here deliberately — order_id ->
        # None transitions on a filled quote/stop/take-profit are handled
        # by _tick() re-deriving live state from self.client.positions and
        # self.client.get_position() each call, not by reacting to this
        # specific fill event. See _tick()'s docstring for why re-deriving
        # from live state each tick is preferred over maintaining
        # fill-driven state transitions in parallel.

        # The non-price circuit breaker is NOT fed from here: on_fill only
        # fires when an order's remaining quantity drops, so a rejection
        # never reaches it. See on_order_update / on_trade_error /
        # _note_order_outcome.

    # Statuses the order-error breaker ignores (neither success nor
    # failure) — see _note_order_outcome.
    _BREAKER_NEUTRAL_STATUSES = frozenset(
        {"CANCELLED", "CANCELLED_STP", "NO_SUCH_ORDER", "CANNOT_MODIFY_NO_SUCH_ORDER"}
    )

    async def on_order_update(self, orsp: Dict[str, Any]) -> None:
        """
        See TraderStrategy.on_order_update (strategy.py). Every
        order_response for this strategy's symbol feeds the order-error
        breaker (see _note_order_outcome); other symbols' orders on a
        shared client are ignored.

        A REJECTED quote (ALO) is skipped too: that is how QFEX answers a
        post-only order that would have crossed the book, which happens
        routinely when the market moves between a BBO tick and the order
        reaching the matching engine (see _place_quote). Counting it would
        pause quoting in every fast market. Other ALO rejections
        (INVALID_QUANTITY, FAILED_MARGIN_CHECK, ...) still count.
        """
        if orsp.get("symbol") != self.symbol:
            return
        if orsp.get("type") == "ALO" and orsp.get("status") == "REJECTED":
            return
        await self._note_order_outcome(
            orsp.get("status"), orsp.get("client_order_id") or orsp.get("order_id")
        )

    async def on_trade_error(self, err: Dict[str, Any]) -> None:
        """
        See TraderStrategy.on_trade_error (strategy.py). Err-envelope
        rejections (ServerError and the like) count toward the
        order-error breaker too — the 2026-08-13/14 incident it was built
        for ended in ServerErrors on cancel_stop_order, which only ever
        arrive this way. set_user_leverage errors are left out: they
        happen once at startup, before quoting, and the leverage gate
        (cli_helpers.run_leverage_gate) handles them. An error for
        another symbol's request is ignored; cancel_stop_order carries no
        symbol and is counted.
        """
        incoming = err.get("incoming_message") if isinstance(err, dict) else None
        incoming_type = incoming.get("type") if isinstance(incoming, dict) else None
        if incoming_type == "set_user_leverage":
            return
        params = incoming.get("params") if isinstance(incoming, dict) else None
        if isinstance(params, dict) and params.get("symbol") not in (None, self.symbol):
            return
        await self._note_order_outcome(
            f"err:{err.get('error_code')}",
            f"{incoming_type}: {err.get('message')}",
        )

    async def _note_order_outcome(self, status: Optional[str], ref: Any) -> None:
        """
        Non-price circuit breaker — see
        self.client.cfg.order_error_streak_required in config.py for the
        incident this is built from and why it's tracked separately from
        the price-feed breakers. Called for every order_response on this
        symbol (on_order_update) and every err-envelope rejection
        (on_trade_error, as status "err:<error_code>"). `ref` identifies
        the order/request, for the log line only.

        Status handling, three-way:
          - ACK, FILLED: genuine success, resets the streak to 0.
          - _BREAKER_NEUTRAL_STATUSES: does NOT increment or reset.
            Confirmed live (2026-08-20, CL-USD) that CANCELLED is a
            completely normal, expected outcome of this codebase's own
            retry pattern: is_order_outstanding-gated retries routinely
            produce a late, delayed CANCELLED confirmation for an attempt
            that was already superseded by a successful retry. Treating
            CANCELLED as a failure tripped this breaker on an
            otherwise-healthy retry sequence — a false positive. Not
            treated as a success either, since a cancel succeeding says
            nothing about whether PLACEMENTS are failing — only skipping
            it avoids masking a genuine concurrent placement-failure
            streak that a stray CANCELLED happened to land inside.
            NO_SUCH_ORDER / CANNOT_MODIFY_NO_SUCH_ORDER are the answer to
            a cancel for an order that already filled or was cancelled —
            the expected race, not QFEX failing — so they're neutral for
            the same reason.
          - everything else (INVALID_QUANTITY, REJECTED, ServerError, any
            other reject status): genuine failure, increments the streak
            — the real signal the breaker exists to catch (see the
            2026-08-13/14 and 2026-08-20/22 incidents, both real
            INVALID_QUANTITY/ServerError rejections of legitimate
            requests).

        This runs inside the trade receive loop, so it must never await
        anything that needs another trade response — see the hard-stop
        branch below.
        """
        if self._price_feed_circuit_breaker_tripped:
            return
        if status in ("ACK", "FILLED"):
            self._order_error_streak = 0
            return
        if status in self._BREAKER_NEUTRAL_STATUSES:
            return
        self._order_error_streak += 1
        self.client.log.warning(
            "order failure status=%s (%s) — order_error_streak now %d/%d",
            status,
            ref,
            self._order_error_streak,
            self.client.cfg.order_error_streak_required,
        )
        if self._order_error_streak >= self.client.cfg.order_error_streak_required:
            if self.cfg.breaker_hard_stop:
                # The shutdown awaits cancel and market-close responses,
                # and those are delivered by the very trade receive loop
                # this is running in — awaiting it here would stall each
                # of them until it times out. Set the one-shot flag now
                # (so later responses can't re-trip it) and run the
                # shutdown as a background task.
                self._price_feed_circuit_breaker_tripped = True
                self._breaker_shutdown_task = asyncio.create_task(
                    self._handle_order_error_streak_broken(),
                    name="order_error_breaker_shutdown",
                )
            else:
                # Pause mode: arm (or re-arm, if failures keep coming)
                # the cooldown. The next tick sees it via
                # _active_breaker_reason, cancels any resting quotes and
                # stops placing new ones — see _update_pause_state for
                # how it ends.
                self._order_error_paused_until = (
                    time.monotonic() + self.cfg.order_error_pause_cooldown_s
                )

    async def on_trade_reconnected(self) -> None:
        """
        Called by the client after a trade connection is re-established
        (added 2026-10-17). cancel_on_disconnect may have removed the
        orders this strategy is tracking, and QFEX sends no cancel notice
        on the new connection. Re-verify each tracked order by cancelling
        it: only CANCELLED, CANCELLED_STP, NO_SUCH_ORDER or
        CANNOT_MODIFY_NO_SUCH_ORDER mean it is gone now, so local
        tracking is cleared and the normal tick logic re-places exchange
        stops (if a position is open) or fresh quotes (if flat). Any other
        answer (a rejection, a ServerError, a timeout) leaves the order
        tracked (it may still rest; re-placing could duplicate it) — the
        bot's own BBO stop-loss/take-profit keep protecting the position
        meanwhile.
        Runs as the order work (after any running work, and without
        the tick lock, so the stop-loss check is never skipped meanwhile).
        """
        self._reconnects += 1
        mine = self._reconnects
        await self._run_as_work(self._reverify_resting_after_reconnect)
        # the native stops are re-checked only once the position of the
        # new session is known — while it is unknown the tick places nothing,
        # so a cancelled stop would leave the position without protection
        while mine == self._reconnects and self._stops_rechecked != mine:   # a later reconnect re-checks for itself
            if not self.client.is_position_known(self.symbol):
                await self.client.wait_position_known(self.symbol, timeout=1.0)   # woken early by a report
                continue
            if mine == self._reconnects:
                await self._run_as_work(self._reverify_stops_after_reconnect)

    async def _run_as_work(self, fn: Callable[..., Any]) -> None:
        """Runs fn as the order work once no other work runs, and waits for it
        (never from a tick)."""
        while not self._start_work(fn):
            await self._wait_work()
        await self._wait_work()

    async def _reverify_resting_after_reconnect(self) -> None:
        if self.bid_order_id is not None or self.ask_order_id is not None:
            await self._cancel_quotes_if_any()     # NO_SUCH_ORDER clears tracking too
        # maker-exit case F (see _manage_tp_alo): the exit ALO is re-checked like a quote; the next tick
        # places it again if the position is still open.
        await self._cancel_tp_alo_if_any()

    async def _reverify_stops_after_reconnect(self) -> None:
        log = self.client.log
        if not self.client.is_position_known(self.symbol):
            return   # unknown again meanwhile — waits for the next complete position_response
        self._stops_rechecked = self._reconnects
        cleared = False
        for label, id_attr, price_attr in (
            ("STOP_LOSS", "stop_loss_order_id", "stop_loss_trigger_price"),
            ("TAKE_PROFIT", "take_profit_order_id", "take_profit_trigger_price"),
        ):
            order_id = getattr(self, id_attr)
            if order_id is None:
                continue
            try:
                result = await self.client.cancel_stop_order(order_id)
                outcome = result["final_order_response"].get("status")
                if outcome not in _CANCEL_GONE_STATUSES:
                    # e.g. REJECTED: not an answer about whether the stop
                    # is still there. Same as a timeout below.
                    log.error(
                        "%s order_id=%s: re-check after reconnect answered "
                        "status=%s — state unknown, leaving it tracked (not "
                        "re-placing, to avoid a duplicate). Verify on the "
                        "QFEX website.",
                        label, order_id, outcome,
                    )
                    continue
            except asyncio.TimeoutError:
                log.error(
                    "%s order_id=%s: re-check after reconnect timed out — state "
                    "unknown, leaving it tracked (not re-placing, to avoid a "
                    "duplicate); the bot's own BBO exit still protects the "
                    "position. Verify on the QFEX website.",
                    label, order_id,
                )
                continue
            except QFEXTradeError as e:
                if e.err.get("error_code") == "RateLimited":
                    # Turned away before QFEX looked at the order at all —
                    # says nothing about whether it is still there.
                    log.error(
                        "%s order_id=%s: re-check after reconnect was rate "
                        "limited — state unknown, leaving it tracked (not "
                        "re-placing, to avoid a duplicate).",
                        label, order_id,
                    )
                    continue
                outcome = "rejected:%s" % e.err.get("error_code")
                if not cancel_outcome_is_gone(error=e):
                    # ServerError and the like: says nothing about whether
                    # the stop is still there either.
                    log.error(
                        "%s order_id=%s: re-check after reconnect answered "
                        "%s — state unknown, leaving it tracked (not "
                        "re-placing, to avoid a duplicate). Verify on the "
                        "QFEX website.",
                        label, order_id, outcome,
                    )
                    continue
            except ValueError:
                # a cancel for this id is already in flight — it will resolve on its own
                continue
            log.warning(
                "%s order_id=%s re-checked after reconnect (%s) — it is gone "
                "now; will re-place it on the next tick if a position is open",
                label, order_id, outcome,
            )
            setattr(self, id_attr, None)
            setattr(self, price_attr, None)
            self._stop_cancel_failures.pop(order_id, None)
            cleared = True
        if cleared:
            # force a fresh placement for the current position
            self._stop_orders_qty = None
            self._stop_orders_avg_price = None
            self._stop_loss_last_client_oid = None
            self._take_profit_last_client_oid = None
            self._stop_loss_suppressed_trigger = None
            self._take_profit_suppressed_trigger = None

    async def on_stop_order_resolved(self, order_id: str, orsp: Dict[str, Any]) -> None:
        """
        See TraderStrategy.on_stop_order_resolved (strategy.py). Fires
        when QFEX has resolved a stop order without this strategy asking
        — either it triggered and QFEX spawned a separate order to
        execute the trade (phantom FILLED), or QFEX auto-cancelled it as
        the other leg of a bracket whose sibling just triggered
        (externally cancelled). Either way `order_id` is no longer
        cancellable, so this clears local tracking (stop_loss_order_id or
        take_profit_order_id, whichever matches) immediately, so
        _cancel_stop_orders_if_any never wastes attempts on a dead id. If
        `order_id` matches neither, it's not one this instance is
        tracking — ignored at DEBUG. So is a resolution whose symbol is not
        this strategy's: tracking stays until a cancel confirms it gone.
        """
        if orsp.get("symbol") != self.symbol:
            self.client.log.debug(
                "on_stop_order_resolved for order_id=%s with symbol=%s (not %s) — ignoring",
                order_id, orsp.get("symbol"), self.symbol,
            )
            return
        if order_id == self.stop_loss_order_id:
            label, order_attr, price_attr = "STOP_LOSS", "stop_loss_order_id", "stop_loss_trigger_price"
        elif order_id == self.take_profit_order_id:
            label, order_attr, price_attr = "TAKE_PROFIT", "take_profit_order_id", "take_profit_trigger_price"
        else:
            self.client.log.debug(
                "on_stop_order_resolved for order_id=%s, which this "
                "strategy instance is not currently tracking — ignoring",
                order_id,
            )
            return

        # QFEX cancels the native stops itself once the position is 0.
        # Expected — INFO — if this is a cancel and the position is known to
        # be 0 or the exit has just filled; anything else (an open or unknown
        # position, a status that is not a cancel) stays a WARNING.
        status = orsp.get("status")
        expected = status in ("CANCELLED", "CANCELLED_STP") and (
            (self.client.is_position_known(self.symbol)
             and self.client.get_position(self.symbol).position == 0)
            or time.monotonic() < self._exit_filled_until
        )
        self.client.log.log(
            logging.INFO if expected else logging.WARNING,
            "%s order_id=%s resolved externally (status=%s, not a cancel "
            "this strategy requested%s) — clearing local tracking",
            label,
            order_id,
            status,
            "; expected: the position is closed" if expected else "",
        )
        if label == "STOP_LOSS" and not expected and status not in ("CANCELLED", "CANCELLED_STP"):
            self._cancel_tp_alo_in_background()   # the native stop-loss fired — the exit ALO goes
        setattr(self, order_attr, None)
        setattr(self, price_attr, None)
        self._stop_cancel_failures.pop(order_id, None)

    async def on_order_gone(self, order_id: str, orsp: Dict[str, Any]) -> None:
        """A gone answer (CANCELLED, CANCELLED_STP, NO_SUCH_ORDER,
        CANNOT_MODIFY_NO_SUCH_ORDER) that nobody waits for any more clears a
        tracked quote or stop at any time, also after the cancel retry
        limit. Matched by order_id; an answer naming another symbol is ignored."""
        symbol = orsp.get("symbol")
        if symbol is not None and symbol != self.symbol:
            return
        for label, id_attr, price_attr, failures in (
            ("BID", "bid_order_id", "bid_price", self._quote_cancel_failures),
            ("ASK", "ask_order_id", "ask_price", self._quote_cancel_failures),
            ("TAKE_PROFIT_ALO", "tp_alo_order_id", "tp_alo_price", self._quote_cancel_failures),
            ("STOP_LOSS", "stop_loss_order_id", "stop_loss_trigger_price", self._stop_cancel_failures),
            ("TAKE_PROFIT", "take_profit_order_id", "take_profit_trigger_price", self._stop_cancel_failures),
        ):
            if getattr(self, id_attr) != order_id:
                continue
            self.client.log.warning(
                "%s order_id=%s answered %s with no cancel waiting for it — "
                "it is gone, clearing local tracking",
                label, order_id, orsp.get("status"),
            )
            setattr(self, id_attr, None)
            setattr(self, price_attr, None)
            failures.pop(order_id, None)
            return

    def adopt_late_alo_ack(self, orsp: Dict[str, Any]) -> bool:
        """
        Maker-exit case E (see _manage_tp_alo): called by base_client for an ALO ACK that arrived after
        its placement timed out or was aborted locally. Takes the order over
        as the resting exit ALO if it is the latest exit attempt and no exit
        ALO rests; returns False otherwise (every quote, and an exit that is
        not the latest attempt), and the client then cancels it. Either way
        there is never a second exit ALO and never an untracked one: one
        taken over for a position that has changed or closed meanwhile is
        cancelled by the next tick like any other stale exit ALO.
        """
        if orsp.get("symbol") != self.symbol:
            return False
        attempt, coid, order_id = self._tp_alo_attempt, orsp.get("client_order_id"), orsp.get("order_id")
        if attempt is None or not coid or coid != attempt[0]:
            return False
        if not isinstance(order_id, str) or not order_id or self.tp_alo_order_id is not None:
            return False
        _, side, qty, price, avg = attempt
        self._tp_alo_id_missing = None   # its id is known now
        self.tp_alo_order_id, self.tp_alo_price = order_id, price
        self._tp_alo_for, self._tp_alo_remaining = (side, avg), qty
        self.client.log.warning(
            "TAKE_PROFIT_ALO order_id=%s ACKed after its placement timed out — "
            "taking it over as the resting exit (px=%s qty=%s)", order_id, price, qty,
        )
        return True

    # ---------- Tick ----------

    async def _tick(self, bbo: BBO) -> None:
        """
        One strategy iteration. Branches on live position state, re-read
        from self.client fresh EVERY tick rather than tracked locally —
        deliberately mirrors Hummingbot's own approach (its tick() also
        re-derives active_positions from the connector each call, not from
        strategy-local counters) since the client's positions channel is
        the actual source of truth and can change for reasons this
        strategy didn't itself cause (a stop order triggering between
        ticks, a manual intervention, a liquidation).

        Checks the circuit breakers FIRST, before any of the above — see
        _active_breaker_reason. Four independent causes share one
        response: mark_price protects stop-loss/take-profit trigger
        reliability; underlier_price protects quoting reference accuracy;
        one-sided book catches a BBO failure the other two can't, since
        both compare a feed's value against BBO midpoint, which doesn't
        exist when the book is one-sided or empty (confirmed live
        2026-07-27, CL-USD: a missing bid for a full ~48s run, undetected
        by either other check since there was no midpoint to compare
        against; that cause is evaluated in on_bbo/_on_one_sided_tick, not
        here, since a one-sided tick never reaches _tick); and the
        non-price order-error streak (see _note_order_outcome).

        Response, DEFAULT (cfg.breaker_hard_stop=False): PAUSE NEW QUOTES
        ONLY. While any cause is active (and for
        cfg.breaker_resume_healthy_ticks healthy ticks afterwards — see
        _update_pause_state) a flat strategy cancels its resting quotes
        and places no new ones. Nothing else changes: a position that is
        already open goes through _manage_position exactly as usual, so
        the BBO-triggered close and the native stop orders stay live, and
        leftover stop orders are still cleaned up when flat. Quoting
        resumes by itself; no restart needed.

        Response, cfg.breaker_hard_stop=True: the original one-shot
        behavior — _handle_price_feed_broken cancels everything,
        force-closes any position and stops the client; this method never
        falls through to normal quoting/position logic again for the rest
        of the process's life.

        underlier_price's check is skipped entirely when
        self.cfg.mid_price_underlier_weight is exactly 0 — confirmed
        live (2026-08-02, CL-USD) that with weight=0, underlier_price
        has zero influence on _compute_mid (multiplied by zero) and zero
        relevance to STOP_LOSS/TAKE_PROFIT triggers (that's mark_price's
        job), yet a divergence in a feed the strategy isn't using at all
        was still forcing a stop — the check was correct on its own
        terms but answering a question that no longer mattered once the
        weight was set to zero. Exact-zero only, not a tolerance/epsilon
        around zero: a deliberately-chosen small nonzero weight (e.g.
        0.01) still means underlier genuinely influences quoting, however
        slightly, so it still deserves the check.

        Spread gate: on top of the breakers, quoting also pauses while
        the BBO spread is blown out (see _update_spread_gate). It is
        updated on EVERY two-sided tick — including while holding a
        position, so it is already tripped by the time the strategy goes
        flat — and it is soft-only: it never feeds the hard-stop path
        below, in either mode it just pauses quoting.
        """
        if self._price_feed_circuit_breaker_tripped:
            return  # hard-stop mode only: one-shot, never resumes
        if self.exit_code is not None:
            return  # trading has ended and the client is stopped
        self._update_spread_gate(bbo)
        reason = self._active_breaker_reason()
        if reason is not None and self.cfg.breaker_hard_stop:
            self._handle_price_feed_broken(reason)
            return
        if reason is None and self._spread_gate_active:
            reason = "wide_spread"
        paused = self._update_pause_state(reason)

        if not self._position_snapshot_current():
            return
        position = self.client.get_position(self.symbol)
        fenced = self._fill_fence_active()   # every tick, so it lifts as soon as the position moves
        if position.position == 0:
            self._exit_guard_pos = None
            self._tp_join_for = None
            # confirmed flat — the evidence of a double exit fill is spent,
            # whether or not a counter position had been detected
            self._counter_position = None
            self._exit_market_fill = self._exit_alo_fill = None
            if fenced:
                # A quote just filled but the exchange hasn't reported the new
                # position yet: act as if holding it — pull the other quote and
                # place nothing until the position_response arrives.
                self._cancel_quotes_in_background()
                await self._fenced_stop_loss(bbo)   # never without protection meanwhile
                return
            # the flat work waits for answers of the exchange, so it runs
            # as its own task; a position opening meanwhile is checked at once
            self._start_work(self._flat_work, bbo, paused)
        else:
            # Holding a position: Hummingbot does not quote fresh maker
            # orders while a position is open — mirrored here. Cancel any
            # resting quotes first, then manage the exit. Deliberately
            # NOT gated by `paused`: exit management must keep running.
            # Changed 2026-10-14: the cancels no longer block exit
            # management (they took 2.8 s + 3.1 s during the 19:30 data
            # spike, before any stop logic ran). A leftover quote that fills
            # meanwhile is harmless: the opposite side only shrinks the
            # position, and the same side can add at most up to
            # order_amount (stop orders are renewed on size changes).
            self._cancel_quotes_in_background()
            if self._counter_position is not None and self._exit_guard_active(position.position):
                return   # a close of the counter position is waiting for its position update
            # only a filled close returns here; while a counter position is
            # not closed it is protected like any position (bot stop-loss, native stop)
            if await self._close_counter_position(position.position) or self.exit_code is not None:
                return   # a halt in this tick stops the client; nothing more is sent
            if self._exit_guard_active(position.position):
                return
            await self._manage_position(bbo, position.position, position.average_price)

    def _position_snapshot_current(self) -> bool:
        """
        False while the cached position for this symbol is left over from
        an earlier trade session, so _tick skips the tick instead of acting
        on it. The position can change while the connection is down (a
        stop triggers, a quote fills), and the client is marked ready again
        before the new session's first position_response arrives. Acting on
        the old size in that gap could close a position that no longer
        exists (opening a new one the other way) or quote next to one
        nobody knows about.

        Only applies once a snapshot has been seen at all: QFEX sends none
        for a symbol the account has never held, so a strategy that never
        got one keeps the old behavior (cached default = flat). After a
        reconnect it waits up to client.cfg.connect_timeout_s (the same
        bound the startup check uses) and then carries on with the cached
        position, logging a warning once.
        """
        if self.client.is_position_known(self.symbol):
            self._position_was_known = True
            self._position_unknown_since = None
            self._position_unknown_logged = False
            return True
        if not self._position_was_known:
            return True
        if not self.client.is_trade_connected():
            # Nothing can be sent anyway; the wait starts on reconnect.
            self._position_unknown_since = None
            return False
        now = time.monotonic()
        if self._position_unknown_since is None:
            self._position_unknown_since = now
        if now - self._position_unknown_since < self.client.cfg.connect_timeout_s:
            return False
        if not self._position_unknown_logged:
            self._position_unknown_logged = True
            self.client.log.warning(
                "no position_response for %s within %.0fs of reconnecting — "
                "carrying on with the last known position (%s)",
                self.symbol,
                self.client.cfg.connect_timeout_s,
                self.client.get_position(self.symbol).position,
            )
        return True
    def _start_work(self, fn: Callable[..., Any], *args: Any) -> bool:
        """Runs fn(*args) as the strategy's one order-work task unless the
        previous work is still running (then nothing; the next tick decides
        anew from live state). A tick never waits for it, so the stop-loss
        check on the next BBO is never held up by an answer of the exchange.
        True if started."""
        running = self._work_task
        if running is not None and not running.done():
            return False
        self._work_task = asyncio.create_task(self._run_work(fn, *args), name="strategy_order_work")
        return True

    async def _run_work(self, fn: Callable[..., Any], *args: Any) -> None:
        await self._run_logged(fn, *args)
        # a cancel of the native stops asked for while this work ran
        # (a filled close) runs right after it, never skipped
        if self._stops_cancel_due:
            self._stops_cancel_due = False
            await self._run_logged(self._cancel_stop_orders_if_any)

    async def _run_logged(self, fn: Callable[..., Any], *args: Any) -> None:
        try:
            await fn(*args)
        except asyncio.CancelledError:
            raise
        except Exception:
            self.client.log.exception("order work %s failed for %s", getattr(fn, "__name__", fn), self.symbol)

    async def _wait_work(self) -> None:
        """Waits until no order work runs (never called from a tick)."""
        running = self._work_task
        while running is not None and not running.done():
            await asyncio.gather(asyncio.shield(running), return_exceptions=True)
            running = self._work_task

    async def _flat_work(self, bbo: BBO, paused: bool) -> None:
        """The flat branch's order work (its own task, see _start_work)."""
        await self._await_bg_quote_cancel()
        # Flat: not managing anything — if a stop/take-profit order is
        # still resting from a position that has since closed (e.g.
        # the OTHER side just filled fully and closed us out), cancel
        # the leftover leg. QFEX does not do this for you.
        await self._cancel_stop_orders_if_any()
        # maker-exit cases B/C/E (see _manage_tp_alo): an exit ALO of the closed position is cancelled,
        # and its cancel confirmed, before any new quote — as is an exit
        # placement whose answer is still open (it is taken over when it
        # arrives, then cancelled here).
        # The cancel runs as its own task: a tick never waits for an answer
        # of the exchange, so no later BBO (a stop-loss trigger) is lost.
        if self._tp_alo_id_missing is not None:
            await self._find_tp_alo_by_coid()   # its order_id first, then cancelled
            return
        if self.tp_alo_order_id is not None:
            self._cancel_tp_alo_in_background()
            return
        if self._tp_alo_outstanding():
            return
        if paused or self.draining:
            # Circuit breaker active (or cooling down): pull any
            # resting quotes and do not place new ones. Runs every
            # paused tick; a no-op once nothing is resting.
            await self._cancel_quotes_if_any()
            return
        await self._quote(bbo)

    def _cancel_quotes_in_background(self) -> None:
        if self.bid_order_id is None and self.ask_order_id is None:
            return
        if self._bg_quote_cancel is not None and not self._bg_quote_cancel.done():
            return
        self._bg_quote_cancel = asyncio.create_task(self._cancel_quotes_now())

    async def _await_bg_quote_cancel(self) -> None:
        bg = self._bg_quote_cancel
        if bg is not None and not bg.done():
            try:
                await asyncio.shield(bg)
            except Exception:
                pass

    async def drain_cancel_quotes(self) -> None:
        """Cancel resting quotes from outside the BBO callback (used while
        draining, in case no BBO tick arrives to do it)."""
        # as order work, never holding the tick lock — a tick (a stop-loss
        # check) is never skipped while these cancels wait for answers
        if self._start_work(self._drain_cancels):
            await self._wait_work()

    async def _drain_cancels(self) -> None:
        await self._cancel_quotes_if_any()
        if (self.client.is_position_known(self.symbol)
                and self.client.get_position(self.symbol).position == 0):
            await self._cancel_tp_alo_if_any()   # maker-exit case F: flat, so it goes like the quotes

    def resting_alo_orders(self) -> list:
        """(label, order_id) of every regular (ALO) order this strategy tracks:
        the quotes and the maker take-profit — what a shutdown cancels
        with cancel_order. Stop orders live in a separate registry."""
        return [(label, oid) for label, oid in (
            ("BID", self.bid_order_id), ("ASK", self.ask_order_id),
            ("TAKE_PROFIT_ALO", self.tp_alo_order_id),
        ) if oid is not None]

    EXIT_GUARD_S = 3.0

    FILL_FENCE_S = 2.0   # fallback if the position_response never matches

    def _note_quote_fill(self, fill: Dict[str, Any]) -> None:
        """On a fill of one of our resting quotes: arm the fill fence with the
        position we now expect, and forget the quote if it filled completely."""
        try:
            oid = fill.get("order_id")
            orsp = fill["order_response"]
            if oid is None:
                return
            # While a _place_quote is waiting, an untracked ALO fill on
            # this symbol is that quote: its ACK and first fill can both be
            # processed before _place_quote resumes and records the
            # order_id. Without the fence the next tick would see the old
            # position and quote again (doubling up on the fill).
            placing_this_quote = (
                self._quote_placements_in_flight > 0
                and orsp.get("type") == "ALO"
                and orsp.get("symbol") == self.symbol
            )
            if oid not in (self.bid_order_id, self.ask_order_id) and not placing_this_quote:
                return
            delta = Decimal(str(fill["filled_qty_delta"]))
            signed = delta if orsp.get("side") == "BUY" else -delta
            exch = self.client.get_position(self.symbol).position
            if self._fill_fence_active():
                base = self._fill_fence_pos
            else:
                base = exch
                self._fill_fence_base = exch
                self._fill_fence_qty, self._fill_fence_cost = Decimal("0"), Decimal("0")
            self._fill_fence_pos = base + signed
            px = _finite_decimal(orsp.get("price"))
            if px is None or px <= 0:
                px = self.bid_price if oid == self.bid_order_id else self.ask_price if oid == self.ask_order_id else None
            self._fill_fence_qty += signed
            self._fill_fence_cost = (None if px is None or self._fill_fence_cost is None
                                     else self._fill_fence_cost + signed * px)
            self._fill_fence_until = time.monotonic() + self.FILL_FENCE_S
            rem = _finite_decimal(orsp.get("quantity_remaining"))
            if rem is not None and rem <= 0:
                if oid == self.bid_order_id:
                    self.bid_order_id, self.bid_price = None, None
                elif oid == self.ask_order_id:
                    self.ask_order_id, self.ask_price = None, None
                else:
                    # Not recorded yet: tell _place_quote not to record it.
                    # (Bounded: an id no _place_quote is waiting for, such
                    # as an orphaned quote's, would otherwise stay forever.)
                    if len(self._filled_before_tracked) >= 64:
                        self._filled_before_tracked.clear()
                    self._filled_before_tracked.add(oid)
                self._quote_cancel_failures.pop(oid, None)   # a filled quote is gone
            self.client.log.info(
                "fill fence: quote %s filled %s, expecting position %s (exchange still shows %s) "
                "— no new quotes until it matches", oid, signed, self._fill_fence_pos, exch)
        except Exception:
            self.client.log.exception("fill fence bookkeeping failed")

    def _fill_fence_active(self) -> bool:
        """True while a quote fill is not yet reflected in the exchange's position."""
        if self._fill_fence_pos is None:
            return False
        pos = self.client.get_position(self.symbol).position
        if pos == self._fill_fence_pos or pos != self._fill_fence_base:
            self._fill_fence_pos = None      # the exchange has reported the fill
            return False
        if time.monotonic() >= self._fill_fence_until:
            self.client.log.warning(
                "fill fence expired after %.1f s: exchange position %s, expected %s",
                self.FILL_FENCE_S, pos, self._fill_fence_pos)
            self._fill_fence_pos = None
            return False
        return True

    async def _fenced_stop_loss(self, bbo: BBO) -> None:
        """While a quote fill is not yet in the exchange's position, the bot's
        stop-loss runs on the position the fills say is open, at the average
        price of those fills. A close clears the fence. No MARKET close at
        the take-profit in this window; the exit waits for the position message."""
        qty, cost = self._fill_fence_qty, self._fill_fence_cost
        if self._fill_fence_pos is None or qty == 0 or cost is None or self._fill_fence_base != 0:
            return
        avg = cost / qty
        is_long = qty > 0
        exit_side = Side.SELL if is_long else Side.BUY
        sl, tp = self._exit_triggers(is_long, avg)
        if await self._maybe_bbo_triggered_close(bbo, is_long, exit_side, abs(qty), sl, tp,
                                                 take_profit_by_alo=True):
            self._fill_fence_pos = None

    BBO_CLOSE_SKIP_LOG_S = 10.0
    # a mark price older than this does not count for the stop-loss on a
    # broken or one-sided book (client.fresh_mark_price)
    STOP_LOSS_MARK_MAX_AGE_S = 10.0

    def _book_looks_broken(self, bbo: BBO) -> bool:
        """True when the BBO spread is wider than cfg.bbo_close_max_spread
        (relative to the bid). Added 2026-10-19."""
        if bbo.bid_px is None or bbo.ask_px is None or bbo.bid_px <= 0:
            return True
        return (bbo.ask_px - bbo.bid_px) / bbo.bid_px > self.cfg.bbo_close_max_spread

    def _log_bbo_close_skip(self, fmt: str, *args: Any) -> None:
        now = time.monotonic()
        if now - self._bbo_close_skip_logged_at >= self.BBO_CLOSE_SKIP_LOG_S:
            self._bbo_close_skip_logged_at = now
            self.client.log.warning(fmt, *args)

    def _arm_exit_guard(self, position_qty: Decimal) -> None:
        self._exit_guard_pos = position_qty
        self._exit_guard_until = time.monotonic() + self.EXIT_GUARD_S

    def _exit_guard_active(self, position_qty: Decimal) -> bool:
        """True while we are waiting for the exchange to confirm a close."""
        if self._exit_guard_pos is None:
            return False
        if position_qty != self._exit_guard_pos or time.monotonic() >= self._exit_guard_until:
            self._exit_guard_pos = None
            return False
        return True

    COUNTER_POSITION_S = 10.0

    async def _close_counter_position(self, position_qty: Decimal) -> bool:
        """
        A MARKET close no longer waits for the cancel of the exit ALO,
        so both can fill. Both are reduce_only, which should make that
        impossible on the exchange; if a position on the other side shows up
        anyway — the MARKET close filled, the exit ALO filled after that
        close was sent, both within COUNTER_POSITION_S, and the position now
        has the opposite sign of the one that was closed — it is closed at
        once through _trim_excess_position (reduce_only MARKET, keeping 0),
        with one WARNING line naming both fills. True if it acted.
        """
        if self._counter_position is None:
            market, alo = self._exit_market_fill, self._exit_alo_fill
            now = time.monotonic()
            if (market is None or alo is None or alo[0] < market[0]
                    or now - market[0] > self.COUNTER_POSITION_S or now - alo[0] > self.COUNTER_POSITION_S):
                return False
            if (position_qty > 0) == (market[1] > 0):
                return False   # same direction as the closed position: not a counter position
            # From here on the position is a counter position until the
            # exchange reports it flat: never managed like a normal one, no
            # quotes; the evidence (both fills) is kept until then.
            self._counter_position = (market, alo)
            self._counter_close_failures = 0
            self.client.log.warning(
                "counter position %s on %s: the exit filled twice — %s and %s — closing it with a "
                "reduce_only MARKET order", position_qty, self.symbol, market[2], alo[1],
            )
        market, _ = self._counter_position
        if (position_qty > 0) == (market[1] > 0):
            # back on the side of the closed position: not the counter position any more
            self._counter_position = None
            return False
        outcome = await self._trim_excess_position(position_qty, keep=Decimal("0"))
        if outcome is True:
            self._arm_exit_guard(position_qty)   # wait for the position update, no second close
            return True
        if outcome is False:
            self._counter_close_failures += 1
            if self._counter_close_failures >= self.COUNTER_CLOSE_MAX_FAILURES:
                self._halt_on_counter_position(position_qty)
            else:
                self.client.log.error(
                    "closing the counter position %s on %s failed (%s of %s) — trying again",
                    position_qty, self.symbol, self._counter_close_failures,
                    self.COUNTER_CLOSE_MAX_FAILURES,
                )
        return False   # not closed — the caller protects it like any position

    COUNTER_CLOSE_MAX_FAILURES = 3

    def _halt_on_counter_position(self, position_qty: Decimal) -> None:
        """The counter position could not be closed: trading ends and the client
        stops, so nothing at all is sent from here on — not even the bot's
        stop-loss. The native stop-loss placed for it is not cancelled; it
        protects the position only as far as the exchange keeps it. The log line
        says whether one rests and that the position must be closed by hand."""
        self.exit_code = COUNTER_POSITION_RC
        exit_side = Side.SELL if position_qty > 0 else Side.BUY
        placed_side = self._stop_leg_side.get("stop_loss_order_id")
        if self.stop_loss_order_id is not None and placed_side == exit_side:
            stop = ("its native stop-loss order_id=%s stays (not cancelled), as far as the "
                    "exchange keeps it" % self.stop_loss_order_id)
        else:
            stop = "NO native stop-loss rests for it"
        self.client.log.error(
            "closing the counter position %s on %s failed %s times — stopping trading "
            "(exit code %s), the bot sends nothing more; %s — close it by hand",
            position_qty, self.symbol, self._counter_close_failures, COUNTER_POSITION_RC, stop,
        )
        self.client.stop()

    async def _trim_excess_position(self, position_qty: Decimal, keep: Optional[Decimal] = None) -> Optional[bool]:
        """
        Safety net: this strategy never intends to hold more than
        cfg.order_amount (one quote fills at a time, and quotes are
        cancelled while a position is open). A position larger than that
        can only come from an order this strategy lost track of — e.g. an
        orphaned quote whose ACK arrived after its placement timed out
        (confirmed live 2026-09-28, GOLD-USD: position reached 3x
        order_amount). Trims the excess with a reduce_only MARKET order;
        the normal exit logic then manages the remaining order_amount
        (its stop orders renew automatically since the size changed).

        reduce_only means this can never flip or grow the position. A 5s
        cooldown stops a lagging position update from firing a second
        trim before the first is reflected.
        """
        # `keep` is the size that may stay (default order_amount; 0 closes
        # a counter position completely, see _close_counter_position).
        keep = self.cfg.order_amount if keep is None else keep
        excess = abs(position_qty) - keep
        if excess <= 0:
            return None
        now = time.monotonic()
        if now - self._last_trim_at < 5.0:
            return None   # nothing sent (cooldown); True = filled, False = not filled
        self._last_trim_at = now
        exit_side = Side.SELL if position_qty > 0 else Side.BUY
        self.client.log.critical(
            "POSITION %s on %s exceeds the intended size %s by %s — an order this "
            "strategy was not tracking (or a second exit) must have filled. Trimming "
            "the excess with a reduce_only MARKET %s.",
            position_qty, self.symbol, keep, excess, exit_side,
        )
        try:
            result = await self.client.send_market(
                symbol=self.symbol, side=exit_side, quantity=excess, reduce_only=True,
            )
            status = result["final_order_response"].get("status")
            self.client.log.critical("excess-position trim for %s: status=%s", self.symbol, status)
            return status == "FILLED"
        except Exception:
            self.client.log.exception(
                "excess-position trim for %s failed — will retry after the "
                "cooldown if the position is still too large", self.symbol,
            )
            return False

    async def _one_sided_stop_loss(self, bbo: BBO) -> None:
        """On a one-sided book the bot's stop-loss still fires once the side
        the position is closed on (long: bid, short: ask) has run through the stop
        and a fresh mark price has too; without one the native stop decides.
        Only the check and the MARKET close — no order work, no take-profit."""
        if self._price_feed_circuit_breaker_tripped or not self.client.is_position_known(self.symbol):
            return
        async with self.guard_reentrant() as acquired:
            if not acquired:
                return
            position = self.client.get_position(self.symbol)
            if position.position == 0:
                if self._fill_fence_active():
                    await self._fenced_stop_loss(bbo)
                return
            if self._exit_guard_active(position.position) or position.average_price is None:
                return
            is_long = position.position > 0
            sl, tp = self._exit_triggers(is_long, position.average_price)
            await self._maybe_bbo_triggered_close(
                bbo, is_long, Side.SELL if is_long else Side.BUY, abs(position.position), sl, tp)

    async def _on_one_sided_tick(self) -> None:
        """
        Called from on_bbo for a one-sided/empty BBO tick (which never
        reaches _tick). Only acts if a breaker cause is active — in
        practice one_sided_book once its streak has built up (see
        is_one_sided_book_broken), or any other cause that is still
        active. Does NOT count toward the resume countdown: a tick with
        no usable book is not evidence that things are healthy again.
        Pause mode: cancels resting quotes (no book to quote around).
        Hard-stop mode: same emergency response as _tick.
        """
        if self._price_feed_circuit_breaker_tripped:
            return
        reason = self._active_breaker_reason()
        if reason is None:
            return
        async with self.guard_reentrant() as acquired:
            if not acquired:
                return
            if self.cfg.breaker_hard_stop:
                self._handle_price_feed_broken(reason)
                return
            if self._update_pause_state(reason):
                self._start_work(self._cancel_quotes_if_any)   # never awaited in a tick

    # ---------- Circuit-breaker pause state ----------

    def _update_spread_gate(self, bbo: BBO) -> None:
        """
        Updates the spread gate from this two-sided tick. No-op when
        cfg.quote_pause_spread is None (gate disabled).

          spread = (ask - bid) / mid, a fraction, same units as the
          config fields.

          - gate off: counts consecutive ticks with spread >
            quote_pause_spread; at quote_pause_spread_bad_ticks the gate
            turns on (_tick then reports "wide_spread" to
            _update_pause_state).
          - gate on: turns off the first tick spread < quote_resume_spread
            (a spread between the two thresholds keeps it on). From that
            tick, _update_pause_state's usual healthy-tick countdown
            (cfg.breaker_resume_healthy_ticks) still has to run before
            quoting resumes.

        Deliberately independent of every other feed: it reads only the
        BBO the strategy is already quoting off, so it works at
        mid_price_underlier_weight == 0 (underlier breaker skipped) and
        needs no threshold tuned against mark_price/underlier basis. The
        2026-09-18 16:31 incident is exactly the case it exists for: the
        book thinned, best ask jumped 4392 -> 4402 -> 4440 while the bid
        sat at 4386, the spread went from ~5 bps to 35-120 bps, and the
        blended mid moved ~0.6% away from where the market had actually
        been trading.
        """
        threshold = self.cfg.quote_pause_spread
        if threshold is None:
            return
        assert bbo.bid_px is not None and bbo.ask_px is not None
        mid = (bbo.bid_px + bbo.ask_px) / 2
        if mid <= 0:
            return
        spread = (bbo.ask_px - bbo.bid_px) / mid
        self._last_spread = spread

        if not self._spread_gate_active:
            self._spread_bad_ticks = self._spread_bad_ticks + 1 if spread > threshold else 0
            if self._spread_bad_ticks >= self.cfg.quote_pause_spread_bad_ticks:
                self._spread_gate_active = True
        elif spread < self.cfg.quote_resume_spread:
            self._spread_gate_active = False
            self._spread_bad_ticks = 0

    def _active_breaker_reason(self) -> Optional[str]:
        """
        The first breaker cause currently active, or None if all clear.
        Re-derived from live client state on every call — nothing here is
        latched. Checked in a fixed order (mark_price, underlier_price,
        one_sided_book, order_error_streak); when several are active at
        once only the first is reported, which affects logging only, not
        behavior (all causes get the same response).

        underlier_price is skipped when mid_price_underlier_weight == 0 —
        see _tick's docstring. order_error_streak is time-based, not
        state-derived: active until the cooldown armed by _note_order_outcome has
        elapsed (see PerpetualMarketMakingConfig.order_error_pause_
        cooldown_s for why).
        """
        if self.client.is_mark_price_broken(self.symbol):
            return "mark_price"
        if (
            self.cfg.mid_price_underlier_weight != 0
            and self.client.is_underlier_price_broken(self.symbol)
        ):
            return "underlier_price"
        if self.client.is_one_sided_book_broken(self.symbol):
            return "one_sided_book"
        if (
            self._order_error_paused_until is not None
            and time.monotonic() < self._order_error_paused_until
        ):
            return "order_error_streak"
        return None

    def _update_pause_state(self, reason: Optional[str]) -> bool:
        """
        Advances the pause/resume state machine by one evaluated tick and
        returns True if quoting must stay paused this tick.

        - reason is not None (a cause is active): pause, and reset the
          healthy-tick countdown to 0. Logs when a pause starts, and
          again if the cause changes while already paused.
        - reason is None and not paused: nothing to do, returns False.
        - reason is None and paused: counts one healthy tick; once
          cfg.breaker_resume_healthy_ticks consecutive healthy ticks have
          accumulated, resumes (returns False) and clears the order-error
          streak/cooldown so a still-broken exchange has to fail again
          from zero to re-trip. Until then stays paused (returns True).
          The countdown is what stops a feed hovering right at its
          threshold from flapping pause/resume every other tick: the
          price-feed streaks themselves reset on the first healthy tick.
        """
        if reason is not None:
            self._pause_healthy_ticks = 0
            if reason != self._pause_reason:
                previous = self._pause_reason
                self._pause_reason = reason
                self._log_quoting_paused(reason, previous)
            return True

        if self._pause_reason is None:
            return False

        self._pause_healthy_ticks += 1
        if self._pause_healthy_ticks < self.cfg.breaker_resume_healthy_ticks:
            return True

        self.client.log.warning(
            "circuit breaker cleared for %s (was: %s) — %d consecutive "
            "healthy ticks, RESUMING quoting",
            self.symbol,
            self._pause_reason,
            self._pause_healthy_ticks,
        )
        self._pause_reason = None
        self._pause_healthy_ticks = 0
        self._order_error_streak = 0
        self._order_error_paused_until = None
        return False

    def _log_quoting_paused(self, reason: str, previous: Optional[str]) -> None:
        """
        Logs that quoting is paused for `reason`. `previous` is the cause
        that was already pausing quoting when this one took over, or None
        when this is a fresh pause. Deviation causes reuse
        _PRICE_FEED_BROKEN_REASONS for the feed's current reading and
        streak length; order_error_streak has no feed to report, so it is
        worded separately. Unknown reasons raise KeyError on purpose —
        same "surface a bug loudly" stance as _log_price_feed_broken.
        """
        if previous is None:
            header = "CIRCUIT BREAKER for %s — PAUSING new quotes"
        else:
            header = "CIRCUIT BREAKER for %s — quoting stays PAUSED (cause changed from " + previous + ")"

        tail = (
            " (resting quotes cancelled; any open position keeps being "
            "managed). Auto-resumes after %d consecutive healthy ticks."
        )
        resume_ticks = self.cfg.breaker_resume_healthy_ticks

        if reason == "order_error_streak":
            self.client.log.warning(
                header + ": %d consecutive order-failure responses"
                " (order_error_streak_required=%d); paused for at least %.0fs"
                + tail,
                self.symbol,
                self._order_error_streak,
                self.client.cfg.order_error_streak_required,
                self.cfg.order_error_pause_cooldown_s,
                resume_ticks,
            )
            return

        if reason == "wide_spread":
            # Not a feed-vs-BBO deviation, so not in _PRICE_FEED_BROKEN_
            # REASONS: the spread gate is quoting-only and never routes
            # through the hard-stop handlers that table exists for.
            bps = lambda x: float(x) * 10000 if x is not None else float("nan")
            self.client.log.warning(
                header + ": BBO spread=%.1f bps > %.1f bps for %d+ consecutive "
                "ticks (gate clears once spread < %.1f bps)" + tail,
                self.symbol,
                bps(self._last_spread),
                bps(self.cfg.quote_pause_spread),
                self.cfg.quote_pause_spread_bad_ticks,
                bps(self.cfg.quote_resume_spread),
                resume_ticks,
            )
            return

        is_deviation, value_getter, streak_required_getter = _PRICE_FEED_BROKEN_REASONS[reason]
        streak_required = streak_required_getter(self)
        current_bbo = self.client.bbo_by_symbol.get(self.symbol)
        bid = getattr(current_bbo, "bid_px", None)
        ask = getattr(current_bbo, "ask_px", None)

        if is_deviation:
            self.client.log.warning(
                header + ": %s=%s has deviated from BBO midpoint (bid=%s "
                "ask=%s) for %d+ consecutive ticks" + tail,
                self.symbol,
                reason,
                value_getter(self),
                bid,
                ask,
                streak_required,
                resume_ticks,
            )
        else:
            self.client.log.warning(
                header + ": BBO has been one-sided or empty (bid=%s ask=%s)"
                " for %d+ consecutive ticks" + tail,
                self.symbol,
                bid,
                ask,
                streak_required,
                resume_ticks,
            )

    # ---------- Hard-stop mode (cfg.breaker_hard_stop=True) ----------

    def _log_price_feed_broken(self, reason: str) -> None:
        """
        HARD-STOP MODE ONLY (see _handle_price_feed_broken). Pause mode
        logs through _log_quoting_paused instead.

        Logs the CRITICAL "circuit breaker tripped" line for `reason`,
        looked up in _PRICE_FEED_BROKEN_REASONS. Split out from
        _handle_price_feed_broken so that method's flow (trip flag ->
        log -> cancel -> close -> stop) stays readable as one sequence,
        without the per-reason message construction interrupting it.

        Raises KeyError if `reason` isn't a key in
        _PRICE_FEED_BROKEN_REASONS — deliberately not defensive here:
        an unrecognized reason means a caller (only _tick today) is
        passing a string that doesn't match any registered is_*_broken
        check, which is a bug worth surfacing loudly rather than
        silently logging a garbled or generic message.
        """
        is_deviation, value_getter, streak_required_getter = _PRICE_FEED_BROKEN_REASONS[reason]
        streak_required = streak_required_getter(self)
        current_bbo = self.client.bbo_by_symbol.get(self.symbol)
        bid = getattr(current_bbo, "bid_px", None)
        ask = getattr(current_bbo, "ask_px", None)

        if is_deviation:
            value = value_getter(self)
            self.client.log.critical(
                "PRICE FEED CIRCUIT BREAKER TRIPPED for %s: %s=%s has "
                "deviated from BBO midpoint (bid=%s ask=%s) for %d+ "
                "consecutive ticks — cancelling all orders, "
                "force-closing any open position, and stopping. This "
                "will NOT auto-recover; investigate and restart manually.",
                self.symbol,
                reason,
                value,
                bid,
                ask,
                streak_required,
            )
        else:
            # one_sided_book (or any future non-deviation cause): no
            # midpoint to have deviated from, which is exactly the
            # condition being reported — different phrasing from the
            # deviation case above rather than a generic template with
            # "N/A" plugged in for the missing value.
            self.client.log.critical(
                "PRICE FEED CIRCUIT BREAKER TRIPPED for %s: BBO has been "
                "one-sided or empty (bid=%s ask=%s) for %d+ consecutive "
                "ticks — cancelling all orders, force-closing any open "
                "position, and stopping. This will NOT auto-recover; "
                "investigate and restart manually.",
                self.symbol,
                bid,
                ask,
                streak_required,
            )

    def _handle_price_feed_broken(self, reason: str) -> None:
        """
        HARD-STOP MODE ONLY (cfg.breaker_hard_stop=True) — the default
        pause mode never calls this; see _update_pause_state.

        Circuit breaker: fires once, the first time any of
        self.client.is_mark_price_broken(self.symbol),
        is_underlier_price_broken(self.symbol), or
        is_one_sided_book_broken(self.symbol) returns True (see
        base_client.py). `reason` is "mark_price", "underlier_price", or
        "one_sided_book" — for logging/diagnosis only, since each cause
        points an investigation differently (mark_price: stop-order
        trigger reliability; underlier_price: quoting reference has been
        drifting; one_sided_book: the BBO feed is unusable) even though
        the response is identical either way. See
        _PRICE_FEED_BROKEN_REASONS for how each reason's message is
        constructed.

        Confirmed live (2026-07-26, CL-USD) that a stuck mark price makes
        every STOP_LOSS/TAKE_PROFIT on the wrong side of it fail as
        INVALID_PRICE indefinitely — this strategy can't protect a
        position under that condition, so it stops trying and gets out.
        Same shutdown sequence for the other two causes: a broken
        quoting reference or an unusable BBO feed are just as
        disqualifying, even without mark_price's specific failure
        signature.

        Logs this reason's specific CRITICAL message, then hands off to
        _execute_emergency_shutdown for the actual cancel/close/stop
        sequence — see that method's docstring for what happens in each
        step and how failures there are handled. See also
        _handle_order_error_streak_broken, a sibling for a different
        (non-price) failure signature that shares the same shutdown
        sequence but not this method's price-specific logging.
        """
        self._price_feed_circuit_breaker_tripped = True
        self._log_price_feed_broken(reason)
        # called from a tick, which never waits for the exchange — the
        # shutdown runs as its own task (like the order-error breaker)
        self._breaker_task = asyncio.create_task(
            self._execute_emergency_shutdown(), name="price_feed_breaker_shutdown")

    async def _handle_order_error_streak_broken(self) -> None:
        """
        HARD-STOP MODE ONLY (cfg.breaker_hard_stop=True) — in the default
        pause mode _note_order_outcome arms _order_error_paused_until instead.

        Sibling to _handle_price_feed_broken, for a fundamentally
        different failure signature: this fires when QFEX itself is
        repeatedly rejecting/erroring on order-management requests
        (INVALID_QUANTITY, ServerError, etc.) — see
        self.client.cfg.order_error_streak_required in config.py (on
        QFEXConfig, alongside the other three circuit breaker
        thresholds) for the live incident this is built from.
        Deliberately NOT folded into _handle_price_feed_broken/
        _log_price_feed_broken: those are specifically about a broken
        PRICE FEED (their log message says so explicitly, and
        _PRICE_FEED_BROKEN_REASONS's entries are all price-value/
        deviation shaped), whereas this can fire while the price feed
        looks completely normal — reusing that machinery under a
        mismatched name/message would be actively misleading about what
        actually happened when read back later.

        Same emergency response either way, though (cancel everything,
        force-close, hard stop) — that part IS shared, via
        _execute_emergency_shutdown.

        Also sets _price_feed_circuit_breaker_tripped (despite the name)
        so this remains a one-shot breaker sharing the same "already
        tripped, ignore everything else" gate as the price-feed causes —
        on_bbo/_note_order_outcome both check this single flag; a second, separately-
        named flag here would mean the two breakers could never see each
        other's trip state and could double-fire concurrently.
        """
        self._price_feed_circuit_breaker_tripped = True
        self.client.log.critical(
            "NON-PRICE CIRCUIT BREAKER TRIPPED for %s: %d consecutive "
            "order-failure responses (see the order failure warnings "
            "immediately above for each one) — cancelling all orders, "
            "force-closing any open position, and stopping. This will "
            "NOT auto-recover; investigate and restart manually.",
            self.symbol,
            self._order_error_streak,
        )
        await self._execute_emergency_shutdown()

    async def _execute_emergency_shutdown(self) -> None:
        """
        HARD-STOP MODE ONLY — not reached in the default pause mode.

        Shared shutdown sequence behind both _handle_price_feed_broken
        and _handle_order_error_streak_broken — cancel everything
        resting, force-close any open position, hard stop. Callers are
        responsible for setting _price_feed_circuit_breaker_tripped and
        logging their own reason-specific CRITICAL message before
        calling this; this method itself is reason-agnostic.

        Sequence, and what happens if a step fails:

        1. Cancel all resting orders (quotes if flat, stop orders if in a
           position). A cancel failure here is logged but does NOT block
           the next step — an uncancelled resting order is a secondary
           concern next to actually closing the position.
        2. If a position is open, force-close it with a reduce_only
           MARKET order — the one action that actually protects capital,
           since a MARKET order has no price for QFEX to validate against
           a broken price feed, regardless of which feed broke. Retried
           up to self.client.cfg.mark_price_break_market_close_max_
           attempts times if it fails; if it still fails after that,
           this logs a CRITICAL failure and proceeds to step 3 anyway —
           continuing to trade blind while unable to close would be
           strictly worse than stopping blind.
        3. Hard stop: self.client.stop(). Runs unconditionally, however
           steps 1-2 went. There is no resume path — this is a one-shot
           breaker; recovery is a manual restart after investigating why
           this fired, not something this strategy attempts itself.
        """
        # Step 1: cancel everything resting, best-effort.
        # the cancels run beside the MARKET close, which never waits for them
        cancels = asyncio.create_task(self._emergency_cancels(), name="emergency_cancels")

        # Step 2: force-close via reduce_only MARKET order, if a position
        # is actually open. Re-read position fresh right before each
        # attempt, not just once before the loop — confirmed live
        # (2026-08-02, CL-USD): a STOP_LOSS/TAKE_PROFIT can trigger and
        # flatten the position in the same narrow window this circuit
        # breaker is reacting to (both watch the same broken price feed,
        # so both can fire close together), meaning the position this
        # loop is trying to close may already be gone by attempt 1, or
        # between attempts. Retrying against a stale exit_qty/exit_side
        # from before that happened sends a MARKET order that no longer
        # corresponds to any real position — that incident saw two
        # further attempts each time out with no response at all,
        # rather than a clean rejection, which re-checking before each
        # attempt avoids by simply not sending them once flat.
        max_attempts = self.client.cfg.mark_price_break_market_close_max_attempts
        closed = False
        for attempt in range(1, max_attempts + 1):
            position = self.client.get_position(self.symbol)
            if position.position == 0:
                self.client.log.critical(
                    "circuit breaker: %s position confirmed flat before "
                    "market-close attempt %d — nothing left to close",
                    self.symbol,
                    attempt,
                )
                closed = True
                break
            exit_side = Side.SELL if position.position > 0 else Side.BUY
            exit_qty = abs(position.position)
            try:
                result = await self.client.send_market(
                    symbol=self.symbol,
                    side=exit_side,
                    quantity=exit_qty,
                    reduce_only=True,
                )
                orsp = result["final_order_response"]
                self.client.log.critical(
                    "circuit breaker: market close attempt %d/%d for "
                    "%s: status=%s order_id=%s",
                    attempt,
                    max_attempts,
                    self.symbol,
                    orsp.get("status"),
                    orsp.get("order_id"),
                )
                if orsp.get("status") == "FILLED":
                    closed = True
                    break
                if orsp.get("status") == "INVALID_QUANTITY":
                    # Re-check immediately rather than waiting for the
                    # top of the next loop iteration — if this rejection
                    # is because the position already went flat (the
                    # scenario this whole change targets), this confirms
                    # it now instead of retrying once more first.
                    if self.client.get_position(self.symbol).position == 0:
                        self.client.log.critical(
                            "circuit breaker: %s market-close got "
                            "INVALID_QUANTITY and position is now "
                            "confirmed flat — treating as already closed, "
                            "not a failure",
                            self.symbol,
                        )
                        closed = True
                        break
            except Exception:
                self.client.log.exception(
                    "circuit breaker: market close attempt %d/%d for "
                    "%s raised an exception",
                    attempt,
                    max_attempts,
                    self.symbol,
                )
        if not closed:
            self.client.log.critical(
                "circuit breaker: FAILED TO CONFIRM position close for "
                "%s after %d attempts — a position may still be open "
                "and UNPROTECTED. Verify and close manually on QFEX "
                "immediately.",
                self.symbol,
                max_attempts,
            )

        await asyncio.gather(cancels, return_exceptions=True)
        # Step 3: hard stop, unconditionally.
        self.client.log.critical(
            "circuit breaker: stopping %s client now.", self.symbol
        )
        self.client.stop()

    async def _emergency_cancels(self) -> None:
        """Step 1 of _execute_emergency_shutdown, beside the close."""
        try:
            await self._cancel_quotes_if_any()
        except Exception:
            self.client.log.exception(
                "circuit breaker: failed to cancel resting quotes for %s "
                "— continuing to position close regardless",
                self.symbol,
            )
        try:
            await self._cancel_stop_orders_if_any()
            await self._cancel_tp_alo_if_any()   # the maker exit
        except Exception:
            self.client.log.exception(
                "circuit breaker: failed to cancel resting stop orders "
                "for %s — continuing to position close regardless",
                self.symbol,
            )

    # ---------- Quoting mode ----------

    def _compute_mid(self, bbo: BBO) -> Decimal:
        """
        Reference price for quoting:
            mid = mid_price_underlier_weight * underlier_price
                + mid_price_bbo_weight * (bbo.bid_px + bbo.ask_px) / 2
        (mid_price_bbo_weight is always 1 - mid_price_underlier_weight —
        see PerpetualMarketMakingConfig.)

        Normal callers reach here only after _quote() has confirmed
        underlier_price_by_symbol has a value at least once (see
        underlier_price_confirmed in __init__) — but that confirmation
        is one-way and never re-checked per tick, so if the underlier
        feed were to genuinely stop being present in the dict after
        having been confirmed (not just stale — actually absent), this
        still needs to not crash. Falls back to pure BBO midpoint in
        that case.

        Two different reasons underlier_price can be missing here, logged
        at two different levels: with mid_price_underlier_weight == 0,
        _quote() deliberately skips ever waiting on underlier_price_
        confirmed (see that method), so arriving here with no underlier
        price yet is the expected, common case — logged at DEBUG, same
        level as _quote's own pre-confirmation gap. With a nonzero
        weight, reaching here with no underlier price means confirmation
        had already happened and then the feed genuinely went missing —
        surprising, worth seeing in logs, so that case stays at WARNING.

        bbo.bid_px/ask_px are typed Optional[Decimal] on BBO (see
        models.py), since a one-sided or empty book is a real, valid
        state. _quote() (the only caller) already asserts both are
        non-None before calling this — has_two_sided_book()'s guarantee
        — but a static type checker can't see across that call boundary
        to know this method's own use of bbo.bid_px/ask_px is covered by
        it, so the same assert is repeated here, right where it's
        actually used (same pattern as simple_maker.py's ExampleMaker.
        on_bbo).
        """
        assert bbo.bid_px is not None and bbo.ask_px is not None

        underlier_price = self.client.underlier_price_by_symbol.get(self.symbol)
        bbo_mid = (bbo.bid_px + bbo.ask_px) / 2

        if underlier_price is None:
            if self.cfg.mid_price_underlier_weight == 0:
                self.client.log.debug(
                    "no underlier price for %s yet, but "
                    "mid_price_underlier_weight=0 so it wouldn't be used "
                    "anyway — using pure BBO midpoint (%s)",
                    self.symbol,
                    bbo_mid,
                )
            else:
                self.client.log.warning(
                    "underlier price for %s missing on this tick despite "
                    "having been confirmed available previously — falling "
                    "back to pure BBO midpoint (%s) for this tick only",
                    self.symbol,
                    bbo_mid,
                )
            return bbo_mid

        mid = (
            self.cfg.mid_price_underlier_weight * underlier_price
            + self.cfg.mid_price_bbo_weight * bbo_mid
        )
        # DEBUG, not INFO — fires on every _quote() call (i.e. every BBO
        # tick once quoting has started), so INFO would be too noisy for
        # normal operation. Logs every input to the blend plus the
        # result on one line specifically so this calculation can be
        # audited from the log directly — reconstructing it by hand from
        # separate BBO/underlier log lines is error-prone and, for
        # underlier specifically, was previously not even possible: the
        # raw underlier price never appeared anywhere in qfex2's own log
        # output before this line existed (only in the websockets
        # library's own truncated wire-level debug dump, which cuts off
        # before the price field). This line is the only place
        # underlier_price is directly attributable to a specific mid
        # calculation.
        self.client.log.debug(
            "MID %s underlier_price=%s (weight=%s) bbo_mid=%s (weight=%s) "
            "bbo_bid=%s bbo_ask=%s -> mid=%s",
            self.symbol,
            underlier_price,
            self.cfg.mid_price_underlier_weight,
            bbo_mid,
            self.cfg.mid_price_bbo_weight,
            bbo.bid_px,
            bbo.ask_px,
            mid,
        )
        return mid

    async def _quote(self, bbo: BBO) -> None:
        assert bbo.bid_px is not None and bbo.ask_px is not None  # has_two_sided_book guarantee

        # With mid_price_underlier_weight == 0, underlier_price has zero
        # influence on _compute_mid (multiplied by zero) regardless of
        # whether it's ever arrived — waiting on it before quoting would
        # be delaying for a feed this instance isn't using at all.
        # Exact-zero only, same reasoning as _tick's circuit-breaker
        # skip — see that method's docstring.
        if self.cfg.mid_price_underlier_weight == 0:
            mid = self._compute_mid(bbo)
        elif not self.underlier_price_confirmed.is_set():
            if self.client.underlier_price_by_symbol.get(self.symbol) is not None:
                self.underlier_price_confirmed.set()
                self.client.log.info(
                    "underlier price for %s now confirmed available — "
                    "quoting will begin from the next tick",
                    self.symbol,
                )
            else:
                # Logged at DEBUG, not WARNING/INFO, since this is
                # expected for however many ticks it takes right after
                # connecting — not a fault. It would be noisy at a
                # higher level given this fires every tick until the
                # first underlier message arrives.
                self.client.log.debug(
                    "no underlier price for %s yet — not quoting this "
                    "tick (see underlier_price_confirmed gate)",
                    self.symbol,
                )
            return
        else:
            mid = self._compute_mid(bbo)

        desired_bid = mid * (Decimal("1") - self.cfg.bid_spread)
        desired_ask = mid * (Decimal("1") + self.cfg.ask_spread)
        # Round AWAY from mid (bid down, ask up) so the resting order is
        # never more aggressive than intended — see _quantize_to_tick's
        # docstring for the full reasoning.
        desired_bid = self._quantize_to_tick(desired_bid, self.symbol, round_up=False)
        desired_ask = self._quantize_to_tick(desired_ask, self.symbol, round_up=True)
        desired_bid, bid_alive = self._apply_price_band(desired_bid, Side.BUY)
        desired_ask, ask_alive = self._apply_price_band(desired_ask, Side.SELL)

        if bid_alive:
            await self._refresh_quote_if_stale(
                side=Side.BUY,
                desired_price=desired_bid,
                active_order_id_attr="bid_order_id",
                active_price_attr="bid_price",
            )
        elif self.bid_order_id is not None:
            # Price band moved to exclude this side entirely — pull the
            # resting order rather than leave it resting outside the band.
            await self._cancel_side(Side.BUY)

        if ask_alive:
            await self._refresh_quote_if_stale(
                side=Side.SELL,
                desired_price=desired_ask,
                active_order_id_attr="ask_order_id",
                active_price_attr="ask_price",
            )
        elif self.ask_order_id is not None:
            await self._cancel_side(Side.SELL)

    def _quantize_to_tick(
        self, price: Decimal, symbol: str, round_up: bool
    ) -> Decimal:
        """
        Rounds `price` to a valid multiple of the symbol's tick_size
        (from self.client.refdata_by_symbol — see fetch_refdata).
        Required because QFEX rejects orders whose price isn't an exact
        tick multiple.

        `round_up` picks the direction — not "round to nearest," since
        the safe direction depends on what the price is for:
        - Quoting: round_up=False for a bid, True for an ask (away from
          mid, so the resting order is never more aggressive than
          intended).
        - Exit triggers: round toward entry — for a long, round_up=True
          for stop-loss, False for take-profit; for a short, flipped.
          The rule: the exit should fire at least as readily as the
          unrounded math intended, never less.

        If refdata isn't available for `symbol`, returns `price`
        unrounded (logged at WARNING) rather than raising.
        """
        refdata = self.client.refdata_by_symbol.get(symbol)
        if refdata is None:
            self.client.log.warning(
                "no refdata for %s (call client.fetch_refdata(%r) at "
                "startup) — sending price %s unrounded; QFEX may reject "
                "it with InvalidTickSizePrecisionPrice",
                symbol,
                symbol,
                price,
            )
            return price

        tick = refdata.tick_size
        if tick <= 0:
            return price

        ticks = price / tick
        rounded_ticks = ticks.to_integral_value(
            rounding="ROUND_CEILING" if round_up else "ROUND_FLOOR"
        )
        return rounded_ticks * tick

    def _apply_price_band(self, price: Decimal, side: Side) -> tuple[Decimal, bool]:
        """
        Port of Hummingbot's apply_price_band: a BUY quote above
        price_ceiling, or a SELL quote below price_floor, is suppressed
        entirely rather than clamped — Hummingbot's version kills the
        order (sets its size to 0) rather than moving its price to the
        band edge, and this does the same (returns alive=False) rather
        than silently repricing to the boundary, since clamping would
        quietly change what price you're resting at without you asking
        for that.
        """
        if side == Side.BUY and self.cfg.price_ceiling is not None:
            if price > self.cfg.price_ceiling:
                return price, False
        if side == Side.SELL and self.cfg.price_floor is not None:
            if price < self.cfg.price_floor:
                return price, False
        return price, True

    async def _refresh_quote_if_stale(
        self,
        side: Side,
        desired_price: Decimal,
        active_order_id_attr: str,
        active_price_attr: str,
    ) -> None:
        active_order_id = getattr(self, active_order_id_attr)
        active_price = getattr(self, active_price_attr)

        if active_order_id is None:
            await self._place_quote(side, desired_price, active_order_id_attr, active_price_attr)
            return

        if self._quotes_are_stale(active_price, desired_price):
            status = await self._cancel_side(side)
            if status not in ("CANCELLED", "CANCELLED_STP"):
                # NO_SUCH_ORDER: the quote most likely just filled — do not
                # replace it in the same tick (2026-11-22, see the fill fence).
                # Cancel failed / timed out: the old order may still rest.
                return
            await self._place_quote(side, desired_price, active_order_id_attr, active_price_attr)
        # else: within tolerance — leave the resting order alone. This is
        # Hummingbot's order_refresh_tolerance_pct: avoids cancel/replace
        # churn (and exchange rate limits) for price moves too small to
        # matter.

    def _quotes_are_stale(self, active_price: Optional[Decimal], desired_price: Decimal) -> bool:
        if active_price is None or active_price == 0:
            return True
        deviation = abs(desired_price - active_price) / active_price
        return deviation > self.cfg.order_refresh_tolerance

    async def _place_quote(
        self,
        side: Side,
        price: Decimal,
        active_order_id_attr: str,
        active_price_attr: str,
    ) -> None:
        label = "BID" if side == Side.BUY else "ASK"
        if self._fill_fence_active():
            self.client.log.debug("%s not placed: fill fence active", label)
            return
        if self.client.get_position(self.symbol).position != 0:
            # a tick that started flat but the position_response has arrived since
            self.client.log.debug("%s not placed: position open", label)
            return
        self._quote_placements_in_flight += 1
        try:
            result = await self.client.send_gtc_alo(
                symbol=self.symbol,
                side=side,
                quantity=self.cfg.order_amount,
                price=price,
            )
        except asyncio.TimeoutError:
            self.client.log.error("%s placement timed out waiting for ACK/REJECT", label)
            return
        except QFEXTradeError as e:
            # QFEX rejected this via the top-level err envelope (e.g.
            # InvalidTickSizePrecisionPrice) rather than a normal
            # order_response — see QFEXTradeError's docstring in
            # base_client.py. Same recovery as a normal REJECTED
            # order_response below: log and leave active_order_id_attr
            # unset so the next tick retries at a fresh price, rather than
            # letting this exception propagate up through on_bbo and take
            # down the whole MDS receive loop (this happened live before
            # this except clause existed — see git history / chat log for
            # 2026-07-25).
            self.client.log.error(
                "%s rejected: %s (error_code=%s)",
                label,
                e,
                e.err.get("error_code"),
            )
            return
        finally:
            self._quote_placements_in_flight -= 1

        orsp = result["final_order_response"]
        status = orsp.get("status")
        if status == "ACK" and orsp.get("order_id") in self._filled_before_tracked:
            # Filled completely while this call was still waiting for the
            # ACK — nothing is resting, so don't track it (a later cancel
            # would only get NO_SUCH_ORDER). The fill fence is already
            # armed by _note_quote_fill.
            self._filled_before_tracked.discard(orsp.get("order_id"))
            self.client.log.info(
                "%s order_id=%s filled before its ACK was processed — not "
                "tracking it as resting",
                label,
                orsp.get("order_id"),
            )
        elif status == "ACK":
            setattr(self, active_order_id_attr, orsp.get("order_id"))
            setattr(self, active_price_attr, price)
            self.client.log.info(
                "%s ACK order_id=%s px=%s qty=%s",
                label,
                orsp.get("order_id"),
                orsp.get("price"),
                orsp.get("quantity"),
            )
        else:
            # Most commonly REJECTED (crossed the book between our BBO
            # snapshot and the order reaching the matching engine) — leave
            # active_order_id_attr as None so the NEXT tick tries again at
            # a fresh price, rather than retrying in a loop within this
            # tick.
            self.client.log.warning("%s not resting: status=%s resp=%s", label, status, orsp)

    async def _cancel_side(self, side: Side) -> Optional[str]:
        order_id_attr = "bid_order_id" if side == Side.BUY else "ask_order_id"
        price_attr = "bid_price" if side == Side.BUY else "ask_price"
        label = "BID" if side == Side.BUY else "ASK"
        return await self._cancel_alo(label, order_id_attr, price_attr)

    async def _cancel_alo(self, label: str, order_id_attr: str, price_attr: str) -> Optional[str]:
        """Cancels the tracked ALO order named by `order_id_attr` (a quote, or
        the maker take-profit). Returns the gone status and clears the
        tracking once the order is confirmed gone; otherwise the tracking is
        kept and the answer's status (REJECTED, ...) or None is returned."""
        order_id = getattr(self, order_id_attr)
        if order_id is None:
            return "CANCELLED"
        if self._quote_cancel_failures.get(order_id, 0) >= self.client.cfg.max_stop_cancel_failures:
            return None   # retries used up; stays tracked (logged once at CRITICAL)
        if order_id in self._alo_cancels_in_flight:
            return None   # this id's cancel already runs (tick or order work); it resolves on its own
        self._alo_cancels_in_flight.add(order_id)
        try:
            return await self._cancel_alo_once(label, order_id, order_id_attr, price_attr)
        finally:
            self._alo_cancels_in_flight.discard(order_id)

    async def _cancel_alo_once(self, label: str, order_id: str, order_id_attr: str,
                               price_attr: str) -> Optional[str]:
        try:
            result = await self.client.cancel_order(order_id, self.symbol)
            status = result["final_order_response"].get("status")
            if status not in _CANCEL_GONE_STATUSES:
                # REJECTED (or anything else that isn't a cancel or "no
                # such order") says the cancel didn't happen, not that the
                # order is gone — it may still be resting. Keep tracking
                # it, same as the timeout case below, so the next tick
                # tries again instead of quoting next to it.
                self.client.log.warning(
                    "%s cancel_order for order_id=%s answered status=%s — "
                    "keeping it tracked, will retry",
                    label,
                    order_id,
                    status,
                )
                self._note_quote_cancel_failure(label, order_id)
                return status
            self.client.log.info(
                "%s cancelled: order_id=%s status=%s",
                label,
                order_id,
                status,
            )
        except asyncio.TimeoutError:
            self.client.log.error(
                "%s cancel_order timed out for order_id=%s — it may still "
                "be resting; NOT clearing local order_id so a future "
                "cancel attempt is retried rather than silently orphaning "
                "the order",
                label,
                order_id,
            )
            self._note_quote_cancel_failure(label, order_id)
            return None
        except QFEXTradeError as e:
            # Already-safe before this except existed too (the bare
            # `except Exception` below would have caught it), but this
            # gives a clean one-line log instead of a full traceback dump
            # for what's typically just "order already gone" (e.g.
            # NO_SUCH_ORDER) rather than a genuine bug. NOT clearing
            # order_id_attr, same reasoning as the timeout case above —
            # if the rejection means the order is already gone, a future
            # cancel attempt against a nonexistent order_id is harmless;
            # if it means something else, keeping local state pointing at
            # it is safer than silently forgetting about it.
            self.client.log.error(
                "%s cancel_order rejected for order_id=%s: %s (error_code=%s)",
                label,
                order_id,
                e,
                e.err.get("error_code"),
            )
            if not cancel_outcome_is_gone(error=e):
                self._note_quote_cancel_failure(label, order_id)
                return None
            status = e.err.get("error_code")
        except Exception:
            self.client.log.exception(
                "%s cancel_order failed for order_id=%s", label, order_id
            )
            self._note_quote_cancel_failure(label, order_id)
            return None
        self._quote_cancel_failures.pop(order_id, None)
        setattr(self, order_id_attr, None)
        setattr(self, price_attr, None)
        return status

    def _note_quote_cancel_failure(self, label: str, order_id: str) -> None:
        """Counts a cancel of a resting quote that did not confirm it gone.
        The quote stays tracked (so no second one is placed); after
        cfg.max_stop_cancel_failures attempts it is no longer retried."""
        count = self._quote_cancel_failures.get(order_id, 0) + 1
        # bounded — only the quotes still tracked keep a count (at most two)
        self._quote_cancel_failures = {
            oid: n for oid, n in self._quote_cancel_failures.items()
            if oid in (self.bid_order_id, self.ask_order_id, self.tp_alo_order_id)
        }
        self._quote_cancel_failures[order_id] = count
        if count >= self.client.cfg.max_stop_cancel_failures:
            self.client.log.critical(
                "%s order_id=%s: %d cancel attempts without a confirmed "
                "cancel — not retrying further; it stays tracked, so no new "
                "%s is placed. VERIFY MANUALLY on QFEX and restart.",
                label, order_id, count, label,
            )
            if label == "TAKE_PROFIT_ALO" and count == self.client.cfg.max_stop_cancel_failures:
                asyncio.create_task(self._reconcile_tp_alo(order_id))

    async def _reconcile_tp_alo(self, order_id: str) -> None:
        """The exit ALO's cancel got no final answer in all its attempts —
        get_user_orders decides: not listed = gone (tracking cleared, the exit
        goes on), listed = it rests (the cancel is tried again). No usable
        answer changes nothing; unknown is never gone."""
        try:
            orders = await self.client.get_user_orders()
        except Exception as e:
            self.client.log.warning("TAKE_PROFIT_ALO order_id=%s: get_user_orders gave no answer (%s) — "
                                    "it stays tracked", order_id, type(e).__name__)
            return
        if orders is None or self.tp_alo_order_id != order_id:
            return
        if any(o.get("order_id") == order_id for o in orders):
            self.client.log.warning("TAKE_PROFIT_ALO order_id=%s still rests (get_user_orders) — "
                                    "cancelling it again", order_id)
            self._quote_cancel_failures.pop(order_id, None)
            return
        self.client.log.warning("TAKE_PROFIT_ALO order_id=%s is not among the open orders (get_user_orders) "
                                "— it is gone, clearing local tracking", order_id)
        self._quote_cancel_failures.pop(order_id, None)
        self.tp_alo_order_id, self.tp_alo_price = None, None

    async def _cancel_quotes_if_any(self) -> None:
        await self._await_bg_quote_cancel()
        await self._cancel_quotes_now()

    async def _cancel_quotes_now(self) -> None:
        # Both sides concurrently (changed 2026-10-14; was one after the
        # other, doubling the wait when QFEX is slow).
        sides = [s for s, oid in ((Side.BUY, self.bid_order_id), (Side.SELL, self.ask_order_id)) if oid is not None]
        if sides:
            await asyncio.gather(*(self._cancel_side(s) for s in sides))

    # ---------- Position-managing mode ----------

    async def _manage_position(
        self, bbo: BBO, position_qty: Decimal, average_price: Decimal
    ) -> None:
        """
        position_qty is signed: positive = long, negative = short (per
        PositionState.position in models.py / positions channel docs).
        average_price is QFEX's own entry price for the current position
        (docs.qfex.com/websocket/channels/trade/positions).

        Both are passed straight through to _maybe_renew_stop_orders,
        which compares them against self._stop_orders_qty/
        _stop_orders_avg_price (what the CURRENTLY resting stop orders
        were placed for) to decide whether a partial fill has made them
        stale, in which case they're cancelled and replaced immediately.
        See that method's docstring.

        Checks the BBO-triggered fast-close FIRST, before the normal
        place/renew logic — see _maybe_bbo_triggered_close. If that
        successfully closes the position this tick, the normal stop-
        order place/renew logic below is skipped entirely for this tick:
        there is no longer a position to manage, and _tick will notice
        that (position_qty == 0) on its own next call and route through
        the flat branch instead.
        """
        is_long = position_qty > 0
        exit_side = Side.SELL if is_long else Side.BUY
        exit_qty = abs(position_qty)

        # is the take-profit a maker order for THIS position state? Not
        # if the option is off, and not if QFEX refused the exit ALO for
        # exactly this state (case A) — then it is the native TAKE_PROFIT
        # plus BBO close, as before. A changed position starts fresh.
        state = (exit_side, exit_qty, average_price)
        if self._tp_maker_failed_for != state:
            self._tp_maker_failed_for = None
        maker_tp = self.cfg.take_profit_maker and self._tp_maker_failed_for is None

        stop_loss_trigger, take_profit_trigger = self._exit_triggers(is_long, average_price)

        join_px = self._exit_join(bbo, maker_tp, exit_side, average_price, take_profit_trigger)
        closed = await self._maybe_bbo_triggered_close(
            bbo, is_long, exit_side, exit_qty, stop_loss_trigger, take_profit_trigger,
            take_profit_by_alo=join_px is not None,
        )
        if closed or self.exit_code is not None:
            return   # after the halt only the bot's stop-loss, no order work, no cancel
        # placing, cancelling and renewing the exits waits for answers of
        # the exchange — its own task, so the next BBO is checked at once
        self._start_work(self._maintain_exits, position_qty, exit_side, exit_qty, stop_loss_trigger,
                         take_profit_trigger, average_price, maker_tp, join_px)

    def _exit_triggers(self, is_long: bool, average_price: Decimal) -> Tuple[Decimal, Decimal]:
        """(stop_loss_trigger, take_profit_trigger) of a position. Round toward
        entry for both triggers — see _quantize_to_tick's docstring for the full
        reasoning (both exits should fire no later / no less readily than the
        unrounded math intended)."""
        if is_long:
            stop_loss_trigger = average_price * (Decimal("1") - self.cfg.stop_loss_spread)
            take_profit_trigger = average_price * (Decimal("1") + self.cfg.take_profit_spread)
            return (self._quantize_to_tick(stop_loss_trigger, self.symbol, round_up=True),
                    self._quantize_to_tick(take_profit_trigger, self.symbol, round_up=False))
        stop_loss_trigger = average_price * (Decimal("1") + self.cfg.stop_loss_spread)
        take_profit_trigger = average_price * (Decimal("1") - self.cfg.take_profit_spread)
        return (self._quantize_to_tick(stop_loss_trigger, self.symbol, round_up=False),
                self._quantize_to_tick(take_profit_trigger, self.symbol, round_up=True))

    async def _maintain_exits(
        self, position_qty: Decimal, exit_side: Side, exit_qty: Decimal, stop_loss_trigger: Decimal,
        take_profit_trigger: Decimal, average_price: Decimal, maker_tp: bool, join_px: Optional[Decimal],
    ) -> None:
        """The order work of _manage_position (its own task, see _start_work):
        the excess trim, then native stops and the exit ALO."""
        await self._trim_excess_position(position_qty)
        stale_legs = self._stale_stop_legs(exit_qty, average_price, exit_side)
        if maker_tp and self.take_profit_order_id is not None and "TAKE_PROFIT" not in stale_legs:
            stale_legs.append("TAKE_PROFIT")   # a native take-profit next to the maker one goes
        if stale_legs:
            # Added 2026-10-27: a resting leg sized/priced for an earlier state of the
            # position (typically the first piece of a partial fill) is renewed even
            # while the other leg is missing — before, only the missing leg was placed.
            self.client.log.info(
                "renewing stop orders for %s immediately: %s sized/priced for an "
                "earlier position (now qty=%s avg_price=%s; placed for %s)",
                self.symbol,
                "+".join(stale_legs),
                exit_qty,
                average_price,
                {k: v for k, v in self._stop_leg_placed_for.items()},
            )
            await self._cancel_stop_orders_if_any()
            await self._place_stop_orders(
                exit_side, exit_qty, stop_loss_trigger, take_profit_trigger, average_price,
                native_take_profit=not maker_tp,
            )
        elif self.stop_loss_order_id is None or (not maker_tp and self.take_profit_order_id is None):
            await self._place_stop_orders(
                exit_side, exit_qty, stop_loss_trigger, take_profit_trigger, average_price,
                native_take_profit=not maker_tp,
            )
        else:
            await self._maybe_renew_stop_orders(
                exit_side, exit_qty, stop_loss_trigger, take_profit_trigger, average_price,
                native_take_profit=not maker_tp,
            )
        if self.cfg.take_profit_maker:
            await self._manage_tp_alo(
                maker_tp, exit_side, exit_qty,
                take_profit_trigger if join_px is None else join_px, average_price,
                follow=join_px is not None,
            )

    # ---------- Maker take-profit ----------

    @staticmethod
    def _exit_join_price(bbo: BBO, exit_side: Side, average_price: Decimal) -> Optional[Decimal]:
        """The best price of the own exit side (SELL: best ask, BUY: best
        bid) if it is a usable number on the profit side of the entry, else
        None. A missing or unreadable price is never a join price."""
        px = bbo.ask_px if exit_side == Side.SELL else bbo.bid_px
        if not isinstance(px, Decimal) or not px.is_finite() or px <= 0:
            return None
        in_profit = px > average_price if exit_side == Side.SELL else px < average_price
        return px if in_profit else None

    def _exit_join(
        self, bbo: BBO, maker_tp: bool, exit_side: Side, average_price: Decimal, take_profit_trigger: Decimal
    ) -> Optional[Decimal]:
        """
        The price at which the exit ALO should rest INSTEAD of the
        take-profit price, or None for the way before (take-profit ALO at
        its price, or the BBO MARKET close when that price is crossed and
        no exit ALO rests).

        Joining starts when the BBO has crossed the take-profit price and no
        exit ALO rests or awaits its answer (maker-exit case A: the move was
        faster than the placement). From then on, for this position
        (side and entry price — a partial fill keeps it), the exit follows
        the best price of the own side for as long as that price is on the
        profit side of the entry; once it is not, joining ends and the next
        tick decides anew. Off with cfg.exit_join_best False, with
        take_profit_maker False, and for a position state whose exit ALO
        QFEX refused (maker_tp False).
        """
        if not (self.cfg.exit_join_best and maker_tp):
            self._tp_join_for = None
            return None
        key = (exit_side, average_price)
        if self._tp_join_for != key:
            crossed = (bbo.bid_px >= take_profit_trigger if exit_side == Side.SELL
                       else bbo.ask_px <= take_profit_trigger)
            if not crossed or self.tp_alo_order_id is not None or self._tp_alo_outstanding():
                self._tp_join_for = None
                return None
            self._tp_join_for = key
        px = self._exit_join_price(bbo, exit_side, average_price)
        if px is None:
            self._tp_join_for = None
        return px

    def _tp_alo_outstanding(self) -> bool:
        """True while the latest exit-ALO placement has no answer yet (timed
        out or aborted locally, QFEX may still accept it)."""
        attempt = self._tp_alo_attempt
        return attempt is not None and (self.client.is_order_outstanding(attempt[0])
                                        or self._tp_alo_id_missing == attempt[0])

    TP_ALO_LOOKUP_S = 2.0

    async def _find_tp_alo_by_coid(self) -> None:
        """Looks the id-less exit ALO up in get_user_orders by its
        client_order_id (at most every TP_ALO_LOOKUP_S): listed = taken over
        with its order_id (then handled like any exit ALO, cancelled when
        flat); not listed in a complete answer = not open, forgotten. No usable
        answer changes nothing."""
        coid = self._tp_alo_id_missing
        if coid is None or time.monotonic() - self._tp_alo_lookup_at < self.TP_ALO_LOOKUP_S:
            return
        self._tp_alo_lookup_at = time.monotonic()
        try:
            orders = await self.client.get_user_orders()
        except Exception as e:
            self.client.log.warning("TAKE_PROFIT_ALO client_order_id=%s: get_user_orders gave no answer (%s)",
                                    coid, type(e).__name__)
            return
        if orders is None or self._tp_alo_id_missing != coid:
            return
        hit = [o for o in orders if o.get("client_order_id") == coid]
        if hit:
            self.adopt_late_alo_ack({"symbol": self.symbol, "client_order_id": coid, "order_id": hit[0]["order_id"]})
            return
        self.client.log.warning("TAKE_PROFIT_ALO client_order_id=%s is not among the open orders "
                                "(get_user_orders) — forgetting it", coid)
        self._tp_alo_id_missing = None

    async def _cancel_tp_alo_if_any(self) -> bool:
        """Cancels the resting exit ALO. True once none is tracked (confirmed
        gone); False while it may still rest."""
        if self.tp_alo_order_id is None:
            return True
        running = self._tp_alo_cancel_task
        if running is not None and not running.done():
            try:
                await asyncio.shield(running)   # one cancel at a time
            except Exception:
                pass
        else:
            await self._cancel_alo("TAKE_PROFIT_ALO", "tp_alo_order_id", "tp_alo_price")
        return self.tp_alo_order_id is None

    def _cancel_tp_alo_in_background(self) -> None:
        """Starts the cancel of the resting exit ALO without waiting for
        it — used where a MARKET close must not be held up. Its outcome is
        handled as always: the ALO stays tracked until it is confirmed
        gone, and the flat branch keeps cancelling before any new quote."""
        if self.tp_alo_order_id is None:
            return
        if self._tp_alo_cancel_task is not None and not self._tp_alo_cancel_task.done():
            return
        self._tp_alo_cancel_task = asyncio.create_task(
            self._cancel_alo("TAKE_PROFIT_ALO", "tp_alo_order_id", "tp_alo_price"))

    async def _manage_tp_alo(
        self, maker_tp: bool, exit_side: Side, exit_qty: Decimal, price: Decimal, average_price: Decimal,
        follow: bool = False,
    ) -> None:
        """
        Keeps one resting reduce_only ALO order on the exit side at the
        take-profit price, for the whole position. Runs every tick a position
        is open (after the stop-loss logic), never while flat.

        A  QFEX refuses the ALO (it would cross the book, or any other
           answer that is not an ACK with an order_id): remembered for this
           position state, which then uses the native TAKE_PROFIT and the
           BBO MARKET close as before — no retry every tick. A take-profit
           price the BBO has already reached never gets here: the BBO close
           in _maybe_bbo_triggered_close runs first and closes at market.
        B  The stop-loss closes the position while the ALO rests: _tick's
           flat branch cancels it and waits for the confirmation before any
           new quote (and reduce_only keeps it from opening a position).
        C  It fills completely: _note_tp_alo_fill forgets it and waits for
           the position update; the flat branch then cancels the stop-loss.
           An ALO fill is a maker fill (not in the taker ledger) and it is
           not one of the quotes, so the fill fence treats it as an exit.
        D  It fills partially: the position shrinks, the stop-loss is
           renewed for the rest by the usual stale-leg logic, the ALO stays
           (its remaining quantity equals the position).
        E  No answer to the placement: not sent again while that answer is
           open (is_order_outstanding); a late ACK is taken over
           (adopt_late_alo_ack) or cancelled by the client.
        F  Shutdown and reconnect: handled like the quotes
           (resting_alo_orders, _reverify_resting_after_reconnect).

        With `follow`, `price` is the best price of the own side
        (_exit_join) instead of the take-profit price. The resting ALO is
        then re-placed when it is further than cfg.order_refresh_tolerance
        from `price` (as the quotes are), and a rejected placement is tried
        once more one tick further away from the book before case A applies.
        Without `follow` the ALO must rest exactly at `price`, so an ALO left
        from following is replaced by one at the take-profit price. Either
        way: cancel first, place only after the cancel is confirmed.
        """
        if self._tp_alo_id_missing is not None:
            await self._find_tp_alo_by_coid()
            return
        if not maker_tp:
            self._cancel_tp_alo_in_background()   # never awaited in the tick
            return
        if self.tp_alo_order_id is not None:
            price_ok = (not self._quotes_are_stale(self.tp_alo_price, price) if follow
                        else self.tp_alo_price == price)
            if (self._tp_alo_for == (exit_side, average_price) and self._tp_alo_remaining == exit_qty
                    and price_ok):
                return
            self.client.log.info(
                "renewing TAKE_PROFIT_ALO for %s: placed for %s at %s with %s open, position is now "
                "%s qty=%s avg_price=%s, exit price %s%s",
                self.symbol, self._tp_alo_for, self.tp_alo_price, self._tp_alo_remaining,
                exit_side, exit_qty, average_price, price, " (best own-side price)" if follow else "",
            )
            # cancelled as its own task, never awaited in the tick; a new one is
            # placed on a later tick, once this one is confirmed gone
            self._cancel_tp_alo_in_background()
            return
        retry_price = None
        if follow:
            refdata = self.client.refdata_by_symbol.get(self.symbol)
            tick = getattr(refdata, "tick_size", None)
            if isinstance(tick, Decimal) and tick.is_finite() and tick > 0:   # unknown tick: no retry, no guess
                retry_price = price + tick if exit_side == Side.SELL else price - tick
        await self._place_tp_alo(exit_side, exit_qty, price, average_price, retry_price)

    async def _place_tp_alo(
        self, exit_side: Side, exit_qty: Decimal, price: Decimal, average_price: Decimal,
        retry_price: Optional[Decimal] = None,
    ) -> None:
        """Places the exit ALO at `price`. `retry_price`: where to place
        it ONCE more if QFEX refuses this one (not for an answer that may
        mean it rests: no answer, or an ACK without order_id)."""
        if self._tp_alo_outstanding():
            self.client.log.debug(
                "TAKE_PROFIT_ALO placement skipped this tick — the previous attempt has no answer yet")
            return
        if self.tp_alo_order_id is not None:
            return   # a late ACK was taken over since the tick decided to place
        state = (exit_side, exit_qty, average_price)
        coid = secrets.token_hex(16)
        self._tp_alo_attempt = (coid, exit_side, exit_qty, price, average_price)
        self._tp_alo_pending_coid, self._tp_alo_pending_rem, self._tp_alo_filled_pending = coid, None, False
        refused = None   # why QFEX refused this placement, if it did
        result = None
        try:
            result = await self.client.send_gtc_alo(
                symbol=self.symbol, side=exit_side, quantity=exit_qty, price=price,
                client_order_id=coid, reduce_only=True,
            )
        except asyncio.TimeoutError:
            self.client.log.error(
                "TAKE_PROFIT_ALO placement timed out waiting for ACK/REJECT (client_order_id=%s) "
                "— not sent again until QFEX answers this attempt or the outstanding-order "
                "backstop elapses", coid,
            )
            return
        except QFEXTradeError as e:
            refused = "rejected: %s (error_code=%s)" % (e, e.err.get("error_code"))
        finally:
            if self._tp_alo_pending_coid == coid:
                self._tp_alo_pending_coid = None
            filled_meanwhile, self._tp_alo_filled_pending = self._tp_alo_filled_pending, False
            pending_rem, self._tp_alo_pending_rem = self._tp_alo_pending_rem, None
        if filled_meanwhile:
            self.client.log.info("TAKE_PROFIT_ALO filled completely before its ACK was handled — not resting")
            return

        orsp = result["final_order_response"] if result is not None else {}
        status, order_id = orsp.get("status"), orsp.get("order_id")
        if refused is None and status != "ACK":
            # Most commonly REJECTED because it would cross the book (case A).
            refused = "status=%s resp=%s" % (status, _redact_for_log(orsp))
        if refused is not None and retry_price is not None:
            self.client.log.warning(
                "TAKE_PROFIT_ALO at %s not resting (%s) — placing it once more at %s, one tick "
                "further from the book", price, refused, retry_price,
            )
            await self._place_tp_alo(exit_side, exit_qty, retry_price, average_price)
            return
        if refused is not None:
            self._tp_maker_failed_for = state
            self.client.log.warning(
                "TAKE_PROFIT_ALO not resting (%s) — the take-profit of this position falls back "
                "to the native TAKE_PROFIT and the BBO close", refused,
            )
            return
        if isinstance(order_id, str) and order_id:
            if self.tp_alo_order_id not in (None, order_id):
                self.client.log.warning(
                    "TAKE_PROFIT_ALO order_id=%s ACKed while %s already rests — cancelling it",
                    order_id, self.tp_alo_order_id,
                )
                self.client._schedule_orphan_cancel(order_id, self.symbol, coid)
                return
            self.tp_alo_order_id, self.tp_alo_price = order_id, price
            self._tp_alo_for = (exit_side, average_price)
            self._tp_alo_remaining = exit_qty if pending_rem is None else pending_rem
            self.client.log.info(
                "TAKE_PROFIT_ALO ACK order_id=%s side=%s px=%s qty=%s", order_id, exit_side.value, price, exit_qty)
        else:
            # an ACK without an order_id may rest: it stays managed by its
            # client_order_id (no second exit ALO, no native take-profit next to
            # it) until a later ACK or get_user_orders gives its order_id
            self._tp_alo_id_missing = coid
            self.client.log.warning(
                "TAKE_PROFIT_ALO ACKed without an order_id: status=%s resp=%s — managed by its "
                "client_order_id until its order_id is known", status, _redact_for_log(orsp),
            )

    def _note_tp_alo_fill(self, fill: Dict[str, Any]) -> None:
        """Maker-exit cases C/D (see _manage_tp_alo): a fill of the exit ALO. Forgets it once it is filled
        completely, else records what is still open, and holds position
        management until the exchange reports the new position (exit guard),
        so nothing is re-placed for the size the fill has already closed."""
        try:
            oid, coid = fill.get("order_id"), fill.get("client_order_id")
            pending = bool(coid) and coid == self._tp_alo_pending_coid   # fill before the ACK returned
            if not pending and (oid is None or oid != self.tp_alo_order_id):
                return
            rem = _finite_decimal(fill["order_response"].get("quantity_remaining"))
            done = rem is not None and rem <= 0          # unknown remaining is never "done"
            if done:
                self._exit_filled_until = time.monotonic() + self.EXIT_GUARD_S
            self._exit_alo_fill = (time.monotonic(), "exit ALO %s filled %s at %s" % (
                oid, fill.get("filled_qty_delta"), fill["order_response"].get("price")))
            if pending:
                self._tp_alo_filled_pending = self._tp_alo_filled_pending or done
                self._tp_alo_pending_rem = rem if rem is not None else self._tp_alo_pending_rem
            elif done:
                self._quote_cancel_failures.pop(oid, None)
                self.tp_alo_order_id, self.tp_alo_price = None, None
            elif rem is not None:
                self._tp_alo_remaining = rem
            pos = self.client.get_position(self.symbol).position
            if pos != 0:
                self._arm_exit_guard(pos)
            self.client.log.info(
                "TAKE_PROFIT_ALO %s filled %s, remaining %s (maker exit) — waiting for the position update",
                oid, fill.get("filled_qty_delta"), "unknown" if rem is None else rem)
        except Exception:
            self.client.log.exception("TAKE_PROFIT_ALO fill bookkeeping failed")

    # ---------- Stop-loss / take-profit triggers ----------

    async def _maybe_bbo_triggered_close(
        self,
        bbo: BBO,
        is_long: bool,
        exit_side: Side,
        exit_qty: Decimal,
        stop_loss_trigger: Decimal,
        take_profit_trigger: Decimal,
        take_profit_by_alo: bool = False,
    ) -> bool:
        """
        With `take_profit_by_alo` a crossed take-profit is not closed
        here — _manage_tp_alo exits it with an ALO at the best own-side
        price (_exit_join).

        The MARKET close never waits for a cancel. The cancel of a
        resting exit ALO is started in the background right before the
        MARKET order is sent; whether that cancel is answered, refused or
        lost has no influence on the close. Both orders are reduce_only; if
        both fill anyway, _close_counter_position closes the result.

        Confirmed live (2026-08-02, CL-USD): BBO can cross a stop-loss/
        take-profit trigger price before mark_price does, since QFEX's
        native STOP_LOSS/TAKE_PROFIT orders trigger off mark_price, not
        the live book — the same mark_price/BBO lag pattern behind
        several of this session's circuit-breaker trips can just as
        easily leave a real stop level crossed on the live book while
        the native order sits un-triggered, waiting for a slower feed to
        catch up. This checks BBO directly, every tick a position is
        open, and fires an immediate reduce_only MARKET close the moment
        it's crossed — not waiting on mark_price at all.

        Always checks the side that would actually be transacted at
        (matching how a real exit would fill): long positions check bid
        (what you'd sell into); short positions check ask (what you'd
        buy into) — bid and ask can move somewhat independently, so
        checking the wrong side could trigger on a price you wouldn't
        actually get, or miss a real cross on the side that matters.

        take_profit_hit fires the instant it's crossed, same as
        originally built. stop_loss_hit is gated by a confirmation
        streak (self.cfg.bbo_stop_loss_confirm_streak, default 1 = fires
        on the first crossing tick, unchanged from original behavior) —
        raised at the user's request (2026-08-02) after several BBO-
        triggered stop-losses fired on what looked, from the log, like a
        single-tick jump
        straight through the trigger with no visible
        run-up; whether those specific moves would have reversed is
        NOT verifiable after the fact (the position was already closed,
        so there's no continued BBO series to check against) — this
        streak exists to let that question actually be answered going
        forward, by giving a real, measurable knob rather than more
        after-the-fact log reading. Asymmetric because a slow take-
        profit only costs some unrealized gain (bounded, gradual), while
        a slow stop-loss means staying in a position actively moving
        against you for longer.

        On a successful fill: cancels both native STOP_LOSS/TAKE_PROFIT
        orders (best-effort — a cancel failure here is logged but does
        NOT block returning True, since the position is already closed;
        an uncancelled stop order pointed at a now-flat position is a
        secondary concern, and _cancel_stop_orders_if_any's own bounded
        retry — see that method — still applies to it going forward from
        the strategy's regular flat-branch handling). Returns True so
        _manage_position skips the normal place/renew logic this tick —
        there's no longer a position for it to manage.

        On no trigger, a rejection, a timeout, or an exception: makes NO
        change to the native STOP_LOSS/TAKE_PROFIT orders and returns
        False — _manage_position proceeds to its normal place/renew
        logic exactly as if this check didn't exist. This is
        deliberately fire-first-cancel-after-confirmed-fill, not
        cancel-first: the whole point is reacting faster than the native
        trigger, and cancelling first would only add latency for no
        benefit, since a failed/rejected close leaves the native orders
        exactly as protective as they already were.
        """
        # on a one-sided book only the closing side counts; without it, nothing
        check_price = bbo.bid_px if is_long else bbo.ask_px
        if check_price is None:
            return False
        one_sided = not self.has_two_sided_book(bbo)
        if is_long:
            stop_loss_hit = check_price <= stop_loss_trigger
            take_profit_hit = check_price >= take_profit_trigger and not one_sided
        else:
            stop_loss_hit = check_price >= stop_loss_trigger
            take_profit_hit = check_price <= take_profit_trigger and not one_sided

        # while the maker take-profit rests (or its placement has no
        # answer yet) it does the take-profit exit — no MARKET close for it.
        # Without one (option off, refused for this position, or not placed
        # yet because the price is already there) the BBO close stays.
        # a resting exit ALO does the take-profit exit only if it rests
        # AT the take-profit price; one left from following the best price,
        # once following has ended, does not hold the MARKET close up.
        if take_profit_hit and (
            take_profit_by_alo or self._tp_alo_outstanding()
            or (self.tp_alo_order_id is not None and self.tp_alo_price == take_profit_trigger)
        ):
            take_profit_hit = False

        # Confirmation streak — stop-loss only, take_profit_hit above is
        # untouched and stays instant. See self.cfg.bbo_stop_loss_confirm_
        # streak's comment for why this is asymmetric. Reset the streak
        # (not just its count, but which trigger_price it's counting
        # against) whenever stop_loss_trigger itself changes — a new
        # position, or a renewal after a partial fill changes
        # average_price, must start a fresh count rather than inherit
        # ticks accumulated against a now-irrelevant price.
        if self._stop_loss_confirm_streak_trigger != stop_loss_trigger:
            self._stop_loss_confirm_streak = 0
            self._stop_loss_confirm_streak_trigger = stop_loss_trigger
        if stop_loss_hit:
            self._stop_loss_confirm_streak += 1
        else:
            self._stop_loss_confirm_streak = 0
        # Changed 2026-10-14: the confirmation streak exists to ride out a
        # one-tick wick while the exchange-side STOP_LOSS backstops the
        # position. If no exchange stop is resting (not placed yet, rejected
        # as INVALID_PRICE, or suppressed because mark is already past it),
        # waiting is pure risk — fire on the first crossing tick.
        stop_loss_confirmed = (
            self._stop_loss_confirm_streak >= self.cfg.bbo_stop_loss_confirm_streak
            or self.stop_loss_order_id is None
        )

        if not ((stop_loss_hit and stop_loss_confirmed) or take_profit_hit):
            return False

        label = "STOP_LOSS" if (stop_loss_hit and stop_loss_confirmed) else "TAKE_PROFIT"
        trigger_price = stop_loss_trigger if label == "STOP_LOSS" else take_profit_trigger

        # Added 2026-10-19: don't send while the trade connection is down —
        # the order would only sit in the outbound queue and go out late.
        is_connected = getattr(self.client, "is_trade_connected", None)
        if is_connected is not None and not is_connected():
            self._log_bbo_close_skip(
                "BBO-triggered %s close for %s skipped: trade connection is "
                "down — will re-check after it reconnects (native stops, if "
                "still resting, keep protecting the position)",
                label, self.symbol,
            )
            return False

        # Added 2026-10-19: broken-book guard (see cfg.bbo_close_max_spread).
        # a one-sided book counts as broken — the same guard applies there
        if label == "STOP_LOSS" and (one_sided or self._book_looks_broken(bbo)):
            # only a mark younger than STOP_LOSS_MARK_MAX_AGE_S
            mark = self.client.fresh_mark_price(self.symbol, self.STOP_LOSS_MARK_MAX_AGE_S)
            mark_hit = mark is not None and (
                mark <= stop_loss_trigger if is_long else mark >= stop_loss_trigger
            )
            if not mark_hit:
                self._log_bbo_close_skip(
                    "BBO-triggered STOP_LOSS close for %s skipped: book looks "
                    "broken (bid=%s ask=%s, one-sided or spread > %s) and no "
                    "fresh mark_price (%s) has reached trigger=%s — not "
                    "market-closing into it; the mark-triggered native "
                    "STOP_LOSS stays in charge",
                    self.symbol, bbo.bid_px, bbo.ask_px,
                    self.cfg.bbo_close_max_spread, mark, stop_loss_trigger,
                )
                return False
        # the exit ALO is cancelled in parallel — the close does not wait.
        self._cancel_tp_alo_in_background()
        sent_at = time.monotonic()

        self.client.log.warning(
            "BBO-triggered %s close for %s: %s side price=%s crossed "
            "trigger=%s — sending immediate reduce_only MARKET close "
            "ahead of the native mark_price-triggered order",
            label,
            self.symbol,
            "bid" if is_long else "ask",
            check_price,
            trigger_price,
        )

        try:
            result = await self.client.send_market(
                symbol=self.symbol,
                side=exit_side,
                quantity=exit_qty,
                reduce_only=True,
            )
            orsp = result["final_order_response"]
        except asyncio.TimeoutError:
            self.client.log.error(
                "BBO-triggered %s close for %s timed out waiting for "
                "ACK/REJECT — leaving native STOP_LOSS/TAKE_PROFIT in "
                "place; will retry the BBO check again next tick if "
                "still crossed",
                label,
                self.symbol,
            )
            return False
        except QFEXTradeError as e:
            self.client.log.error(
                "BBO-triggered %s close for %s rejected: %s "
                "(error_code=%s) — leaving native STOP_LOSS/TAKE_PROFIT "
                "in place",
                label,
                self.symbol,
                e,
                e.err.get("error_code"),
            )
            return False

        closing_pos = exit_qty if is_long else -exit_qty
        if orsp.get("status") == "INVALID_QUANTITY":
            # reduce_only refused: the position is already flat on QFEX's
            # side (typically the native stop fired in the same instant).
            # Wait for the position update instead of re-placing stops.
            self.client.log.warning(
                "BBO-triggered %s close for %s rejected INVALID_QUANTITY — "
                "position already closed on the exchange (native stop "
                "probably fired first); waiting for the position update",
                label,
                self.symbol,
            )
            self._arm_exit_guard(closing_pos)
            return True   # the exit ALO's cancel is already running

        if orsp.get("status") != "FILLED":
            self.client.log.warning(
                "BBO-triggered %s close for %s not filled: status=%s "
                "resp=%s — leaving native STOP_LOSS/TAKE_PROFIT in place",
                label,
                self.symbol,
                orsp.get("status"),
                orsp,
            )
            return False

        self.client.log.warning(
            "BBO-triggered %s close for %s FILLED at %s — cancelling "
            "native STOP_LOSS/TAKE_PROFIT",
            label,
            self.symbol,
            orsp.get("price"),
        )
        self._arm_exit_guard(closing_pos)
        self._exit_filled_until = time.monotonic() + self.EXIT_GUARD_S
        self._exit_market_fill = (sent_at, 1 if is_long else -1, "%s MARKET %s %s filled at %s" % (
            label, getattr(exit_side, "value", exit_side), exit_qty, orsp.get("price")))
        # the cancel of the native stops runs as order work, never awaited
        # here; if other work runs, it runs right after that work
        if not self._start_work(self._cancel_stop_orders_if_any):
            self._stops_cancel_due = True
        return True

    def _stale_stop_legs(
        self, exit_qty: Decimal, average_price: Decimal, exit_side: Optional[Side] = None
    ) -> list:
        """Labels of RESTING stop legs that were placed for a different qty or
        average_price than the position has now, or (when `exit_side` is
        given) with a different exit side — see _stop_leg_side. A resting leg
        with no qty/price record (should not happen) is treated as stale so it
        gets re-placed. Added 2026-10-27."""
        stale = []
        for label, attr in (("STOP_LOSS", "stop_loss_order_id"), ("TAKE_PROFIT", "take_profit_order_id")):
            if getattr(self, attr) is None:
                continue
            placed_side = self._stop_leg_side.get(attr)
            if self._stop_leg_placed_for.get(attr) != (exit_qty, average_price) or (
                exit_side is not None and placed_side is not None and placed_side != exit_side
            ):
                stale.append(label)
        return stale

    async def _place_stop_orders(
        self,
        exit_side: Side,
        exit_qty: Decimal,
        stop_loss_trigger: Decimal,
        take_profit_trigger: Decimal,
        average_price: Decimal,
        native_take_profit: bool = True,
    ) -> None:
        """
        Places whichever of STOP_LOSS/TAKE_PROFIT isn't currently
        resting (TAKE_PROFIT only if `native_take_profit` — False while the
        maker take-profit is in charge). Each leg is gated by
        client.is_order_outstanding(client_order_id): if the previous
        attempt's client_order_id hasn't resolved yet (see
        is_order_outstanding in base_client.py), this skips retrying it
        this tick.

        Why: a placement can time out locally while QFEX is still
        processing it, and retrying immediately (the next BBO tick can
        arrive well under a second later) risks a duplicate order if the
        original still lands. Confirmed live (2026-07-27, CL-USD): a
        fixed order_update_timeout_s cooldown was NOT a safe enough gate
        — QFEX's real ACK for a locally-timed-out placement arrived up
        to several seconds after the cooldown had already elapsed, and
        duplicate STOP_LOSS/TAKE_PROFIT orders actually rested on the
        exchange simultaneously (only saved by QFEX's own server-side
        auto-cancellation of the older duplicates — not something this
        client can rely on). Gating on the specific previous attempt's
        actual resolution, not a fixed timer, closes that race — see
        is_order_outstanding's 15-second backstop for what happens if a
        response is genuinely lost rather than merely late.

        STOP_LOSS and TAKE_PROFIT are placed via the same logic
        (_place_one_stop_leg) — they differ only in which client method
        to call, which trigger price to use, and which instance
        attributes track that leg's state.
        """
        legs = []
        if self.stop_loss_order_id is None:
            legs.append(self._place_one_stop_leg(
                label="STOP_LOSS",
                send=self.client.send_stop_loss,
                exit_side=exit_side,
                exit_qty=exit_qty,
                trigger_price=stop_loss_trigger,
                average_price=average_price,
                order_id_attr="stop_loss_order_id",
                trigger_price_attr="stop_loss_trigger_price",
                last_attempt_at_attr="_stop_loss_last_attempt_at",
                last_client_oid_attr="_stop_loss_last_client_oid",
                suppressed_trigger_attr="_stop_loss_suppressed_trigger",
            ))

        if native_take_profit and self.take_profit_order_id is None:
            legs.append(self._place_one_stop_leg(
                label="TAKE_PROFIT",
                send=self.client.send_take_profit,
                exit_side=exit_side,
                exit_qty=exit_qty,
                trigger_price=take_profit_trigger,
                average_price=average_price,
                order_id_attr="take_profit_order_id",
                trigger_price_attr="take_profit_trigger_price",
                last_attempt_at_attr="_take_profit_last_attempt_at",
                last_client_oid_attr="_take_profit_last_client_oid",
                suppressed_trigger_attr="_take_profit_suppressed_trigger",
            ))
        # Both legs concurrently (changed 2026-10-14; was one after the other).
        if legs:
            await asyncio.gather(*legs)

        self._stop_orders_qty = exit_qty
        self._stop_orders_avg_price = average_price

    def _mark_price_makes_trigger_unplaceable(
        self, label: str, exit_side: Side, trigger_price: Decimal
    ) -> bool:
        """
        True if mark_price is already on the wrong side of `trigger_price`
        for this leg — meaning QFEX will reject a placement at this exact
        price as INVALID_PRICE, since a STOP_LOSS/TAKE_PROFIT can't be
        placed at a level the reference price it triggers against has
        already passed.

        Confirmed live (2026-08-02, CL-USD): this happens without
        anything being "broken" — mark_price legitimately ran ahead of a
        newly-opened position's take-profit level before the placement
        landed (the same mark_price/BBO lag documented throughout this
        codebase, just encountered here as a placement precondition
        rather than as a stop-trigger event). Critically, in that
        incident BBO itself never reached the trigger price during the
        entire ~80s rejection window — only mark_price had drifted past
        it — so treating this as "close the position now" (the way
        _maybe_bbo_triggered_close reacts to a genuine BBO cross) would
        have force-closed the position based on a lagging feed reading a
        price the market hadn't actually reached. This deliberately does
        NOT close anything — see _place_one_stop_leg, which just skips
        the doomed placement until this stops being true. If BBO
        actually reaches the trigger in the meantime, _maybe_bbo_
        triggered_close (which checks the live book, not mark_price)
        already handles that independently of this method.

        exit_side is what closing this position actually does: SELL
        closes a long (so BUY-side triggers rise, SELL-side triggers
        fall relative to entry — mirroring _maybe_bbo_triggered_close's
        is_long/exit_side reasoning), BUY closes a short (mirrored).
        label distinguishes STOP_LOSS (triggers moving AGAINST the
        position) from TAKE_PROFIT (triggers moving WITH it) — same
        two axes _manage_position already uses to compute trigger_price
        in the first place, just re-derived here from what's available
        at the call site rather than threaded through as an extra flag.
        """
        mark_price = self.client.mark_price_by_symbol.get(self.symbol)
        if mark_price is None:
            # No mark_price yet at all — nothing to compare against, so
            # nothing to suppress; let the normal placement attempt
            # proceed and fail (or succeed) on its own terms.
            return False

        is_long = exit_side == Side.SELL
        is_stop_loss = label == "STOP_LOSS"
        # long, stop-loss: triggers on a FALL -> unplaceable if mark_price
        #   has already fallen to/through it.
        # long, take-profit: triggers on a RISE -> unplaceable if
        #   mark_price has already risen to/through it.
        # short: both mirrored (exit_side == BUY).
        triggers_on_fall = is_long == is_stop_loss
        if triggers_on_fall:
            return mark_price <= trigger_price
        else:
            return mark_price >= trigger_price

    async def _place_one_stop_leg(
        self,
        *,
        label: str,
        send: Any,
        exit_side: Side,
        exit_qty: Decimal,
        trigger_price: Decimal,
        average_price: Decimal,
        order_id_attr: str,
        trigger_price_attr: str,
        last_attempt_at_attr: str,
        last_client_oid_attr: str,
        suppressed_trigger_attr: str,
    ) -> None:
        """
        Places a single STOP_LOSS or TAKE_PROFIT leg — the shared body
        behind both branches of _place_stop_orders (see that method's
        docstring for why this gating exists). `send` is
        self.client.send_stop_loss or self.client.send_take_profit
        (identical signatures: symbol/side/quantity/trigger_price/
        client_order_id → Dict). `*_attr` args name the instance
        attributes this leg tracks — read/written via getattr/setattr,
        matching the pattern already used elsewhere in this file for the
        same STOP_LOSS/TAKE_PROFIT pairing (see _cancel_side,
        _cancel_stop_orders_if_any, _note_stop_cancel_failure).

        `average_price` is passed explicitly by the caller (rather than
        read off self._stop_orders_avg_price) because that instance
        attribute isn't updated until after BOTH legs have been
        attempted in _place_stop_orders — reading it here, on the first
        leg of a newly-opened position, would return a stale value left
        over from the previous position (or an initial default). Passing
        it as a parameter guarantees correctness regardless of call
        order. Used only for trigger_logger.log_trigger_ack below.

        Caller is responsible for the `order_id_attr is None` check —
        this method always attempts a placement (subject to the
        outstanding-order and mark_price-unplaceable gates below) when
        called.
        """
        prior_client_oid = getattr(self, last_client_oid_attr)
        still_outstanding = (
            prior_client_oid is not None
            and self.client.is_order_outstanding(prior_client_oid)
        )
        if still_outstanding:
            self.client.log.debug(
                "%s placement skipped this tick — the previous attempt "
                "(client_order_id=%s) has not yet been resolved by "
                "QFEX; will retry once it resolves or the "
                "outstanding-order backstop elapses",
                label,
                prior_client_oid,
            )
            return

        if self._mark_price_makes_trigger_unplaceable(label, exit_side, trigger_price):
            already_suppressing_this_price = getattr(self, suppressed_trigger_attr) == trigger_price
            setattr(self, suppressed_trigger_attr, trigger_price)
            if not already_suppressing_this_price:
                self.client.log.warning(
                    "%s placement for %s suppressed: trigger=%s is "
                    "already on the wrong side of mark_price=%s, so "
                    "QFEX would reject it as INVALID_PRICE — not "
                    "retrying every tick (see "
                    "_mark_price_makes_trigger_unplaceable). Will "
                    "attempt again once mark_price moves back, or "
                    "immediately if BBO reaches this level first (see "
                    "_maybe_bbo_triggered_close). Logged once per "
                    "distinct trigger price, not every tick.",
                    label,
                    self.symbol,
                    trigger_price,
                    self.client.mark_price_by_symbol.get(self.symbol),
                )
            return
        setattr(self, suppressed_trigger_attr, None)

        # a late ACK of the previous attempt may have been taken
        # over since the tick chose to place this leg — checked here, with
        # no await between this check and recording the new attempt.
        if getattr(self, order_id_attr) is not None:
            return

        client_oid = secrets.token_hex(16)
        setattr(self, last_attempt_at_attr, time.monotonic())
        setattr(self, last_client_oid_attr, client_oid)
        try:
            result = await send(
                symbol=self.symbol,
                side=exit_side,
                quantity=exit_qty,
                trigger_price=trigger_price,
                client_order_id=client_oid,
            )
            orsp = result["final_order_response"]
            if orsp.get("status") == "ACK" and getattr(self, order_id_attr) not in (None, orsp.get("order_id")):
                # a taken-over order is never overwritten; this one goes.
                self.client.log.warning(
                    "%s order_id=%s ACKed while the leg already rests as %s — cancelling it",
                    label, orsp.get("order_id"), getattr(self, order_id_attr),
                )
                self.client._schedule_orphan_cancel(orsp.get("order_id"), self.symbol, client_oid, stop=True)
            elif orsp.get("status") == "ACK":
                setattr(self, order_id_attr, orsp.get("order_id"))
                setattr(self, trigger_price_attr, trigger_price)
                self._stop_leg_placed_for[order_id_attr] = (exit_qty, average_price)
                self._stop_leg_side[order_id_attr] = exit_side
                self.client.log.info(
                    "%s ACK order_id=%s trigger=%s qty=%s",
                    label,
                    orsp.get("order_id"),
                    trigger_price,
                    exit_qty,
                )
                if self.trigger_logger is not None:
                    self.trigger_logger.log_trigger_ack(
                        label=label,
                        symbol=self.symbol,
                        exit_side=str(exit_side),
                        order_id=orsp.get("order_id"),
                        client_order_id=client_oid,
                        trigger_price=trigger_price,
                        exit_qty=exit_qty,
                        average_price=average_price,
                        ts=time.time(),
                    )
            else:
                self.client.log.warning(
                    "%s not resting: status=%s resp=%s", label, orsp.get("status"), orsp
                )
        except asyncio.TimeoutError:
            self.client.log.error(
                "%s placement timed out waiting for ACK/REJECT "
                "(client_order_id=%s) — will not retry this leg until "
                "QFEX resolves this specific attempt or the "
                "outstanding-order backstop elapses (see "
                "_place_stop_orders docstring)",
                label,
                client_oid,
            )
        except QFEXTradeError as e:
            # Same reasoning as _place_quote's QFEXTradeError catch —
            # without this, a rejection here (e.g. a stop trigger price
            # that isn't tick-aligned) would propagate up through on_bbo
            # and crash the MDS receive loop instead of just failing
            # this one placement attempt.
            self.client.log.error(
                "%s rejected: %s (error_code=%s)",
                label,
                e,
                e.err.get("error_code"),
            )

    async def _maybe_renew_stop_orders(
        self,
        exit_side: Side,
        exit_qty: Decimal,
        stop_loss_trigger: Decimal,
        take_profit_trigger: Decimal,
        average_price: Decimal,
        native_take_profit: bool = True,
    ) -> None:
        """
        Renews the resting stop-loss/take-profit pair if the live
        position no longer matches what the currently resting orders
        were sized/priced against (a partial fill changed size and/or
        average_price). A stale-sized stop order would over- or
        under-close the position if triggered, so this renews
        immediately rather than leaving it resting.

        No time-based fallback: both trigger prices are pure functions
        of average_price, which only changes on a fill — there is
        nothing else for a price to drift against between fills, so a
        periodic "renew just in case" on an unchanged position would
        cancel and re-place two functionally identical orders for no
        protective benefit. If average_price and exit_qty are unchanged,
        this is a no-op.
        """
        qty_or_price_changed = (
            self._stop_orders_qty != exit_qty
            or self._stop_orders_avg_price != average_price
        )
        if not qty_or_price_changed:
            return

        self.client.log.info(
            "renewing stop orders for %s immediately: position changed "
            "(qty %s -> %s, avg_price %s -> %s) since current stop "
            "orders were placed",
            self.symbol,
            self._stop_orders_qty,
            exit_qty,
            self._stop_orders_avg_price,
            average_price,
        )
        await self._cancel_stop_orders_if_any()
        await self._place_stop_orders(
            exit_side, exit_qty, stop_loss_trigger, take_profit_trigger, average_price,
            native_take_profit=native_take_profit,
        )

    async def _cancel_stop_orders_if_any(self) -> None:
        """
        Cancels resting stop-loss/take-profit orders via
        client.cancel_stop_order() — not client.cancel_order(), since
        QFEX tracks stop orders in a separate registry from regular
        orders.

        Bounded retry: self._stop_cancel_failures[order_id] counts
        consecutive cancel failures (any answer other than a gone status,
        a gone status) for that order_id, popped once confirmed gone. After
        self.client.cfg.max_stop_cancel_failures it is not retried here
        any more and stays tracked — it may still be resting — while one
        final verification runs (see _note_stop_cancel_failure).
        """
        for label, order_id_attr, price_attr in (
            ("STOP_LOSS", "stop_loss_order_id", "stop_loss_trigger_price"),
            ("TAKE_PROFIT", "take_profit_order_id", "take_profit_trigger_price"),
        ):
            order_id = getattr(self, order_id_attr)
            if order_id is None:
                continue
            if self._stop_cancel_failures.get(order_id, 0) >= self.client.cfg.max_stop_cancel_failures:
                continue   # retries used up; stays tracked, verification pending
            try:
                result = await self.client.cancel_stop_order(order_id)
                status = result["final_order_response"].get("status")
                if status not in _CANCEL_GONE_STATUSES:
                    # e.g. REJECTED: the cancel didn't happen and the stop
                    # may still be resting — a failure like any other
                    # below, not a confirmed cancel.
                    self.client.log.warning(
                        "%s cancel_stop_order for order_id=%s answered "
                        "status=%s — keeping it tracked",
                        label,
                        order_id,
                        status,
                    )
                    self._note_stop_cancel_failure(label, order_id, order_id_attr, price_attr)
                    continue
                self.client.log.info(
                    "%s cancelled: order_id=%s status=%s",
                    label,
                    order_id,
                    status,
                )
                self._stop_cancel_failures.pop(order_id, None)
            except QFEXTradeError as e:
                if not cancel_outcome_is_gone(error=e):
                    self._note_stop_cancel_failure(label, order_id, order_id_attr, price_attr)
                    continue
                self._stop_cancel_failures.pop(order_id, None)
            except asyncio.TimeoutError:
                # Expected failure modes (a slow/unresponsive cancel, or a
                # rejection like NO_SUCH_ORDER for an order that already
                # resolved) — no per-attempt log here; _note_stop_cancel_
                # failure logs once, loudly, if this order hits the retry
                # cap. Not clearing order_id_attr here, so the next tick
                # retries rather than orphaning the order.
                self._note_stop_cancel_failure(label, order_id, order_id_attr, price_attr)
                continue
            except Exception:
                # Genuinely unexpected — worth a full traceback immediately
                # rather than waiting out the retry cap in silence.
                self.client.log.exception(
                    "%s cancel_stop_order failed unexpectedly for order_id=%s",
                    label,
                    order_id,
                )
                self._note_stop_cancel_failure(label, order_id, order_id_attr, price_attr)
                continue
            if getattr(self, order_id_attr) == order_id:   # not a leg taken over meanwhile
                setattr(self, order_id_attr, None)
                setattr(self, price_attr, None)
        self._stop_orders_qty = None
        self._stop_orders_avg_price = None
        # Also clear attempt tracking — a fresh placement for a new
        # position shouldn't be gated by a leftover client_order_id from
        # a previous one. If left set, a stale id could make
        # is_order_outstanding() return a misleading answer for a future
        # attempt that reuses this leg's tracking slot; clearing it here
        # ensures _place_stop_orders always starts fresh.
        self._stop_loss_last_attempt_at = None
        self._take_profit_last_attempt_at = None
        self._stop_loss_last_client_oid = None
        self._take_profit_last_client_oid = None
        # Same reasoning: a stale suppressed trigger_price from a
        # previous position must not silently suppress a placement for a
        # NEW position that happens to compute the same trigger_price by
        # coincidence.
        self._stop_loss_suppressed_trigger = None
        self._take_profit_suppressed_trigger = None
        # Same reasoning again: a confirmation streak counted against a
        # now-closed position's trigger_price must not carry into
        # whatever position/trigger comes next.
        self._stop_loss_confirm_streak = 0
        self._stop_loss_confirm_streak_trigger = None

    def _note_stop_cancel_failure(
        self, label: str, order_id: str, order_id_attr: str, price_attr: str
    ) -> None:
        """
        Increments the consecutive-failure counter for `order_id`. At
        self.client.cfg.max_stop_cancel_failures, stops retrying: the
        order stays tracked (it may still be resting, so dropping it
        could leave two stops for one leg), and logs at ERROR. Also
        schedules one final, uncounted verification
        attempt (see _verify_stop_cancel_after_giving_up) as a background
        task — fire-and-forget, since this method itself is synchronous
        and called from inside the normal tick path, which shouldn't
        block waiting on a delayed retry.
        """
        count = self._stop_cancel_failures.get(order_id, 0) + 1
        self._stop_cancel_failures[order_id] = count
        if count < self.client.cfg.max_stop_cancel_failures:
            return

        if count > self.client.cfg.max_stop_cancel_failures:
            return   # verification already scheduled
        self.client.log.error(
            "%s: stopping retries for order_id=%s after %d consecutive "
            "cancel attempts without a confirmed cancel — it stays tracked "
            "(it may still be resting). Scheduling one final verification "
            "attempt in %.1fs; if that also fails, check it manually "
            "(QFEX's UI, or another cancel_stop_order call by hand).",
            label,
            order_id,
            count,
            self.client.cfg.stop_cancel_verify_delay_s,
        )
        asyncio.create_task(
            self._verify_stop_cancel_after_giving_up(label, order_id)
        )

    async def _verify_stop_cancel_after_giving_up(
        self, label: str, order_id: str
    ) -> None:
        """
        One final cancel_stop_order attempt, self.client.cfg.stop_cancel_
        verify_delay_s after _note_stop_cancel_failure gave up on the
        counted retries — deliberately uncounted against
        max_stop_cancel_failures and run as a background task (via
        asyncio.create_task in _note_stop_cancel_failure) rather than
        inline, since by the time this fires the strategy has already
        moved on (order_id_attr is already cleared) and this shouldn't
        block or interact with whatever the strategy is doing by then.

        Confirmed live (2026-08-06, CL-USD): of 7 give-ups in one run, 5
        eventually got a late CANCELLED confirmation the strategy never
        saw, because nothing was still asking by the time it arrived —
        this exists to actually ask again, once, after giving the
        server-side issue a bit more time to clear, so "unconfirmed"
        resolves to a real answer more often than being a permanent
        unknown that only manual UI-checking can resolve.

        Every outcome is logged distinctly and at CRITICAL — this is a
        genuinely last check; if it also fails, the order's status truly
        is unknown and manual verification is the only remaining option:
          - a gone status (CANCEL_GONE_STATUSES): confirms the order
            is gone — local tracking is cleared now, logged as a resolved
            outcome, not an error.
          - Any other terminal status, or another failure/exception:
            logged plainly as still unconfirmed — this does NOT retry
            again or re-enter the normal retry path; one verification
            attempt is the whole point, not an unbounded tail.
        """
        await asyncio.sleep(self.client.cfg.stop_cancel_verify_delay_s)
        try:
            result = await self.client.cancel_stop_order(order_id)
            status = result["final_order_response"].get("status")
            if cancel_outcome_is_gone(result):
                self._forget_stop_order(order_id)
                self.client.log.critical(
                    "%s: post-give-up verification for order_id=%s "
                    "succeeded (status=%s) — this order is confirmed "
                    "gone. No further action needed.",
                    label,
                    order_id,
                    status,
                )
            else:
                self.client.log.critical(
                    "%s: post-give-up verification for order_id=%s "
                    "returned status=%s — still not a confirmed "
                    "cancellation. This was the final automatic check; "
                    "VERIFY MANUALLY on QFEX whether this order is still "
                    "resting.",
                    label,
                    order_id,
                    status,
                )
        except QFEXTradeError as e:
            if cancel_outcome_is_gone(error=e):
                self._forget_stop_order(order_id)
                return
            self.client.log.critical(
                "%s: post-give-up verification for order_id=%s rejected "
                "(%s) — VERIFY MANUALLY on QFEX whether this order is still "
                "resting.", label, order_id, e,
            )
        except Exception:
            self.client.log.exception(
                "%s: post-give-up verification for order_id=%s also "
                "failed — this was the final automatic check; VERIFY "
                "MANUALLY on QFEX whether this order is still resting.",
                label,
                order_id,
            )

    def _forget_stop_order(self, order_id: str) -> None:
        """Clears local tracking of a stop order confirmed gone."""
        self._stop_cancel_failures.pop(order_id, None)
        for id_attr, price_attr in (
            ("stop_loss_order_id", "stop_loss_trigger_price"),
            ("take_profit_order_id", "take_profit_trigger_price"),
        ):
            if getattr(self, id_attr) == order_id:
                setattr(self, id_attr, None)
                setattr(self, price_attr, None)


async def drain_until_flat(
    client: Any,
    strat: "PerpetualMarketMakingStrategy",
    symbol: str,
    stop_cb: Callable[[], Any],
    poll_s: float = 0.5,
    confirm_s: float = 1.0,
    open_orders_grace_s: float = 30.0,
) -> None:
    """
    Graceful "stop when flat" (added 2026-10-14).

    1. strat.draining = True: no new quotes from now on; an open position is
       still managed (BBO close + native stop) by the normal tick logic.
    2. Wait until the exchange shows the position flat.
    3. Cancel any resting quotes, wait confirm_s, and re-check that the
       position is still flat (a quote could have filled while its cancel
       was in flight -- if so, go back to step 2 and let the tick logic
       manage that position).
    4. Stop once the exchange also reports open_orders == 0 (or, after
       open_orders_grace_s of being flat with nothing tracked locally, stop
       anyway -- position_response's open_orders can lag).
    """
    log = client.log
    strat.draining = True
    log.warning("DRAIN requested for %s: no new quotes; will exit once flat", symbol)
    last_note = 0.0
    flat_since: Optional[float] = None
    while True:
        await asyncio.sleep(poll_s)
        pos = client.get_position(symbol)
        fenced = getattr(strat, "_fill_fence_active", lambda: False)()   # a fill not yet reported is not flat
        if not client.is_position_known(symbol) or pos.position != 0 or fenced:   # unknown is not flat
            flat_since = None
            now = time.monotonic()
            if now - last_note >= 60.0:
                last_note = now
                # say what is true — an unknown position is managed by nothing
                if not client.is_position_known(symbol):
                    log.warning("DRAIN waiting: %s position UNKNOWN (no complete position_response) -- "
                                "nothing is placed or cancelled until one arrives; resting native stops "
                                "stay as they are", symbol)
                elif fenced:
                    log.warning("DRAIN waiting: %s a quote fill is not yet in the exchange position "
                                "(exchange shows %s) -- the bot's stop-loss watches the filled size",
                                symbol, pos.position)
                else:
                    log.warning("DRAIN waiting: %s position=%s -- exits still managed", symbol, pos.position)
            continue
        await strat.drain_cancel_quotes()
        if (strat.bid_order_id is not None or strat.ask_order_id is not None
                or getattr(strat, "tp_alo_order_id", None) is not None):   # the exit ALO too
            continue
        await asyncio.sleep(confirm_s)
        pos = client.get_position(symbol)
        if (not client.is_position_known(symbol) or pos.position != 0
                or getattr(strat, "_fill_fence_active", lambda: False)()):
            log.warning("DRAIN: a quote filled during cancel -- %s position=%s; managing it first", symbol, pos.position)
            flat_since = None
            continue
        if flat_since is None:
            flat_since = time.monotonic()
        if pos.open_orders != 0 and time.monotonic() - flat_since < open_orders_grace_s:
            continue
        if pos.open_orders != 0:
            log.warning("DRAIN: exchange still reports open_orders=%s after %ss flat -- stopping anyway", pos.open_orders, open_orders_grace_s)
        log.warning("DRAIN complete: %s flat, no quotes resting -- stopping", symbol)
        res = stop_cb()
        if asyncio.iscoroutine(res):
            await res
        return
