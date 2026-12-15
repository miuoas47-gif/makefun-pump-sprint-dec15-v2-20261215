#!/usr/bin/env python3
"""Defensive paper-trading bot for the agent-fun/replay/v2 line protocol.

Wire contract (the part that must never break):
  * The harness sends newline-delimited JSON on stdin: one ``hello`` line,
    then ``batch`` lines (each carrying a ``seq`` and a ``slot``), then a
    final ``done`` line.
  * ``hello`` and ``done`` get NO reply. Every ``batch`` gets exactly one
    reply line, ``{"type":"reply","seq":<same seq>,"orders":[...]}``,
    flushed immediately. Nothing else is ever written to stdout.
  * Order amounts (``quote_lamports`` on a buy, ``token_amount`` on a sell)
    are u64 decimal strings; ``max_slippage_bps`` is an int in 0..10000;
    every ``client_id`` is unique and never starts with ``_`` (those ids
    belong to the harness's own closes).
  * Malformed or unknown input lines never crash the loop; EOF exits 0.

Strategy, in one breath: small, quick "sampler" round trips on liquid
coins secure the distinct-coin round-trip guardrail, while a stricter
momentum lane takes slightly larger positions only after a confirmed
price rise with buy-side volume behind it. Every position has a take
profit, a stop loss, a trailing exit and a maximum hold measured in
slots, and an equity brake stops new buys long before drawdown could
threaten the guardrail. When in doubt, the bot sends empty orders.

Deterministic: no clock, no randomness, no network, stdlib only. All
decisions derive from the hello/batch stream, and ties break on the
mint string, so two runs over the same tape agree byte for byte.
"""

import json
import sys

# --------------------------------------------------------------------------
# Tunables. Money is integer lamports; ratios are plain floats used only
# for signal comparisons, never written to the wire.
# --------------------------------------------------------------------------

LAMPORTS_PER_SOL = 1_000_000_000

# Guardrail: a round trip of at least 0.01 SOL on at least 20 coins.
# Samplers buy a little above that floor so fees/slippage cannot shrink
# the qualifying buy below it, and we aim past 20 for margin.
ROUND_TRIP_MIN_LAMPORTS = 10_000_000          # 0.01 SOL
SAMPLER_BUY_LAMPORTS = 12_000_000             # 0.012 SOL
SAMPLER_TARGET_COINS = 24
SAMPLER_MIN_REAL_RESERVE = 1_300_000_000      # 1.3 SOL of real reserves
SAMPLER_HOLD_SLOTS = 60
SAMPLER_TAKE_PROFIT = 1.06
SAMPLER_STOP_LOSS = 0.94

# Momentum lane: confirmed rise, buy-heavy flow, real liquidity.
MOMENTUM_MIN_REAL_RESERVE = 3_000_000_000     # 3 SOL
MOMENTUM_MAX_BUY_LAMPORTS = 80_000_000        # 0.08 SOL ceiling per buy
MOMENTUM_MIN_BUY_LAMPORTS = 12_000_000
MOMENTUM_RISE = 1.10                          # +10% over the lookback
MOMENTUM_BUY_SHARE = 0.68
MOMENTUM_TAKE_PROFIT = 1.30
MOMENTUM_STOP_LOSS = 0.85
MOMENTUM_TRAIL_ARM = 1.15                     # trailing exit arms here
MOMENTUM_TRAIL_GIVEBACK = 0.90                # exit at 88% of peak ratio
MOMENTUM_MAX_HOLD_SLOTS = 600
MOMENTUM_SLOTS_BEFORE_GUARDRAIL = 2           # sampler lane keeps the rest

# Shared risk rails.
CAP_FRACTION_NUM = 85                         # use at most 85% of the
CAP_FRACTION_DEN = 100                        # per-order reserve cap
BUY_SLIPPAGE_BPS = 1500
SELL_SLIPPAGE_BPS = 3000
MAX_ORDERS_SELF_CAP = 8                       # well under the batch cap
MAX_BUYS_PER_BATCH = 3
REENTRY_COOLDOWN_SLOTS = 600
EQUITY_BRAKE_RATIO = 0.94                     # stop buying below this
EQUITY_FLATTEN_RATIO = 0.90                   # sell everything below this
CASH_BUFFER_LAMPORTS = 50_000_000             # keep 0.05 SOL unspent
# A 6-hour replay is roughly 54,000 slots; stop opening late and flatten
# before the tape ends so exits are ours, not the harness's.
NO_NEW_BUYS_AFTER_ELAPSED = 50_000
FLATTEN_AFTER_ELAPSED = 52_500
HISTORY_KEEP_SLOTS = 500
PRUNE_EVERY_BATCHES = 500
PRUNE_IDLE_SLOTS = 2_500

_BASE58 = set("123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz")


def _as_int(value, default=0):
    """Best-effort int for u64 decimal strings / ints; never raises."""
    if type(value) is int:
        return value
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError:
            return default
    return default


def _valid_mint(mint):
    return (
        isinstance(mint, str)
        and 32 <= len(mint) <= 44
        and all(ch in _BASE58 for ch in mint)
    )


class Curve:
    """Latest known state of one coin's bonding curve."""

    __slots__ = (
        "mint", "created_slot", "last_trade_slot", "complete",
        "virtual_quote", "virtual_token", "real_quote",
        "trades", "buy_volume", "sell_volume", "history",
    )

    def __init__(self, mint, slot):
        self.mint = mint
        self.created_slot = slot
        self.last_trade_slot = slot
        self.complete = False
        self.virtual_quote = 0
        self.virtual_token = 0
        self.real_quote = 0
        self.trades = 0
        self.buy_volume = 0
        self.sell_volume = 0
        # Snapshots of (slot, price, cum_buy_volume, cum_sell_volume),
        # appended when the coin trades; pruned to HISTORY_KEEP_SLOTS.
        self.history = []

    def price(self):
        """Quote lamports per token unit, or 0.0 when reserves unknown."""
        if self.virtual_token > 0 and self.virtual_quote > 0:
            return self.virtual_quote / self.virtual_token
        return 0.0

    def note_snapshot(self, slot):
        price = self.price()
        if price <= 0.0:
            return
        if self.history and self.history[-1][0] == slot:
            self.history[-1] = (slot, price, self.buy_volume, self.sell_volume)
        else:
            self.history.append((slot, price, self.buy_volume, self.sell_volume))
        cutoff = slot - HISTORY_KEEP_SLOTS
        drop = 0
        while drop + 1 < len(self.history) and self.history[drop + 1][0] <= cutoff:
            drop += 1
        if drop:
            del self.history[:drop]

    def lookback(self, slot, min_age, max_age):
        """Oldest snapshot aged between min_age and max_age slots, or None."""
        best = None
        for snap in self.history:
            age = slot - snap[0]
            if age > max_age:
                continue
            if age < min_age:
                break
            best = snap
            break
        return best


class PositionMeta:
    """What the bot remembers about a position it opened."""

    __slots__ = ("lane", "entry_slot", "peak_ratio", "buy_lamports")

    def __init__(self, lane, entry_slot, buy_lamports):
        self.lane = lane
        self.entry_slot = entry_slot
        self.peak_ratio = 1.0
        self.buy_lamports = buy_lamports


class Bot:
    """State and decisions. One instance per run; fed hello/batch dicts."""

    def __init__(self):
        self.capital = 10 * LAMPORTS_PER_SOL
        self.max_open = 5
        self.max_order_bps = 100
        self.max_orders = 16
        self.tx_fee = 105_000
        self.cash = self.capital
        self.positions = {}       # mint -> (token_amount, cost_lamports)
        self.curves = {}          # mint -> Curve
        self.meta = {}            # mint -> PositionMeta
        self.pending = {}         # client_id -> (side, mint, amount, lane)
        self.pending_buy_mints = set()
        self.pending_sell_mints = set()
        self.qualifying_buys = set()   # mints bought >= round-trip floor
        self.round_tripped = set()     # qualifying buys since sold flat
        self.cooldown_until = {}       # mint -> slot
        self.first_slot = None
        self.batches_seen = 0
        self.next_client = 1
        self.peak_equity = float(self.capital)

    # -- hello ------------------------------------------------------------

    def on_hello(self, msg):
        capital = msg.get("capital")
        if isinstance(capital, dict):
            value = _as_int(capital.get("lamports"), 0)
            if value > 0:
                self.capital = value
                self.cash = value
                self.peak_equity = float(value)
        caps = msg.get("caps")
        if isinstance(caps, dict):
            self.max_open = max(1, _as_int(caps.get("max_open_positions"), 5))
            self.max_order_bps = min(
                10_000, max(0, _as_int(caps.get("max_order_bps_of_real_reserve"), 100))
            )
            self.max_orders = max(0, _as_int(caps.get("max_orders_per_batch"), 16))
        fees = msg.get("fees")
        if isinstance(fees, dict):
            self.tx_fee = (
                _as_int(fees.get("base_fee_lamports"), 5_000)
                + _as_int(fees.get("priority_fee_lamports"), 100_000)
            )

    # -- batch intake ------------------------------------------------------

    def _curve(self, mint, slot):
        curve = self.curves.get(mint)
        if curve is None:
            curve = Curve(mint, slot)
            self.curves[mint] = curve
        return curve

    def _apply_fills(self, fills, slot):
        for fill in fills:
            if not isinstance(fill, dict):
                continue
            client_id = fill.get("client_id")
            sent = self.pending.pop(client_id, None)
            mint = fill.get("mint")
            side = fill.get("side")
            if sent is not None:
                _, sent_mint, _, _ = sent
                if side == "buy":
                    self.pending_buy_mints.discard(sent_mint)
                elif side == "sell":
                    self.pending_sell_mints.discard(sent_mint)
            if not _valid_mint(mint):
                continue
            if fill.get("status") != "filled":
                # A refused buy frees the coin for a later retry; a
                # refused sell is retried by the exit logic next batch.
                if side == "buy" and sent is not None:
                    self.cooldown_until[mint] = slot + 60
                continue
            if side == "buy":
                spent = _as_int(fill.get("quote_lamports"), 0)
                lane = sent[3] if sent is not None else "sampler"
                if mint not in self.meta:
                    self.meta[mint] = PositionMeta(lane, slot, spent)
                if spent >= ROUND_TRIP_MIN_LAMPORTS:
                    self.qualifying_buys.add(mint)
            elif side == "sell":
                self.cooldown_until[mint] = slot + REENTRY_COOLDOWN_SLOTS
                # Round trip completes when the account (applied after
                # fills) shows the mint flat; checked in _apply_account.

    def _apply_account(self, account):
        if not isinstance(account, dict):
            return
        cash = _as_int(account.get("cash_lamports"), -1)
        if cash >= 0:
            self.cash = cash
        held = {}
        rows = account.get("positions")
        if isinstance(rows, list):
            for row in rows:
                if not isinstance(row, dict):
                    continue
                mint = row.get("mint")
                tokens = _as_int(row.get("token_amount"), 0)
                if _valid_mint(mint) and tokens > 0:
                    held[mint] = (tokens, _as_int(row.get("cost_lamports"), 0))
        for mint in self.qualifying_buys:
            if mint not in held and mint not in self.pending_buy_mints:
                self.round_tripped.add(mint)
        for mint in list(self.meta):
            if mint not in held and mint not in self.pending_buy_mints:
                del self.meta[mint]
        self.positions = held

    def _apply_marks(self, marks):
        for mark in marks:
            if not isinstance(mark, dict):
                continue
            mint = mark.get("mint")
            if not _valid_mint(mint):
                continue
            slot = _as_int(mark.get("slot"), 0)
            curve = self._curve(mint, slot)
            if slot < curve.last_trade_slot and curve.virtual_quote > 0:
                continue
            curve.virtual_token = _as_int(mark.get("virtual_token_reserves"), curve.virtual_token)
            curve.virtual_quote = _as_int(mark.get("virtual_quote_reserves"), curve.virtual_quote)
            curve.real_quote = _as_int(mark.get("real_quote_reserves"), curve.real_quote)

    def _apply_events(self, events):
        for event in events:
            if not isinstance(event, dict):
                continue
            mint = event.get("mint")
            if not _valid_mint(mint):
                continue
            slot = _as_int(event.get("slot"), 0)
            kind = event.get("event")
            curve = self._curve(mint, slot)
            if kind == "CreateEvent":
                curve.created_slot = slot
                curve.virtual_token = _as_int(event.get("virtual_token_reserves"), 0)
                curve.virtual_quote = _as_int(
                    event.get("virtual_quote_reserves"),
                    _as_int(event.get("virtual_sol_reserves"), 0),
                )
                curve.real_quote = 0
            elif kind == "TradeEvent":
                curve.virtual_token = _as_int(event.get("virtual_token_reserves"), curve.virtual_token)
                curve.virtual_quote = _as_int(
                    event.get("virtual_quote_reserves"),
                    _as_int(event.get("virtual_sol_reserves"), curve.virtual_quote),
                )
                curve.real_quote = _as_int(
                    event.get("real_quote_reserves"),
                    _as_int(event.get("real_sol_reserves"), curve.real_quote),
                )
                curve.trades += 1
                curve.last_trade_slot = slot
                amount = _as_int(event.get("sol_amount"), 0)
                if event.get("is_buy") is True:
                    curve.buy_volume += amount
                elif event.get("is_buy") is False:
                    curve.sell_volume += amount
                curve.note_snapshot(slot)
            elif kind == "CompleteEvent":
                curve.complete = True

    # -- valuation ----------------------------------------------------------

    def _position_value(self, mint, tokens):
        curve = self.curves.get(mint)
        if curve is None:
            return 0.0
        return tokens * curve.price()

    def _equity(self):
        total = float(self.cash)
        for mint, (tokens, _cost) in self.positions.items():
            total += self._position_value(mint, tokens)
        return total

    def _free_cash(self):
        free = self.cash - CASH_BUFFER_LAMPORTS
        for side, _mint, amount, _lane in self.pending.values():
            free -= self.tx_fee
            if side == "buy":
                free -= amount
        return free

    def _order_cap(self, curve):
        """Largest buy the reserve cap allows on this coin right now."""
        return curve.real_quote * self.max_order_bps // 10_000

    # -- decisions ------------------------------------------------------------

    def _exit_orders(self, slot, elapsed, equity_ratio):
        orders = []
        flatten = elapsed >= FLATTEN_AFTER_ELAPSED or equity_ratio < EQUITY_FLATTEN_RATIO
        for mint in sorted(self.positions):
            tokens, cost = self.positions[mint]
            if mint in self.pending_sell_mints or tokens <= 0:
                continue
            curve = self.curves.get(mint)
            if curve is not None and curve.complete:
                continue  # the harness closes completed curves itself
            meta = self.meta.get(mint)
            lane = meta.lane if meta is not None else "sampler"
            entry_slot = meta.entry_slot if meta is not None else slot
            held_slots = slot - entry_slot
            value = self._position_value(mint, tokens)
            ratio = value / cost if cost > 0 and value > 0 else 1.0
            if meta is not None and ratio > meta.peak_ratio:
                meta.peak_ratio = ratio
            sell = flatten
            if not sell and lane == "sampler":
                sell = (
                    held_slots >= SAMPLER_HOLD_SLOTS
                    or ratio >= SAMPLER_TAKE_PROFIT
                    or ratio <= SAMPLER_STOP_LOSS
                )
            elif not sell:
                stale = (
                    curve is not None
                    and slot - curve.last_trade_slot >= 250
                    and ratio < 1.02
                )
                trailing = (
                    meta is not None
                    and meta.peak_ratio >= MOMENTUM_TRAIL_ARM
                    and ratio <= meta.peak_ratio * MOMENTUM_TRAIL_GIVEBACK
                )
                sell = (
                    ratio >= MOMENTUM_TAKE_PROFIT
                    or ratio <= MOMENTUM_STOP_LOSS
                    or trailing
                    or stale
                    or held_slots >= MOMENTUM_MAX_HOLD_SLOTS
                )
            if sell:
                orders.append(("sell", mint, tokens, lane))
        return orders

    def _candidate_ok(self, curve, slot):
        return (
            not curve.complete
            and curve.mint not in self.positions
            and curve.mint not in self.pending_buy_mints
            and slot >= self.cooldown_until.get(curve.mint, 0)
            and curve.price() > 0.0
        )

    def _momentum_candidates(self, slot):
        scored = []
        for curve in self.curves.values():
            if not self._candidate_ok(curve, slot):
                continue
            if curve.mint in self.round_tripped:
                continue  # one momentum shot per coin; fees punish repeats
            if curve.real_quote < MOMENTUM_MIN_REAL_RESERVE or curve.trades < 8:
                continue
            if slot - curve.created_slot < 20 or slot - curve.last_trade_slot > 30:
                continue
            snap = curve.lookback(slot, 40, 220)
            if snap is None or snap[1] <= 0.0:
                continue
            rise = curve.price() / snap[1]
            if rise < MOMENTUM_RISE:
                continue
            recent_buy = curve.buy_volume - snap[2]
            recent_sell = curve.sell_volume - snap[3]
            flow = recent_buy + recent_sell
            if flow < 500_000_000:  # need 0.5 SOL of recent flow behind it
                continue
            if recent_buy / flow < MOMENTUM_BUY_SHARE:
                continue
            cap = self._order_cap(curve) * CAP_FRACTION_NUM // CAP_FRACTION_DEN
            amount = min(MOMENTUM_MAX_BUY_LAMPORTS, cap)
            if amount < MOMENTUM_MIN_BUY_LAMPORTS:
                continue
            scored.append((-(rise - 1.0), curve.mint, amount))
        scored.sort()
        return [(mint, amount) for _score, mint, amount in scored]

    def _sampler_candidates(self, slot, elapsed):
        # Relax the liquidity floor late if the guardrail is still unmet,
        # but never below what the per-order cap needs for a qualifying buy.
        guardrail_met = len(self.round_tripped) >= 20
        min_reserve = SAMPLER_MIN_REAL_RESERVE
        min_trades = 5
        if not guardrail_met and elapsed >= 20_000:
            min_reserve = 1_050_000_000
            min_trades = 3
        elif not guardrail_met and elapsed >= 3_000:
            min_reserve = 1_150_000_000
            min_trades = 4
        scored = []
        for curve in self.curves.values():
            if not self._candidate_ok(curve, slot):
                continue
            if curve.mint in self.round_tripped or curve.mint in self.qualifying_buys:
                continue  # samplers chase fresh distinct coins
            if curve.real_quote < min_reserve or curve.trades < min_trades:
                continue
            if slot - curve.created_slot < 10 or slot - curve.last_trade_slot > 40:
                continue
            snap = curve.lookback(slot, 25, 220)
            if snap is not None and snap[1] > 0.0:
                if curve.price() / snap[1] < 0.92:
                    continue  # do not sample a coin in freefall
                recent_buy = curve.buy_volume - snap[2]
                recent_sell = curve.sell_volume - snap[3]
                flow = recent_buy + recent_sell
                if flow > 0 and recent_buy / flow < 0.45:
                    continue
            cap = self._order_cap(curve) * CAP_FRACTION_NUM // CAP_FRACTION_DEN
            amount = min(SAMPLER_BUY_LAMPORTS, cap)
            if amount < ROUND_TRIP_MIN_LAMPORTS + 500_000:
                continue
            # Prefer the most liquid, most recently active coins.
            scored.append((-curve.real_quote, curve.mint, amount))
        scored.sort()
        return [(mint, amount) for _score, mint, amount in scored]

    def _buy_orders(self, slot, elapsed, equity_ratio, room):
        if room <= 0 or elapsed >= NO_NEW_BUYS_AFTER_ELAPSED:
            return []
        if equity_ratio < EQUITY_BRAKE_RATIO:
            return []
        committed = len(set(self.positions) | self.pending_buy_mints)
        free_slots = self.max_open - committed
        if free_slots <= 0:
            return []
        free_cash = self._free_cash()
        orders = []
        chosen = set()

        def take(candidates, lane, limit):
            nonlocal free_slots, free_cash
            taken = 0
            for mint, amount in candidates:
                if taken >= limit or free_slots <= 0 or len(orders) >= room:
                    break
                if mint in chosen:
                    continue
                if amount + self.tx_fee > free_cash:
                    continue
                orders.append(("buy", mint, amount, lane))
                chosen.add(mint)
                free_slots -= 1
                free_cash -= amount + self.tx_fee
                taken += 1

        guardrail_met = len(self.round_tripped) >= 20
        momentum_held = sum(
            1 for m in self.meta.values() if m.lane == "momentum"
        ) + sum(
            1 for side, _m, _a, lane in self.pending.values()
            if side == "buy" and lane == "momentum"
        )
        momentum_limit = MAX_BUYS_PER_BATCH
        if not guardrail_met:
            momentum_limit = max(
                0, MOMENTUM_SLOTS_BEFORE_GUARDRAIL - momentum_held
            )
        take(self._momentum_candidates(slot), "momentum",
             min(momentum_limit, MAX_BUYS_PER_BATCH))

        sampler_inflight = len(
            (self.qualifying_buys | self.pending_buy_mints) - self.round_tripped
        )
        sampler_wanted = SAMPLER_TARGET_COINS - len(self.round_tripped) - sampler_inflight
        if sampler_wanted > 0:
            take(self._sampler_candidates(slot, elapsed), "sampler",
                 min(sampler_wanted, MAX_BUYS_PER_BATCH - len(orders)))
        return orders

    def _prune(self, slot):
        stale = [
            mint for mint, curve in self.curves.items()
            if mint not in self.positions
            and mint not in self.pending_buy_mints
            and slot - curve.last_trade_slot > PRUNE_IDLE_SLOTS
            and slot - curve.created_slot > PRUNE_IDLE_SLOTS
        ]
        for mint in stale:
            del self.curves[mint]

    def on_batch(self, msg):
        """Fold one batch in and return its orders as wire dicts."""
        slot = _as_int(msg.get("slot"), 0)
        if self.first_slot is None:
            self.first_slot = slot
        elapsed = slot - self.first_slot
        self.batches_seen += 1

        fills = msg.get("fills")
        self._apply_fills(fills if isinstance(fills, list) else [], slot)
        self._apply_account(msg.get("account"))
        marks = msg.get("marks")
        self._apply_marks(marks if isinstance(marks, list) else [])
        events = msg.get("events")
        self._apply_events(events if isinstance(events, list) else [])
        if self.batches_seen % PRUNE_EVERY_BATCHES == 0:
            self._prune(slot)

        equity = self._equity()
        if equity > self.peak_equity:
            self.peak_equity = equity
        equity_ratio = equity / self.capital if self.capital > 0 else 1.0

        order_cap = min(self.max_orders, MAX_ORDERS_SELF_CAP)
        planned = self._exit_orders(slot, elapsed, equity_ratio)[:order_cap]
        planned += self._buy_orders(
            slot, elapsed, equity_ratio, order_cap - len(planned)
        )

        orders = []
        for side, mint, amount, lane in planned:
            if amount <= 0 or not _valid_mint(mint):
                continue
            client_id = "o%d" % self.next_client
            self.next_client += 1
            if side == "buy":
                order = {
                    "side": "buy",
                    "client_id": client_id,
                    "mint": mint,
                    "quote_lamports": str(amount),
                    "max_slippage_bps": BUY_SLIPPAGE_BPS,
                }
                self.pending_buy_mints.add(mint)
            else:
                order = {
                    "side": "sell",
                    "client_id": client_id,
                    "mint": mint,
                    "token_amount": str(amount),
                    "max_slippage_bps": SELL_SLIPPAGE_BPS,
                }
                self.pending_sell_mints.add(mint)
            self.pending[client_id] = (side, mint, amount, lane)
            orders.append(order)
        return orders


def main():
    """Speak the protocol: silence for hello/done, one reply per batch."""
    bot = Bot()
    out = sys.stdout
    for line in sys.stdin:
        text = line.strip()
        if not text:
            continue
        try:
            msg = json.loads(text)
        except ValueError:
            continue  # a malformed line earns silence, never a crash
        if not isinstance(msg, dict):
            continue
        kind = msg.get("type")
        if kind == "hello":
            try:
                bot.on_hello(msg)
            except Exception:
                pass
            continue  # hello is answered with silence
        if kind == "done":
            break  # done is answered with silence, then we exit 0
        if kind != "batch":
            continue  # unknown message types earn silence
        seq = msg.get("seq")
        if type(seq) is not int or seq < 0:
            continue  # no trustworthy seq to echo; stay silent
        try:
            orders = bot.on_batch(msg)
        except Exception:
            orders = []  # a strategy bug must never break the protocol
        reply = {"type": "reply", "seq": seq, "orders": orders}
        try:
            out.write(json.dumps(reply, separators=(",", ":")) + "\n")
            out.flush()
        except (BrokenPipeError, OSError):
            return 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
