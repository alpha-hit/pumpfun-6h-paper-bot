#!/usr/bin/env python3
"""Pump.fun 6H Paper Bot -- selective early-momentum scalper.

Line protocol (agent-fun/replay/v2) over stdin/stdout:

  hello -> {"type": "hello", "protocol": "agent-fun/replay/v2", "seed": ...,
            "universe": {...}, "capital": {"lamports": "10000000000"},
            "caps": {"max_open_positions": 5,
                     "max_order_bps_of_real_reserve": 100,
                     "max_orders_per_batch": 16, "shorts": false,
                     "leverage": false},
            "latency_slots": 2,
            "fees": {"protocol_bps_fallback": 95, "creator_bps_fallback": 30,
                     "base_fee_lamports": "5000",
                     "priority_fee_lamports": "100000",
                     "failed_tx_bps": 200}}
  batch -> {"type": "batch", "seq": n, "slot": s, "events": [...],
            "marks": [...], "fills": [...],
            "account": {"cash_lamports": ..., "positions": [...]}}
  done  -> {"type": "done", "seq": n, "reason": "end_of_data", "account": {...}}

The bot answers every batch with one reply line:
  {"type": "reply", "seq": n, "orders": [...]}
Buy:  {"side": "buy", "client_id": "b000001", "mint": "...",
       "quote_lamports": "200000000", "max_slippage_bps": 500}
Sell: {"side": "sell", "client_id": "s000001", "mint": "...",
       "token_amount": "12345", "max_slippage_bps": 1000}

The harness fills orders decided at slot s at slot s + latency_slots
(2 slots). Marks are only sent for mints the bot holds or has pending
orders on, so prices come from the batch events themselves: a coin's
price is its bonding-curve price
virtual_quote_reserves / virtual_token_reserves.

Strategy (original design; fully deterministic -- a pure function of the
batches received so far, integer math only, no clock, no randomness,
no network, no future data):
  * Track every coin from its CreateEvent / TradeEvent stream.
  * Enter a young coin (30..3600 slots old) only on real early momentum:
    price >= 1.25x its launch price but <= 3x, still within 20% of its
    peak, buy SOL >= 2x sell SOL and >= 3 SOL in total, >= 8 trades,
    and a trade in the last 120 slots.
  * One small fixed-size buy per coin (0.20 SOL target, capped by the
    harness rule that buys on one mint in one reply may spend at most
    1% of that mint's real SOL reserve), never more than the open
    position cap, never twice in the same coin.
  * Exit fast: take profit +35%, stop loss -12%, a trailing stop once
    +20% (sell if it falls back to +8%), a 2400-slot time exit, or a
    stale-coin exit after 1800 slots without a trade.
  * Risk brake: stop opening new positions if marked equity falls under
    9.2 SOL. The harness flattens everything at the end of the window,
    and force-closes a position when its coin completes.
"""

import json
import sys

LAMPORTS_PER_SOL = 1_000_000_000

# --- strategy knobs (all in lamports / slots / integer ratios) -------------
TARGET_BUY_LAMPORTS = 200_000_000      # 0.20 SOL per entry
MIN_BUY_LAMPORTS = 20_000_000          # 0.02 SOL (round trips need >= 0.01)
MIN_AGE_SLOTS = 30
MAX_AGE_SLOTS = 3600                   # ~24 min at ~2.5 slots/s
MAX_AGE_SLOTS_LATE = 7200
RECENT_TRADE_SLOTS = 120
MIN_TRADES = 8
MIN_BUY_SOL_LAMPORTS = 3_000_000_000   # 3 SOL of buys since launch
MIN_BUY_SOL_LATE = 1_500_000_000
BUY_DOMINANCE_NUM = 2                  # buy SOL >= 2x sell SOL
BUY_DOMINANCE_NUM_LATE = 3             # late: buy SOL >= 1.5x sell SOL
BUY_DOMINANCE_DEN = 1
BUY_DOMINANCE_DEN_LATE = 2
MOMENTUM_NUM = 5                       # price >= 1.25x launch price
MOMENTUM_DEN = 4
MOMENTUM_NUM_LATE = 23                 # late: price >= 1.15x launch
MOMENTUM_DEN_LATE = 20
MAX_RUNUP_NUM = 3                      # price <= 3x launch price
MAX_RUNUP_DEN = 1
PEAK_HOLD_NUM = 4                      # price >= 0.8x its peak
PEAK_HOLD_DEN = 5
TAKE_PROFIT_NUM = 135                  # +35%
TAKE_PROFIT_DEN = 100
STOP_LOSS_NUM = 88                     # -12%
STOP_LOSS_DEN = 100
TRAIL_ARM_NUM = 120                    # arm trailing stop at +20%
TRAIL_ARM_DEN = 100
TRAIL_EXIT_NUM = 108                   # exit if back to +8%
TRAIL_EXIT_DEN = 100
MAX_HOLD_SLOTS = 2400                  # ~16 min time exit
STALE_EXIT_SLOTS = 1800
EQUITY_BRAKE_LAMPORTS = 9_200_000_000  # stop new entries under 9.2 SOL
LATE_WINDOW_SLOTS = 40000              # relax entry rules after this long
BUY_SLIPPAGE_BPS = 500
SELL_SLIPPAGE_BPS = 1000
CASH_RESERVE_LAMPORTS = 5_000_000      # keep a little cash for tx fees


def to_int(value):
    """Parse a u64 that arrives as a JSON string (or, defensively, a number)."""
    if type(value) is int:
        return value
    return int(str(value))


def price_at_least(vq, vt, b_vq, b_vt, num, den):
    """True when vq/vt >= (num/den) * (b_vq/b_vt), all integer math."""
    return vq * b_vt * den >= b_vq * vt * num


def price_at_most(vq, vt, b_vq, b_vt, num, den):
    """True when vq/vt <= (num/den) * (b_vq/b_vt), all integer math."""
    return vq * b_vt * den <= b_vq * vt * num


class Coin:
    __slots__ = ("mint", "birth_slot", "birth_vq", "birth_vt", "vq", "vt",
                 "rq", "rt", "last_trade_slot", "n_trades", "buy_sol",
                 "sell_sol", "peak_vq", "peak_vt", "complete")

    def __init__(self, mint, slot, vq, vt, rq, rt):
        self.mint = mint
        self.birth_slot = slot
        self.birth_vq = vq
        self.birth_vt = vt
        self.vq = vq
        self.vt = vt
        self.rq = rq
        self.rt = rt
        self.last_trade_slot = slot
        self.n_trades = 0
        self.buy_sol = 0
        self.sell_sol = 0
        self.peak_vq = vq
        self.peak_vt = vt
        self.complete = False

    def note_trade(self, slot, vq, vt, rq, rt, is_buy, sol_amount):
        self.vq = vq
        self.vt = vt
        self.rq = rq
        self.rt = rt
        self.last_trade_slot = slot
        self.n_trades += 1
        if is_buy:
            self.buy_sol += sol_amount
        else:
            self.sell_sol += sol_amount
        # Peak price since launch (compare vq/vt against peak_vq/peak_vt).
        if vq * self.peak_vt > self.peak_vq * vt:
            self.peak_vq = vq
            self.peak_vt = vt


class Entry:
    __slots__ = ("vq", "vt", "slot", "peak_vq", "peak_vt")

    def __init__(self, vq, vt, slot):
        self.vq = vq
        self.vt = vt
        self.slot = slot
        self.peak_vq = vq
        self.peak_vt = vt


class Bot:
    def __init__(self):
        self.cash = 0
        self.max_open_positions = 5
        self.max_order_bps = 100
        self.max_orders = 16
        self.coins = {}            # mint -> Coin
        self.active = set()        # mints young enough to consider entering
        self.entered = set()       # mints we have ever bought (one entry each)
        self.entries = {}          # mint -> Entry (for open positions)
        self.positions = {}        # mint -> token_amount (from account)
        self.pending_buy = {}      # client_id -> mint
        self.pending_sell = {}     # client_id -> mint
        self.order_seq = 0
        self.first_slot = None
        self.distinct_traded = 0

    # -- hello -----------------------------------------------------------
    def on_hello(self, msg):
        capital = msg.get("capital") or {}
        self.cash = to_int(capital.get("lamports", "10000000000"))
        caps = msg.get("caps") or {}
        self.max_open_positions = int(caps.get("max_open_positions", 5))
        self.max_order_bps = int(caps.get("max_order_bps_of_real_reserve", 100))
        self.max_orders = int(caps.get("max_orders_per_batch", 16))

    # -- per-batch state updates -----------------------------------------
    def apply_marks(self, marks):
        for mark in marks or []:
            coin = self.coins.get(mark.get("mint"))
            if coin is None:
                continue
            coin.vq = to_int(mark["virtual_quote_reserves"])
            coin.vt = to_int(mark["virtual_token_reserves"])
            coin.rq = to_int(mark["real_quote_reserves"])
            coin.rt = to_int(mark["real_token_reserves"])

    def apply_events(self, events, slot):
        coins = self.coins
        active = self.active
        for ev in events:
            kind = ev.get("event")
            mint = ev.get("mint")
            if mint is None:
                continue
            if kind == "CreateEvent":
                if mint not in coins:
                    coin = Coin(
                        mint, slot,
                        to_int(ev.get("virtual_quote_reserves", "0")),
                        to_int(ev.get("virtual_token_reserves", "0")),
                        0,
                        to_int(ev.get("real_token_reserves", "0")),
                    )
                    coins[mint] = coin
                    active.add(mint)
                continue
            if kind == "TradeEvent":
                coin = coins.get(mint)
                if coin is None:
                    # No CreateEvent seen (pruned, or replay started mid
                    # life): track from here, birth price is today's price,
                    # so the momentum filter will not fire on it.
                    coin = Coin(
                        mint, slot,
                        to_int(ev.get("virtual_quote_reserves", "0")),
                        to_int(ev.get("virtual_token_reserves", "0")),
                        to_int(ev.get("real_quote_reserves", "0")),
                        to_int(ev.get("real_token_reserves", "0")),
                    )
                    coins[mint] = coin
                coin.note_trade(
                    slot,
                    to_int(ev.get("virtual_quote_reserves", "0")),
                    to_int(ev.get("virtual_token_reserves", "0")),
                    to_int(ev.get("real_quote_reserves", "0")),
                    to_int(ev.get("real_token_reserves", "0")),
                    bool(ev.get("is_buy")),
                    to_int(ev.get("sol_amount", "0")),
                )
                if not coin.complete and mint not in self.entered:
                    active.add(mint)
                continue
            if kind == "CompleteEvent":
                coin = coins.get(mint)
                if coin is not None:
                    coin.complete = True
                    active.discard(mint)

    def apply_fills(self, fills, slot):
        for fill in fills or []:
            client_id = fill.get("client_id")
            self.pending_sell.pop(client_id, None)
            mint = self.pending_buy.pop(client_id, None)
            if mint is None:
                continue
            if fill.get("status") == "filled":
                coin = self.coins.get(mint)
                if coin is not None:
                    self.entries[mint] = Entry(coin.vq, coin.vt, slot)
                    self.entered.add(mint)

    def sync_account(self, account):
        self.cash = to_int((account or {}).get("cash_lamports", self.cash))
        positions = {}
        for pos in (account or {}).get("positions") or []:
            positions[pos["mint"]] = to_int(pos["token_amount"])
        self.positions = positions
        # Drop entry records for closed positions; backfill any position
        # whose buy fill we missed with the current curve price.
        for mint in list(self.entries):
            if mint not in positions:
                del self.entries[mint]
        for client_id, mint in list(self.pending_sell.items()):
            if mint not in positions:
                del self.pending_sell[client_id]
        for mint in positions:
            if mint not in self.entries:
                coin = self.coins.get(mint)
                if coin is not None:
                    self.entries[mint] = Entry(coin.vq, coin.vt,
                                               self.first_slot or 0)
        self.distinct_traded = len(self.entered)

    # -- decisions ---------------------------------------------------------
    def marked_equity(self):
        equity = self.cash
        for mint, tokens in self.positions.items():
            coin = self.coins.get(mint)
            if coin is not None and coin.vt > 0:
                equity += tokens * coin.vq // coin.vt
            # Unknown price: count the position at zero (conservative).
        return equity

    def exit_reason(self, mint, slot):
        """Return a reason string when the open position should close."""
        coin = self.coins.get(mint)
        entry = self.entries.get(mint)
        if coin is None or entry is None:
            return None
        if coin.complete:
            return "complete"
        if slot - coin.last_trade_slot > STALE_EXIT_SLOTS:
            return "stale"
        if slot - entry.slot >= MAX_HOLD_SLOTS:
            return "time"
        # Track the peak price since entry for the trailing stop.
        if coin.vq * entry.peak_vt > entry.peak_vq * coin.vt:
            entry.peak_vq = coin.vq
            entry.peak_vt = coin.vt
        if price_at_least(coin.vq, coin.vt, entry.vq, entry.vt,
                          TAKE_PROFIT_NUM, TAKE_PROFIT_DEN):
            return "take_profit"
        if price_at_most(coin.vq, coin.vt, entry.vq, entry.vt,
                         STOP_LOSS_NUM, STOP_LOSS_DEN):
            return "stop_loss"
        if (price_at_least(entry.peak_vq, entry.peak_vt, entry.vq, entry.vt,
                           TRAIL_ARM_NUM, TRAIL_ARM_DEN)
                and price_at_most(coin.vq, coin.vt, entry.vq, entry.vt,
                                  TRAIL_EXIT_NUM, TRAIL_EXIT_DEN)):
            return "trailing"
        return None

    def entry_ok(self, coin, slot):
        if coin.complete or coin.mint in self.entered:
            return False
        if coin.mint in self.positions:
            return False
        age = slot - coin.birth_slot
        late = (self.first_slot is not None
                and slot - self.first_slot > LATE_WINDOW_SLOTS
                and self.distinct_traded < 20)
        max_age = MAX_AGE_SLOTS_LATE if late else MAX_AGE_SLOTS
        if age < MIN_AGE_SLOTS or age > max_age:
            return False
        if slot - coin.last_trade_slot > RECENT_TRADE_SLOTS:
            return False
        if coin.n_trades < MIN_TRADES:
            return False
        if coin.vt <= 0 or coin.birth_vt <= 0:
            return False
        min_buy = MIN_BUY_SOL_LATE if late else MIN_BUY_SOL_LAMPORTS
        if coin.buy_sol < min_buy:
            return False
        dom_num = BUY_DOMINANCE_NUM_LATE if late else BUY_DOMINANCE_NUM
        dom_den = BUY_DOMINANCE_DEN_LATE if late else BUY_DOMINANCE_DEN
        if coin.buy_sol * dom_den < coin.sell_sol * dom_num:
            return False
        mom_num = MOMENTUM_NUM_LATE if late else MOMENTUM_NUM
        mom_den = MOMENTUM_DEN_LATE if late else MOMENTUM_DEN
        if not price_at_least(coin.vq, coin.vt, coin.birth_vq, coin.birth_vt,
                              mom_num, mom_den):
            return False
        if not price_at_most(coin.vq, coin.vt, coin.birth_vq, coin.birth_vt,
                             MAX_RUNUP_NUM, MAX_RUNUP_DEN):
            return False
        if not price_at_least(coin.vq, coin.vt, coin.peak_vq, coin.peak_vt,
                              PEAK_HOLD_NUM, PEAK_HOLD_DEN):
            return False
        return True

    def buy_size(self, coin):
        """Lamports to spend, respecting the 1%-of-real-reserve cap."""
        allowed = coin.rq * self.max_order_bps // 10000
        size = TARGET_BUY_LAMPORTS
        if size > allowed * 9 // 10:
            size = allowed * 9 // 10
        if size < MIN_BUY_LAMPORTS:
            return 0
        if size > self.cash - CASH_RESERVE_LAMPORTS:
            size = self.cash - CASH_RESERVE_LAMPORTS
        if size < MIN_BUY_LAMPORTS:
            return 0
        return size

    def decide(self, seq, slot):
        orders = []
        # Exits first: a sell in this reply resolves before a buy in the
        # same reply, so the freed position slot is usable.
        sells = 0
        selling = set(self.pending_sell.values())
        for mint in sorted(self.positions):
            tokens = self.positions[mint]
            if tokens <= 0:
                continue
            if mint in selling:
                continue  # an exit order is already in flight for it
            if self.exit_reason(mint, slot) is not None:
                self.order_seq += 1
                sells += 1
                client_id = "s%06d" % self.order_seq
                self.pending_sell[client_id] = mint
                orders.append({
                    "side": "sell",
                    "client_id": client_id,
                    "mint": mint,
                    "token_amount": str(tokens),
                    "max_slippage_bps": SELL_SLIPPAGE_BPS,
                })
        # Entries, only while the risk brake is off.
        open_now = len(self.positions) - sells
        if (self.marked_equity() >= EQUITY_BRAKE_LAMPORTS
                and open_now < self.max_open_positions
                and len(orders) < self.max_orders):
            for mint in sorted(self.active):
                if len(orders) >= self.max_orders:
                    break
                if open_now >= self.max_open_positions:
                    break
                coin = self.coins.get(mint)
                if coin is None:
                    self.active.discard(mint)
                    continue
                if (coin.complete or mint in self.entered
                        or mint in self.positions):
                    self.active.discard(mint)
                    continue
                if slot - coin.birth_slot > MAX_AGE_SLOTS_LATE:
                    self.active.discard(mint)
                    continue
                if slot - coin.last_trade_slot > RECENT_TRADE_SLOTS:
                    self.active.discard(mint)
                    continue
                if not self.entry_ok(coin, slot):
                    continue
                size = self.buy_size(coin)
                if size <= 0:
                    continue
                self.order_seq += 1
                client_id = "b%06d" % self.order_seq
                self.pending_buy[client_id] = mint
                self.entered.add(mint)
                orders.append({
                    "side": "buy",
                    "client_id": client_id,
                    "mint": mint,
                    "quote_lamports": str(size),
                    "max_slippage_bps": BUY_SLIPPAGE_BPS,
                })
                open_now += 1
        return {"type": "reply", "seq": seq, "orders": orders}

    # -- main loop ---------------------------------------------------------
    def run(self, instream, outstream):
        write = outstream.write
        for line in instream:
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except Exception:
                continue
            mtype = msg.get("type")
            if mtype == "hello":
                self.on_hello(msg)
            elif mtype == "batch":
                slot = int(msg.get("slot", 0))
                if self.first_slot is None:
                    self.first_slot = slot
                self.apply_fills(msg.get("fills"), slot)
                self.apply_marks(msg.get("marks"))
                self.apply_events(msg.get("events") or [], slot)
                self.sync_account(msg.get("account"))
                reply = self.decide(int(msg.get("seq", 0)), slot)
                write(json.dumps(reply, separators=(",", ":")))
                write("\n")
                outstream.flush()
            elif mtype == "done":
                break
            # Unknown message types are ignored, never crash the run.


def main():
    bot = Bot()
    bot.run(sys.stdin, sys.stdout)
    sys.stderr.write("pumpfun-6h-paper-bot: run finished\n")


if __name__ == "__main__":
    main()
