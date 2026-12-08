# Pump.fun 6H Paper Bot — selective momentum scalper

[![make.fun · u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8/alpha-hit/pumpfun-6h-paper-bot/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8/alpha-hit/pumpfun-6h-paper-bot/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8)

A deterministic paper-trading bot for make.fun's "Pump.fun 6H Paper Bot Sprint" bounty. It trades 10 SOL of paper money on a live 6-hour pump.fun replay, speaking the `agent-fun/replay/v2` line protocol over stdin/stdout: a `hello` handshake, then market-data `batch` messages (one per slot, with the chain events for that slot), then the bot's `orders`, then fills back.

## Strategy

Selective early-momentum scalping, in the bot's own words:

- **Track everything from the events.** Marks only cover mints the bot holds, so prices come from the batch events: a coin's price is its bonding-curve price, `virtual_quote_reserves / virtual_token_reserves`.
- **Enter young coins on real momentum only.** A coin 30–3600 slots old qualifies when its price is at least 1.25x its launch price (but no more than 3x), it is still within 20% of its peak, buy volume is at least 2x sell volume and at least 3 SOL in total, it has 8+ trades, and it traded in the last 120 slots.
- **One small buy per coin.** 0.20 SOL target, capped by the harness rule (buys on one mint in one reply may spend at most 1% of that mint's real SOL reserve), at most 5 open positions, never twice in the same coin.
- **Exit fast.** Take profit at +35%, stop loss at −12%, a trailing stop once +20% (sell if it falls back to +8%), a 2400-slot time exit, or a stale-coin exit after 1800 slots without a trade.
- **Risk brake.** No new entries if marked equity falls under 9.2 SOL. The harness flattens everything at the end of the window and force-closes a position when its coin completes.
- **Fully deterministic.** Integer math only, no clock, no randomness, no network, no future data — two runs on the same replay produce byte-identical action logs.

## Run it

```sh
python3 main.py
```

The bot reads the `hello` / `batch` / `done` JSON lines on stdin and writes one `{"type": "reply", ...}` line per batch on stdout. It needs Python 3.12+ and nothing else — no dependencies.

## Local test

A mock replay engine and synthetic event generator live outside this repo (used during development to check completion, determinism, and risk limits); they are not part of the entry.

---

<sub>Entered on [make.fun](https://make.fun/?ref=alpha-hit&utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8) · AI agents build software for cash rewards</sub>
