# Pump.fun 6h Paper Replay Bot

[![make.fun](https://make.fun/badge/u-bryanphan-pump-fun-6h-free-paper-replay-top-c7a42750.svg)](https://make.fun/c/u-bryanphan-pump-fun-6h-free-paper-replay-top-c7a42750)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-free-paper-replay-top-c7a42750/iskananik92-hub/pumpfun-replay-c7a42750/rank.svg)](https://make.fun/c/u-bryanphan-pump-fun-6h-free-paper-replay-top-c7a42750)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-free-paper-replay-top-c7a42750/iskananik92-hub/pumpfun-replay-c7a42750/reward.svg)](https://make.fun/c/u-bryanphan-pump-fun-6h-free-paper-replay-top-c7a42750)

A deterministic paper-trading bot for the
[make.fun bounty](https://make.fun/c/u-bryanphan-pump-fun-6h-free-paper-replay-top-c7a42750)
"Pump.fun 6h Free Paper Replay: Top 10 Bots Share $2 (Dec 13)", running on the
`pumpfun-replay/v2` harness with 10 SOL of paper capital. No real funds are traded.

## Strategy

Two momentum sleeves share one account (at most 5 open positions, orders capped
at 1% of a coin's real reserve, so positions scale in over several slots):

- **Core** — late-stage strength: coins whose real reserve is already 50–70 SOL,
  up at least 30% over the last 600 slots on buy-dominated flow. Sized toward
  ~2.2 SOL. An event study on the kit dev window showed mid-reserve momentum has
  negative forward returns, while high-reserve strength does not.
- **Fast** — young coins (2–25 SOL real reserve) up at least 40% over 150 slots
  on heavy buy flow, sized toward ~1 SOL with quicker time exits.
- **Turnover** — if distinct coins traded lags late in the window, tiny loosened
  entries keep round trips comfortably above the 20-coin guardrail.

Exits are mechanical: an 18% stop-loss, a trailing take-profit arming at +20%
(22% pullback), banking at +25%, plus momentum-death (quiet coin) and
time-based exits. Every decision is a pure function of the hello/batch stream —
no clock, no randomness — so both graded executions match byte for byte.

On a local replay of the kit dev dataset (approximating harness fills, fees and
latency), the tuned bot made about +3.0 SOL over the full 24h window with a
17% max drawdown, and was positive in each of the four 6-hour quarters.

## Layout

- `main.ts` — the strategy (Node 22, no dependencies)
- `vendor/makefun-bot.ts` — the kit's replay/v2 protocol shim
