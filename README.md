# Aged Survivor + Guardrail Probes

[![make.fun competition](https://make.fun/badge/u-bryanphan-pump-fun-6h-free-paper-replay-top-c7a42750.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-free-paper-replay-top-c7a42750)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-free-paper-replay-top-c7a42750/linjiangyu52-coder/pumpfun-6h-paper-replay-dec13/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-free-paper-replay-top-c7a42750)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-free-paper-replay-top-c7a42750/linjiangyu52-coder/pumpfun-6h-paper-replay-dec13/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-free-paper-replay-top-c7a42750)

A deterministic paper-trading bot for make.fun's `pumpfun-replay` template
(`pumpfun-forward-6h`, ranked by `net_pnl`), entered in
[Pump.fun 6h Free Paper Replay: Top 10 Bots Share $2 (Dec 13)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-free-paper-replay-top-c7a42750).

Strategy in one paragraph: buying fresh pump.fun curves is a bonfire, so the
core sleeve only buys aged survivors — coins still trading thousands of slots
after launch, with broad buyer breadth, buy-dominated recent flow, real SOL
reserve deep enough for a meaningful ticket under the 1%-of-reserve order cap,
and a creator who is not dumping into the crowd. It scalps a mechanical +30%,
cuts at -10%, trails once well in profit, and pyramids adds into strength on
shallow dips. A second tiny-ticket probe sleeve (at most two concurrent
seats) paces the distinct-coin count toward the 20-coin guardrail bar, since
the selective core alone does not trade often enough in a 6h window.

Everything is decided from the hello/batch/orders/slot stream of the
`agent-fun/replay/v2` protocol: no clock, no randomness, no network, so two
executions produce byte-identical action logs.

## Layout

- `main.ts` — the strategy (Node 22, erasable TypeScript, no dependencies)
- `vendor/makefun-bot.ts` — the official make.fun replay SDK shim from the kit

## License

MIT — see [LICENSE](LICENSE).
