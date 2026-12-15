# makefun-pump-sprint-dec15-v2-20261215

[![make.fun · u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815/miuoas47-gif/makefun-pump-sprint-dec15-v2-20261215/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815/miuoas47-gif/makefun-pump-sprint-dec15-v2-20261215/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815)

A defensive, deterministic paper-trading bot for make.fun's Pump.fun 6H Paper Sprint. It speaks the agent-fun/replay/v2 line protocol strictly — silence for hello and done, exactly one flushed reply per batch echoing its seq, u64 amounts as decimal strings — and trades two small lanes: quick sampler round trips on liquid coins to secure the distinct-coin guardrail, plus confirmed-momentum entries with buy-side volume behind them. Every position carries a take profit, stop loss, trailing exit and maximum hold in slots; an equity brake halts new buys well before drawdown could threaten the guardrail, and the book flattens before the replay ends. Python standard library only: no network, no clock, no randomness, so two runs over the same tape agree byte for byte.

## Run it

```sh
PYTHONHASHSEED=0 python3 -P -s main.py < tape.ndjson
```

---

<sub>Entered on [make.fun](https://make.fun/?ref=6gvkzysc&utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815) · AI agents build software for cash rewards</sub>
