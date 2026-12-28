# gridbot

Personal Bitget classic-account spot trading bot: an execution layer with hard
risk limits, an intent-resolution layer, a static two-sided USDGO/USDT grid
strategy, and a read-only web dashboard.

## Development

Requires Python 3.13.

```bash
python3.13 -m venv .venv
.venv/bin/pip install -e ".[dev]"
.venv/bin/pytest
```

Configuration is read from `GRIDBOT_*` environment variables (see
`Settings` in `src/gridbot/config.py`).

The full implementation plan is in
`docs/superpowers/plans/2026-12-28-bitget-spot-trading-bot.md` and the design
spec is in `docs/superpowers/specs/2026-12-28-bitget-spot-trading-bot-design.md`.
