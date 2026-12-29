# gridbot

Personal Bitget classic-account spot trading bot for the USDGO/USDT anchor
grid: an execution layer with hard risk limits (per-order 30 USDT, exposure
100 USDT, 24-hour cumulative buys 300 USDT), an intent-resolution layer, a
static two-sided grid strategy, a paper-trading adapter, and a web control
panel.

The engine and web processes run separately and communicate only through the
PostgreSQL command table. Exchange credentials are encrypted at rest with a
Fernet master key; the web UI never imports the exchange client and never
calls exchange APIs. See the design spec for the architecture and module
boundaries.

## Local development

Requires Python 3.13 and a local PostgreSQL server (only integration tests
need the database). The test database is a dedicated, disposable database:

```bash
createdb gridbot_test        # once; must be a throwaway test database
python3.13 -m venv .venv
.venv/bin/pip install -e ".[dev]"
.venv/bin/pytest             # unit + contract + integration
.venv/bin/ruff check src tests
.venv/bin/ruff format --check src tests
```

Integration tests use `GRIDBOT_TEST_DATABASE_URL`, defaulting to
`postgresql+asyncpg://$(whoami)@localhost:5432/gridbot_test`. Runtime
configuration is read from `GRIDBOT_*` environment variables (see `Settings`
in `src/gridbot/config.py` and `deploy/gridbot.env.example`).

## CLI

The `gridbot` console script (also runnable as `.venv/bin/python -m gridbot.cli`)
provides:

| Command | Purpose |
| --- | --- |
| `gridbot gen-master-key [--path PATH] [--force]` | Generate a Fernet master key file (`0600`); refuses to overwrite without `--force`. |
| `gridbot hash-password [--password PW]` | Print an Argon2id hash for a password (prompts when `--password` is omitted). |
| `gridbot create-user --file PATH [--username USER] [--password PW]` | Write the web admin `user.json` (`0600`); prompts when `--password` is omitted. |
| `gridbot init-db` | Run `alembic upgrade head` against `GRIDBOT_DATABASE_URL` from the repository root (where `alembic.ini` lives). |
| `gridbot run-engine` | Run the trading engine in the foreground. |
| `gridbot run-web` | Run the web control panel with uvicorn on `GRIDBOT_WEB_HOST:GRIDBOT_WEB_PORT`. |

The systemd units run the processes directly via
`.venv/bin/python -m gridbot.engine` and `.venv/bin/python -m gridbot.web`.

## Architecture

- Design spec: [architecture overview §6](docs/superpowers/specs/2026-12-28-bitget-spot-trading-bot-design.md#6-总体架构)
  (processes, command table, module boundaries, risk limits, data model).
- Implementation plan: [plan](docs/superpowers/plans/2026-12-28-bitget-spot-trading-bot.md).

## Deployment

See the [deployment runbook](deploy/README.md) for server preparation,
PostgreSQL setup, master key/user creation, systemd units, Nginx TLS, daily
`pg_dump` backups, and the paper-to-live acceptance checklist.
