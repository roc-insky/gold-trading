# gridbot

Personal Bitget classic-account spot trading bot. One engine process runs
multiple spot trading pairs at the same time; each pair has its own strategy
config, risk limits, run state and pages. It includes an execution layer with
hard per-pair risk limits (default per-order 30, exposure 100, 24-hour
cumulative buys 300, in the pair's quote currency), an intent-resolution
layer, a spot grid strategy, a paper-trading adapter, and a web control
panel.

The engine and web processes run separately and communicate only through the
PostgreSQL command table. Exchange credentials are encrypted at rest with a
Fernet master key; the web UI never imports the exchange client and never
calls exchange APIs. The default pair is USDGO/USDT (kept from the original
single-pair setup); add more pairs on the `/pairs` page.

Quick tour after `run-engine` + `run-web`:

- `/` — global engine status, account balances, all pairs at a glance.
- `/pairs` — list pairs and add a Bitget spot pair (`BASE/QUOTE`).
- `/pairs/{pair}`, `/strategy?pair=`, `/risk?pair=`, `/orders?pair=`,
  `/intents?pair=` — per-pair detail, configuration, limits and records.
- `/risk` also hosts the global emergency stop and paper/live mode switch;
  switching mode requires every pair stopped with no open robot orders.

Paper mode shares initial balances by asset (`GRIDBOT_PAPER_INITIAL_USDT=100`,
`GRIDBOT_PAPER_INITIAL_USDGO=0` by default), so pairs quoted in other assets
start without funds. See the design spec for the architecture and module
boundaries.

## Local development

Requires Python 3.13 and a local PostgreSQL server (only integration tests
need the database). The test database is a dedicated, disposable database:

```bash
createdb gridbot_test        # once; must be a throwaway test database
python3.13 -m venv .venv
.venv/bin/pip install -e ".[dev]"
.venv/bin/pytest             # unit + contract + integration
.venv/bin/pytest tests/acceptance/   # independent acceptance scenarios
.venv/bin/ruff check src tests
.venv/bin/ruff format --check src tests
```

Integration tests use `GRIDBOT_TEST_DATABASE_URL`, defaulting to
`postgresql+asyncpg://$(whoami)@localhost:5432/gridbot_test`. Runtime
configuration is read from `GRIDBOT_*` environment variables (see `Settings`
in `src/gridbot/config.py` and `deploy/gridbot.env.example`).

`GRIDBOT_ENV` defaults to `development`. Outside development, the web process
refuses to start when `GRIDBOT_SESSION_SECRET` is still the default
`change-me-in-production` or shorter than 32 characters.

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

## Documentation

Start at the structured knowledge base index: [docs/README.md](docs/README.md)
(glossary, architecture & Mermaid flows, API/command protocol, database schema
& state machines, Bitget integration, operations/runbooks, and doc maintenance
conventions).

## Architecture

- Multi-symbol design: [design/multi-symbol-design.md](docs/design/multi-symbol-design.md)
  (processes, command table, module boundaries, per-pair risk limits, data model).
- Page UX spec: [ux/multi-symbol-ux-spec.md](docs/ux/multi-symbol-ux-spec.md).
- Multi-symbol implementation plan and usage guide:
  [plan-multi-pair.md](docs/plan-multi-pair.md).
- Independent acceptance report:
  [qa/multi-pair-acceptance.md](docs/qa/multi-pair-acceptance.md).

These documents live in `docs/` on disk. `docs/` is listed in `.gitignore`, so
they are not tracked in git and do not ship with a fresh clone; ask the project
owner for the workspace copy, or have the owner remove `docs/` from
`.gitignore` if the docs should be versioned.

## Deployment

See the [deployment runbook](deploy/README.md) for server preparation,
PostgreSQL setup, master key/user creation, systemd units, Nginx TLS, daily
`pg_dump` backups, and the paper-to-live acceptance checklist.
