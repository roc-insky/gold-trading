# Bitget 现货交易机器人实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 按已批准的设计实现个人自用的 Bitget 经典账户现货机器人：执行层（统一适配器协议、经典账户适配器、模拟适配器、订单管理与对账）+ 执行层强制的三条硬性上限 + 意图解析层 + USDGO/USDT 静态双边网格策略 + 双进程（引擎 / Web）与部署产物。

**Architecture:** 两个 systemd 服务共享 PostgreSQL：`gridbot-engine` 单 asyncio 进程，是交易状态表的唯一写入者，负责适配器、行情/私有流、策略运行时、意图解析、风控、订单生命周期、对账与命令消费；`gridbot-web`（FastAPI + Jinja2 + HTMX）只读状态表、只写 `commands` 表与会话/用户配置，不 import 交易所客户端。策略是纯状态机，只产出 `Intent`；解析层把意图映射为 `ResolvedAction`；执行层的 `RiskManager` 在数据库事务中锁 `risk_state` 行完成三条上限检查与预占。

**Tech Stack:** Python 3.13（本机 `/opt/homebrew/bin/python3.13` 3.13.18；服务器 3.13.12）、PostgreSQL、SQLAlchemy 2 async + asyncpg + Alembic、httpx、websockets、pydantic-settings、cryptography(Fernet)、argon2-cffi、itsdangerous、FastAPI + uvicorn + Jinja2 + HTMX（本地静态文件，无外网 CDN）、pytest + pytest-asyncio + ruff。

**Spec:** `docs/superpowers/specs/2026-12-28-bitget-spot-trading-bot-design.md`

## Global Constraints

- 金额/数量一律 `Decimal` + PostgreSQL `NUMERIC(28,10)`；禁止 float 参与计算。
- 三条硬性上限只在执行层数据库事务中检查/预占/结算：`per_order_cap=30`、`exposure_cap=100`、`buy_cumulative_cap=300`、`window_hours=24`（默认值）；只约束买入，卖出不占额度；超限整笔拒绝、不自动缩量；所有写入事务先 `SELECT ... FOR UPDATE` 锁 `risk_state` 行。
- 市价买单、市价计划买单一律拒绝；市价卖单、限价卖单、限价计划单允许；限价计划单按 `limit_price × quantity` 占额。
- 默认网格参数：`buy_levels=[(1.0007,25),(1.0006,25),(1.0005,25),(1.0004,25)]`、`profit_ticks=2`、`guard_low=0.9990`、`guard_high=1.0020`、`rearm=true`；卖出价 = 该档净持仓平均买入成本 + `profit_ticks × tick`（向上取整到 tick）。
- 机器人订单 `client_oid` 以 `gbot` 开头（字母数字，长度 36）；外部手工单/充提一律忽略且不告警；带前缀但本地无记录的订单告警不接管。
- 凭证/主密钥不进仓库、不进日志、不进接口响应；Web 不 import 交易所客户端、不调用交易所接口；提现/充币端点不实现。
- 计划委托统一存 `orders.is_plan=true`，子单用 `orders.parent_order_id` 关联父计划单；预占挂在父计划单 `order_id` 上。
- 每个任务：先写失败测试 → 运行确认失败 → 最小实现 → 运行通过 → 提交。本地测试需 PostgreSQL（`GRIDBOT_TEST_DATABASE_URL`，默认 `postgresql+asyncpg://$(whoami)@localhost:5432/gridbot_test`，须是专用一次性测试库）。
- 测试命令统一用 `.venv/bin/pytest`（`.venv` 由 `/opt/homebrew/bin/python3.13 -m venv .venv` 创建）。

## Review Focus

以下 5 类输入/场景是设计的隐含风险点，每个都在指定任务的测试中钉死：

1. 引擎在 `SUBMITTING`/`UNKNOWN` 订单后崩溃重启：重启必须保留预占、按 `client_oid` 查询交易所，不重复下单也不丢预占（Task 11 `test_crash_restart_preserves_submitting_reservation`、Task 18 重启测试）。
2. 限价计划单触发子单与改单：子单成交/取消必须消费或释放父计划单预占；改单增额重新过三条上限、降额立即释放差额（Task 11 计划单测试、Task 10 `test_adjust_reservation_increase_checks_limits_and_decrease_releases`）。
3. 并发/多来源买入与 Web 改额度：WS 成交、定时对账补成交、用户改额度与下单并发时，行锁下不重复计费、不突破上限（Task 10 并发测试与 `test_update_limits_rejects_below_usage`）。
4. 外部手工单/充提/撤单与带 `gbot` 前缀的未知订单：外部活动忽略、孤儿前缀订单告警不接管；用户手工撤单按空档在下次评估重挂（Task 12 对账测试、Task 14 `test_rearm_after_manual_cancel`）。
5. 停止/走锚/紧急停止后不得产生任何新卖单，卖出可用持仓不足必须拒绝：停止后残留基础币保留，不自动卖（Task 15 `test_stop_after_partial_buy_does_not_sell`、Task 13 `test_sell_rejects_insufficient_available_balance`）。

---

### Task 1: 项目骨架、配置、安全工具与日志

**Files:**
- Create: `pyproject.toml`, `.gitignore`, `README.md`, `src/gridbot/__init__.py`, `src/gridbot/config.py`, `src/gridbot/security.py`, `src/gridbot/logging_config.py`
- Test: `tests/unit/test_config.py`, `tests/unit/test_security.py`, `tests/unit/test_logging.py`

**Interfaces:**
- Consumes: 无
- Produces: `Settings`（env 前缀 `GRIDBOT_`，字段：`env, database_url, master_key_file, user_file, session_secret, web_user, web_password_hash, web_host, web_port, cookie_secure, client_oid_prefix, reconcile_period_s=60, command_poll_s=0.5, heartbeat_s=1.0, strategy_eval_s=60.0, market_poll_s=2.0, unknown_order_grace_s=60, paper_initial_usdt=Decimal("100"), paper_initial_usdgo=Decimal("0"), log_level="INFO"`，`get_settings()`）；`security.py`：`hash_password(password: str) -> str`、`verify_password(password_hash: str, password: str) -> bool`、`mask_key(key: str) -> str`、`load_fernet(path: Path) -> Fernet`、`encrypt_payload(fernet: Fernet, data: dict) -> str`、`decrypt_payload(fernet: Fernet, token: str) -> dict`；`logging_config.py`：`configure_logging(level: str, stream: IO[str] | None = None) -> None`。

- [ ] **Step 1: 写失败测试**

`tests/unit/test_config.py`:
```python
def test_settings_env_override(monkeypatch):
    monkeypatch.setenv("GRIDBOT_DATABASE_URL", "postgresql+asyncpg://u:p@h:5432/db")
    monkeypatch.setenv("GRIDBOT_WEB_PORT", "9090")
    s = Settings(_env_file=None)
    assert s.database_url == "postgresql+asyncpg://u:p@h:5432/db"
    assert s.web_port == 9090
    assert s.client_oid_prefix == "gbot"
    assert s.cookie_secure is True
    assert s.paper_initial_usdt == Decimal("100")
```

`tests/unit/test_security.py`:
```python
def test_fernet_roundtrip_and_mask():
    key = Fernet.generate_key()
    f = Fernet(key)
    token = encrypt_payload(f, {"api_key": "AK12345678", "secret": "S"})
    assert "AK12345678" not in token
    assert decrypt_payload(f, token) == {"api_key": "AK12345678", "secret": "S"}
    assert mask_key("AK12345678") == "AK12…5678"

def test_password_hash_verify():
    h = hash_password("s3cret-pass")
    assert verify_password(h, "s3cret-pass") and not verify_password(h, "wrong")
```

`tests/unit/test_logging.py`:
```python
def test_logging_redacts_secret_extras(capsys):
    configure_logging("INFO", stream=sys.stderr)
    logging.getLogger("gridbot.test").info("cfg", extra={"api_key": "AK123", "secret": "SEC456", "passphrase": "PP789"})
    err = capsys.readouterr().err
    assert "AK123" not in err and "SEC456" not in err and "PP789" not in err
    rec = json.loads(err.strip().splitlines()[-1])
    assert rec["level"] == "INFO" and "msg" in rec
```

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/unit/test_config.py tests/unit/test_security.py tests/unit/test_logging.py -v`
Expected: FAIL/collection error（模块不存在）

- [ ] **Step 3: 实现**

- `pyproject.toml`：`requires-python = ">=3.13"`，setuptools 构建，`package-dir = {"" = "src"}`；运行依赖 `fastapi, uvicorn, jinja2, python-multipart, httpx, websockets, sqlalchemy[asyncio], asyncpg, alembic, pydantic-settings, cryptography, argon2-cffi, itsdangerous`；dev 依赖 `pytest, pytest-asyncio, ruff`；`[tool.pytest.ini_options] asyncio_mode = "auto"`、`testpaths = ["tests"]`；`[project.scripts] gridbot = "gridbot.cli:main"`（`cli` 在 Task 22 实现，Task 22 前若入口缺失不影响）。
- `Settings` 用 `pydantic-settings` `SettingsConfigDict(env_prefix="GRIDBOT_", env_file=".env", extra="ignore")`；`get_settings` 用 `functools.lru_cache`。
- `security.py`：`PasswordHasher`（argon2-cffi）默认参数；`mask_key` = 前 4 + `…` + 后 4（长度 ≤ 8 时返回 `"…"`）；`load_fernet` 读取密钥文件；`encrypt_payload` = `fernet.encrypt(json.dumps(data).encode()).decode()`。
- `logging_config.py`：JSON formatter 输出 `ts, level, logger, msg` + 其余 extra；`RedactingFilter` 对 `record.__dict__` 中 key 小写包含 `secret|passphrase|api_key|apikey|sign|password|token|authorization` 的值替换为 `"***"`，并清理 `args` 中含密钥的 dict？至少覆盖 extra；`configure_logging` 清空 root handler、加 StreamHandler + filter + formatter。
- `.gitignore`：`.venv/`、`__pycache__/`、`.env`、`*.key`、`.pytest_cache/`、`.ruff_cache/`。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/unit/test_config.py tests/unit/test_security.py tests/unit/test_logging.py -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add pyproject.toml .gitignore README.md src/gridbot tests/unit
git commit -m "chore: project scaffold, settings, security helpers, redacting JSON logging"
```

---

### Task 2: Domain 类型与精度换算

**Files:**
- Create: `src/gridbot/domain/__init__.py`, `src/gridbot/domain/money.py`, `src/gridbot/domain/types.py`
- Test: `tests/unit/test_money.py`, `tests/unit/test_domain.py`

**Interfaces:**
- Consumes: 无
- Produces:
  - `money.py`：`to_decimal(value: Decimal | int | str) -> Decimal`（float 抛 `TypeError`）、`floor_to_precision(value: Decimal, precision: int) -> Decimal`、`round_price_down(value: Decimal, tick: Decimal) -> Decimal`、`round_price_up(value: Decimal, tick: Decimal) -> Decimal`、`quote_to_quantity(quote_amount: Decimal, price: Decimal, quantity_precision: int) -> Decimal`、`notional(price: Decimal, quantity: Decimal) -> Decimal`。
  - `types.py` 枚举：`Side(buy/sell)`、`OrderType(limit/market)`、`TimeInForce(gtc/ioc/fok)`、`OrderStatus(submitting/open/partially_filled/filled/canceled/rejected/expired/unknown)`、`IntentKind(place_order/cancel_order/replace_order/place_plan_order/cancel_plan_order/modify_plan_order/cancel_orders)`、`IntentStatus(received/submitted/executed/partially_filled/canceled/rejected/failed)`、`RunStatus(stopped/running/paused/guard_triggered/needs_attention)`、`CommandStatus(pending/processing/done/failed)`、`Mode(live/paper)`、`ReservationState(active/consumed/released)`。
  - 数据类：`SymbolRules(symbol, base_asset, quote_asset, price_tick, price_precision, quantity_precision, min_trade_usdt, min_trade_amount, max_limit_amount, max_market_amount)`、`FeeRates(symbol, maker, taker, source, fetched_at)`、`Balance(asset, available, frozen)`（`total` property）、`AccountSnapshot(balances: tuple[Balance,...], fetched_at)`（`balance(asset) -> Balance`）、`Ticker(symbol, last, bid, ask, high_24h, low_24h, ts)`、`BookLevel(price, quantity)`、`OrderBook(symbol, bids, asks, ts)`（`best_bid/best_ask`）、`Trade(symbol, price, quantity, ts)`、`Candle(symbol, ts, open, high, low, close, volume)`、`Trigger(trigger_type, trigger_price)`、`Target(order_ref=None, intent_id=None)`、`CancelFilter(symbol=None, run_id=None, purposes=None)`、`Intent(id, strategy_run_id, created_at, kind, symbol, side=None, order_type=None, quantity=None, quote_amount=None, price=None, time_in_force=None, trigger=None, target=None, purpose="", metadata={})`、`Rejected(code, detail, limit=None, current=None, requested=None, excess=None)`、`OrderRef(order_id, client_oid, exchange_order_id=None)`、`PlaceOrderRequest(order_id, client_oid, symbol, side, order_type, quantity, price=None, time_in_force=GTC, purpose="")`、`CancelOrderRequest(symbol, ref)`、`ReplaceOrderRequest(symbol, ref, new_client_oid, new_price, new_quantity)`、`PlanOrderRequest(order_id, client_oid, symbol, side, order_type, price, quantity, trigger_type, trigger_price, time_in_force=GTC, purpose="")`、`ModifyPlanOrderRequest(symbol, ref, new_price=None, new_quantity=None, new_trigger_price=None)`、`OrderAck(accepted, client_oid, exchange_order_id=None, status=None, error_code=None, error_message=None)`、`OrderState(exchange_order_id, client_oid, symbol, side, order_type, price, quantity, filled_qty, avg_fill_price, fee, fee_currency, status, exchange_status, created_at, updated_at, is_plan=False, trigger_type=None, trigger_price=None, parent_exchange_order_id=None)`、`FillState(exchange_trade_id, exchange_order_id, client_oid, symbol, side, price, quantity, quote_amount, fee, fee_currency, filled_at)`、`MarketEvent(kind, symbol, ticker=None, orderbook=None, trade=None, candle=None)`、`PrivateEvent(kind, order=None, fill=None, balances=None)`、`Capabilities(plan_orders=False, cancel_replace=False, batch_orders=False, ws_private=False, ws_public=True, plan_sub_orders=False)`、`ResolvedOrder(intent_id, symbol, side, order_type, price, quantity, quote_amount, time_in_force, purpose, is_plan=False, trigger=None, grid_level_price=None)`、`PlaceAction(intent_id, order: ResolvedOrder)`、`CancelAction(intent_id, symbol, ref: OrderRef)`、`ReplaceAction(intent_id, symbol, ref: OrderRef, price, quantity)`、`PlacePlanAction(intent_id, order: ResolvedOrder)`、`CancelPlanAction(intent_id, symbol, ref: OrderRef)`、`ModifyPlanAction(intent_id, symbol, ref: OrderRef, price=None, quantity=None, trigger=None)`、`CancelOrdersAction(intent_id, run_id, symbol)`、`Resolution(intent_id, actions=(), rejected=None)`。

- [ ] **Step 1: 写失败测试**

`tests/unit/test_money.py`:
```python
def test_floor_and_round():
    assert floor_to_precision(Decimal("1.00079"), 4) == Decimal("1.0007")
    assert round_price_down(Decimal("1.00079"), Decimal("0.0001")) == Decimal("1.0007")
    assert round_price_up(Decimal("1.00071"), Decimal("0.0001")) == Decimal("1.0008")

def test_quote_to_quantity_and_notional():
    assert quote_to_quantity(Decimal("25"), Decimal("1.0007"), 4) == Decimal("24.9825")
    assert notional(Decimal("1.0007"), Decimal("24.9825")) == Decimal("24.99998775")

def test_to_decimal_rejects_float():
    with pytest.raises(TypeError):
        to_decimal(0.1)
```

`tests/unit/test_domain.py`:
```python
def test_orderbook_best_and_missing_balance():
    ob = OrderBook("USDGO/USDT", (BookLevel(Decimal("1.0008"), Decimal("10")),), (BookLevel(Decimal("1.0009"), Decimal("5")),), datetime.now(timezone.utc))
    assert ob.best_bid == Decimal("1.0008") and ob.best_ask == Decimal("1.0009")
    snap = AccountSnapshot(balances=(), fetched_at=datetime.now(timezone.utc))
    assert snap.balance("USDGO").total == Decimal("0")

def test_intent_is_frozen_and_has_defaults():
    i = Intent(id="i1", strategy_run_id="r1", created_at=datetime.now(timezone.utc), kind=IntentKind.PLACE_ORDER, symbol="USDGO/USDT")
    with pytest.raises(dataclasses.FrozenInstanceError):
        i.symbol = "X"
    assert i.metadata == {}
```

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/unit/test_money.py tests/unit/test_domain.py -v`
Expected: FAIL（模块不存在）

- [ ] **Step 3: 实现**

- `money.py`：用 `Decimal(str(value))`（拒绝 float）；`floor_to_precision` 用 `Decimal("1").scaleb(-precision)` 量化 `ROUND_DOWN`；`round_price_up` 用 `((value / tick).to_integral_value(ROUND_CEILING)) * tick`；`quote_to_quantity` = `floor_to_precision(quote_amount / price, quantity_precision)`，`price <= 0` 抛 `ValueError`。
- `types.py`：全部为 `@dataclass(frozen=True)`（`Intent.metadata` 用 `field(default_factory=dict)`），枚举用 `str, Enum` 且值为小写字符串（与 DB 字符串一致）。`OrderBook.best_bid/best_ask` 空列表返回 `None`。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/unit/test_money.py tests/unit/test_domain.py -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add src/gridbot/domain tests/unit/test_money.py tests/unit/test_domain.py
git commit -m "feat: domain types and decimal money helpers"
```

---

### Task 3: 数据库模型、默认数据、迁移与命令入队

**Files:**
- Create: `src/gridbot/db/__init__.py`, `src/gridbot/db/models.py`, `src/gridbot/db/session.py`, `src/gridbot/db/defaults.py`, `src/gridbot/db/logs.py`, `src/gridbot/db/commands.py`, `alembic.ini`, `migrations/env.py`, `migrations/script.py.mako`, `migrations/versions/0001_initial.py`
- Test: `tests/integration/conftest.py`, `tests/integration/test_db_models.py`, `tests/integration/test_migrations.py`

**Interfaces:**
- Consumes: `domain.types`、`strategy.grid.GridParams` 的默认参数（为避免循环依赖，`defaults.py` 中直接写字面量默认参数 dict）
- Produces:
  - `models.py` 类：`Base`、`StrategyRun`、`StrategyConfig`、`IntentRow`、`Order`、`Fill`、`RiskLimitsRow`、`RiskState`、`Reservation`、`PositionState`、`Command`、`EngineStatus`、`Balance`、`ExchangeCredential`、`SystemLog`、`FeeSnapshot`、`PaperBalance`、`PaperOrder`、`PaperFill`（表名见下）。
  - `session.py`：`create_engine(database_url: str, *, echo: bool = False) -> AsyncEngine`、`create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]`、`session_scope(factory) -> AsyncIterator[AsyncSession]`（自动 commit/rollback）。
  - `defaults.py`：`async def ensure_defaults(session: AsyncSession) -> None`（幂等插入 `risk_limits`、`risk_state`、`engine_status(mode='paper')`、`strategy_configs` 默认网格参数）。
  - `logs.py`：`async def log_system(session, *, level: str, source: str, message: str, detail: dict | None = None) -> None`。
  - `commands.py`：`async def enqueue_command(session, command_type: str, payload: dict) -> str`（生成 UUID，`status='pending'`，commit 由调用方负责或函数内 commit？**函数只 add/flush，不 commit**，调用方事务提交）。
  - 表：`strategy_runs(id, strategy_type, symbol, mode, params_json, status, status_reason, created_at, started_at, stopped_at, updated_at)`；`strategy_configs(id=1, strategy_type, symbol, params_json, updated_at)`；`intents(id, run_id FK, created_at, kind, symbol, side, order_type, quote_amount, quantity, price, payload_json, status, reject_code, reject_detail, resolved_json)`；`orders(id, intent_id FK nullable, run_id FK nullable, mode, client_oid UNIQUE, exchange_order_id, symbol, side, order_type, price, quantity, quote_amount, filled_qty, avg_fill_price, fee, fee_currency, status, exchange_status, purpose, grid_level_price, parent_order_id FK orders.id nullable, is_plan, trigger_json, created_at, updated_at, submitted_at, terminal_at)`；`fills(id, order_id FK, mode, side, exchange_trade_id UNIQUE, price, quantity, quote_amount, fee, fee_currency, filled_at, created_at)`；`risk_limits(id=1, per_order_cap, exposure_cap, buy_cumulative_cap, window_hours, updated_at)`；`risk_state(id=1, updated_at)`；`reservations(id, order_id FK UNIQUE, mode, amount, consumed_amount, state, created_at, released_at)`；`position_state(mode, symbol, robot_qty, robot_cost, updated_at, PK(mode, symbol))`；`commands(id, type, payload_json, status, created_at, started_at, finished_at, result_json, error)`；`engine_status(id=1, heartbeat_at, mode, ws_public_state, ws_private_state, reconcile_state, reconcile_detail, active_run_id, version, last_price, last_bid, last_ask, last_price_at, rate_limit_json)`；`balances(mode, asset, available, frozen, updated_at, PK(mode, asset))`；`exchange_credentials(id=1, api_key_masked, api_key_enc, secret_enc, passphrase_enc, updated_at)`；`system_logs(id BIGSERIAL, ts, level, source, message, detail_json)`；`fee_snapshots(id BIGSERIAL, mode, symbol, maker, taker, source, fetched_at)`；`paper_balances(mode, asset, available, frozen, updated_at, PK(mode, asset))`；`paper_orders(id, client_oid UNIQUE, exchange_order_id, symbol, side, order_type, price, quantity, filled_qty, status, is_plan, trigger_type, trigger_price, parent_exchange_order_id, created_at, updated_at)`；`paper_fills(id BIGSERIAL, exchange_trade_id UNIQUE, order_id, price, quantity, quote_amount, fee, fee_currency, filled_at)`。

- [ ] **Step 1: 写失败测试**

`tests/integration/conftest.py`（核心 fixture）:
```python
@pytest.fixture
async def db_engine():
    url = os.environ.get("GRIDBOT_TEST_DATABASE_URL", "postgresql+asyncpg://localhost:5432/gridbot_test")
    schema = f"t_{uuid4().hex[:10]}"
    admin = create_async_engine(url, isolation_level="AUTOCOMMIT")
    async with admin.connect() as c:
        await c.execute(text(f'CREATE SCHEMA "{schema}"'))
    eng = create_async_engine(url, connect_args={"server_settings": {"search_path": schema}})
    async with eng.begin() as c:
        await c.run_sync(Base.metadata.create_all)
    yield eng
    await eng.dispose()
    async with admin.connect() as c:
        await c.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
    await admin.dispose()

@pytest.fixture
async def session_factory(db_engine):
    return create_session_factory(db_engine)
```

`tests/integration/test_db_models.py`:
```python
async def test_ensure_defaults_is_idempotent(session_factory):
    async with session_factory() as s:
        await ensure_defaults(s); await ensure_defaults(s); await s.commit()
    async with session_factory() as s:
        lim = await s.get(RiskLimitsRow, 1)
        assert (lim.per_order_cap, lim.exposure_cap, lim.buy_cumulative_cap, lim.window_hours) == (Decimal("30"), Decimal("100"), Decimal("300"), 24)
        assert (await s.get(EngineStatus, 1)).mode == "paper"
        cfg = await s.get(StrategyConfig, 1)
        assert cfg.params_json["buy_levels"][0] == {"price": "1.0007", "quote_amount": "25"}

async def test_orders_client_oid_unique(session_factory):
    async with session_factory() as s:
        s.add(make_order("gbot" + "a" * 32, "o1")); await s.commit()
    async with session_factory() as s:
        s.add(make_order("gbot" + "a" * 32, "o2"))
        with pytest.raises(IntegrityError):
            await s.commit()
```

`tests/integration/test_migrations.py`:
```python
def test_alembic_upgrade_head_creates_tables():
    url = os.environ.get("GRIDBOT_TEST_DATABASE_URL", "postgresql+asyncpg://localhost:5432/gridbot_test")
    subprocess.run([".venv/bin/alembic", "upgrade", "head"], env={**os.environ, "GRIDBOT_DATABASE_URL": url}, check=True)
    # 用 asyncpg 查询 information_schema，断言包含全部 18 张表，且 risk_limits 默认值存在
```

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/integration/test_db_models.py tests/integration/test_migrations.py -v`
Expected: FAIL（模块/迁移不存在）

- [ ] **Step 3: 实现**

- SQLAlchemy 2.0 `DeclarativeBase` + `Mapped/mapped_column`；`Numeric(28, 10)`、`JSONB`、`DateTime(timezone=True)`、`server_default=func.now()`；`orders.client_oid` unique index；`fills.exchange_trade_id` unique；`reservations.order_id` unique。
- `alembic/env.py` 从 `Settings().database_url` 取 URL（`GRIDBOT_DATABASE_URL` 优先），async 迁移；`0001_initial.py` 建全部表、索引，并插入默认 `risk_limits`(30/100/300/24)、`risk_state`、`engine_status(mode='paper', ws_*=disconnected, reconcile_state='unknown')`、`strategy_configs` 默认网格参数（JSON 字符串值：`buy_levels` 四档、`profit_ticks:2`、`guard_low:"0.9990"`、`guard_high:"1.0020"`、`rearm:true`）。
- `defaults.py` 用 `ON CONFLICT DO NOTHING` 或先查询再插入，幂等。
- `db/logs.py` `log_system` 只 `add`，不 commit。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/integration/test_db_models.py tests/integration/test_migrations.py -v`
Expected: PASS（需本地 PostgreSQL 已启动，见 Global Constraints）

- [ ] **Step 5: 提交**

```bash
git add src/gridbot/db alembic.ini migrations tests/integration
git commit -m "feat: PostgreSQL models, defaults, alembic initial migration, command enqueue"
```

---

### Task 4: 适配器协议、能力描述、异常与契约测试

**Files:**
- Create: `src/gridbot/execution/__init__.py`, `src/gridbot/execution/protocol.py`
- Test: `tests/support/__init__.py`, `tests/support/fake_adapter.py`, `tests/contract/__init__.py`, `tests/contract/adapter_contract.py`, `tests/contract/test_fake_adapter.py`

**Interfaces:**
- Consumes: `domain.types`、`domain.money`
- Produces: `ExchangeAdapter`（`@runtime_checkable Protocol`，属性 `name: str`、`capabilities: Capabilities`；方法：`async start()`, `async close()`, `async symbol_rules(symbol) -> SymbolRules`, `async fee_rates(symbol) -> FeeRates`, `async account_snapshot() -> AccountSnapshot`, `async ticker(symbol) -> Ticker`, `async orderbook(symbol, depth=5) -> OrderBook`, `async candles(symbol, granularity, limit) -> list[Candle]`, `async place_order(req: PlaceOrderRequest) -> OrderAck`, `async cancel_order(req: CancelOrderRequest) -> OrderAck`, `async replace_order(req: ReplaceOrderRequest) -> OrderAck`, `async place_plan_order(req: PlanOrderRequest) -> OrderAck`, `async cancel_plan_order(req: CancelOrderRequest) -> OrderAck`, `async modify_plan_order(req: ModifyPlanOrderRequest) -> OrderAck`, `async order_info(ref: OrderRef, *, is_plan: bool = False) -> OrderState`, `async open_orders(symbol: str | None = None) -> list[OrderState]`, `async recent_orders(symbol: str, *, start_time: datetime, end_time: datetime, limit: int = 100) -> list[OrderState]`, `async recent_fills(symbol: str | None, *, start_time: datetime, limit: int = 100) -> list[FillState]`, `async plan_sub_orders(ref: OrderRef) -> list[OrderState]`, `def market_stream(symbol: str, channels: Sequence[str]) -> AsyncIterator[MarketEvent]`, `def private_stream() -> AsyncIterator[PrivateEvent]`）；异常 `ExchangeError`、`ExchangeRejected(code, message)`、`ExchangeTransportError`、`RateLimitError`；`CLIENT_OID_PREFIX = "gbot"`、`make_client_oid() -> str`（`"gbot" + uuid4().hex`）；`tests/support/fake_adapter.py` 的 `FakeAdapter`（内存交易所：可控 ticker/orderbook、`fill_order`、`reject_next_place`、`timeout_next_place`、`set_order_state`、私有/公共事件队列）。

- [ ] **Step 1: 写失败测试**

`tests/contract/adapter_contract.py`（mixin，子类提供 `adapter` fixture）:
```python
class AdapterContract:
    @pytest.fixture
    def adapter(self): raise NotImplementedError

    async def test_rules_and_market(self, adapter):
        rules = await adapter.symbol_rules("USDGO/USDT")
        assert rules.symbol == "USDGO/USDT" and rules.price_tick == Decimal("0.0001")
        t = await adapter.ticker("USDGO/USDT"); assert t.symbol == "USDGO/USDT" and t.last > 0
        ob = await adapter.orderbook("USDGO/USDT", 5); assert ob.best_bid and ob.best_ask and ob.best_bid < ob.best_ask

    async def test_place_limit_open_cancel(self, adapter):
        req = PlaceOrderRequest(order_id="o1", client_oid=make_client_oid(), symbol="USDGO/USDT", side=Side.BUY, order_type=OrderType.LIMIT, quantity=Decimal("10"), price=Decimal("1.0005"))
        ack = await adapter.place_order(req)
        assert ack.accepted and ack.exchange_order_id and ack.client_oid == req.client_oid
        assert any(o.client_oid == req.client_oid for o in await adapter.open_orders("USDGO/USDT"))
        cack = await adapter.cancel_order(CancelOrderRequest("USDGO/USDT", OrderRef("o1", req.client_oid, ack.exchange_order_id)))
        assert cack.accepted
        st = await adapter.order_info(OrderRef("o1", req.client_oid, ack.exchange_order_id))
        assert st.status in (OrderStatus.CANCELED, OrderStatus.FILLED)

    async def test_plan_order_lifecycle(self, adapter):
        req = PlanOrderRequest(order_id="p1", client_oid=make_client_oid(), symbol="USDGO/USDT", side=Side.BUY, order_type=OrderType.LIMIT, price=Decimal("1.0004"), quantity=Decimal("10"), trigger_type="market_price", trigger_price=Decimal("1.0003"))
        ack = await adapter.place_plan_order(req); assert ack.accepted
        st = await adapter.order_info(OrderRef("p1", req.client_oid, ack.exchange_order_id), is_plan=True)
        assert st.is_plan and st.status == OrderStatus.OPEN
        m = await adapter.modify_plan_order(ModifyPlanOrderRequest("USDGO/USDT", OrderRef("p1", req.client_oid, ack.exchange_order_id), new_price=Decimal("1.0003")))
        assert m.accepted
        c = await adapter.cancel_plan_order(CancelOrderRequest("USDGO/USDT", OrderRef("p1", req.client_oid, ack.exchange_order_id)))
        assert c.accepted
        assert (await adapter.order_info(OrderRef("p1", req.client_oid, ack.exchange_order_id), is_plan=True)).status in (OrderStatus.CANCELED, OrderStatus.EXPIRED)

    async def test_account_fees_and_fills(self, adapter):
        snap = await adapter.account_snapshot(); assert snap.balance("USDT").total >= 0
        fees = await adapter.fee_rates("USDGO/USDT"); assert fees.maker >= 0 and fees.taker >= 0
        assert isinstance(await adapter.recent_fills("USDGO/USDT", start_time=datetime.now(timezone.utc) - timedelta(days=1)), list)
```

`tests/contract/test_fake_adapter.py`:
```python
class TestFakeAdapterContract(AdapterContract):
    @pytest.fixture
    async def adapter(self):
        a = FakeAdapter(); await a.start(); yield a; await a.close()
```

`tests/support/fake_adapter.py` 需实现 `FakeAdapter` 上述全部协议方法（内存撮合：`fill_order(client_oid, quantity, price)` 产生 `FillState` 并把订单更新为 `PARTIALLY_FILLED/FILLED`、推私有事件；`order_info` 对不存在订单抛 `ExchangeRejected("order_not_found", ...)`；`open_orders` 返回未终态订单含计划单；`plan_sub_orders` 返回子单）。

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/contract/test_fake_adapter.py -v`
Expected: FAIL（模块不存在）

- [ ] **Step 3: 实现**

- `protocol.py`：定义协议、异常、`Capabilities`、`make_client_oid`、`CLIENT_OID_PREFIX`；`ExchangeRejected` 带 `code: str, message: str`。
- `tests/support/fake_adapter.py`：FakeAdapter 全部方法；`FakeAdapter` 的 `symbol_rules` 返回 USDGO/USDT 规则（tick 0.0001、精度 4、minTradeUSDT 1、maxLimit 20_000_000、maxMarket 1_000_000）；`capabilities` 全 True；`account_snapshot` 返回 `balances` dict 的可变副本；提供 `push_market(event)` / `push_private(event)` 队列与 `market_stream`/`private_stream` 生成器。
- 注意：`market_stream`/`private_stream` 为 `async def` 生成器方法（`async for` 使用）；协议里用 `def ... -> AsyncIterator` 声明，实现用 `async def` 生成器也兼容。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/contract/test_fake_adapter.py -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add src/gridbot/execution tests/support tests/contract
git commit -m "feat: exchange adapter protocol, capabilities, errors, contract tests and fake adapter"
```

---

### Task 5: Bitget 传输层（签名、限频、重试、错误映射）

**Files:**
- Create: `src/gridbot/execution/bitget/__init__.py`, `src/gridbot/execution/bitget/auth.py`, `src/gridbot/execution/bitget/transport.py`
- Test: `tests/unit/execution/test_bitget_auth.py`, `tests/unit/execution/test_bitget_transport.py`

**Interfaces:**
- Consumes: `execution.protocol` 异常
- Produces: `auth.py`：`sign(secret, timestamp, method, request_path, query, body) -> str`、`build_headers(api_key, secret, passphrase, timestamp, method, request_path, query, body) -> dict[str, str]`、`ws_sign(secret, timestamp) -> str`；`transport.py`：`TokenBucket(rate: float, burst: int, *, clock=time.monotonic, sleep=asyncio.sleep)`（`async def acquire()`）、`BitgetTransport(base_url="https://api.bitget.com", *, api_key=None, secret=None, passphrase=None, client: httpx.AsyncClient | None = None, clock=time.time, sleep=asyncio.sleep, rate_limiter: TokenBucket | None = None)`；`async def request(method, path, *, params=None, body=None, auth=False, retry=True) -> Any`（返回 `data` 字段；POST 订单调用方传 `retry=False`）；`last_rate_limit: dict[str, str]`；`async def close()`。

- [ ] **Step 1: 写失败测试**

`tests/unit/execution/test_bitget_auth.py`:
```python
def test_sign_matches_prehash_formula():
    expected = base64.b64encode(hmac.new(b"sec", b"1700000000000GET/api/v2/spot/account/assets?asset=USDGO", hashlib.sha256).digest()).decode()
    assert sign("sec", "1700000000000", "GET", "/api/v2/spot/account/assets", "asset=USDGO", "") == expected

def test_headers_include_access_fields():
    h = build_headers("AK", "sec", "PP", "1700000000000", "post", "/api/v2/spot/trade/place-order", "", '{"a":1}')
    assert h["ACCESS-KEY"] == "AK" and h["ACCESS-PASSPHRASE"] == "PP" and h["ACCESS-TIMESTAMP"] == "1700000000000"
    assert h["ACCESS-SIGN"] and h["Content-Type"] == "application/json"

def test_ws_sign():
    assert ws_sign("sec", "1700000000000") == base64.b64encode(hmac.new(b"sec", b"1700000000000GET/user/verify", hashlib.sha256).digest()).decode()
```

`tests/unit/execution/test_bitget_transport.py`（用 `httpx.MockTransport`）:
```python
async def test_public_get_no_auth_and_returns_data():
    seen = {}
    def handler(req): seen.update(headers=dict(req.headers), url=str(req.url)); return httpx.Response(200, json={"code": "00000", "msg": "success", "data": {"serverTime": "1"}})
    t = make_transport(handler)
    assert await t.request("GET", "/api/v2/public/time") == {"serverTime": "1"}
    assert "access-key" not in seen["headers"]

async def test_private_get_signed():
    ... assert seen["headers"]["access-key"] == "AK" and seen["headers"]["access-sign"] == expected

async def test_error_code_raises_rejected():
    t = make_transport(lambda r: httpx.Response(200, json={"code": "40001", "msg": "bad sign"}))
    with pytest.raises(ExchangeRejected) as e: await t.request("GET", "/x", auth=True)
    assert e.value.code == "40001" and "bad sign" in e.value.message

async def test_get_429_retries_then_succeeds():
    calls = []
    def handler(req):
        calls.append(req); return httpx.Response(429, json={"code": "429", "msg": "rate"}) if len(calls) == 1 else httpx.Response(200, json={"code": "00000", "data": [1]})
    sleeps = []
    async def fake_sleep(s): sleeps.append(s)
    t = make_transport(handler, sleep=fake_sleep)
    assert await t.request("GET", "/x") == [1]; assert len(calls) == 2 and sleeps == [0.5]

async def test_post_timeout_not_retried():
    calls = []
    def handler(req): calls.append(req); raise httpx.ReadTimeout("timeout")
    t = make_transport(handler)
    with pytest.raises(ExchangeTransportError): await t.request("POST", "/api/v2/spot/trade/place-order", body={"a": 1}, auth=True, retry=False)
    assert len(calls) == 1

async def test_rate_limit_headers_captured():
    ... handler returns header {"X-Ratelimit-Remaining": "99"}; assert t.last_rate_limit["X-Ratelimit-Remaining"] == "99"
```

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/unit/execution/test_bitget_auth.py tests/unit/execution/test_bitget_transport.py -v`
Expected: FAIL（模块不存在）

- [ ] **Step 3: 实现**

- `sign`：`prehash = f"{timestamp}{method.upper()}{request_path}?{query}{body}"`；`base64(hmac_sha256(secret, prehash))`。
- `build_headers`：`ACCESS-KEY/ACCESS-SIGN/ACCESS-TIMESTAMP/ACCESS-PASSPHRASE/Content-Type: application/json`。
- `BitgetTransport.request`：GET 参数用 `urllib.parse.urlencode` 拼 query（签名用未编码原始 query 字符串，与发送一致）；body 用 `json.dumps(..., separators=(",", ":"))` 作为请求 content 并参与签名；发送用 `client.request(method, url, content=..., headers=...)`；解析 JSON：`code != "00000"` → `ExchangeRejected(code, msg)`；HTTP 429 → `RateLimitError`，5xx/超时/网络异常 → `ExchangeTransportError`；`retry=True` 时最多 3 次尝试、退避 `[0.5, 1.0, 2.0]` 秒（注入的 `sleep`），仅 GET 默认重试；记录响应头中含 `ratelimit`（不区分大小写）的项到 `last_rate_limit`；`auth=True` 时无凭证抛 `RuntimeError`。
- `TokenBucket`：容量 `burst`，每秒补 `rate` 个令牌，`acquire()` 不足时 `sleep` 等待；`BitgetTransport` 若传入则每次请求前 `await rate_limiter.acquire()`。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/unit/execution/test_bitget_auth.py tests/unit/execution/test_bitget_transport.py -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add src/gridbot/execution/bitget tests/unit/execution
git commit -m "feat: Bitget v2 auth, transport, rate limiter and retry policy"
```

---

### Task 6: 经典适配器——行情、交易对规则、账户与费率

**Files:**
- Create: `src/gridbot/execution/bitget/mappings.py`, `src/gridbot/execution/bitget/classic.py`
- Test: `tests/unit/execution/test_classic_market.py`

**Interfaces:**
- Consumes: `BitgetTransport`、`domain.types`
- Produces: `mappings.py`：`to_exchange_symbol(canonical: str) -> str`、`from_exchange_symbol(exchange: str) -> str`（仅对已注册交易对；未注册抛 `ValueError`）、`parse_symbol_rules(data: dict) -> SymbolRules`、`parse_ticker(data: dict) -> Ticker`、`parse_orderbook(data: dict, symbol: str) -> OrderBook`；`classic.py`：`ClassicSpotAdapter(transport: BitgetTransport, *, symbols: Sequence[str] = ("USDGO/USDT",))`，已实现协议方法 `name = "classic"`、`capabilities`、`start/close`（no-op/close transport）、`symbol_rules`、`fee_rates`、`account_snapshot`、`ticker`、`orderbook`、`candles`（后续 Task 7/8 补齐交易、计划委托与流方法）。

- [ ] **Step 1: 写失败测试**

`tests/unit/execution/test_classic_market.py`（fixtures 用上面 curl 得到的真实响应形状）:
```python
SYMBOL_DATA = {"symbol":"USDGOUSDT","baseCoin":"USDGO","quoteCoin":"USDT","minTradeAmount":"0","maxTradeAmount":"900000000000000000000","takerFeeRate":"0.001","makerFeeRate":"0.001","pricePrecision":"4","quantityPrecision":"4","minTradeUSDT":"1","maxLimitOrderValue":"20000000","maxMarketOrderValue":"1000000"}
TICKER_DATA = {"open":"1.0007","symbol":"USDGOUSDT","high24h":"1.0009","low24h":"1.0006","lastPr":"1.0008","bidPr":"1.0008","askPr":"1.0009","ts":"1798432232306"}
BOOK_DATA = {"asks":[["1.0009","151722.7560"]],"bids":[["1.0008","3999427.1688"]],"ts":"1798432234661"}

async def test_symbol_rules_parses_live_shape():
    a = make_classic(lambda req: ok({"symbol":"USDGOUSDT",...}) )  # 路由到 /api/v2/spot/public/symbols
    r = await a.symbol_rules("USDGO/USDT")
    assert r == SymbolRules("USDGO/USDT", "USDGO", "USDT", Decimal("0.0001"), 4, 4, Decimal("1"), Decimal("0"), Decimal("20000000"), Decimal("1000000"))

async def test_ticker_and_orderbook():
    ... assert t.last == D("1.0008") and t.bid == D("1.0008") and t.ask == D("1.0009")
    ob = await a.orderbook("USDGO/USDT", 1); assert ob.best_bid == D("1.0008") and ob.best_ask == D("1.0009")

async def test_account_snapshot_maps_assets():
    ... data=[{"coin":"USDT","available":"99.5","frozen":"0.5"},{"coin":"USDGO","available":"10","frozen":"2"}]
    snap = await a.account_snapshot()
    assert snap.balance("USDT").total == D("100") and snap.balance("USDGO").total == D("12")

async def test_fee_rates_uses_signed_account_endpoint():
    ... 断言请求为 GET /api/v2/common/trade-rate?symbol=USDGOUSDT&businessType=spot 且带 ACCESS-KEY
    fees = await a.fee_rates("USDGO/USDT"); assert fees.maker == D("0") and fees.taker == D("0") and fees.source == "account"

def test_symbol_conversion():
    assert to_exchange_symbol("USDGO/USDT") == "USDGOUSDT" and from_exchange_symbol("USDGOUSDT") == "USDGO/USDT"
```

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/unit/execution/test_classic_market.py -v`
Expected: FAIL

- [ ] **Step 3: 实现**

- `mappings.py`：`parse_symbol_rules` 用 `pricePrecision` 算 `price_tick = Decimal(1).scaleb(-price_precision)`；`max_limit_amount = maxLimitOrderValue`、`max_market_amount = maxMarketOrderValue`（缺失时回退 `maxTradeAmount`）；`parse_ticker` 字段 `lastPr/bidPr/askPr/high24h/low24h/ts`（ts 毫秒转 UTC datetime）；`parse_orderbook` 把字符串对转 `Decimal`；`to_exchange_symbol` 去 `/`，`from_exchange_symbol` 通过模块级注册表（由 `ClassicSpotAdapter(symbols=...)` 注册，或提供 `register_symbol`）。
- `ClassicSpotAdapter`：`symbol_rules` GET `/api/v2/spot/public/symbols?symbol=USDGOUSDT`，取 `data[0]`，缓存到实例；`ticker` GET `/api/v2/spot/market/tickers?symbol=...` 取 `data[0]`；`orderbook` GET `/api/v2/spot/market/orderbook?symbol=...&type=step0&limit={depth}` 取 `data`；`account_snapshot` GET `/api/v2/spot/account/assets`（auth=True）取 `data` 列表映射 `coin/available/frozen`；`fee_rates` GET `/api/v2/common/trade-rate?symbol=USDGOUSDT&businessType=spot`（auth=True），取 `data` 的 `makerFeeRate/takerFeeRate`，`source="account"`；`candles` GET `/api/v2/spot/market/candles` 映射 `Candle`。
- `capabilities = Capabilities(plan_orders=True, cancel_replace=True, batch_orders=True, ws_private=True, ws_public=True, plan_sub_orders=True)`。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/unit/execution/test_classic_market.py -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add src/gridbot/execution/bitget tests/unit/execution/test_classic_market.py
git commit -m "feat: classic Bitget adapter market data, symbol rules, account and fee rates"
```

---

### Task 7: 经典适配器——订单、计划委托、历史与成交（含契约测试）

**Files:**
- Modify: `src/gridbot/execution/bitget/classic.py`、`src/gridbot/execution/bitget/mappings.py`
- Test: `tests/unit/execution/test_classic_trading.py`, `tests/contract/test_classic_adapter.py`, `tests/contract/fake_bitget_server.py`

**Interfaces:**
- Consumes: Task 4 协议、Task 5 传输、Task 6 映射
- Produces: `ClassicSpotAdapter` 补齐 `place_order/cancel_order/replace_order/place_plan_order/cancel_plan_order/modify_plan_order/order_info/open_orders/recent_orders/recent_fills/plan_sub_orders`；`mappings.py` 增加 `map_order_status(raw: str) -> OrderStatus`、`parse_order_state(data: dict, symbol: str, is_plan: bool = False) -> OrderState`、`parse_fill(data: dict, symbol: str) -> FillState`。

- [ ] **Step 1: 写失败测试**

`tests/unit/execution/test_classic_trading.py`:
```python
async def test_place_limit_order_body_and_ack():
    captured = {}
    a = make_classic(lambda req: (captured.update(body=json.loads(req.content)), ok({"orderId": "123", "clientOid": "gbotabc"})))
    ack = await a.place_order(PlaceOrderRequest(order_id="o1", client_oid="gbotabc", symbol="USDGO/USDT", side=Side.BUY, order_type=OrderType.LIMIT, quantity=Decimal("24.9825"), price=Decimal("1.0007")))
    assert ack == OrderAck(True, "gbotabc", "123", OrderStatus.OPEN)
    assert captured["body"] == {"symbol": "USDGOUSDT", "side": "buy", "orderType": "limit", "force": "gtc", "price": "1.0007", "size": "24.9825", "clientOid": "gbotabc"}

async def test_place_market_sell_has_no_price():
    ... assert captured["body"] == {"symbol": "USDGOUSDT", "side": "sell", "orderType": "market", "size": "10", "clientOid": "gbotabc"}

async def test_cancel_order_prefers_client_oid():
    ... body == {"symbol": "USDGOUSDT", "clientOid": "gbotabc"}

async def test_order_info_maps_status_and_fill():
    ... data={"orderId":"123","clientOid":"gbotabc","symbol":"USDGOUSDT","side":"buy","orderType":"limit","price":"1.0007","size":"24.9825","baseVolume":"10","priceAvg":"1.0007","fee":"0","feeCurrency":"USDT","status":"partially_filled","cTime":"1700000000000","uTime":"1700000001000"}
    st = await a.order_info(OrderRef("o1", "gbotabc", "123"))
    assert st.status == OrderStatus.PARTIALLY_FILLED and st.filled_qty == D("10") and st.avg_fill_price == D("1.0007")

async def test_plan_order_place_modify_cancel_bodies():
    ... place body == {"symbol":"USDGOUSDT","side":"buy","orderType":"limit","force":"gtc","price":"1.0004","size":"10","triggerType":"market_price","triggerPrice":"1.0003","clientOid":"gbotabc","planType":"normal"}
    ... modify body == {"orderId":"p123","newPrice":"1.0003","newSize":"10","newTriggerPrice":"1.0002"}
    ... cancel body == {"orderId":"p123"}

async def test_open_orders_includes_plan_orders_and_recent_fills_maps():
    ... unfilled-orders + current-plan-order 两个响应合并，计划单 is_plan=True
    ... fills 响应字段 tradeId/orderId/clientOid/symbol/side/price/size/quoteVolume/fee/feeCurrency/cTime 映射为 FillState
```

`tests/contract/fake_bitget_server.py`：用 `httpx.MockTransport` 维护内存订单表的 Bitget 假服务器（处理 `place-order/cancel-order/orderInfo/unfilled-orders/history-orders/fills/place-plan-order/...`、`symbols/tickers/orderbook/account/assets/trade-rate`）；`tests/contract/test_classic_adapter.py` 用 `ClassicSpotAdapter(BitgetTransport(..., client=httpx.AsyncClient(transport=MockTransport(server))))` 跑 `AdapterContract`。

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/unit/execution/test_classic_trading.py tests/contract/test_classic_adapter.py -v`
Expected: FAIL

- [ ] **Step 3: 实现**

- 端点与请求体按 Step 1 断言实现：`place_order` POST `/api/v2/spot/trade/place-order`（`retry=False`）；`cancel_order` POST `/api/v2/spot/trade/cancel-order`（优先 `clientOid`，否则 `orderId`）；`replace_order` POST `/api/v2/spot/trade/cancel-replace-order`（body `symbol, orderId, newClientOid, newSize, newPrice`）；`place_plan_order` POST `/api/v2/spot/trade/place-plan-order`；`modify_plan_order` POST `/api/v2/spot/trade/modify-plan-order`；`cancel_plan_order` POST `/api/v2/spot/trade/cancel-plan-order`；`order_info` GET `/api/v2/spot/trade/orderInfo?symbol=&orderId=|clientOid=`（is_plan 时改查 `/api/v2/spot/trade/current-plan-order` 并按 clientOid 匹配；找不到抛 `ExchangeRejected("order_not_found", ...)`）；`open_orders` 合并 GET `/api/v2/spot/trade/unfilled-orders` 与 `/api/v2/spot/trade/current-plan-order`；`recent_orders` GET `/api/v2/spot/trade/history-orders`；`recent_fills` GET `/api/v2/spot/trade/fills`；`plan_sub_orders` GET `/api/v2/spot/trade/plan-sub-order?planOrderId=`。
- 状态映射：`init/live → OPEN`、`partially_filled → PARTIALLY_FILLED`、`filled → FILLED`、`canceled → CANCELED`、`rejected → REJECTED`、`expired → EXPIRED`；计划单 `not_triggered → OPEN`、`triggered → OPEN`、`canceled → CANCELED`、`filled → FILLED`；未知状态抛 `ExchangeRejected("unknown_status", raw)`。
- `place_order` 返回 `OrderAck(accepted=True, client_oid=..., exchange_order_id=data["orderId"], status=OrderStatus.OPEN)`；计划单同样 `status=OPEN`。
- 传输错误（`ExchangeTransportError/RateLimitError`）不吞，直接上抛；`ExchangeRejected` 不吞（由 OrderManager 处理）。
- `order_info` 子单（计划单触发后）若响应含 `planOrderId`，映射到 `parent_exchange_order_id`。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/unit/execution/test_classic_trading.py tests/contract/test_classic_adapter.py -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add src/gridbot/execution/bitget tests/unit/execution/test_classic_trading.py tests/contract
git commit -m "feat: classic Bitget adapter orders, plan orders, history, fills and contract tests"
```

---

### Task 8: 经典适配器——WebSocket 公共与私有流

**Files:**
- Create: `src/gridbot/execution/bitget/ws.py`
- Modify: `src/gridbot/execution/bitget/classic.py`
- Test: `tests/unit/execution/test_bitget_ws.py`

**Interfaces:**
- Consumes: `auth.ws_sign`、`mappings`
- Produces: `ws.py`：`PUBLIC_WS_URL = "wss://ws.bitget.com/v2/ws/public"`、`PRIVATE_WS_URL = "wss://ws.bitget.com/v2/ws/private"`、`async def stream_public(subscriptions: Sequence[dict], *, connect=websockets.connect, ping_interval_s: float = 20.0) -> AsyncIterator[dict]`、`async def stream_private(api_key, secret, passphrase, subscriptions, *, connect=..., ping_interval_s=20.0) -> AsyncIterator[dict]`（单连接：登录、订阅、ping/pong、连接关闭或异常时抛 `ExchangeTransportError`）；`ClassicSpotAdapter.market_stream(symbol, channels)` / `private_stream()` 把原始消息映射为 `MarketEvent` / `PrivateEvent`（订单、成交、账户）。

- [ ] **Step 1: 写失败测试**

`tests/unit/execution/test_bitget_ws.py`（`FakeWs` 实现 `async with connect(...) as ws` 的 `send/recv/close`，脚本化消息序列）:
```python
async def test_public_stream_subscribes_and_parses_ticker():
    ws = FakeWs([{"event": "subscribe", "arg": {"channel": "ticker"}}, {"action": "snapshot", "arg": {"instType": "SPOT", "channel": "ticker", "instId": "USDGOUSDT"}, "data": [TICKER_WS_DATA]}])
    a = ClassicSpotAdapter(BitgetTransport(client=httpx.AsyncClient(transport=httpx.MockTransport(...))), connect=lambda url: FakeConnect(ws))
    ev = await anext(a.market_stream("USDGO/USDT", ["ticker"]))
    assert ev.kind == "ticker" and ev.ticker.last == D("1.0008")
    assert json.loads(ws.sent[0]) == {"op": "subscribe", "args": [{"instType": "SPOT", "channel": "ticker", "instId": "USDGOUSDT"}]}

async def test_private_stream_logs_in_then_parses_order_and_fill():
    ws = FakeWs([{"event": "login", "code": 0}, {"event": "subscribe"}, ORDER_MSG, FILL_MSG])
    ... 断言首条发送 {"op": "login", "args": [{"apiKey": "AK", "passphrase": "PP", "timestamp": ..., "sign": ...}]}
    ... 私有流依次产出 kind == "order" / "fill" 的 PrivateEvent，订单映射 OrderState、成交映射 FillState

async def test_stream_raises_transport_error_on_close():
    ... 连接关闭后 anext 抛 ExchangeTransportError
```

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/unit/execution/test_bitget_ws.py -v`
Expected: FAIL

- [ ] **Step 3: 实现**

- `stream_public`：`async with connect(url) as ws:` → 发送订阅 → 循环 `recv()`：JSON 解析；`op == "ping"` 回 `{"op": "pong"}`；`event == "subscribe"`/`"pong"` 跳过；其余 yield dict；`ping_interval_s` 到达时发送 `{"op":"ping"}`（用 `asyncio.wait_for(recv, timeout=...)` 实现定时，或并发 ping task）；`ConnectionClosed`/`OSError` → `raise ExchangeTransportError(...)`。
- `stream_private`：发送登录 `{"op":"login","args":[{"apiKey","passphrase","timestamp":str(ms),"sign":ws_sign(secret, ts)}]}`，等待 `{"event":"login","code":0}`（code != 0 抛 `ExchangeRejected`）；再订阅；之后同公共流。
- `ClassicSpotAdapter.market_stream`：`channels` 支持 `"ticker"`、`"orderbook"`（channel `"books"` 或 `"orderbook"` 按文档核实，映射为 `kind="orderbook"`）、`"trade"`；订阅 arg `{"instType":"SPOT","channel":...,"instId":"USDGOUSDT"}`；解析 `data` 列表为事件（ticker 用 `lastPr/bidPr/askPr/high24h/low24h/ts`；orderbook 用 `asks/bids/ts`；trade 用 `price/size/ts`）。
- `ClassicSpotAdapter.private_stream`：订阅 `order`、`fill` 频道；`arg.channel == "order"` → `OrderState`；`"fill"` → `FillState`（`clientOid` 缺失时用空串）；`"account"` 若文档存在则产出 `PrivateEvent("account", balances=...)`。
- `ClassicSpotAdapter.__init__` 增加可选 `connect` 参数并透传给 `stream_public/stream_private`，便于测试。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/unit/execution/test_bitget_ws.py -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add src/gridbot/execution/bitget tests/unit/execution/test_bitget_ws.py
git commit -m "feat: Bitget public/private WebSocket streams and event mapping"
```

---

### Task 9: PaperAdapter 与模拟账本

**Files:**
- Create: `src/gridbot/execution/paper/__init__.py`, `src/gridbot/execution/paper/adapter.py`
- Test: `tests/contract/test_paper_adapter.py`, `tests/integration/test_paper_adapter.py`, `tests/support/fake_market.py`

**Interfaces:**
- Consumes: `execution.protocol`、`db.models` 的 `PaperBalance/PaperOrder/PaperFill`、`db.session`
- Produces: `PublicMarket` 协议（`symbol_rules/ticker/orderbook/market_stream`，`ClassicSpotAdapter` 满足）；`PaperAdapter(session_factory, market: PublicMarket, *, symbol="USDGO/USDT", initial_usdt=Decimal("100"), initial_usdgo=Decimal("0"), clock=utcnow)`：实现完整 `ExchangeAdapter`（`name="paper"`、`capabilities` 全 True、`start()` 初始化账本并启动撮合任务、`close()` 停止任务；行情方法委托 `market`；`fee_rates` 返回 0/0 `source="paper"`；`account_snapshot` 读 `paper_balances`；`place_order/cancel_order/replace_order/place_plan_order/cancel_plan_order/modify_plan_order/order_info/open_orders/recent_orders/recent_fills/plan_sub_orders` 基于 `paper_orders/paper_fills`；`private_stream` 从内部 `asyncio.Queue` 产出 `PrivateEvent`）。撮合规则：限价买单在 `best_ask <= price` 时以 `price` 全量成交，限价卖单在 `best_bid >= price` 时以 `price` 全量成交；市价单立即按对手价成交；计划单在行情触发条件满足时生成子单（买：`last <= trigger_price`，卖：`last >= trigger_price`），子单为限价单并尝试立即撮合；下单冻结资金/持仓（买单冻结 `price*qty` 计价币，卖单冻结 `qty` 基础币），撤单释放冻结；手续费 0。

- [ ] **Step 1: 写失败测试**

`tests/contract/test_paper_adapter.py`：`TestPaperAdapterContract(AdapterContract)`，fixture 用 `FakeMarket`（见 `tests/support/fake_market.py`：可 `push(event)` 的公共行情源，含 `symbol_rules/ticker/orderbook/market_stream`）+ 临时 schema 的 `session_factory`；`await adapter.start()` 后跑契约。

`tests/integration/test_paper_adapter.py`:
```python
async def test_limit_buy_rests_then_fills_on_ask_touch(paper):
    ack = await paper.place_order(PlaceOrderRequest("o1", make_client_oid(), "USDGO/USDT", Side.BUY, OrderType.LIMIT, Decimal("25"), Decimal("1.0007")))
    assert ack.accepted
    assert (await paper.order_info(OrderRef("o1", ack.client_oid, ack.exchange_order_id))).status == OrderStatus.OPEN
    await paper.feed.push(MarketEvent("ticker", "USDGO/USDT", ticker=Ticker("USDGO/USDT", Decimal("1.0007"), Decimal("1.0007"), Decimal("1.0007"), Decimal("0"), Decimal("0"), now())))
    st = await paper.order_info(OrderRef("o1", ack.client_oid, ack.exchange_order_id)); assert st.status == OrderStatus.FILLED and st.filled_qty == Decimal("25")
    snap = await paper.account_snapshot(); assert snap.balance("USDGO").total == Decimal("25") and snap.balance("USDT").total == Decimal("100") - Decimal("1.0007") * Decimal("25")

async def test_limit_sell_rests_then_fills_on_bid_touch_and_cancel_releases_frozen(...)
async def test_market_sell_fills_at_bid(...)
async def test_plan_order_triggers_child_and_plan_sub_orders(...)
async def test_ledger_and_open_orders_persist_across_restart(...)  # 新 PaperAdapter 同 session_factory，恢复挂单与余额
async def test_private_stream_emits_order_and_fill_events(...)
```

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/contract/test_paper_adapter.py tests/integration/test_paper_adapter.py -v`
Expected: FAIL

- [ ] **Step 3: 实现**

- `PaperAdapter.start`：确保 `paper_balances` 有 USDT=initial_usdt、USDGO=initial_usdgo（仅当行不存在时插入，避免重启重置）；启动 `_matching_task` 消费 `market.market_stream(self.symbol, ["ticker", "orderbook"])`，每个事件调用 `_on_market(event)`（加锁 `asyncio.Lock` 串行化下单/撤单/撮合）；`close` 取消任务。
- 冻结与成交：买单下单 `available -= price*qty; frozen += price*qty`；成交时 `frozen -= price*qty; available += 0`（计价币已扣）、基础币 `available += qty - fee_base`；卖单冻结 `qty` 基础币，成交时 `frozen -= qty`、`available += price*qty`（计价币）；撤单反向释放。余额不足抛 `ExchangeRejected("insufficient_balance", ...)`；未知订单 `ExchangeRejected("order_not_found", ...)`。
- `paper_orders.exchange_order_id` 用 UUID；`client_oid` 唯一；`open_orders` 返回非终态订单（含计划单）；`plan_sub_orders` 返回 `parent_exchange_order_id == 计划单 exchange_order_id` 的子单；`recent_orders`/`recent_fills` 按时间过滤。
- 每次状态变化写 `paper_orders/paper_fills` 并推 `PrivateEvent`（order、fill）；账户余额变化可推 `PrivateEvent("account", balances=...)`（可选）。
- `FakeMarket`：`async def push(event)` 放入队列；`ticker/orderbook` 返回最近一次快照；`market_stream` 从队列 yield。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/contract/test_paper_adapter.py tests/integration/test_paper_adapter.py -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add src/gridbot/execution/paper tests/support/fake_market.py tests/contract/test_paper_adapter.py tests/integration/test_paper_adapter.py
git commit -m "feat: PaperAdapter with persistent simulated ledger and matching"
```

---

### Task 10: RiskManager——三条上限、预占、成本法与滚动窗口

**Files:**
- Create: `src/gridbot/risk/__init__.py`, `src/gridbot/risk/position.py`, `src/gridbot/risk/manager.py`
- Test: `tests/integration/test_risk.py`

**Interfaces:**
- Consumes: `db.models`、`db.session`、`db.logs`、`domain.types`、`domain.money`
- Produces:
  - `position.py`：`PositionState(robot_qty: Decimal, robot_cost: Decimal)`、`apply_buy(state, *, qty_net: Decimal, quote_cost: Decimal) -> PositionState`、`apply_sell(state, *, qty: Decimal) -> PositionState`（平均成本法，卖出按 `robot_cost/robot_qty × qty` 扣减，数量不足时截断到现有数量）。
  - `manager.py`：`RiskLimits(per_order_cap, exposure_cap, buy_cumulative_cap, window_hours)`、`RiskUsage(exposure_used, robot_cost, external_value, active_buy_reserved, window_used, window_filled, window_reserved)`、`RiskRejection(code: str, limit: str, current: Decimal, requested: Decimal, excess: Decimal, detail: str)`、`RiskUpdateResult(ok: bool, rejection: RiskRejection | None, limits: RiskLimits)`、`RiskManager(session_factory, *, clock=utcnow)`，方法：`async get_limits(session) -> RiskLimits`、`async usage(session, *, mode, symbol, reference_price: Decimal | None, now: datetime | None = None) -> RiskUsage`、`async check_and_reserve(session, *, order_id, mode, symbol, notional, reference_price, now=None) -> RiskRejection | None`、`async adjust_reservation(session, *, order_id, new_amount, mode, symbol, reference_price, now=None) -> RiskRejection | None`、`async apply_fill(session, *, order_id, mode, symbol, fill: FillState) -> None`、`async release(session, *, order_id, now=None) -> Decimal`、`async update_limits(new_limits: RiskLimits, *, reference_price: Decimal | None = None, actor: str = "web") -> RiskUpdateResult`。
  - 拒绝码：`risk_per_order_cap`、`risk_exposure_cap`、`risk_buy_cumulative_cap`、`risk_no_balance_snapshot`、`risk_no_reference_price`、`invalid_limits`；`detail` 中文说明含上限名、当前值、本次金额、超出金额。
  - `usage`：`robot_cost` 来自 `position_state`；`external_value = max(balance_total(base) - robot_qty, 0) × reference_price`；`active_buy_reserved = Σ(reservations.amount - consumed_amount, state='active', mode, 买单)`；`window_filled = Σ(fills.quote_amount, mode, side='buy', filled_at > now - window)`；`window_reserved = active_buy_reserved`；`window_used = window_filled + window_reserved`；`exposure_used = robot_cost + external_value + active_buy_reserved`。

- [ ] **Step 1: 写失败测试**

`tests/integration/test_risk.py`（helper：插入 `balances`、默认 limits；`make_buy_fill(order_id, qty, price, fee=0, fee_currency="USDT")`）:
```python
async def test_within_limits_reserves(risk, session_factory):
    r = await risk.check_and_reserve(s, order_id="o1", mode=Mode.PAPER, symbol="USDGO/USDT", notional=D("25"), reference_price=D("1.0008"))
    assert r is None
    u = await risk.usage(s, mode=Mode.PAPER, symbol="USDGO/USDT", reference_price=D("1.0008"))
    assert u.exposure_used == D("25") and u.window_used == D("25")

async def test_per_order_cap_rejects(risk):
    r = await risk.check_and_reserve(s, order_id="o1", mode=Mode.PAPER, symbol="USDGO/USDT", notional=D("30.0001"), reference_price=D("1"))
    assert r.code == "risk_per_order_cap" and r.excess == D("0.0001")

async def test_exposure_cap_includes_external_holdings(risk, session_factory):
    # balances: USDGO 100；reference 1.0008 → external_value 100.08
    r = await risk.check_and_reserve(s, order_id="o1", mode=Mode.PAPER, symbol="USDGO/USDT", notional=D("25"), reference_price=D("1.0008"))
    assert r.code == "risk_exposure_cap" and r.current == D("100.08") and r.excess == D("25.08")

async def test_fill_consumes_reservation_and_updates_cost_basis(risk):
    # reserve 25；apply_fill buy 24.9825 @1.0007 → consumed 24.99998775，position cost 24.99998775，exposure == 24.99998775
    # 再 reserve 25 → exposure 49.99998775

async def test_sell_reduces_exposure_at_average_cost(risk):
    # 买 10@1.0、买 10@1.2 → cost 22；卖 10 → cost 11、qty 10；window_filled 仍为 22（卖出不占额度）

async def test_rolling_window_expires(risk):
    # fill at now-25h quote 100（不计），fill at now-1h quote 200（计）；reserve 100 ok；reserve 1 → risk_buy_cumulative_cap
    # clock 前进 23h 后 now-1h 的 fill 滑出窗口 → reserve 1 ok

async def test_unfilled_reservation_counts_regardless_of_age(risk):
    # reservation created_at now-30h 仍 active → window_used 包含 25

async def test_concurrent_reserve_respects_exposure_cap(risk, session_factory):
    # 两个 session 并发 check_and_reserve 60（cap 100，空仓）→ 恰一个成功、一个 risk_exposure_cap

async def test_adjust_reservation_increase_checks_limits_and_decrease_releases(risk):
    # reserve 25；adjust to 40（cap 30）→ risk_per_order_cap；adjust to 20 → active 20；consumed 10 时 adjust to 15 → active 5

async def test_update_limits_rejects_below_usage_and_audits(risk):
    # exposure_used 80；new exposure_cap 70 → ok False, rejection.code == "risk_exposure_cap"，limits 不变
    # new limits 合法 → ok True，system_logs 有一条 source="audit" 记录 old/new

async def test_missing_snapshot_or_reference_price_rejects(risk):
    # 无 balances 行 → risk_no_balance_snapshot；reference_price None → risk_no_reference_price
```

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/integration/test_risk.py -v`
Expected: FAIL

- [ ] **Step 3: 实现**

- 所有 `check_and_reserve/adjust_reservation/apply_fill/release` 先 `SELECT * FROM risk_state WHERE id=1 FOR UPDATE`（同一 session 事务内），保证串行化；调用方负责事务提交/回滚。
- `check_and_reserve`：读 limits；读 position_state、balances、reservations、fills；按 Global Constraints 检查 `notional ≤ per_order_cap`、`exposure_used + notional ≤ exposure_cap`、`window_used + notional ≤ buy_cumulative_cap`；全部通过才插入 `reservations(order_id, mode, amount=notional, consumed_amount=0, state='active')`；任一失败返回 `RiskRejection` 不写任何行。
- `adjust_reservation`：锁行后找 active reservation；`new_amount < consumed_amount` → 视为非法（`invalid_limits` 或截断到 consumed）；增加时对差额按 `check_and_reserve` 同规则检查（per-order 用 `new_amount` 对 `per_order_cap`）；减少时直接更新 `amount`；若 `new_amount == consumed_amount` 置 `state='consumed'`。
- `apply_fill`：锁行；若是买单，`active = amount - consumed_amount`，`consumed_inc = min(fill.quote_amount, active)`，更新 `consumed_amount`；更新/插入 `position_state`（`apply_buy` 用 `qty_net = fill.quantity - (fee if fee_currency == base else 0)`、`quote_cost = fill.quote_amount + (fee if fee_currency == quote else 0)`；`apply_sell` 用 `qty = fill.quantity`）。
- `release`：active reservation 置 `released`、`released_at=now`，返回释放金额；无 active 返回 0。
- `update_limits`：新事务锁行，按 `reference_price` 计算当前 usage（`reference_price` 为 None 时只计 `robot_cost + active_buy_reserved`，外部持仓按 0）；检查 `new.exposure_cap >= exposure_used` 且 `new.buy_cumulative_cap >= window_used`，否则返回 `RiskUpdateResult(ok=False, rejection=..., limits=旧值)`；通过则更新 `risk_limits` 并写 `system_logs(level="INFO", source="audit", message="risk_limits_updated", detail={"old":..., "new":..., "actor": actor})`。
- 金额比较用 Decimal 精确比较（`>`/`<=`），`excess = used + notional - cap`。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/integration/test_risk.py -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add src/gridbot/risk tests/integration/test_risk.py
git commit -m "feat: risk manager with hard caps, reservations, cost basis and rolling window"
```

---

### Task 11: OrderManager——生命周期、幂等、部分成交、计划单、恢复

**Files:**
- Create: `src/gridbot/execution/orders.py`
- Test: `tests/integration/test_orders.py`

**Interfaces:**
- Consumes: `ExchangeAdapter`、`RiskManager`、`db.models`、`domain.types`
- Produces: `OrderOutcome(ok: bool, order_id: str | None = None, status: OrderStatus | None = None, error_code: str | None = None, error_message: str | None = None)`；`OrderManager(adapter, risk, session_factory, *, clock=utcnow, unknown_order_grace_s: int = 60)` 方法：
  - `async place(action: PlaceAction | PlacePlanAction, *, run_id: str, mode: Mode, reference_price: Decimal | None) -> OrderOutcome`（风险拒绝 → `ok=False, error_code=rejection.code`；交易所拒绝 → `error_code=exchange code`；超时 → `error_code="transport_unknown"`，订单 `UNKNOWN` 保留预占）
  - `async cancel(action: CancelAction | CancelPlanAction, *, mode: Mode) -> OrderOutcome`
  - `async replace(action: ReplaceAction, *, run_id, mode, reference_price) -> OrderOutcome`（顺序：取消旧单成功后下新单；旧单取消失败则返回失败；新单是新 `orders` 行）
  - `async modify_plan(action: ModifyPlanAction, *, mode, reference_price) -> OrderOutcome`
  - `async cancel_run_orders(action: CancelOrdersAction, *, mode: Mode) -> list[OrderOutcome]`
  - `async cancel_all_orders(*, mode: Mode, symbol: str | None = None) -> list[OrderOutcome]`
  - `async apply_order_state(state: OrderState, *, mode: Mode, parent_order_id: str | None = None) -> str | None`（返回本地 order id；可按 client_oid 找到本地单；找不到且给了 parent_order_id 时创建子单行；终态时释放剩余预占（计划单子单终态释放父单预占）、更新关联 intent 状态）
  - `async apply_fill(fill: FillState, *, mode: Mode) -> str | None`（按 `exchange_trade_id` 幂等；更新订单成交量/均价/状态、调 `risk.apply_fill`、更新 intent 状态）
  - `async recover_unknown(*, mode: Mode, now: datetime | None = None) -> int`（对 `SUBMITTING`/`UNKNOWN` 且 `updated_at` 超过 `unknown_order_grace_s` 的订单：查 `order_info`；找到则 `apply_order_state`；查无且超宽限期则置 `REJECTED`、释放预占、写审计日志；`SUBMITTING` 未超宽限期跳过）

- [ ] **Step 1: 写失败测试**

`tests/integration/test_orders.py`（用 `FakeAdapter` + 默认 limits + balances；helper `manager(adapter)`、`buy_action(notional=25, price=1.0007)`）:
```python
async def test_place_limit_buy_reserves_and_opens(...):
    out = await om.place(buy_action(), run_id="r1", mode=Mode.PAPER, reference_price=D("1.0008"))
    assert out.ok and out.status == OrderStatus.OPEN
    # orders: 1 行 SUBMITTING→OPEN，client_oid 以 gbot 开头；reservation active 25；adapter 收到 PlaceOrderRequest

async def test_risk_rejection_leaves_no_order_or_reservation(...):
    # cap 不足 → out.error_code == "risk_exposure_cap"；orders/reservations 均为 0 行

async def test_exchange_rejection_releases_reservation(...):
    adapter.reject_next_place("40008", "insufficient balance")
    out = await om.place(...); assert not out.ok and out.error_code == "40008"
    # order REJECTED；reservation released

async def test_timeout_marks_unknown_and_recover(...):
    adapter.timeout_next_place(); out = await om.place(...)
    assert out.error_code == "transport_unknown"; order UNKNOWN, reservation active
    # 时钟 +61s，adapter 无此单 → recover_unknown() == 1 → order REJECTED, reservation released, ���计日志
    # 另测：adapter 有该单 OPEN → recover_unknown → order OPEN, exchange_order_id 写入, 预占保留

async def test_partial_fill_consumes_reservation_and_updates_intent(...):
    # place → apply_fill(qty 9.993, quote 10) → order PARTIALLY_FILLED, filled_qty 9.993, reservation consumed 10
    # apply_fill 剩余 → FILLED；reservation consumed 全量；position cost 24.99998775；intent status executed

async def test_apply_fill_is_idempotent(...):
    # 同一 exchange_trade_id 应用两次 → fills 1 行、filled_qty 不变、预占只消耗一次

async def test_cancel_releases_remaining_reservation(...):
    # open buy → cancel → adapter cancel 调用；order_info 返回 canceled → order CANCELED, reservation released

async def test_plan_order_child_fill_consumes_parent_reservation(...):
    # place_plan buy limit 1.0007 qty 24.9825 trigger 1.0008 → is_plan=True, reservation active
    # apply_order_state(child FILLED, parent_exchange_order_id=plan_exchange_id) → 子单行 parent_order_id=父单
    # 子单 fill quote 10 → 父单 reservation consumed 10；子单终态 → 父单 FILLED，剩余预占释放

async def test_modify_plan_increase_checks_limits_decrease_releases(...):
    # plan 25；modify 到 40 → error_code "risk_per_order_cap"（per_order 30），reservation 仍 25
    # modify 到 20 → reservation amount 20 active 20

async def test_replace_cancels_old_and_places_new(...):
    # replace → 旧单 CANCELED/释放，新单 OPEN + 新预占；adapter.cancel_order 与 place_order 各一次

async def test_cancel_run_orders_and_cancel_all(...):
    # r1 两单、r2 一单、一张 plan；cancel_run_orders(r1) 只撤 r1；cancel_all 撤剩余

async def test_crash_restart_preserves_submitting_reservation(...):
    # 直接插入 SUBMITTING 订单 + active reservation（模拟崩溃前已占额未发出）
    # 新 OrderManager.recover_unknown(now=+61s)：adapter 无此单 → REJECTED + 释放；有此单 OPEN → OPEN + 预占保留
```

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/integration/test_orders.py -v`
Expected: FAIL

- [ ] **Step 3: 实现**

- 下单事务（顺序是硬要求）：开启 session → 锁 `risk_state`（通过 `risk.check_and_reserve` 内部锁）→ 生成 `order_id=uuid4`、`client_oid=make_client_oid()` → 插入 `orders(status=SUBMITTING, ...)` → `risk.check_and_reserve`；拒绝则 rollback 返回 `OrderOutcome(False, error_code=rejection.code, error_message=rejection.detail)`；通过则 commit。然后调用 `adapter.place_order/place_plan_order`（`PlaceOrderRequest` 由 `ResolvedOrder` 构造）。
  - 成功：新事务更新 `exchange_order_id`、`status=OPEN`（若 ack.status 为终态则用 ack）、`submitted_at`；若此时订单已被 WS 推进到终态则不降级（条件更新：仅当 `status IN (SUBMITTING, UNKNOWN, OPEN)` 才置 OPEN）。
  - `ExchangeRejected`：新事务置 `REJECTED`、`terminal_at`、`exchange_status=code`、`risk.release`、更新 intent；返回 `error_code=code`。
  - `ExchangeTransportError/RateLimitError`：新事务置 `UNKNOWN`、`submitted_at`；预占保留；返回 `transport_unknown`。
- `apply_order_state`：按 client_oid 查订单（`SELECT ... FOR UPDATE`），找不到且 `parent_order_id` 提供时创建子单（继承父单 run_id/mode/symbol/purpose/grid_level_price/is_plan=False，状态取 state.status，exchange_order_id、filled_qty 等）；更新状态/成交量/均价/fee/terminal_at；若为终态：对普通单 `risk.release(order_id)`；对子单 `risk.release(parent_order_id)` 并更新父单状态（FILLED→FILLED，否则 CANCELED/EXPIRED）；更新关联 intent 状态（FILLED→executed，PARTIALLY_FILLED→partially_filled，CANCELED/EXPIRED/REJECTED 且 filled_qty>0→partially_filled，否则 canceled/failed）。`plan` 父单 `triggered` 等非终态保持 OPEN。
- `apply_fill`：按 `exchange_trade_id` 查 `fills` 是否已存在，存在直接返回；按 client_oid（或 exchange_order_id）找订单；插入 fill；更新订单 `filled_qty += qty`、`avg_fill_price` 加权平均、`fee +=`、状态（`filled_qty >= quantity` → FILLED，否则 PARTIALLY_FILLED；若订单已终态但收到迟到成交仍应用并修正）；调用 `risk.apply_fill(session, order_id=parent_order_id or order.id, mode, symbol, fill)`（子单成交记到父单预占）；更新 intent 状态。整个在一个事务中，锁 `risk_state`。
- `cancel`：按 target 找订单；调 `adapter.cancel_order` 或 `cancel_plan_order`；成功后调 `adapter.order_info` 拿最新状态并 `apply_order_state`；若 `order_info` 仍 OPEN 则不释放预占（等 WS/对账）；若 adapter 抛 `ExchangeRejected("order_not_found")` 视为已不存在 → 置 CANCELED 并释放。
- `modify_plan`：找计划单；新名义金额 = (new_price or old_price) × (new_quantity or old_quantity)；事务内 `risk.adjust_reservation(order_id, new_amount, ...)`；拒绝则返回 `error_code=rejection.code`；通过则调 `adapter.modify_plan_order`，成功后更新订单 price/quantity/trigger_json 与 reservation；失败则回滚 reservation 调整（重新 adjust 回旧金额）。
- `replace`：先 `cancel(CancelAction(...))`，成功后再 `place(PlaceAction(...))`；新单 `client_oid` 新生成。
- `cancel_run_orders`：查 run 的非终态订单（含计划单），逐个取消；`cancel_all_orders` 查 mode 下所有非终态订单逐个取消（先普通单后计划单）。
- `recover_unknown`：查 `status IN (SUBMITTING, UNKNOWN)` 且 `updated_at <= now - grace` 的订单；调 `adapter.order_info`；`ExchangeRejected("order_not_found")` → 置 REJECTED、释放、写 `system_logs(source="audit", message="unknown_order_expired")`；其他异常忽略（下轮重试）。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/integration/test_orders.py -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add src/gridbot/execution/orders.py tests/integration/test_orders.py
git commit -m "feat: order manager with hard-cap reservations, idempotent fills, plan orders and recovery"
```

---

### Task 12: Reconciler——对账、外部活动、差异告警与恢复

**Files:**
- Create: `src/gridbot/execution/reconciler.py`
- Test: `tests/integration/test_reconciler.py`

**Interfaces:**
- Consumes: `ExchangeAdapter`、`OrderManager`、`db.models`
- Produces: `ReconcileResult(ok: bool, warnings: tuple[str, ...], orders_updated: int, fills_added: int, orphans: tuple[str, ...])`；`Reconciler(adapter, orders, session_factory, *, clock=utcnow, period_s=60)`：`async reconcile(*, mode: Mode, symbol: str | None = None, trigger: str = "periodic") -> ReconcileResult`。

- [ ] **Step 1: 写失败测试**

`tests/integration/test_reconciler.py`（FakeAdapter + PG；helper 插入本地订单/预占）:
```python
async def test_reconcile_updates_local_open_order_and_backfills_fills(...):
    # 本地 OPEN qty 25；adapter 上该单已 FILLED 且 recent_fills 返回一笔 → reconcile ok
    # 本地 order FILLED、fills 1 行、reservation consumed、position_state 更新

async def test_missing_local_order_canceled_and_released(...):
    # 本地 OPEN（有 exchange_order_id）；adapter.order_info 抛 order_not_found → order CANCELED、预占释放、warnings 为空

async def test_local_submitting_never_found_marked_rejected(...):
    # 本地 SUBMITTING 无 exchange_order_id；查无 → REJECTED、预占释放

async def test_external_orders_ignored_without_warning(...):
    # adapter.open_orders 含手工单 client_oid "manual123" → 不建本地行、warnings 为空、result.ok True

async def test_orphan_prefixed_order_warns(...):
    # adapter.open_orders 含 client_oid "gbot"+hex 但本地无记录 → warnings 非空、orphans 含该 client_oid、不建本地行

async def test_manual_user_cancel_is_normal_terminal(...):
    # 本地 OPEN；adapter 返回 CANCELED（用户手工撤单）→ order CANCELED、预占释放、warnings 为空

async def test_plan_sub_orders_discovered_and_parent_settled(...):
    # 本地 plan 单 OPEN；adapter.plan_sub_orders 返回子单 FILLED（parent_exchange_order_id=plan 的 exchange id）+ fill
    # 子单行创建、parent_order_id 指向父单、fill 应用到父单预占、父单终态 FILLED、剩余预占释放、position 更新

async def test_adapter_error_returns_not_ok(...):
    # adapter.open_orders 抛 ExchangeTransportError → ok False、warnings 非空

async def test_balances_snapshot_updated(...):
    # adapter.account_snapshot 返回 USDT 100 / USDGO 5 → balances 两行 upsert（按 mode）
```

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/integration/test_reconciler.py -v`
Expected: FAIL

- [ ] **Step 3: 实现**

- `reconcile` 流程（任何 adapter 异常捕获为 `ReconcileResult(ok=False, warnings=(str(e),), ...)`，写 `system_logs`）：
  1. `open_orders = await adapter.open_orders(symbol)`；`recent = await adapter.recent_orders(symbol, start_time=now-24h, end_time=now)`（若 symbol 为 None，用配置的 symbol 列表；v1 单 symbol，调用方传 symbol）。
  2. 本地非终态订单（mode，含计划单）按 client_oid 建映射；对每个本地单：若在 exchange 开放列表中 → `orders.apply_order_state(state, mode=mode)`；否则 `adapter.order_info(ref, is_plan=is_plan)`：找到 → apply；`ExchangeRejected("order_not_found")` → 置 CANCELED（有 exchange_order_id）或 REJECTED（无），释放预占；其他异常上抛由外层捕获。
  3. 孤儿检测：exchange 开放单 + recent 中 `client_oid.startswith(CLIENT_OID_PREFIX)` 且本地无记录 → 加入 warnings/orphans，不创建本地行；无前缀订单忽略。
  4. 计划单子单：对本地非终态计划单调用 `adapter.plan_sub_orders(ref)`，对每个子单：按 client_oid 找本地子单，找不到则 `orders.apply_order_state(child, mode=mode, parent_order_id=parent.id)`；子单状态与成交通过 `apply_order_state`/fills 回填。
  5. 成交回填：`fills = await adapter.recent_fills(symbol, start_time=now-24h)`，对每笔 fill 若本地 orders 能按 client_oid/exchange_order_id 匹配 → `orders.apply_fill(fill, mode=mode)`；无本地订单的 fill（外部）忽略。
  6. 资产快照：`snap = await adapter.account_snapshot()` → upsert `balances`（mode+asset）。
  7. 返回结果；`orders_updated`、`fills_added` 统计。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/integration/test_reconciler.py -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add src/gridbot/execution/reconciler.py tests/integration/test_reconciler.py
git commit -m "feat: reconciler with external-order filtering, orphan warnings and plan sub-order settlement"
```

---

### Task 13: IntentResolver——校验、换算、映射与策略政策

**Files:**
- Create: `src/gridbot/resolver/__init__.py`, `src/gridbot/resolver/resolver.py`
- Test: `tests/unit/test_resolver.py`

**Interfaces:**
- Consumes: `domain.types`、`domain.money`
- Produces: `ResolveContext(run_id: str, mode: Mode, rules: SymbolRules, capabilities: Capabilities, balances: AccountSnapshot, refs: Mapping[str, OrderRef], last_price: Decimal | None)`；`IntentResolver(*, clock=utcnow)`：`resolve(intent: Intent, ctx: ResolveContext) -> Resolution`；拒绝码：`symbol_mismatch`、`missing_side`、`missing_order_type`、`price_not_on_tick`、`missing_price`、`invalid_quantity`、`below_min_trade_usdt`、`below_min_trade_amount`、`above_max_order_amount`、`market_buy_not_allowed`、`plan_buy_must_be_limit`、`missing_trigger`、`unsupported_capability`、`order_ref_not_found`、`insufficient_available_balance`、`invalid_replace`、`invalid_cancel`、`invalid_intent`。`resolve` 是纯函数（不访问 DB），每个 `ResolvedAction` 的 `ResolvedOrder` 已含 `grid_level_price`（从 purpose 前缀 `grid_buy:`/`grid_sell:` 解析，解析失败为 None）。

- [ ] **Step 1: 写失败测试**

`tests/unit/test_resolver.py`（helper `ctx()` 返回默认 USDGO/USDT 规则、全能力、USDT 100/USDGO 0 余额、空 refs；`intent(**kw)` 构造 `place_order`）:
```python
def test_limit_buy_by_quote_amount_converts_quantity():
    res = r.resolve(intent(side=Side.BUY, order_type=OrderType.LIMIT, quote_amount=D("25"), price=D("1.0007"), purpose="grid_buy:1.0007"), ctx())
    a = res.actions[0]; assert isinstance(a, PlaceAction)
    assert a.order.quantity == D("24.9825") and a.order.quote_amount == D("24.99998775") and a.order.grid_level_price == D("1.0007")

def test_quantity_buy_uses_given_quantity():
    ... quantity=D("10"), price=D("1.0007") → quantity 10, quote_amount == D("10.007")

def test_market_buy_rejected_and_market_sell_allowed():
    assert r.resolve(intent(side=Side.BUY, order_type=OrderType.MARKET, quantity=D("1")), ctx()).rejected.code == "market_buy_not_allowed"
    res = r.resolve(intent(side=Side.SELL, order_type=OrderType.MARKET, quantity=D("1")), ctx_with(usdgo=D("10")))
    assert isinstance(res.actions[0], PlaceAction)

def test_plan_buy_must_be_limit_and_trigger_required():
    ... place_plan_order buy order_type=MARKET → rejected "plan_buy_must_be_limit"
    ... place_plan_order buy LIMIT 无 trigger → rejected "missing_trigger"
    ... place_plan_order buy LIMIT + trigger → PlacePlanAction

def test_price_must_be_on_tick():
    ... price=D("1.00075") → rejected.code == "price_not_on_tick"

def test_quantity_floored_and_min_checks():
    ... quantity=D("0.00019") → invalid_quantity（floor 到 0）
    ... quote_amount=D("0.9"), price=D("1") → below_min_trade_usdt
    ... price=D("1"), quantity=D("20000001") → above_max_order_amount

def test_sell_rejects_insufficient_available_balance():
    ... sell quantity=D("5"), 余额 USDGO available 4.9 → rejected.code == "insufficient_available_balance"

def test_cancel_uses_refs_and_rejects_missing():
    ... target=Target(order_ref="grid_buy:1.0007")，refs 有映射 → CancelAction(ref=...)
    ... 无映射 → rejected "order_ref_not_found"

def test_cancel_orders_maps_to_run_scope():
    ... kind=CANCEL_ORDERS → CancelOrdersAction(run_id=intent.strategy_run_id, symbol=...)

def test_capability_check():
    ... ctx(capabilities=Capabilities(plan_orders=False)) + place_plan_order → rejected "unsupported_capability"

def test_replace_and_modify_plan_validate_price_and_quantity():
    ... replace_order target 存在 + price/quantity → ReplaceAction；price 非 tick → price_not_on_tick
    ... modify_plan_order 无任何新值 → invalid_intent；有 new_price → ModifyPlanAction

def test_symbol_mismatch():
    ... intent.symbol="BTC/USDT" → rejected "symbol_mismatch"
```

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/unit/test_resolver.py -v`
Expected: FAIL

- [ ] **Step 3: 实现**

- 校验顺序：symbol 匹配 → kind 支持/能力（place_plan/cancel_plan/modify_plan 需 `capabilities.plan_orders`；replace 需 `cancel_replace`；cancel_orders 需任意）→ side/order_type → 市价买单政策（普通单 `side=buy & order_type=market` → `market_buy_not_allowed`；计划单买 `order_type!=limit` → `plan_buy_must_be_limit`；计划单需 trigger，trigger_price 对齐 tick）→ 价格对齐 tick（`price % tick == 0`；`price > 0`）→ 数量：给定 quantity 则 `floor_to_precision`，否则 `quote_to_quantity(quote_amount, price, rules.quantity_precision)`；`quantity > 0` → 名义金额 = `notional(price, quantity)`；校验 `min_trade_usdt`、`min_trade_amount`（>0 时）、`max_limit_amount`/`max_market_amount`（市价用 `max_market_amount`）→ 卖出可用持仓（`ctx.balances.balance(rules.base_asset).available >= quantity`；市价卖用 quantity）→ 目标解析（`target.order_ref` 查 `ctx.refs`；`target.intent_id` 查 `ctx.refs`；`CancelOrders` 用 `intent.strategy_run_id` 与 symbol）→ 生成 `ResolvedOrder`（`quote_amount` 为实际名义金额；`time_in_force` 默认 `GTC`）。
- `ReplaceAction`：目标存在；new price 对齐 tick；new quantity floor 且 > 0；`ResolvedOrder` 用于新单（`ReplaceAction.price/quantity` 即新值）。`ModifyPlanAction`：至少一个新值；非 None 的 price/quantity/trigger 校验同上。
- `CancelAction/CancelPlanAction`：需要 target 能解析。
- 拒绝时 `Resolution(intent_id=intent.id, rejected=Rejected(code, detail))`，`detail` 为中文可读说明。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/unit/test_resolver.py -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add src/gridbot/resolver tests/unit/test_resolver.py
git commit -m "feat: intent resolver with rounding, capability and policy validation"
```

---

### Task 14: 策略协议与 USDGO/USDT 静态双边网格状态机

**Files:**
- Create: `src/gridbot/strategy/__init__.py`, `src/gridbot/strategy/protocol.py`, `src/gridbot/strategy/grid.py`
- Test: `tests/unit/test_grid_strategy.py`

**Interfaces:**
- Consumes: `domain.types`、`domain.money`
- Produces:
  - `protocol.py`：`OrderView(id, client_oid, purpose, side, price, quantity, filled_qty, avg_fill_price, status, grid_level_price, is_plan, created_at)`、`FillView(order_id, side, price, quantity, fee, fee_currency, grid_level_price, filled_at)`、`StrategyView(run_id, symbol, status, params, tick_size, quantity_precision, last_price, best_bid, best_ask, orders, fills)`、`StrategyDecision(intents: tuple[Intent, ...], guard_triggered: bool = False)`。
  - `grid.py`：`GridLevel(price: Decimal, quote_amount: Decimal)`、`GridParams(buy_levels: tuple[GridLevel, ...], profit_ticks: int = 2, guard_low: Decimal = Decimal("0.9990"), guard_high: Decimal = Decimal("1.0020"), rearm: bool = True)`（`GridParams.default() -> GridParams` 返回默认四档；`from_dict(dict) -> GridParams` 接受字符串/Decimal 并校验：非空、价格正且互异、金额 >0、`guard_low < guard_high`、`profit_ticks >= 0`，失败抛 `ValueError`；`to_dict() -> dict` 字符串化 Decimal）、`GridStrategy(symbol, tick_size, quantity_precision, *, clock=utcnow)`（`strategy_type = "usdgo_anchor_grid"`、`default_params() -> GridParams` 返回 `GridParams.default()`、`plan(view: StrategyView) -> StrategyDecision`、`price_key(price) -> str` 与 purpose 格式 `grid_buy:{price}` / `grid_sell:{price}`）。`plan` 是纯函数：仅根据 `view` 推导档位状态；`status != RUNNING` 返回空决策；`last_price` 出保护区间 → 返回 `StrategyDecision((cancel_orders intent,), guard_triggered=True)`。

- [ ] **Step 1: 写失败测试**

`tests/unit/test_grid_strategy.py`（helper `view(**overrides)` 构造默认 running、last 1.0008、best_ask 1.0009、无订单/成交；`order(...)`、`fill(...)` 构造视图）:
```python
def test_default_params_and_dict_roundtrip():
    p = GridParams.default()
    assert [str(l.price) for l in p.buy_levels] == ["1.0007", "1.0006", "1.0005", "1.0004"]
    assert GridParams.from_dict(p.to_dict()) == p

def test_start_places_buy_below_best_ask():
    d = grid.plan(view())
    assert [i.purpose for i in d.intents] == ["grid_buy:1.0007", "grid_buy:1.0006", "grid_buy:1.0005", "grid_buy:1.0004"]
    assert all(i.kind == IntentKind.PLACE_ORDER and i.side == Side.BUY and i.quote_amount == D("25") for i in d.intents)

def test_level_not_below_best_ask_is_skipped():
    d = grid.plan(view(best_ask=D("1.0006")))
    assert [i.purpose for i in d.intents] == ["grid_buy:1.0005", "grid_buy:1.0004"]

def test_filled_buy_creates_sell_at_profit_ticks():
    v = view(orders=(order(purpose="grid_buy:1.0007", status=FILLED, filled_qty=D("24.9825"), avg_fill_price=D("1.0007"), grid_level_price=D("1.0007")),),
             fills=(fill(side=BUY, price=D("1.0007"), quantity=D("24.9825"), grid_level_price=D("1.0007")),))
    d = grid.plan(v)
    sell = [i for i in d.intents if i.purpose == "grid_sell:1.0007"][0]
    assert sell.side == Side.SELL and sell.price == D("1.0009") and sell.quantity == D("24.9825")
    assert not any(i.purpose == "grid_buy:1.0007" for i in d.intents)

def test_partial_fill_waits_for_terminal():
    # 活跃买单 PARTIALLY_FILLED + 部分成交 → 不产生该档卖单，也不重复买
    # 买单 CANCELED（剩余撤单）且 filled_qty>0 → 产生卖单

def test_sell_filled_rearms_buy_when_rearm_true():
    # 买 fill + 卖 fill（同档），净持仓 0，无活跃单 → 重新产生 grid_buy:1.0007
    # rearm=False → 不重新挂买

def test_rearm_after_manual_cancel():
    # 买单 CANCELED 且无成交（用户手工撤单）→ 下次评估重新产生 grid_buy:1.0007（空档）

def test_guard_breach_cancels_and_flags():
    for price in (D("0.9989"), D("1.0021")):
        d = grid.plan(view(last_price=price))
        assert d.guard_triggered and len(d.intents) == 1 and d.intents[0].kind == IntentKind.CANCEL_ORDERS

def test_non_running_status_produces_no_intents():
    for st in (RunStatus.PAUSED, RunStatus.STOPPED, RunStatus.GUARD_TRIGGERED, RunStatus.NEEDS_ATTENTION):
        assert grid.plan(view(status=st)).intents == ()

def test_base_fee_reduces_net_sell_quantity():
    # buy fill qty 10 fee 0.01 fee_currency=USDGO → 卖单 quantity == D("9.99")；卖出价仍按成本（quote 10/1.0）算
```

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/unit/test_grid_strategy.py -v`
Expected: FAIL

- [ ] **Step 3: 实现**

- `plan(view)`：
  - `view.status != RUNNING` → `StrategyDecision(())`。
  - `last_price < guard_low or last_price > guard_high` → `StrategyDecision((Intent(id=uuid, strategy_run_id=view.run_id, created_at=now, kind=CANCEL_ORDERS, symbol=view.symbol, purpose="guard"),), guard_triggered=True)`。
  - 活跃订单 = `status in (SUBMITTING, OPEN, PARTIALLY_FILLED, UNKNOWN)`；按 purpose 索引活跃买单/卖单。
  - 每档：`level_fills = [f for f in view.fills if f.grid_level_price == level.price]`；`buy_fills`/`sell_fills`；`net_qty = Σ(buy.quantity - (fee if fee_currency == base else 0)) - Σ(sell.quantity)`；`buy_cost = Σ(buy.price*buy.quantity + (fee if fee_currency == quote else 0))`；`avg_cost = buy_cost / gross_buy_qty_net`（分母用净买入数量；无净买入时 0）。若 `net_qty > 0` 且无活跃卖单 → 卖意图：`quantity = floor_to_precision(net_qty, view.quantity_precision)`、`price = round_price_up(avg_cost + profit_ticks * tick, tick)`、`purpose = f"grid_sell:{key}"`；若 `quantity <= 0` 不发。若 `net_qty <= 0` 且无活跃买单且无活跃卖单 → 买意图：仅当 `level.price < best_ask`（best_ask 为 None 时也发？为安全不挂：`best_ask is not None and level.price < best_ask`）、`rearm` 不限制（rearm 仅控制卖出后是否重挂——用 `net_qty <= 0` 时若上一笔卖单已成交且 `rearm=False` → 不重挂：通过检查 `sell_fills` 非空且 `rearm=False` 跳过）；`purpose = f"grid_buy:{key}"`、`quote_amount = level.quote_amount`。
  - `price_key(price) = format(price.quantize(tick), "f")`（如 `"1.0007"`）。
  - `Intent` 的 `id = str(uuid4())`、`created_at = now`（用注入 clock 便于测试；`GridStrategy(..., clock=utcnow)`）。
- 说明：`rearm=False` 判定 = 该档存在已成交卖单（`sell_fills` 非空）→ 不重挂买；首次启动无卖单仍挂买。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/unit/test_grid_strategy.py -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add src/gridbot/strategy tests/unit/test_grid_strategy.py
git commit -m "feat: pure USDGO/USDT static two-sided grid strategy state machine"
```

---

### Task 15: StrategyRuntime——意图流水线、拒绝退避、走锚、启停与重启恢复

**Files:**
- Create: `src/gridbot/engine/__init__.py`, `src/gridbot/engine/runtime.py`
- Test: `tests/integration/test_runtime.py`

**Interfaces:**
- Consumes: `ExchangeAdapter`、`IntentResolver`、`OrderManager`、`RiskManager`、`GridStrategy`、`db.models`、`db.logs`
- Produces: `StrategyRuntime(session_factory, adapter, resolver, orders, risk, grid, rules: SymbolRules, *, clock=utcnow, eval_interval_s: float = 0.5, risk_backoff_s: int = 60, exchange_backoff_base_s: float = 2.0, exchange_backoff_max_s: float = 60.0)` 方法：`async refresh_balances(mode) -> AccountSnapshot`、`async start(params: GridParams, mode: Mode, symbol: str) -> str`（返回 run_id；无行情或已有 RUNNING/PAUSED run 抛 `RuntimeError`；先取消该 symbol/mode 下本机器人遗留未完成订单再建新 run）、`async pause(run_id: str | None = None) -> None`、`async resume(run_id: str | None = None) -> None`、`async stop(run_id: str | None = None) -> None`（取消本 run 全部挂单，置 STOPPED，不卖持仓）、`async emergency_stop(mode: Mode) -> list[OrderOutcome]`（所有非 STOPPED run 置 STOPPED，撤销 mode 下全部机器人订单，审计）、`async ack_guard(run_id: str | None = None) -> None`、`async on_market(ticker: Ticker) -> None`（更新最新行情，节流评估）、`async on_order_event(state: OrderState, mode: Mode) -> None`（调 `orders.apply_order_state` → 刷新余额 → 清风险退避 → 评估）、`async on_fill_event(fill: FillState, mode: Mode) -> None`（调 `orders.apply_fill` → 刷新余额 → 清风险退避 → 评估）、`async evaluate(*, force: bool = False) -> None`、`async resume_after_restart(*, mode: Mode, reconcile_ok: bool) -> None`、`async active_run() -> StrategyRun | None`、`set_degraded(degraded: bool) -> None`。

- [ ] **Step 1: 写失败测试**

`tests/integration/test_runtime.py`（FakeAdapter + PG + 默认 limits + 余额 USDT 100；helper `make_runtime(adapter)`、`set_ticker(runtime, last, bid, ask)`；`await runtime.refresh_balances(Mode.PAPER)` 初始化余额快照）:
```python
async def test_start_places_grid_buys_and_persists_intents(...):
    await runtime.on_market(Ticker("USDGO/USDT", D("1.0008"), D("1.0008"), D("1.0009"), D("0"), D("0"), now()))
    run_id = await runtime.start(GridStrategy.default_params(), Mode.PAPER, "USDGO/USDT")
    # run RUNNING；orders 4 张 OPEN，各 25 名义；intents 4 行 status submitted；reservations 4 行 active

async def test_buy_fill_places_sell_at_profit_ticks(...):
    # 对第一档买单 adapter.fill_order(...) 后调 runtime.on_fill_event → 出现 grid_sell:1.0007，price 1.0009，qty 24.9825

async def test_risk_rejection_backoff_and_retry(...):
    # 余额/敞口只够 2 档（e.g. exposure_cap=50）→ 2 张 OPEN，2 条 intent rejected(risk_exposure_cap)
    # 再来 5 次 ticker 事件 → 无新 intent（不逐 tick 重试）
    # 时钟 +61s，evaluate(force=True) → 新增尝试（仍被拒或通过）

async def test_config_rejection_marks_needs_attention(...):
    # params 含非 tick 价格 1.00075 → resolver 拒绝 price_not_on_tick → run NEEDS_ATTENTION，无订单

async def test_guard_breach_cancels_all_and_stops(...):
    # start 后 on_market(last=0.9989) → 所有挂单 CANCELED、run GUARD_TRIGGERED、无卖单；再 tick 不再产生 intent

async def test_stop_after_partial_buy_does_not_sell(...):
    # 部分成交后 stop → 剩余撤单、run STOPPED、无 sell 订单、position robot_qty > 0 保留

async def test_pause_keeps_orders_and_resume_replaces_missing_sell(...):
    # pause → 不产生新 intent、挂单仍在；手动把已挂卖单置 CANCELED（模拟用户撤单）；resume → 补挂卖单

async def test_exchange_rejections_three_times_needs_attention(...):
    # adapter 连续拒绝 place（40008）3 次（时钟前进越过退避）→ run NEEDS_ATTENTION，status_reason 含 40008

async def test_external_holdings_not_sold(...):
    # 余额 USDGO 100（外部持仓），机器人只买 1 档并成交 → 卖单数量只等于本 run 买入净量，不是 100+

async def test_emergency_stop_cancels_all_and_stops_runs(...):
    # 开 2 run/多单场景 → emergency_stop → 所有非终态订单 CANCELED、run STOPPED、无卖单、审计日志

async def test_resume_after_restart(...):
    # 建 RUNNING run + 订单；新 runtime.resume_after_restart(mode, reconcile_ok=True) → 补挂缺失档位
    # reconcile_ok=False → run NEEDS_ATTENTION
```

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/integration/test_runtime.py -v`
Expected: FAIL

- [ ] **Step 3: 实现**

- 内存状态：`_degraded: bool = False`、`_ticker: Ticker | None`、`_last_eval: datetime | None`、`_risk_backoff: dict[(run_id, purpose), datetime]`、`_exchange_reject_count: dict[(run_id, purpose), int]`、`_exchange_backoff_until: dict[(run_id, purpose), datetime]`、`_last_reject_log: dict[(run_id, purpose, code), datetime]`。
- `active_run()`：最近一条 `status != STOPPED` 的 run（`GUARD_TRIGGERED`/`NEEDS_ATTENTION` 仍是活动 run，需 `ack_guard`/`start` 处理；`start` 额外校验不允许已有 RUNNING/PAUSED run）。
- `evaluate(force=False)`：若 `self._degraded` 为真直接返回；取活动 RUNNING run；无则返回；非 force 且 `now - _last_eval < eval_interval_s` 返回；`_last_eval = now`；从 DB 读该 run 的 orders/fills 构造 `StrategyView`（tick_size/quantity_precision 来自 `rules`，last/best_bid/best_ask 来自 `_ticker`，status 来自 run）；`decision = grid.plan(view)`；若 `guard_triggered` → 执行取消意图并置 run `GUARD_TRIGGERED`、写 `system_logs`，然后返回；否则对每个 intent 调 `_handle_intent(run, intent, force)`。
- `_handle_intent`：
  - 若 purpose 在风险退避且 `now < backoff_until` 且非 force → 跳过；若在交易所退避且 `now < backoff_until` → 跳过。
  - 插入 `intents` 行（`status=received`，payload_json 为意图字段）；构造 `ResolveContext`（balances 从 DB `balances` 表读 mode 快照、refs 从 run 的订单：active 按 purpose、所有按 intent_id 映射 `OrderRef`、rules、capabilities、last_price）；`res = resolver.resolve(intent, ctx)`。
  - 拒绝：更新 intent `rejected` + code/detail；若 code == `insufficient_available_balance` → 风险退避 60s（不转 needs_attention，等余额刷新）；否则 → `mark_needs_attention(run, f"{code}: {detail}")`；写日志（同因 60s 去重）。
  - 通过：更新 intent `submitted`、`resolved_json={"actions":[...]}`；依次执行 actions：`PlaceAction/PlacePlanAction` → `orders.place`；`CancelAction/CancelPlanAction` → `orders.cancel`；`ReplaceAction` → `orders.replace`；`ModifyPlanAction` → `orders.modify_plan`；`CancelOrdersAction` → `orders.cancel_run_orders`。
  - 结果处理：成功 → 清退避与计数，更新 intent `executed`（或保持 submitted 等成交回报）；`risk_*` → 设风险退避 `now+60s`、intent `rejected`、日志去重；`transport_unknown` → 不设退避（订单 UNKNOWN 在视图里算活跃，不会重复发）；其他 exchange 拒绝 → 计数 +1、退避 `min(base*2**count, max)`，`count >= 3` → `mark_needs_attention`；intent `failed`。
- `on_market`：更新 `_ticker`；若活动 RUNNING run 存在 → `await evaluate(force=False)`。
- `on_order_event/on_fill_event`：调 `orders.apply_order_state/apply_fill`；`await refresh_balances(mode)`；清空该 run 的风险退避；`await evaluate(force=True)`（成交/订单终态时立即评估；force 仅忽略节流与风险退避，不忽略 degraded 与交易所退避）。
- `refresh_balances(mode)`：`snap = await adapter.account_snapshot()`；upsert `balances`（按 mode 覆盖现有行：先查所有资产，更新/插入；返回快照）。
- `start`：校验无 RUNNING/PAUSED run、`_ticker` 非 None；`params` 校验；`orders.cancel_all_orders(mode=mode, symbol=symbol)` 取消遗留订单；创建 `StrategyRun(status=RUNNING, params_json=params.to_dict(), started_at=now)`；写 `system_logs(source="strategy", message="strategy_started")`；`await refresh_balances(mode)`；`await evaluate(force=True)`；返回 run_id。
- `pause`：活动 run 置 PAUSED、写日志；`resume`：PAUSED → RUNNING、`refresh_balances`、`evaluate(force=True)`；`stop`：取消该 run 所有未完成订单（`cancel_run_orders`）、置 STOPPED、`stopped_at`、写日志；`emergency_stop(mode)`：所有非 STOPPED run 置 STOPPED（reason "emergency_stop"）、`orders.cancel_all_orders(mode=mode)`、写审计日志；`ack_guard`：活动 run 若 GUARD_TRIGGERED/NEEDS_ATTENTION → 置 STOPPED、reason "acknowledged"、取消其订单。
- `mark_needs_attention(run, reason)`：置 NEEDS_ATTENTION、status_reason、写 `system_logs(level="WARNING", source="strategy")`。
- `resume_after_restart`：取活动 run；无则返回；若 status == RUNNING 且 `reconcile_ok` → `refresh_balances`、`evaluate(force=True)`；若 status == RUNNING 且 not reconcile_ok → `mark_needs_attention`；PAUSED 保持；GUARD_TRIGGERED/NEEDS_ATTENTION 保持。
- 走锚取消意图执行：构造 `Intent(kind=CANCEL_ORDERS, strategy_run_id=run.id, symbol=run.symbol, purpose="guard")` 走正常解析/执行路径（`CancelOrdersAction`）。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/integration/test_runtime.py -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add src/gridbot/engine tests/integration/test_runtime.py
git commit -m "feat: strategy runtime with intent pipeline, rejection backoff, guard and restart recovery"
```

---

### Task 16: 引擎进程装配——网关、心跳、启动恢复与主循环

**Files:**
- Create: `src/gridbot/engine/market.py`, `src/gridbot/engine/private.py`, `src/gridbot/engine/app.py`, `src/gridbot/engine/__main__.py`
- Test: `tests/integration/test_engine_app.py`

**Interfaces:**
- Consumes: `ClassicSpotAdapter`、`PaperAdapter`、`BitgetTransport`、`StrategyRuntime`、`Reconciler`、`OrderManager`、`RiskManager`、`IntentResolver`、`GridStrategy`、`db.models`、`db.defaults`、`db.session`
- Produces:
  - `market.py`：`MarketSnapshot(ticker: Ticker | None, orderbook: OrderBook | None, ws_state: str, updated_at: datetime | None)`；`MarketDataGateway(adapter, symbol, *, poll_s=2.0, clock=utcnow)`：`async start()`、`async stop()`、`async refresh_once()`（REST ticker/orderbook 兜底）、`snapshot() -> MarketSnapshot`；内部任务消费 `adapter.market_stream(symbol, ["ticker", "orderbook"])`，断线指数退避（1,2,4,8,16,30s）重连，断线期间每 `poll_s` 秒 REST 刷新，重连成功调用 `on_reconnect()` 回调；每次 ticker 更新调用 `on_tick(ticker)` 回调。
  - `private.py`：`PrivateGateway(adapter, *, on_event, on_reconnect, clock=utcnow)`：`async start()/stop()`；消费 `adapter.private_stream()`，断线退避重连，重连成功调用 `on_reconnect()`；状态 `state` 属性（`connected/reconnecting/disconnected`）。
  - `app.py`：`Engine(settings: Settings, *, adapter: ExchangeAdapter | None = None, session_factory=None, clock=utcnow)`：`async start()`、`async run()`（启动后阻塞直到 `shutdown()` 事件）、`async shutdown()`、`async switch_mode(mode: Mode) -> None`、属性 `runtime/orders/risk/reconciler/mode/symbol/session_factory/consumer`；方法 `latest_price() -> Decimal | None`（返回 MarketDataGateway 快照 ticker.last，无则 None）。启动流程：建 DB engine/session → `ensure_defaults` → 读 `engine_status.mode`（live 但无凭证 → 回退 paper 并写 system_logs 错误）→ 构建 adapter（live：解密 `exchange_credentials` 建 `ClassicSpotAdapter(BitgetTransport(...))`；paper：`PaperAdapter(session_factory, ClassicSpotAdapter(public-only transport))`）→ `adapter.start()` → 建 `RiskManager/IntentResolver/GridStrategy/OrderManager(adapter, risk, session_factory, unknown_order_grace_s=settings.unknown_order_grace_s)/Reconciler(adapter, orders, session_factory)/StrategyRuntime` → 拉 `symbol_rules`/`account_snapshot`/`fee_rates` 并写 `balances`、`fee_snapshots` → 启动 Market/Private 网关（`on_tick` → `runtime.on_market`；`on_event` → `runtime.on_order_event/on_fill_event`；`on_reconnect` → `reconcile_now`）→ 启动时先 `reconcile_now` → `runtime.resume_after_restart(mode, reconcile_ok)` → 启动命令消费者 → 启动周期任务（心跳 1s、对账 60s、`runtime.evaluate(force=True)` 60s、`orders.recover_unknown` 10s、余额刷新 30s）→ 写 `system_logs(source="engine", message="engine_started")`。
  - 事件与降级：private WS 断线 → `engine_status.ws_private_state="reconnecting"`，runtime 进入“暂停产生新意图”（`runtime.set_degraded(True)`；`evaluate` 在 degraded 时直接返回；重连对账 ok 后 `set_degraded(False)` 并 `evaluate(force=True)`）；public WS 断线但 REST 兜底时仅更新 `ws_public_state`，不阻断评估；对账 `not ok` 或 warnings → `engine_status.reconcile_state="warning"`、`reconcile_detail`，runtime 活动 RUNNING run → `NEEDS_ATTENTION`；ok → `reconcile_state="ok"`。
  - `__main__.py`：`asyncio.run(main())`；`main()` 读 `Settings`，`configure_logging`，`Engine(settings).run()`，处理 SIGTERM/SIGINT 调用 `shutdown()`。

- [ ] **Step 1: 写失败测试**

`tests/integration/test_engine_app.py`:
```python
async def test_start_heartbeat_and_status(...):
    # FakeAdapter + FakeMarket 注入 Engine(settings, adapter=fake, session_factory=sf)
    # await engine.start(); await asyncio.sleep(1.2)
    # engine_status.heartbeat_at 在 2s 内、mode == paper、ws_private_state == "connected"、last_price 非空

async def test_private_fill_event_updates_orders_and_runtime(...):
    # 启动策略（runtime.start 或命令）→ fake 推 fill → engine 处理 → orders/fills 行、卖单出现

async def test_market_tick_flows_to_runtime(...):
    # fake 推 ticker → runtime._ticker 更新 → 评估产生买单

async def test_private_disconnect_blocks_new_intents_and_reconnect_reconciles(...):
    # fake private_stream 抛一次 → ws_private_state reconnecting、runtime degraded（不产生新 intent）
    # 重连后 reconcile ok → degraded False、reconcile_state ok

async def test_startup_reconciles_and_resumes_run(...):
    # 预置 RUNNING run + 一笔已成交买单（缺卖单）；启动 engine → 自动对账 ok → 补挂卖单
```

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/integration/test_engine_app.py -v`
Expected: FAIL

- [ ] **Step 3: 实现**

- `MarketDataGateway`：`start()` 创建 `_task`（`_run` 循环）；`_run`：`while not stopped: try: async for ev in adapter.market_stream(symbol, ["ticker","orderbook"]): ws_state="connected"; 更新快照; on_tick(ticker) if ticker; except Exception: ws_state="reconnecting"; 写日志; 启动/继续 REST 兜底轮询（同一循环里 `asyncio.sleep(poll_s); await refresh_once()` 直到重连成功或停止）；backoff 指数退避上限 30s`。`refresh_once` 调 `adapter.ticker`/`adapter.orderbook` 更新快照并触发 `on_tick`。
- `PrivateGateway`：`start()` 创建任务；`async for ev in adapter.private_stream(): state="connected"; await on_event(ev)`；异常/结束 → `state="reconnecting"`；退避后重连；重连成功先 `await on_reconnect()` 再继续消费。`stop()` 取消任务。
- `Engine`：构造时可注入 `adapter`（测试用 FakeAdapter/PaperAdapter），否则按 mode 构建；`_reconcile_now(trigger)` 调 `reconciler.reconcile(mode=self.mode, symbol=self.symbol, trigger=trigger)`，更新 `engine_status`，warnings/not ok → runtime degraded/needs_attention；ok 且此前 degraded → 解除并评估；`_heartbeat_loop` 每秒更新 `engine_status.heartbeat_at`、`ws_public_state`、`ws_private_state`、`active_run_id`、`last_price/last_bid/last_ask/last_price_at`（来自 MarketDataGateway 快照）与 `rate_limit_json`（`adapter.last_rate_limit`）；`_periodic_loop` 每 60s 对账 + `runtime.evaluate(force=True)`，每 10s `orders.recover_unknown(mode)`，每 30s `runtime.refresh_balances(mode)`；`switch_mode(mode)`：校验无 RUNNING/PAUSED run、无本机器人未完成订单、live 需凭证；重建 adapter/网关/runtime 的 adapter 引用（实现为：停止网关、`adapter.close()`、重建 adapter 与网关、`adapter.start()`、刷新余额/费率、更新 `engine_status.mode`、写审计日志）。简化：`switch_mode` 只允许在无活动 run 且无未完成订单时调用，重建整套 runtime 依赖。
- `Engine.start` 中启动顺序保证：先对账（`reconcile_now`）→ `resume_after_restart` → 再启动命令消费者（避免启动命令与恢复竞态），最后写 `system_logs(source="engine", message="engine_started")`。
- `PaperAdapter` 的 market source：`ClassicSpotAdapter(BitgetTransport(base_url=settings.bitget_base_url? 默认 https://api.bitget.com))` 公共方法无需密钥；`PaperAdapter` 使用同一 `ClassicSpotAdapter` 实例作为 `market` 和 public WS 来源（其 `market_stream` 无需认证）。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/integration/test_engine_app.py -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add src/gridbot/engine tests/integration/test_engine_app.py
git commit -m "feat: engine process wiring with market/private gateways, heartbeat and startup recovery"
```

---

### Task 17: 命令消费者与全部命令处理器

**Files:**
- Create: `src/gridbot/engine/commands.py`
- Modify: `src/gridbot/engine/app.py`（启动/停止消费者、暴露 `switch_mode`）、`src/gridbot/db/models.py`（`Command.payload_json` 可空）
- Create: `migrations/versions/0002_commands_payload_nullable.py`（`commands.payload_json` ALTER nullable）
- Test: `tests/integration/test_commands.py`

**Interfaces:**
- Consumes: `StrategyRuntime`、`OrderManager`、`RiskManager`、`Engine`、`db.commands.enqueue_command`、`security`、`db.models`
- Produces: `CommandConsumer(engine: Engine, *, poll_s: float = 0.5)`：`async start()`、`async stop()`、`async poll_once() -> int`（认领并执行一条 pending 命令；`SELECT ... FOR UPDATE SKIP LOCKED LIMIT 1` → 置 `processing`、提交 → 执行 → 写 `done/failed`、`result_json/error`、`finished_at`）；`async reset_processing_on_startup()`；命令类型与 payload（结果写入 `result_json`，失败写 `error`）：
  - `start_strategy` `{"params": {...}?}`（省略用 `strategy_configs` 当前参数）→ `{"run_id": ...}`；已有 RUNNING/PAUSED run 且参数相同 → 幂等返回已有 run_id；参数不同 → 失败 `strategy_running`。
  - `pause_strategy` `{"run_id"?: ...}`、`resume_strategy` `{"run_id"?: ...}`、`stop_strategy` `{"run_id"?: ...}`、`ack_guard` `{"run_id"?: ...}` → `{}`。
  - `emergency_stop` `{}` → `{"canceled": N}`。
  - `update_strategy_config` `{"params": {...}}` → `{"params": {...}}`；仅当无 RUNNING/PAUSED run 时允许，否则失败 `strategy_not_stopped`；写 `strategy_configs`。
  - `update_limits` `{"per_order_cap": str, "exposure_cap": str, "buy_cumulative_cap": str, "window_hours": int}` → 成功 `{"limits": {...}}`；拒绝 → 命令 `failed`，`result_json={"rejection": {...}}`、`error=detail`。
  - `cancel_order` `{"order_id": str}` → `{"ok": bool, "error_code": ...}`。
  - `cancel_all_orders` `{"symbol"?: str}` → `{"canceled": N}`。
  - `switch_mode` `{"mode": "live"|"paper"}` → `{"mode": ...}`；校验无 RUNNING/PAUSED run、当前 mode 无未完成订单、live 需已配置凭证；否则失败并说明。
  - `update_credentials` `{"encrypted": "<fernet token>"}` → 用 `load_fernet(settings.master_key_file)` 解密 JSON（`api_key/secret/passphrase`）→ 校验非空 → 写 `exchange_credentials(api_key_masked=mask_key(api_key), api_key_enc=fernet.encrypt(api_key), secret_enc=..., passphrase_enc=...)` → **无论成败**将命令 `payload_json` 置 `NULL`；结果 `{"api_key_masked": ...}`。
  - `refresh_fees` `{}` → 调 `adapter.fee_rates(symbol)` 写 `fee_snapshots`，结果 `{"maker": "...", "taker": "..."}`。

- [ ] **Step 1: 写失败测试**

`tests/integration/test_commands.py`（helper `enqueue(sf, type, payload)`、`drain(consumer)` 循环 poll 直到 0；Engine 用 FakeAdapter）:
```python
async def test_start_pause_resume_stop_commands(...):
    # start_strategy → done, result run_id；orders 4 张；pause_strategy → run PAUSED、订单保留
    # resume 后 RUNNING；stop_strategy → STOPPED、挂单全撤、无卖单

async def test_start_is_idempotent_for_same_params(...):
    # 同一 start 命令重放（status 重置 pending）→ 不再创建新 run，result run_id 相同，orders 不翻倍

async def test_update_strategy_config_only_when_stopped(...):
    # running → failed(error 含 strategy_not_stopped)；stop 后 → done，strategy_configs.params_json 更新

async def test_update_limits_command_and_audit(...):
    # 合法 → done、risk_limits 更新、system_logs audit；低于占用 → failed、result_json.rejection.code == "risk_exposure_cap"

async def test_cancel_order_and_cancel_all_commands(...):
    # 插入两单 → cancel_order 一单 done；cancel_all_orders → 剩余全撤

async def test_switch_mode_blocked_until_clean(...):
    # running 或有挂单 → failed；stop + cancel_all 后 switch_mode paper→live（先配置凭证）→ done，engine.mode 变更

async def test_update_credentials_encrypts_stores_and_clears_payload(tmp_path, ...):
    # 写 master.key（0600）；payload={"encrypted": encrypt_payload(f, {"api_key":"AK12345678","secret":"SECRETX","passphrase":"PASSPHRASEX"})}
    # poll → done；exchange_credentials 三列密文、api_key_masked == "AK12…5678"；commands.payload_json IS NULL
    # system_logs 与命令 error 不含 SECRETX/PASSPHRASEX

async def test_refresh_fees_command(...):
    # done；fee_snapshots 一行 maker=0 taker=0

async def test_processing_commands_reset_on_startup(...):
    # 预置 processing 命令；await consumer.reset_processing_on_startup() → 变 pending；poll_once 执行
```

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/integration/test_commands.py -v`
Expected: FAIL

- [ ] **Step 3: 实现**

- 认领：`async with session: result = await s.execute(select(Command).where(Command.status=="pending").order_by(Command.created_at).with_for_update(skip_locked=True).limit(1))`；找到则 `status="processing"`、`started_at=now`、commit；执行处理器（新 session）；成功置 `done`、`result_json`、`finished_at`；异常/业务失败置 `failed`、`error`、`result_json`（若有）、`finished_at`；所有处理器异常捕获并写 `system_logs(level="ERROR", source="command", ...)`（不泄露 payload）。
- 处理函数以 `cmd.type` 分派字典；每个 handler `async def handler(cmd: Command, payload: dict) -> dict`；幂等规则见 Interfaces。
- `update_limits`：解析 Decimal 字符串；`RiskLimits` 校验 `window_hours 1..168`、cap > 0；调用 `risk.update_limits(..., reference_price=engine.latest_price())`；`RiskUpdateResult.ok=False` → 抛 `CommandFailed(rejection.detail, result={"rejection": asdict(rejection)})`。
- `update_credentials`：解密失败 → 命令 failed 且 payload 置 NULL；成功写 `exchange_credentials`（`id=1` upsert），payload 置 NULL；日志只记 masked。
- `start_strategy`：参数省略时从 `strategy_configs` 读；若有 RUNNING/PAUSED run 且参数相同 → 直接返回其 run_id，否则若存在 RUNNING/PAUSED run → `CommandFailed("strategy_running")`；调用 `runtime.start(GridParams.from_dict(params), engine.mode, engine.symbol)`；`RuntimeError` → `CommandFailed(str(e))`。
- `CommandConsumer.start()`：先 `reset_processing_on_startup()`，然后 `_loop`：`poll_once()`；有命令则继续循环，无命令 `await asyncio.sleep(poll_s)`；同时可选 `LISTEN commands`（v1 只轮询即可，`poll_s=0.5` 满足 ≤1s 延迟）。
- Engine 启动时把 `CommandConsumer` 注入并 `await consumer.start()`；`shutdown` 时停止。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/integration/test_commands.py -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add src/gridbot/engine/commands.py src/gridbot/engine/app.py tests/integration/test_commands.py
git commit -m "feat: command consumer with idempotent handlers, encrypted credentials and offline emergency stop"
```

---

### Task 18: 引擎集成验收测试（重启、离线紧急停止、模拟端到端）

**Files:**
- Create: `tests/integration/test_engine_restart.py`, `tests/integration/test_emergency_offline.py`, `tests/integration/test_paper_e2e.py`
- Modify: 按测试暴露的问题修复前面任务代码（不改接口契约）

**Interfaces:**
- Consumes: Task 15–17 全部
- Produces: 通过全部集成验收测试；无新生产接口。

- [ ] **Step 1: 写失败测试**

`tests/integration/test_engine_restart.py`:
```python
async def test_restart_preserves_orders_reservations_and_auto_resumes(...):
    # Engine #1 启动、start_strategy、2 张买单 OPEN、1 张已成交（有卖单）
    # 模拟崩溃：直接 engine.shutdown()（不撤单），新建 Engine #2 同一 DB + 同一 FakeAdapter（FakeAdapter 状态保留）
    # Engine #2.start() → 对账 ok → run 仍 RUNNING 且自动恢复，orders 不重复、预占不丢、缺失卖单补挂

async def test_restart_with_unknown_order_recovers_by_client_oid(...):
    # 预置 UNKNOWN 订单 + 预占（adapter 有该单 OPEN）→ Engine.start() 对账恢复 OPEN，预占保留
```

`tests/integration/test_emergency_offline.py`:
```python
async def test_offline_emergency_stop_executes_on_startup(...):
    # 先启动 engine 建 run 与挂单，shutdown；插入 emergency_stop pending 命令（payload {}）
    # 新建 Engine.start() → 启动后命令被消费 → 所有挂单 CANCELED、run STOPPED、命令 done
```

`tests/integration/test_paper_e2e.py`:
```python
async def test_paper_e2e_strategy_to_reconcile(...):
    # FakeMarket 作为公共行情源 + PaperAdapter（初始 USDT 100/USDGO 0）+ Engine
    # start_strategy 默认参数；push ticker 1.0008/ask 1.0009 → 4 张买挂单 OPEN
    # push ticker ask 1.0007 → 1.0007 档成交 → 卖单 1.0009 出现
    # push ticker bid 1.0009 → 卖单成交 → 该档重新挂买
    # 断言 orders/fills/position_state/risk usage 一致；reconciler.reconcile 返回 ok 且无 warnings
    # 断言暴露 = 机器人成本 + 外部持仓估值 + 活跃预占 ≤ 100；窗口已用 ≤ 300

async def test_paper_mode_isolated_from_live_state(...):
    # 同一 DB 下 mode=live 的 orders/reservations 不影响 mode=paper 的 usage（反之亦然）
```

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/integration/test_engine_restart.py tests/integration/test_emergency_offline.py tests/integration/test_paper_e2e.py -v`
Expected: FAIL（部分场景可能暴露前序任务缺陷）

- [ ] **Step 3: 修复并实现**

按失败原因修复 Task 15–17 的实现（例如：重启时 `recover_unknown` 与对账顺序、`Engine.start` 中消费者启动时机、PaperAdapter 撮合事件与 `runtime.on_fill_event` 的竞态、预占释放幂等）；保持既有接口与测试不退化。若发现设计未覆盖的合理缺口，记录到 `docs/superpowers/plans/` 下的实现备注并在提交信息说明。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/integration/test_engine_restart.py tests/integration/test_emergency_offline.py tests/integration/test_paper_e2e.py -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add tests/integration src/gridbot
git commit -m "test: engine restart, offline emergency stop and paper end-to-end acceptance"
```

---

### Task 19: Web 应用骨架、认证与安全

**Files:**
- Create: `src/gridbot/web/__init__.py`, `src/gridbot/web/app.py`, `src/gridbot/web/auth.py`, `src/gridbot/web/__main__.py`, `src/gridbot/web/templates/base.html`, `src/gridbot/web/templates/login.html`, `src/gridbot/web/static/style.css`, `src/gridbot/web/static/htmx.min.js`（实现时从官方发布下载 2.x 并提交到仓库）
- Test: `tests/integration/test_web_auth.py`

**Interfaces:**
- Consumes: `Settings`、`db.session`、`db.models`、`security`、`db.commands.enqueue_command`
- Produces: `create_app(settings: Settings, session_factory: async_sessionmaker[AsyncSession]) -> FastAPI`；`web/auth.py`：`UserStore(user_file: Path, *, fallback_user: str, fallback_hash: str)`（`load() -> tuple[str, str]` 从 JSON 文件读 `username/password_hash`，文件不存在用 fallback；`verify(username, password) -> bool`；`update_password(current, new) -> bool` 原子写文件并 `chmod 0600`）；`SessionManager(secret: str, *, max_age_s: int = 43200)`（`itsdangerous.URLSafeTimedSerializer`；`create(username) -> str`、`load(token) -> str | None`）；`LoginRateLimiter(max_attempts=5, window_s=900)`（`allow(ip) -> bool`、`record_failure(ip)`、`record_success(ip)`）；`csrf_token(session_token: str) -> str`（HMAC 派生）与 `verify_csrf(session_token, token) -> bool`。路由：`GET /login`、`POST /login`（表单 `username/password`，成功设 `gridbot_session` HttpOnly/SameSite=Lax/Secure=`settings.cookie_secure` 的签名 Cookie 并 303 到 `/`，失败重定向带错误参数）、`POST /logout`；中间件/依赖：除 `/login`、`/static/*`、`/healthz` 外要求登录，未登录 303 到 `/login`；所有 POST（除 `/login`）校验 CSRF（表单字段 `csrf_token` 或头 `X-CSRF-Token`，从当前 session token 派生，不匹配返回 400）。`GET /healthz` 返回 `{"ok": true}`。`web/__main__.py`：uvicorn 运行 `create_app(get_settings())`，host/port 来自 settings。

- [ ] **Step 1: 写失败测试**

`tests/integration/test_web_auth.py`（fixture：`user.json` 临时文件，argon2 哈希；`create_app(settings, sf)`；`httpx.AsyncClient(transport=ASGITransport(app=app), base_url="http://test")`）:
```python
async def test_login_sets_cookie_and_redirects(client):
    r = await client.post("/login", data={"username": "admin", "password": "pw123456"}, follow_redirects=False)
    assert r.status_code == 303 and r.headers["location"] == "/"
    assert "gridbot_session" in r.cookies and "httponly" in r.headers["set-cookie"].lower()

async def test_unauthenticated_redirects_to_login(client):
    r = await client.get("/", follow_redirects=False); assert r.status_code == 303 and r.headers["location"].startswith("/login")

async def test_wrong_password_rate_limited(client):
    for _ in range(5): await client.post("/login", data={"username": "admin", "password": "bad"})
    r = await client.post("/login", data={"username": "admin", "password": "bad"})
    assert r.status_code == 429

async def test_post_requires_csrf_token(authed_client):
    r = await authed_client.post("/logout", data={}); assert r.status_code == 400
    # 带从页面/会话派生的 csrf_token → 非 400

async def test_logout_clears_cookie(authed_client):
    r = await authed_client.post("/logout", data={"csrf_token": csrf(authed_client)}, follow_redirects=False)
    assert r.status_code == 303 and not r.cookies.get("gridbot_session")

async def test_web_does_not_import_exchange_clients():
    out = subprocess.run([sys.executable, "-c", "import gridbot.web.app, sys; print([m for m in sys.modules if m.startswith('gridbot.execution')])"], capture_output=True, text=True, check=True)
    assert out.stdout.strip() == "[]"
```

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/integration/test_web_auth.py -v`
Expected: FAIL

- [ ] **Step 3: 实现**

- `create_app`：FastAPI 实例；Jinja2Templates（`DirectoryLoader` 指向 `web/templates`）；`StaticFiles` 挂 `/static`；中间件按路径白名单做登录检查；`SessionManager`/`UserStore`/`LoginRateLimiter` 存 `app.state`；CSRF 依赖从 cookie 解析 session token 后校验表单/头；`base.html` 含导航（总览/策略/风控/订单/意图/日志/系统/设置）、本地 `/static/htmx.min.js`、`/static/style.css`、当前模式徽标；`login.html` 表单。
- `UserStore.update_password`：校验当前密码（`verify_password`），新密码 `hash_password`，写临时文件 + `os.replace`，`os.chmod(0o600)`；文件父目录不存在时创建（`0o700`）。
- `htmx.min.js`：下载官方 2.0.x 版本放入 `static/`，`base.html` 引用 `/static/htmx.min.js`，不引用任何外网 URL。
- 模板自动转义（Jinja2 默认）；所有页面带 `csrf_token` 隐藏字段（通过 context processor 注入）。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/integration/test_web_auth.py -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add src/gridbot/web tests/integration/test_web_auth.py
git commit -m "feat: web app scaffold with Argon2 login, signed sessions, CSRF and rate limiting"
```

---

### Task 20: Web 页面 A——总览、策略、风控

**Files:**
- Create: `src/gridbot/web/queries.py`, `src/gridbot/web/commands.py`, `src/gridbot/web/routes/__init__.py`, `src/gridbot/web/routes/overview.py`, `src/gridbot/web/routes/strategy.py`, `src/gridbot/web/routes/risk.py`, `src/gridbot/web/templates/overview.html`, `strategy.html`, `risk.html`, `command_status.html`, `partials/overview_body.html`, `partials/strategy_body.html`, `partials/risk_body.html`
- Modify: `src/gridbot/web/app.py`（注册路由与 context）
- Test: `tests/integration/test_web_pages_a.py`

**Interfaces:**
- Consumes: Task 19 认证/CSRF、`db.commands.enqueue_command`、`db.models`、`security.encrypt_payload`
- Produces:
  - `queries.py`（只读查询，全部按当前 `engine_status.mode` 取数）：`overview(session) -> dict`（engine_status（含 Task 3 的 `last_price/last_bid/last_ask/last_price_at/rate_limit_json`，由引擎心跳更新）、balances、策略当前 run 与档位/挂单、risk usage、fee 快照；`strategy_state(session) -> dict`（活动/最近 run、params、open orders、各档状态）；`risk_state(session) -> dict`（limits、usage、最近被拒 intent、最近 audit logs）。
  - `commands.py`：`async enqueue(session, command_type: str, payload: dict) -> str`（包装 `db.commands.enqueue_command` + commit）；`async command_status(session, command_id: str) -> dict`。
  - 路由：`GET /`（overview.html，含 `hx-get="/partials/overview" hx-trigger="every 2s"` 局部刷新）；`GET /partials/overview`；`GET /strategy`、`GET /partials/strategy`；`POST /strategy/start`、`POST /strategy/pause`、`POST /strategy/stop`、`POST /strategy/config`、`POST /strategy/ack-guard`（表单字段按需；成功后返回 `command_status.html` 片段，含 `hx-get="/commands/{id}" hx-trigger="every 1s"` 直到终态）；`GET /risk`、`GET /partials/risk`；`POST /risk/limits`（字段 `per_order_cap/exposure_cap/buy_cumulative_cap/window_hours`）、`POST /risk/emergency-stop`、`POST /risk/mode`（字段 `mode`）；`GET /commands/{command_id}`（返回命令状态片段：待执行/已执行/失败 + 结果/错误）。

- [ ] **Step 1: 写失败测试**

`tests/integration/test_web_pages_a.py`（fixture：已登录 client、预置 `engine_status`/`balances`/`risk_limits`/run/orders；helper `csrf(client)` 从 cookie 派生或从页面隐藏字段取）:
```python
async def test_overview_renders_status_balances_risk_market(authed_client, seeded):
    r = await authed_client.get("/"); assert r.status_code == 200
    html = r.text
    assert "USDGO/USDT" in html and "100" in html and ("运行中" in html or "RUNNING" in html)
    assert "engine" in html.lower() and "1.0008" in html  # 最新价来自 engine_status

async def test_start_button_enqueues_command_and_shows_pending(authed_client, session_factory):
    r = await authed_client.post("/strategy/start", data={"csrf_token": csrf(authed_client)})
    assert r.status_code == 200 and "待执行" in r.text
    # DB commands 表有一条 pending start_strategy

async def test_strategy_form_only_when_stopped(authed_client, seeded_running):
    html = (await authed_client.get("/strategy")).text
    # running 时参数表单 disabled 或隐藏；停止时出现可提交表单
    r = await authed_client.post("/strategy/config", data={"csrf_token": ..., "params_json": "{...}"})
    assert r.status_code == 200  # 命令入队；是否被引擎拒绝由命令结果展示

async def test_risk_limits_and_emergency_and_mode_enqueue_commands(authed_client, session_factory):
    await authed_client.post("/risk/limits", data={"csrf_token": ..., "per_order_cap": "30", "exposure_cap": "100", "buy_cumulative_cap": "300", "window_hours": "24"})
    await authed_client.post("/risk/emergency-stop", data={"csrf_token": ...})
    await authed_client.post("/risk/mode", data={"csrf_token": ..., "mode": "paper"})
    # commands 表依次有 update_limits/emergency_stop/switch_mode，payload 正确

async def test_command_status_partial_renders_result(authed_client, session_factory):
    # 插入 done 命令 result_json → GET /commands/{id} 含 "已执行" 与结果摘要
    # 插入 failed 命令 error → 含 "失败" 与错误文本
```

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/integration/test_web_pages_a.py -v`
Expected: FAIL

- [ ] **Step 3: 实现**

- `engine_status` 的 `last_price/last_bid/last_ask/last_price_at/rate_limit_json` 列已在 Task 3 建好，本任务只读取。
- `queries.py`：单次 session 查询拼装 dict；`overview` 含 `engine`（心跳年龄、mode、ws 状态、reconcile 状态）、`balances`（按 asset）、`ticker`、`strategy`（活动 run 状态/参数/档位：每个买档价格、是否有活跃买/卖单、最近成交、浮动盈亏 = 净持仓 × (last_price - avg_cost)）、`risk`（usage 与 limits）、`fees`（最新 fee_snapshots）。风险占用在 `queries.py` 用 SQL 按与 `RiskManager.usage` 相同的公式只读计算（不 import `execution`/`risk`，保持 Web 轻量），Task 20 测试断言 exposure 数字。
- 模板：`overview.html` 展示状态卡片、余额表、策略档位表、额度进度条（纯 CSS width 百分比）、盘口；`strategy.html` 展示参数表单（`disabled` 当 RUNNING/PAUSED）、启停按钮、当前挂单表；`risk.html` 展示额度表单、占用、最近拒绝记录、紧急停止按钮（`onclick` 确认框）、模式切换表单；`command_status.html` 根据 status 显示 待执行/已执行/失败 及 result/error。状态显示用中文映射（RUNNING→运行中、PAUSED→已暂停、STOPPED→已停止、GUARD_TRIGGERED→保护触发、NEEDS_ATTENTION→需人工检查），测试断言任一语言标签。
- 所有 POST 成功返回 200 + 命令状态片段（HTMX 目标替换）；失败（CSRF/校验）返回 400/422 带错误片段。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/integration/test_web_pages_a.py -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add src/gridbot/web tests/integration/test_web_pages_a.py src/gridbot/db
git commit -m "feat: web overview, strategy and risk pages with command queue and HTMX polling"
```

---

### Task 21: Web 页面 B——订单与成交、意图、日志、系统、设置

**Files:**
- Create: `src/gridbot/web/routes/orders.py`, `intents.py`, `system.py`, `settings.py`, `templates/orders.html`, `intents.html`, `logs.html`, `system.html`, `settings.html`, `partials/orders_body.html`, `partials/intents_body.html`, `partials/logs_body.html`, `partials/system_body.html`, `partials/settings_body.html`
- Modify: `src/gridbot/web/app.py`、`queries.py`、`commands.py`
- Test: `tests/integration/test_web_pages_b.py`

**Interfaces:**
- Consumes: Task 19/20、`security.load_fernet/encrypt_payload/mask_key`、`db.models`、`UserStore`
- Produces: 路由：`GET /orders`、`GET /partials/orders`（当前挂单含计划单、历史订单、成交记录、关联意图/档位）；`POST /orders/{order_id}/cancel`、`POST /orders/cancel-all`；`GET /intents`、`GET /partials/intents`（分页/最近 200 条，状态、拒绝原因含上限名与超出金额）；`GET /logs`、`GET /partials/logs`（`?source=&level=` 过滤 `system_logs`）；`GET /system`、`GET /partials/system`（引擎状态、WS 状态、对账详情、最近错误、API 限频余量、服务重启记录：读 `system_logs` 中 `source in ("engine","ws","reconcile")` 的最近记录）；`GET /settings`、`GET /partials/settings`、`POST /settings/password`（当前/新密码 → `UserStore.update_password`）、`POST /settings/credentials`（`api_key/secret/passphrase` → Web 内存用主密钥加密 JSON → 入队 `update_credentials {"encrypted": token}` → 清空表单；页面只显示 `exchange_credentials.api_key_masked` 与“已配置”状态）、`POST /settings/refresh-fees`（入队 `refresh_fees`）。

- [ ] **Step 1: 写失败测试**

`tests/integration/test_web_pages_b.py`:
```python
async def test_orders_page_lists_and_cancel_enqueues(authed_client, seeded_orders):
    html = (await authed_client.get("/orders")).text
    assert "USDGO/USDT" in html and "1.0007" in html and "成交" in html
    r = await authed_client.post(f"/orders/{order_id}/cancel", data={"csrf_token": csrf(authed_client)})
    # commands 有 cancel_order payload {"order_id": order_id}

async def test_intents_page_shows_reject_limit_and_excess(authed_client, seeded_rejected_intent):
    html = (await authed_client.get("/intents")).text
    assert "exposure_cap" in html or "持仓敞口上限" in html
    assert "超出" in html

async def test_logs_and_system_pages_filter_and_show_reconcile(authed_client, seeded_logs):
    html = (await authed_client.get("/logs?source=reconcile")).text
    assert "reconcile" in html
    sys_html = (await authed_client.get("/system")).text
    assert "对账" in sys_html and "限频" in sys_html

async def test_settings_credentials_encrypted_in_command_payload(authed_client, session_factory, master_key_file):
    r = await authed_client.post("/settings/credentials", data={"csrf_token": csrf(authed_client), "api_key": "AK12345678", "secret": "SECRETX", "passphrase": "PASSPHRASEX"})
    assert r.status_code == 200
    cmd = (await session_factory()).execute(select(Command).where(Command.type == "update_credentials"))...
    payload = cmd.payload_json
    assert set(payload.keys()) == {"encrypted"} and "SECRETX" not in json.dumps(payload)
    assert "SECRETX" not in r.text and "PASSPHRASEX" not in r.text
    # settings 页面显示 "AK12…5678"（若 exchange_credentials 已配置）

async def test_settings_password_change_updates_user_file(authed_client, tmp_path):
    r = await authed_client.post("/settings/password", data={"csrf_token": ..., "current_password": "pw123456", "new_password": "newpw123456"})
    assert r.status_code == 200
    # 旧密码登录失败、新密码成功
```

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/integration/test_web_pages_b.py -v`
Expected: FAIL

- [ ] **Step 3: 实现**

- `queries.py` 增加 `orders_view/orders_history/fills_view/intents_view/logs_view/system_view/settings_view`；所有查询只读。
- 凭据加密：`fernet = load_fernet(settings.master_key_file)`；`token = encrypt_payload(fernet, {"api_key":..., "secret":..., "passphrase":...})`；入队 payload 仅 `{"encrypted": token}`；表单不回显任何 secret；`exchange_credentials.api_key_masked` 只显示 masked。若主密钥文件不存在 → 返回 500/错误提示“主密钥未配置”，不写入命令。
- 密码修改：调用 `UserStore.update_password`，成功后重定向或返回成功片段；失败 400 带原因。
- 模板：订单页含“撤销全部”按钮与单笔撤销按钮（每行一个 POST 表单）；意图页表格列：时间/类型/交易对/方向/金额/状态/拒绝原因；日志页支持 source/level 下拉筛选（GET 参数）；系统页显示心跳、模式、WS、对账、最近错误、限频余量（读 `engine_status.rate_limit_json`，Task 3 已建列、Task 16 心跳更新）；设置页含密码表单、凭证表单（`autocomplete="off"`，`type="password"`）、费率卡片（maker/taker、来源、更新时间）+ 刷新按钮。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/integration/test_web_pages_b.py -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add src/gridbot/web tests/integration/test_web_pages_b.py
git commit -m "feat: web orders, intents, logs, system and settings pages with encrypted credential update"
```

---

### Task 22: 部署产物、CLI 与上线验收流程

**Files:**
- Create: `src/gridbot/cli.py`, `deploy/gridbot-engine.service`, `deploy/gridbot-web.service`, `deploy/nginx-gridbot.conf.example`, `deploy/gridbot-backup.service`, `deploy/gridbot-backup.timer`, `deploy/gridbot.env.example`, `deploy/README.md`, `README.md`（更新运行说明）
- Test: `tests/unit/test_cli.py`

**Interfaces:**
- Consumes: `Settings`、`security`、`db`、`web.app.create_app`、`engine.app.Engine`
- Produces: `cli.py`：`main(argv: list[str] | None = None) -> int`，子命令：`gen-master-key [--path PATH] [--force]`（生成 Fernet 密钥写入文件，`0600`，已存在且无 `--force` 则失败）、`hash-password [--password PW]`（省略时从 stdin 读，输出 argon2 哈希）、`create-user --file PATH [--username USER] [--password PW]`（写 `user.json`，`0600`，密码省略时从 stdin 读）、`init-db`（`alembic upgrade head` 子进程）、`run-engine`（`asyncio.run(Engine(get_settings()).run())`）、`run-web`（uvicorn 启动 `gridbot.web.app:create_app` 工厂，host/port 来自 Settings）。入口 `gridbot = gridbot.cli:main`。systemd 单元：`gridbot-engine.service`（`User=gridbot`、`EnvironmentFile=/etc/gridbot/gridbot.env`、`WorkingDirectory=/opt/gridbot`、`ExecStart=/opt/gridbot/.venv/bin/python -m gridbot.engine`、`Restart=always`、`RestartSec=3`）；`gridbot-web.service` 类似（`ExecStart=/opt/gridbot/.venv/bin/python -m gridbot.web`）；`nginx-gridbot.conf.example`（TLS 443 → `proxy_pass http://127.0.0.1:8080`，80→443 跳转）；`gridbot-backup.service/timer`（`pg_dump` 到 `/var/backups/gridbot/gridbot-$(date).sql`，每日 03:30，保留 14 天）；`gridbot.env.example` 列出全部 `GRIDBOT_*` 变量与说明；`deploy/README.md` 为上线 runbook（见 Step 3）。

- [ ] **Step 1: 写失败测试**

`tests/unit/test_cli.py`:
```python
def test_gen_master_key_creates_fernet_file_0600(tmp_path):
    p = tmp_path / "master.key"
    assert main(["gen-master-key", "--path", str(p)]) == 0
    assert stat.S_IMODE(p.stat().st_mode) == 0o600
    Fernet(p.read_bytes())  # 合法密钥
    assert main(["gen-master-key", "--path", str(p)]) == 1

def test_hash_password_outputs_verifiable_hash(capsys):
    assert main(["hash-password", "--password", "pw123456"]) == 0
    out = capsys.readouterr().out.strip()
    assert verify_password(out, "pw123456")

def test_create_user_writes_json_0600(tmp_path):
    p = tmp_path / "user.json"
    assert main(["create-user", "--file", str(p), "--username", "admin", "--password", "pw123456"]) == 0
    assert stat.S_IMODE(p.stat().st_mode) == 0o600
    assert json.loads(p.read_text())["username"] == "admin"
    assert verify_password(json.loads(p.read_text())["password_hash"], "pw123456")
```

- [ ] **Step 2: 运行确认失败**

Run: `.venv/bin/pytest tests/unit/test_cli.py -v`
Expected: FAIL

- [ ] **Step 3: 实现**

- `cli.py` 用 `argparse`；`create-user`/`hash-password` 支持 `--password`（便于测试）或 stdin（`getpass` 交互读取，测试传 `--password`）；`gen-master-key` 用 `os.open(path, O_WRONLY|O_CREAT|O_EXCL, 0o600)`，`--force` 时先删除已有文件；`init-db` 用 `subprocess.run([sys.executable, "-m", "alembic", "upgrade", "head"], check=True)`。
- `deploy/gridbot.env.example`：`GRIDBOT_ENV=production`、`GRIDBOT_DATABASE_URL=postgresql+asyncpg://gridbot:CHANGE_ME@127.0.0.1:5432/gridbot`、`GRIDBOT_MASTER_KEY_FILE=/etc/gridbot/master.key`、`GRIDBOT_USER_FILE=/etc/gridbot/user.json`、`GRIDBOT_SESSION_SECRET=CHANGE_ME_32_BYTES`、`GRIDBOT_WEB_HOST=127.0.0.1`、`GRIDBOT_WEB_PORT=8080`、`GRIDBOT_COOKIE_SECURE=true`、`GRIDBOT_LOG_LEVEL=INFO`。
- `deploy/README.md` runbook（步骤与验收清单）：
  1. 服务器准备：`useradd --system --home /opt/gridbot --shell /usr/sbin/nologin gridbot`；`install -d -o gridbot -g gridbot /opt/gridbot /etc/gridbot /var/backups/gridbot`；`chmod 700 /etc/gridbot`。
  2. 代码：以 `gridbot` 用户把仓库部署到 `/opt/gridbot`（git clone / rsync）；`python3.13 -m venv /opt/gridbot/.venv && /opt/gridbot/.venv/bin/pip install -e /opt/gridbot`。
  3. PostgreSQL：以 postgres 用户 `CREATE ROLE gridbot LOGIN PASSWORD '...'`、`CREATE DATABASE gridbot OWNER gridbot`；测试库 `gridbot_test` 同理（仅本地/测试用）。
  4. 密钥与用户：`gridbot gen-master-key --path /etc/gridbot/master.key`（0600）；`gridbot create-user --file /etc/gridbot/user.json --username admin`（交互读密码，0600）；生成 `GRIDBOT_SESSION_SECRET`（`python -c "import secrets; print(secrets.token_urlsafe(48))"`）。
  5. 环境文件：复制 `gridbot.env.example` 到 `/etc/gridbot/gridbot.env`（0600），填 DATABASE_URL（密码）、SESSION_SECRET；`chown gridbot:gridbot`。
  6. 初始化库：`sudo -u gridbot /opt/gridbot/.venv/bin/gridbot init-db`（或 `.venv/bin/alembic upgrade head`）；确认 `risk_limits` 默认值。
  7. systemd：复制两个 service 到 `/etc/systemd/system/`、`daemon-reload`、`enable --now`；`systemctl status`、`journalctl -u gridbot-engine -f`。
  8. Nginx/TLS：复制 `nginx-gridbot.conf.example` 到 `/etc/nginx/conf.d/gridbot.conf`，替换域名与证书路径；`nginx -t && systemctl reload nginx`；**不触碰服务器上其他站点**。
  9. 备份：安装 backup service/timer、`systemctl enable --now gridbot-backup.timer`；验证 `/var/backups/gridbot/` 有文件。
  10. 验收（按设计 §15）：`pytest` 全绿 → 在 paper 模式登录 Web 启动策略（真实公共行情）观察挂单/成交/重启恢复/紧急停止 → 切换 live 前需用户确认；live 冒烟用 1 USDT 单档（`buy_levels=[(1.0004,1)]` 之类，在 100 USDT 内）且用户明确批准；验证后恢复默认参数。验收清单：风控不变量测试全绿；模拟端到端通过；重启/断线/离线紧急停止通过；Web 登录、CSRF、凭证脱敏检查；实盘前 `systemctl` 两服务 active、对账状态 ok、无 `reconcile_warning`。
- 根 `README.md` 更新：项目简介、本地开发（venv、PostgreSQL 测试库、pytest、ruff）、架构图链接、部署链接。

- [ ] **Step 4: 运行确认通过**

Run: `.venv/bin/pytest tests/unit/test_cli.py -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add src/gridbot/cli.py deploy README.md tests/unit/test_cli.py
git commit -m "chore: CLI, systemd units, nginx example, backup timer and deployment runbook"
```

---

## 最终验收（所有任务完成后执行）

- `.venv/bin/pytest -q` 全部通过（单元 + 契约 + 集成）。
- `.venv/bin/ruff check src tests` 无错误。
- 契约测试对 `FakeAdapter`、`ClassicSpotAdapter`、`PaperAdapter` 三者全部通过。
- 模拟模式端到端测试（Task 18）通过；重启/断线/离线紧急停止测试通过。
- 部署 runbook（Task 22）在 rocai_server 上按步骤执行；paper 模式实跑验证后再由用户确认开启 live；真实下单冒烟不在自动测试中执行。
