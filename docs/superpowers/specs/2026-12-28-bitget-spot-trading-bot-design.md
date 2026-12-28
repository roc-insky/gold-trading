# Bitget 现货交易机器人设计（USDGO/USDT 锚定网格 · 经典账户）

- 日期：2026-12-28
- 状态：待用户批准
- 范围：个人自用、单机部署在 rocai_server、Python

## 1. 意图与背景

在 rocai_server 上运行一个个人使用的 Bitget **经典账户**现货交易机器人。核心分成两块，边界必须清晰：

1. **执行层**：把 Bitget 经典账户现货 API（行情、交易、计划委托、账户、WebSocket）封装成一套统一、完备、交易所无关的执行能力。第一套实现是经典账户，未来 UTA 作为同一契约下的第二套实现接入，策略代码不动。
2. **策略层**：策略是代码，只产出结构化的**交易意图**（方向、数量/金额、价格、类型、条件等），不接触任何交易所细节。

两者之间由**策略解析层**衔接：它把策略意图校验、换算（金额→数量、精度/最小下单量）、映射为具体的执行调用；解析结果交给执行层的风控与订单管理。

用户最不能接受的状况是**超限**：设置的最大交易金额必须成为硬性上限，策略写错、界面操作或计划单触发都不能突破。因此三条额度在**执行层**强制生效，是所有下单路径的必经关卡。

第一版策略：**USDGO/USDT 零手续费稳定币对上的简化静态双边网格**，资金以 100 USDT 实验为主。已用账户凭证实测 `/api/v2/common/all-trade-rate?businessType=spot`：该账户 maker/taker 均为 0 的现货对共 6 个，全部为稳定币对（USDC/USDT、USDGO/USDT、USDGO/USDC、USDGO/USD、USDT/USD、USDC/USD）；USDGO/USDT 为 0/0。

## 2. 目标、非目标与反目标

**目标**

- 三条硬性上限（单笔、持仓敞口、买入累计）在任何下单路径上不可突破，配置驱动。
- 完整的经典账户现货执行能力（行情、普通订单、计划委托、账户只读、WebSocket），且接口允许以后接入 UTA。
- 策略、解析、执行三层独立：策略可单独替换；执行层可单独测试与替换。
- USDGO/USDT 静态双边网格可配置、可启停、可走锚保护、可在进程重启后恢复。
- Web 管理界面覆盖已确认的 1–7 组功能（总览、策略管理、风控、订单与成交、意图与日志、系统状态、账户与安全）；模拟模式包含在内。
- 进程重启/断线后与交易所对账，不重复下单、不丢状态。

**非目标（第一版不做）**

- 手动下单、通知推送、收益统计图表、多策略管理、多交易对（用户确认第 8 组先不做）。
- 多用户、多交易所、合约/杠杆/保证金、做空。
- 提现、充币；划转/充提不在机器人范围内。
- 高频、延迟套利、追求收益承诺。

**反目标（即使技术上能跑通也算失败）**

- 任何绕过执行层风控的下单路径（策略、界面、计划单触发、批量接口）。
- 策略或界面直接持有/使用交易所密钥。
- 密钥被写进仓库、日志、页面或接口响应。

## 3. 约束

- 语言 Python；部署在 rocai_server（Ubuntu 22.04，4 vCPU / 7.75 GiB，Python 3.13，已有 PostgreSQL、systemd、Nginx 反代）。
- 数据库 PostgreSQL（用户确认）。
- 交易所：Bitget 经典账户现货 v2 API（`/api/v2/spot/*`、`/api/v2/common/*`、`/api/v2/public/time`），公共/私有 WebSocket。
- 账户凭证只放服务器上，不进仓库；API Key 只开现货交易 + 只读权限，**不开提现**。
- USDGO/USDT 规则（2026-12-28 快照）：tick 0.0001、价格精度 4、数量精度 4、`minTradeUSDT` 1、`minTradeAmount` 0、限价单最大金额 20,000,000、市价单最大金额 1,000,000；当前价约 1.0009，24h 区间 1.0006–1.0009，盘口买卖价差 1 tick。
- 资金规模：前期实验 100 USDT。
- 两套 systemd 服务（方案二，用户选定）：交易引擎与 Web 服务分离，共享 PostgreSQL。

## 4. 已确认的决策（讨论结论）

| 议题 | 结论 |
|---|---|
| 策略形态 | 代码产生结构化交易意图（不是外置 DSL） |
| 账户 | 先经典账户，保留 UTA 扩展 |
| 使用者 | 仅用户自己；自动触发、连续交易；需要 Web 界面 |
| 运行环境 | rocai_server，Python，PostgreSQL |
| 硬上限 | 单笔上限、持仓敞口上限、买入累计上限（时间窗口可配），全部配置驱动、执行层强制 |
| 周期累计口径 | 只统计买入；窗口可配 |
| 卖出 | 不占用上述三条额度（卖出减仓，不应被拦） |
| 超限行为 | 拒绝该笔意图并说明哪条上限、超出多少；不自动缩量 |
| 标的与策略 | USDGO/USDT；方案 A 的简化版：静态双边网格 |
| Web 功能 | 1–7 组做，第 8 组先不做 |
| 进程结构 | 方案二：Web 与交易引擎拆成两个 systemd 服务 |

## 5. 考虑过的方案

**总体结构（已选定）**

- 方案一：单进程 FastAPI + 引擎（推荐过，被否）。部署最简、额度检查在同一进程，但界面重启会中断交易。
- **方案二：两个 systemd 服务（用户选定）**。引擎进程负责交易所连接与交易；Web 进程只读状态并向引擎发命令。界面重启不影响交易，代价是进程间需要通信与一致性设计。
- 方案三：单进程 + React/Vite SPA。前端体验好，但需要 Node 构建链，个人管理台不需要，否。

**方案二内部的进程间通信（我的选择）**

- **PostgreSQL 命令表（选定）**：Web 只写 `commands` 表，引擎独占交易状态写入；命令天然持久、可重试、引擎离线时也能排队（如紧急停止在引擎重启后仍生效）。代价是命令有轮询级延迟（≤1s），结果异步回写。
- 本地 HTTP/Unix socket 由引擎暴露命令接口：延迟低、可同步返回，但需要鉴权、引擎离线时命令丢失、要处理超时歧义。
- Redis/消息队列：引入新依赖，不必要。

**前端技术（我的选择）**

- **Jinja2 模板 + HTMX + 少量原生 JS（选定）**：无构建步骤，服务器只装 Python 依赖；HTMX 轮询/局部刷新足以覆盖 1–7 组功能。
- React/Vite SPA：不选，理由同上。

## 6. 总体架构

### 6.1 进程与职责

```
                 Bitget REST / WS
                        │
                        ▼
┌──────────────── gridbot-engine (systemd) ────────────────┐
│  MarketDataGateway（公共 WS + REST 兜底）                 │
│  PrivateGateway（私有 WS：订单/成交/账户）                │
│  StrategyRuntime ──Intent──▶ Resolver ──▶ ExecutionGateway │
│       ▲                                        │           │
│       └──── fill/order events ────── OrderManager/Reconciler│
│  CommandConsumer（消费 commands 表）                       │
│  Adapter: ClassicSpotAdapter | PaperAdapter | (未来 UTA)   │
└───────────────────────────┬──────────────────────────────┘
                            │ 读写
                    ┌───────▼────────┐
                    │  PostgreSQL    │  ◀── gridbot-web (systemd)
                    │  gridbot 库    │      FastAPI + Jinja2 + HTMX
                    └────────────────┘      Nginx 反代到 127.0.0.1
```

- **gridbot-engine**：单个 asyncio 进程。**交易状态表的唯一写入者**。负责交易所适配、行情、策略运行、意图解析、风控、订单生命周期、对账、命令执行。
- **gridbot-web**：FastAPI + uvicorn，仅监听 `127.0.0.1`。**不直连交易所、不调用交易所接口、不写交易状态表**；只读数据库状态表，写 `commands` 表和登录会话。所有交易动作（启停策略、撤单、改额度、紧急停止、改策略参数、切换模式、改凭证）都通过命令交给引擎执行。唯一接触凭证明文的场景是设置页提交新凭证：Web 在内存中把新凭证用主密钥加密成密文后写入命令 payload，明文不落库。
- 两个服务以**同一专用 Unix 用户 `gridbot`、同一数据库角色**运行。进程隔离是架构边界（Web 不 import 交易所客户端、不调用交易所接口、不写交易状态表），不是操作系统权限隔离；主密钥对该用户可读（见 §13）。
- **PostgreSQL**：唯一共享状态。库名 `gridbot`。
- **Nginx**：反向代理 + TLS，把域名路由到 web 服务本机端口。

### 6.2 进程间通信：命令表

`commands(id, type, payload_json, status, created_at, started_at, finished_at, result_json, error)`

- Web 插入 `status=pending`；引擎用 `SELECT ... FOR UPDATE SKIP LOCKED` 认领，置 `processing`，执行后写 `done`/`failed` 与结果或错误；引擎同时用 `pg_notify` 唤醒，另有 500ms–1s 轮询兜底。
- 命令类型：`start_strategy`、`pause_strategy`、`stop_strategy`、`emergency_stop`、`update_strategy_config`、`update_limits`、`cancel_order`、`cancel_all_orders`、`switch_mode`、`update_credentials`、`ack_guard`（如需要）。
- 所有命令处理器**幂等**（按命令 id 与业务键去重）；引擎启动时把遗留 `processing` 命令重置为 `pending` 后重新执行。
- 紧急停止不依赖引擎在线：引擎离线时命令留在表里，重启后第一时间执行。
- 凭证类命令（`update_credentials`）的 payload 只含 Fernet 密文（由 Web 用共享主密钥在内存中加密），引擎解密校验后写入 `exchange_credentials`，处理完成后把该命令的 `payload_json` 置空；明文 Secret/Passphrase 不落库、不进日志、不进命令重放。
- Web 提交命令后轮询命令状态（HTMX 局部刷新），界面显示“待执行/已执行/失败及原因”。

### 6.3 模块边界（建议代码布局）

```
src/gridbot/
  domain/     交易所无关类型：Intent、Order、Fill、SymbolRules、OrderRef、Money...
  resolver/   意图校验、金额→数量换算、映射为执行动作
  execution/  适配器协议、classic 适配器、paper 适配器、订单管理、对账
  risk/       额度检查、预占、结算、额度配置
  strategy/   策略协议、grid 策略
  engine/     主循环、行情/私有 WS 网关、命令消费、调度
  web/        FastAPI 应用、模板、静态资源
  db/         SQLAlchemy 模型、Alembic 迁移
```

依赖方向：`strategy → domain ← resolver → execution`；策略不 import 执行层，解析层不 import 具体适配器实现（只依赖协议）。

## 7. 执行层

### 7.1 适配器协议（交易所无关）

```python
class ExchangeAdapter(Protocol):
    name: str
    capabilities: Capabilities          # plan_orders, cancel_replace, batch_orders, ws_private, ...
    async def symbol_rules(symbol: str) -> SymbolRules
    async def fee_rates(symbol: str) -> FeeRates
    async def account_snapshot() -> AccountSnapshot
    async def ticker(symbol: str) -> Ticker
    async def orderbook(symbol: str, depth: int) -> OrderBook
    async def place_order(req: PlaceOrderRequest) -> OrderAck
    async def cancel_order(req: CancelOrderRequest) -> OrderAck
    async def replace_order(req: ReplaceOrderRequest) -> OrderAck
    async def place_plan_order / cancel_plan_order / modify_plan_order(...)
    async def order_info(ref: OrderRef) -> OrderState
    async def open_orders(symbol: str | None) -> list[OrderState]
    async def recent_orders(...) -> list[OrderState]
    async def recent_fills(...) -> list[FillState]
    # 流
    def market_stream(symbol, channels) -> AsyncIterator[MarketEvent]
    def private_stream() -> AsyncIterator[PrivateEvent]
```

- 统一符号：内部用规范名 `BASE/QUOTE`（`USDGO/USDT`）；适配器负责与交易所符号互转。订单引用用引擎生成的 UUID `order_id` 与 `client_oid`，交易所订单号视为不透明字符串。
- 能力描述符：解析层在映射前检查 `capabilities`；不支持的意图返回明确拒绝原因（为 UTA 差异做准备）。
- 手续费：用**账户级**费率接口 `GET /api/v2/common/trade-rate`（签名），不用公开交易对费率；快照入库存档，成交按实际成交记录记账。

### 7.2 经典账户现货适配器（第一版实现）

按文档覆盖以下能力（实现时逐项对照 OpenAPI 文档校验参数与限频）：

- 行情：`GET /api/v2/spot/market/tickers`、`orderbook`、`candles`、`history-candles`、`fills`、`fills-history`、`merge-depth`、`auction`；`GET /api/v2/spot/public/symbols`、`coins`；`GET /api/v2/public/time`。
- 交易：`POST /api/v2/spot/trade/place-order`、`batch-orders`、`cancel-order`、`batch-cancel-order`、`cancel-symbol-order`、`cancel-replace-order`、`batch-cancel-replace-order`；`GET /api/v2/spot/trade/orderInfo`、`unfilled-orders`、`history-orders`、`fills`。
- 计划委托：`POST /api/v2/spot/trade/place-plan-order`、`modify-plan-order`、`cancel-plan-order`、`batch-cancel-plan-order`；`GET /api/v2/spot/trade/current-plan-order`、`history-plan-order`、`plan-sub-order`。
- 账户（只读）：`GET /api/v2/spot/account/assets`、`bills`、`info`、`deduct-info`；`POST /api/v2/spot/account/switch-deduct` 视需要。**不实现提现/充币**；划转不在机器人范围。
- WebSocket：公共频道（行情/盘口/成交/K 线）与私有频道（订单、成交、账户变动，以文档为准）；断线指数退避重连，重连后必须走一次 REST 对账。

传输层细节：

- 签名：`ACCESS-KEY`、`ACCESS-TIMESTAMP`（毫秒）、`ACCESS-PASSPHRASE`、`ACCESS-SIGN`（base64(HMAC-SHA256(secret, timestamp + METHOD + requestPath + "?" + queryString + body))）、`Content-Type: application/json`。按文档校验。
- 限频：按文档的端点限频做令牌桶；处理 `x-mbx-used-remain-limit` 等响应头；429/5xx 指数退避；记录限频余量供界面展示。
- 所有错误保留原始 `code`/`msg` 到日志与意图/订单记录；密钥类字段永不进日志。

### 7.3 模拟适配器（PaperAdapter）

- 实现同一 `ExchangeAdapter` 协议；行情使用真实公共行情；下单/成交在本地模拟账本中撮合（限价单挂到价位，市场价穿越或对手价触及视为成交），起始模拟资金默认 100 USDT（可配）。
- 模拟模式拥有**独立账本与独立额度占用**（与实盘数据按 `mode` 列隔离），互不影响。
- 切换实盘/模拟：必须先停止策略且无本机器人未完成订单（命令处理时校验）；切换不自动平仓。
- 模拟模式同样走策略→解析→风控→订单管理的完整链路，用于上线前验证与日常演练。

### 7.4 订单生命周期、幂等与部分成交

状态：`SUBMITTING`（已占额、已入库，未发出）→ `OPEN` / `PARTIALLY_FILLED` → `FILLED` / `CANCELED` / `REJECTED` / `EXPIRED`；网络超时等无法确定结果时置 `UNKNOWN`，保留额度占用，按 `client_oid` 查询确认。

下单序列（顺序是硬要求）：

1. 解析层产出 `ResolvedOrder`（已按交易对规则舍入与校验）。
2. 引擎在**一个数据库事务**里：锁定 `risk_state` 行 → 计算三条额度 → 通过后写入 `orders`（`SUBMITTING`）与 `reservations` → 提交。
3. 用唯一 `client_oid` 调适配器下单。
4. 明确成功：记录交易所订单号与状态；明确拒绝：释放预占，置 `REJECTED` 并记录原因；超时/未知：置 `UNKNOWN`，保留预占，后台按 `client_oid` 查询直到确认或超过宽限期（宽限后仍未找到则置 `REJECTED` 并释放预占，记审计）。
5. 成交（WS 或 REST）更新 `fills`、`orders.filled_qty`/`avg_fill_price`，并在同一事务内完成预占消耗与敞口记账。**不信任 WS 单独给出的终态**：断线重连后以 REST 对账为准。

- 部分成交：买单剩余部分继续占用预占；成交部分按实际成交金额计入敞口与买入累计。卖单成交按平均成本减少敞口。
- 计划委托：创建时同样占额；**第一版只接受限价计划单**（`orderType=limit`），按 `limit_price × quantity` 计名义金额并占额；触发后的子订单沿用预占（实际成交价优于限价时按实际成交结算，多占部分释放）；取消/失效时释放。`modify_plan_order` 在事务中重算名义金额：增加部分须重新通过三条上限检查（且新总额 ≤ 单笔上限），减少部分立即释放差额。市价计划买单（触发后市价成交、成交价不受限价约束）一律拒绝，因为无法保证单笔上限是硬上限；市价计划卖单允许（减仓方向，不占额度）。第一版网格不使用计划委托，但执行层能力与风控路径对它同样生效。
- 幂等：`orders.client_oid` 唯一约束；重复的意图/命令/回报按业务键去重。

### 7.5 对账（Reconciler）

- 对账的**期望状态**来自本地 `orders`/`fills`/`reservations`（机器人自己下的单），而不是从资产反推。交易所返回的订单中，只有 `client_oid` 带本机器人固定前缀且能在本地 `orders` 找到的才纳入对账；其余订单（用户手工在 Bitget 下的单、其他工具的单）一律视为外部活动，**忽略且不告警**。
- 启动时与周期性（建议 60s）/WS 重连后：
  - 本地非终态订单 vs 交易所未完成订单/`orderInfo`：状态与成交量以交易所为准补齐；本地非终态而交易所查无此单 → 终止并释放预占。
  - 交易所存在带本机器人前缀、但本地无记录的订单 → 记录差异并进入 `reconcile_warning`，不自动接管。
  - 成交补齐：拉取已知订单的成交记录，补全 `fills`、预占消耗与敞口记账。
  - 资产：`balances` 只是交易所最新快照，不设“期望余额”；外部转入/转出/手工交易造成的余额变化不算对账差异，只更新快照并反映到敞口。挂卖单前解析层用最新快照校验可用持仓，不足则拒绝。
- 用户手工在 Bitget 撤销本机器人的挂单：交易所状态为 canceled，对账按正常终态处理，不告警；策略把该档视为空档并按 §9 规则处理。
- `reconcile_warning` 仅限：订单状态/成交无法与本地记录对应、带前缀订单来源不明、或与交易所通信失败无法完成对账。此时停止产生新意图、界面显著提示，等下次对账恢复一致或人工处理。
- 策略恢复：引擎重启后，若策略重启前为 `running` 且对账一致，则自动恢复运行（补挂缺失卖单、补挂已触发买档）；若对账有差异或曾触发走锚保护，则置 `needs_attention`，不自动下单。
- WS 断线期间不盲目撤单（限价单仍在预期价位，风控已生效）；停止产生新意图并等待重连对账，界面显示降级状态。紧急停止仍可通过命令触发（引擎在线时）。

## 8. 策略解析层

### 8.1 交易意图（策略的唯一产出）

```text
Intent {
  id, strategy_run_id, created_at,
  kind: "place_order" | "cancel_order" | "replace_order"
      | "place_plan_order" | "cancel_plan_order" | "modify_plan_order"
      | "cancel_orders"（按过滤条件）,
  symbol: "USDGO/USDT",
  side?: "buy" | "sell",
  order_type?: "limit" | "market",
  quantity?: Decimal,          # 基础币数量（与 quote_amount 二选一）
  quote_amount?: Decimal,      # 计价币金额，由解析层换算成数量
  price?: Decimal,
  time_in_force?: "gtc" | "ioc" | "fok",
  trigger?: { trigger_type, trigger_price, ... },   # 计划委托
  target?: { order_ref }       # 撤单/改单目标（策略侧逻辑引用）
  purpose: str                 # 例如 "grid_buy:1.0007"
  metadata?: JSON
}
```

意图是纯数据，不包含交易所符号、订单号、签名等任何实现细节。

### 8.2 解析流程

输入：Intent + 当前运行上下文（适配器协议、交易对规则、账户/持仓视图、策略运行记录）。输出：`Rejected(code, detail)` 或一组 `ResolvedAction`（`PlaceOrder`/`CancelOrder`/`ReplaceOrder`/`PlacePlanOrder`/...，参数已是交易所可用的精度与格式）。

- 校验：方向/类型/价格精度与 tick 对齐、数量精度、`minTradeUSDT`、最大订单金额、`time_in_force` 支持性、目标订单存在且属于本策略。
- 换算：`quote_amount` → `quantity = floor(quote_amount / price, quantityPrecision)`；不足最小下单金额/数量则拒绝并说明。
- 风险政策：市价买单与市价计划买单一律拒绝（无法保证单笔上限）；市价卖单允许；限价计划单按限价计额。
- 能力检查：意图类型或参数在适配器 `capabilities` 中不支持则拒绝（如未来 UTA 差异）。
- 引用：策略侧逻辑引用（如 `grid_buy:1.0007`、先前意图 id）由解析层映射为引擎订单/`client_oid`。
- 解析层**不做额度检查**（执行层是唯一权威风控）；解析层只做格式/语义/能力层校验。
- 每个意图与解析结果都入库（`intents` 表），可追溯。

## 9. 策略层：USDGO/USDT 静态双边网格（第一版）

- 策略类型 `usdgo_anchor_grid`，单一实例（同一时间只有一个 run），交易对 `USDGO/USDT`。
- 参数（可在界面配置，**仅策略停止时允许修改**）：
  - `buy_levels`: 每档 `{price, quote_amount}`；默认 `[1.0007, 25], [1.0006, 25], [1.0005, 25], [1.0004, 25]`（合计 100 USDT）。
  - `profit_ticks`: 卖出加价 tick 数，默认 2（卖出价 = 买入成交价 + 2 × 0.0001）。
  - `guard_low` / `guard_high`: 走锚保护区间，默认 0.9990 / 1.0020（以最新成交价判断）。
  - `rearm`: 卖出成交后是否在原买档重新挂买单，默认 true。
- 状态：`stopped` / `running` / `paused` / `guard_triggered` / `needs_attention`。
- 默认额度见 §10.1（单笔 30 / 敞口 100 / 买入累计 300 每 24h）。
- 行为：
  - 启动：对每个买档，若档位价 < 当前卖一价，则发出买入意图（`quote_amount` 计价）；若档位价已不低于卖一价则暂不挂，等价格回到该档上方再挂（避免挂单立即成交）。
  - 买入成交（订单终态 FILLED，或部分成交后撤单/剩余撤单）：对净成交数量（扣基础币手续费，若有）发卖出意图，价格 = 买入成交均价 + `profit_ticks` × tick。部分成交且买单仍挂着时不提前挂卖单，等订单终态后一次挂出。
  - 卖出成交：若 `rearm` 且仍在保护区间内，发该档位的买入意图；否则该档空置。
  - 走锚保护：最新成交价 < `guard_low` 或 > `guard_high` → 发撤单意图撤销本策略全部挂单，状态置 `guard_triggered`，不再产生新意图，需人工重新启动（价格回到区间后）。
  - `paused`：不产生任何新意图，已有挂单保留；恢复时对账后补挂缺失的卖单/买档。
  - `stopped`：撤销本策略全部挂单并停止；不市价卖出已持仓的 USDGO（持仓保留，由人工处理）。
- **意图被拒或挂单消失时的行为**：
  - 额度类拒绝（三条上限任一）：该档置空，策略保持运行；**不随行情 tick 重试**，仅在额度占用发生变化（有成交/撤单释放）或每 60 秒评估一次时重试；同一原因 60 秒内不重复记日志。累计上限用尽时网格停在该档，直到窗口滑出或用户调高上限。
  - 配置/能力类拒绝（精度、最小下单额、适配器不支持）：策略转 `needs_attention`，不自动重试，需改参数后重新启动。
  - 交易所明确拒绝（余额不足、限频等）：指数退避重试，连续 3 次同类拒绝转 `needs_attention`。
  - 买单在成交前消失（用户/交易所撤单）：视为空档，按上述规则在下次评估时重新挂出；不想被重挂请暂停或停止策略。
- **停止类命令与部分成交的优先级**：`stop`、走锚保护、`emergency_stop` 一旦生效，引擎不再产生任何新意图（包括卖出意图）。命令生效前已成交的买入（含部分成交）按普通持仓保留；`pause` 不结束本次 run，恢复时对账后补挂缺失卖单；`stop`/`guard_triggered`/`emergency_stop` 结束本次 run，遗留持仓计入敞口但不自动挂卖单。
- **持仓归属**：策略只为本 run 内自己成交产生的净买入挂卖单。机器人开始前已有、或由外部转入/手工买入的 USDGO 属于“外部持仓”：计入敞口上限，但策略不为其挂卖单、不自动卖出。`stop` 后重新 `start` 或走锚保护后重新启动都是**新 run**，不接管旧 run 的遗留持仓或档位状态（旧持仓仍计入敞口，由人工处理）。
- 策略只产出意图；价格/数量舍入、最小金额校验、额度检查、下单全部由解析层与执行层完成。
- 策略状态由数据库中的 `orders`/`fills` 与自身运行记录重建，重启后与交易所对账一致才自动恢复。

## 10. 风控：硬性上限

### 10.1 三条上限的定义（均以 USDT 计价）

| 上限 | 定义 | 检查对象 |
|---|---|---|
| 单笔上限 `per_order_cap` | 单笔订单的名义金额：限价单（含限价计划单）= `price × qty`（计划单取 limit price）；**市价买单与市价计划买单一律拒绝** | 买入订单 |
| 持仓敞口上限 `exposure_cap` | 账户内该基础币全部持仓的估值 + 未成交买单剩余预占金额。持仓估值：机器人自己买入的数量按平均成本（买入累加、卖出按平均成本扣减）；外部持仓（机器人开始前已有、外部转入或手工买入）按当前参考价估值 | 买入订单 |
| 买入累计上限 `buy_cumulative_cap` | 滚动窗口（默认 24 小时，可配 1–168 小时）内已成交买入金额 + **全部**未成交买单的剩余预占金额 | 买入订单 |

- 默认值：`per_order_cap=30`、`exposure_cap=100`、`buy_cumulative_cap=300`、`window_hours=24`（均可在界面修改）。默认网格 4 档 × 25 USDT：第一轮买入后敞口到 100；卖出成交降低敞口后允许下一轮；买入累计 300 允许 24 小时内约 3 轮（12 笔）买入，之后到窗口滑出前重新挂单会被拒绝（见 §9）。
- 基础币持仓以交易所账户资产为准（可用 + 冻结，含挂卖单锁定的数量）。
- 买入订单必须同时通过三条：`N ≤ per_order_cap`、`exposure_used + N ≤ exposure_cap`、`window_used + N ≤ buy_cumulative_cap`；否则整笔拒绝，返回哪条上限、当前值、本次金额、超出多少。**不自动缩量**。
- 卖出订单不占三条额度（减仓）；仍受交易对规则与可用持仓校验。
- 累计窗口按成交时间计数；未成交买单的预占不论挂单时间一律计入，保证任意滚动窗口内买入不超过上限。撤单/拒绝/失效时释放预占；成交时预占转为实际成交并按成交时间重新计入。
- 计划单：限价计划单按限价×数量占额，改单按 §7.4 处理。
- 额度按模式（实盘/模拟）分别占用与统计。
- 所有检查、预占、结算都在引擎的数据库事务中完成，并锁定 `risk_state` 行串行化（引擎是唯一写入者，锁保证崩溃恢复与并发意图安全）。

### 10.2 修改上限

- 界面修改额度以命令交给引擎；引擎预检：若新上限低于当前占用（持仓成本/窗口已用），拒绝保存并返回当前占用，提示先撤单/减仓/等待窗口滑出。拒绝立即生效，避免“保存后已超限”。
- 每次修改写入审计日志（时间、旧值、新值）。

### 10.3 紧急停止

- 界面按钮 → `emergency_stop` 命令：停止所有策略、撤销本机器人全部未完成订单（含计划委托），记录审计；引擎离线时命令排队，重启后执行。
- 界面显示执行进度与失败订单；重复点击幂等。

## 11. 数据模型（PostgreSQL，建议表）

- `strategy_runs(id, strategy_type, symbol, mode, params_json, status, status_reason, created_at, started_at, stopped_at, updated_at)`
- `intents(id, run_id, created_at, kind, symbol, side, order_type, quote_amount, quantity, price, payload_json, status, reject_code, reject_detail, resolved_json)`
- `orders(id, intent_id, run_id, mode, client_oid UNIQUE, exchange_order_id, symbol, side, order_type, price, quantity, quote_amount, filled_qty, avg_fill_price, fee, fee_currency, status, exchange_status, purpose, grid_level_price, parent_order_id, is_plan, trigger_json, created_at, updated_at, submitted_at, terminal_at)`
- `fills(id, order_id, mode, exchange_trade_id UNIQUE, price, quantity, quote_amount, fee, fee_currency, filled_at)`
- `plan_orders`（与 `orders` 分开，或复用 `orders` 加 `is_plan`；实现时二选一，保持计划单及其子单关联）
- `risk_limits(id, per_order_cap, exposure_cap, buy_cumulative_cap, window_hours, updated_at)`
- `risk_state(id=1)`（行锁用）；`reservations(id, order_id, mode, amount, state active/consumed/released, created_at, released_at)`
- `commands(id, type, payload_json, status, created_at, started_at, finished_at, result_json, error)`
- `engine_status(id=1, heartbeat_at, mode, ws_public_state, ws_private_state, reconcile_state, reconcile_detail, active_run_id, version)`
- `balances(mode, asset, available, frozen, updated_at)`（最新快照）
- `exchange_credentials(id=1, api_key_masked, api_key_enc, secret_enc, passphrase_enc, updated_at)`（加密存储）
- `system_logs(id, ts, level, source, message, detail_json)`（保留期裁剪）

金额与数量用 `NUMERIC`，禁止浮点。

## 12. Web 管理界面（1–7 组）

单用户登录后进入，HTMX 局部轮询刷新（1–2s）。页面：

1. **总览 `/`**：引擎/WS 状态、对账状态；USDT/USDGO 余额与总资产；当前策略参数、档位状态与浮动盈亏；额度使用（当日买入累计/上限、敞口/上限）；最新价、买卖盘口前几档、24h 区间。
2. **策略 `/strategy`**：策略列表（单实例）、启动/暂停/停止、参数表单（仅停止时可改）、当前挂单与各档成交情况、状态与原因。
3. **风控 `/risk`**：三条上限配置与保存结果；当前占用；超限拒绝记录；**紧急停止按钮**（停止并撤单）；实盘/模拟模式切换（校验条件）。
4. **订单与成交 `/orders`**：本机器人当前挂单（撤销单笔/全部）、历史订单、成交记录（价格、数量、手续费、时间）、订单与意图/策略档位的关联。
5. **意图与日志 `/intents`、`/logs`**：意图列表与状态（待执行/已执行/部分成交/已拒绝/失败）；拒绝原因含上限名称与超出金额；API 调用错误与重试记录。
6. **系统 `/system`**：最近运行日志（可筛选）、API 限频余量、最近错误、服务重启记录、对账差异。
7. **账户与安全 `/settings`**：修改登录密码；API 凭证配置（只显示脱敏 Key 与配置状态，Secret/Passphrase 只写不回显，保存走引擎命令）；费率展示（USDGO/USDT 0/0，可刷新）。

Web 不直接调用交易所；所有写操作走 `commands` 表并展示命令状态。

## 13. 安全

- 单用户：用户名 + Argon2id 密码哈希放服务器配置文件（`/etc/gridbot/`，0600）；会话为签名 Cookie（HttpOnly、SameSite、Secure），登录失败限速；POST 表单带 CSRF 校验。
- 两个服务以同一专用系统用户 `gridbot` 运行，主密钥 `/etc/gridbot/master.key`（0600）对该用户可读；Web 只监听 `127.0.0.1`；Nginx 提供 TLS；可选来源 IP 白名单。
- API 凭证：只开现货交易 + 只读权限，不开提现；加密存库（Fernet）；界面与接口永不返回 Secret/Passphrase；日志过滤器屏蔽密钥字段；凭证只在引擎内存中用于签名。更新路径：设置页在 Web 内存中用主密钥加密成 Fernet 密文 → `commands.payload_json` 只存密文 → 引擎解密校验 → 写入 `exchange_credentials` → 命令完成后清空 payload；明文不落库、不进日志。
- 代码仓库不含任何凭证与主密钥；`.env` 等排除在版本控制外。
- 前端不使用外网 CDN（静态资源随应用部署）。

## 14. 可观测性与日志

- 结构化日志：服务日志进 journald；关键事件进 `system_logs` 供界面查看（意图、命令、API 错误、WS 断线重连、对账结果、额度修改、紧急停止）。
- 每个意图保留完整生命周期：产生 → 解析（通过/拒绝原因）→ 风控（通过/拒绝哪条上限）→ 下单（client_oid/交易所订单号）→ 成交/终态。
- `engine_status.heartbeat_at` 每秒更新，Web 据此显示引擎存活。

## 15. 测试与验证

- 单元测试：风控不变量（任意顺序与并发的买单序列不突破三条上限；先占后发、崩溃恢复不重复计数）；解析层换算与拒绝；网格状态机（启动、成交、部分成交、撤单、重新挂单、走锚、暂停/恢复）；成本法与敞口记账。
- 适配器：用录制的 Bitget 响应做夹具；签名/参数/错误码测试；适配器契约测试可复用于经典、模拟、未来 UTA。
- 集成测试：真实 PostgreSQL（测试库/临时 schema），覆盖事务与行锁；引擎重启、命令重放、紧急停止离线排队。
- 模拟模式端到端：真实公共行情驱动 PaperAdapter，跑通策略→解析→风控→订单→成交→对账。
- 实盘验证：正式实盘前用极小金额（在 100 USDT 内）经用户确认后做一笔真单冒烟；不进入自动测试。
- 验收标准：模拟模式与重启/断线/紧急停止场景全部通过，风控不变量测试全绿，才允许开启实盘模式。

## 16. 部署

- 代码 `/opt/gridbot`（虚拟环境），配置 `/etc/gridbot/`（env、主密钥，0600）；PostgreSQL 建库 `gridbot` 与角色；Alembic 迁移。
- systemd 单元：`gridbot-engine.service`、`gridbot-web.service`（`Restart=always`，专用用户，只读/受限文件系统权限视需要）。
- Nginx 反向代理到 `127.0.0.1:<web端口>`，配 TLS；不触碰服务器上其他服务。
- 日志轮转与数据库备份（`pg_dump` 定时任务）纳入部署步骤。

## 17. 留给构建者的决定

- 界面视觉与 CSS 细节（保持简单、无外网资源）；表单布局。
- 重试/退避的具体时间参数、对账周期（建议 60s）、日志保留量。
- 模拟撮合的精确规则（何时视为成交、部分成交模拟）。
- 经典适配器各端点的参数细节与限频数值（实现时对照 OpenAPI 文档核实）。
- 计划委托在表中的存储方式（独立表或 `orders.is_plan`，二选一）。

## 18. 我在设计中做的取舍（请一并检查）

1. 进程间通信走 PostgreSQL 命令表（而不是本地 HTTP 或消息队列）：持久、无新依赖、引擎离线也能排队；代价是 ≤1s 轮询延迟。
2. 两个服务用同一专用 Unix 用户与同一数据库角色（进程隔离而非权限隔离）；凭证更新时 Web 只在内存加密，密文进命令 payload，引擎解密存储后清空 payload。
3. 卖出不占三条额度；三条上限只约束买入方向（讨论中已提出，用户未反对）。
4. 市价买单与市价计划买单一律拒绝（无法硬保证单笔上限）；限价计划单按限价×数量计额；市价卖单允许。
5. 敞口包含账户内全部 USDGO 持仓：机器人买入按平均成本、外部持仓按参考价；外部持仓不自动挂卖单。
6. 默认额度：单笔 30 / 敞口 100 / 买入累计 300 每 24 小时；网格 4 档 × 25 USDT、卖出加 2 tick、保护区间 0.9990–1.0020。
7. 额度拒绝的档位不逐 tick 重试，仅在占用变化或每 60s 评估；配置/能力拒绝与连续 3 次交易所拒绝转 `needs_attention`。
8. 策略暂停保留挂单、不产生新意图；停止/走锚/紧急停止撤销本机器人挂单、不市价卖持仓，遗留持仓不自动挂卖单；stop 后再 start 是新 run，不接管旧档位/持仓。
9. 降低上限若低于当前占用，拒绝保存并提示先撤单/减仓；买入累计窗口为滚动 N 小时（默认 24h）。
10. 模拟模式做成同一适配器协议的 PaperAdapter，独立账本与独立额度占用；切换模式要求策略已停止且无未完成订单。
11. 引擎重启后若对账一致且策略原为运行中则自动恢复，否则进入 `needs_attention` 不自动下单；外部活动（手工单、充提）不触发对账告警。
12. 凭证：同一服务用户可读主密钥；Web 不调用交易所接口。
