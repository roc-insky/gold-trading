# GridBot 上线 Runbook

目标环境：Linux 服务器，systemd + Nginx + PostgreSQL；代码部署在 `/opt/gridbot`，
配置在 `/etc/gridbot/`，两个服务（`gridbot-engine`、`gridbot-web`）以专用系统用户
`gridbot` 运行。以下命令默认在服务器上以有 sudo 权限的运维账号执行。

> 安全约束：`/etc/gridbot/` 为 `700`；`gridbot.env`、`master.key`、`user.json`
> 均为 `600`。凭证与主密钥不进仓库、不进日志、不进接口响应。Web 仅监听
> `127.0.0.1`，由 Nginx 提供 TLS；Nginx 操作不得触碰服务器上其他站点。

## 1. 服务器准备

```bash
sudo useradd --system --home /opt/gridbot --shell /usr/sbin/nologin gridbot
sudo install -d -o gridbot -g gridbot /opt/gridbot /etc/gridbot /var/backups/gridbot
sudo chmod 700 /etc/gridbot
```

## 2. 部署代码与虚拟环境

Ubuntu 22.04 默认不提供 Python 3.13，先安装（若服务器已有 3.13 可跳过）：

```bash
sudo apt-get update
sudo apt-get install -y software-properties-common
sudo add-apt-repository -y ppa:deadsnakes/ppa
sudo apt-get update
sudo apt-get install -y python3.13 python3.13-venv
```

以 `gridbot` 用户把仓库部署到 `/opt/gridbot`（git clone 或 rsync），然后安装依赖：

```bash
sudo -u gridbot git clone <repo-url> /opt/gridbot      # 或 rsync -a 仓库内容到 /opt/gridbot
sudo -u gridbot python3.13 -m venv /opt/gridbot/.venv
sudo -u gridbot /opt/gridbot/.venv/bin/pip install -e /opt/gridbot
```

确认入口可用：`sudo -u gridbot /opt/gridbot/.venv/bin/gridbot --help`。

## 3. PostgreSQL

以 postgres 用户创建角色与数据库（密码替换为强密码，并与环境文件一致）：

```bash
sudo -u postgres psql -c "CREATE ROLE gridbot LOGIN PASSWORD 'CHANGE_ME';"
sudo -u postgres psql -c "CREATE DATABASE gridbot OWNER gridbot;"
# 仅本地/测试用的测试库
sudo -u postgres psql -c "CREATE DATABASE gridbot_test OWNER gridbot;"
```

确认 `pg_dump` 可用（备份用）：`which pg_dump`（缺失时安装 postgresql-client）。

## 4. 主密钥、Web 用户与会话密钥

```bash
sudo -u gridbot /opt/gridbot/.venv/bin/gridbot gen-master-key --path /etc/gridbot/master.key
sudo -u gridbot /opt/gridbot/.venv/bin/gridbot create-user --file /etc/gridbot/user.json --username admin
python3 -c "import secrets; print(secrets.token_urlsafe(48))"
```

- `gen-master-key` 生成 Fernet 密钥并写入 `0600` 文件；已存在时失败，需覆盖加 `--force`。
- `create-user` 交互读取密码（也可 `--password`，但不建议留在 shell 历史），写出
  `user.json`（`0600`）。
- 记录上一步生成的会话密钥，填入下一步的 `GRIDBOT_SESSION_SECRET`。
- 检查权限：`sudo ls -l /etc/gridbot/`（目录 `drwx------`，文件 `-rw-------`）。

## 5. 环境文件

```bash
sudo install -o gridbot -g gridbot -m 600 /opt/gridbot/deploy/gridbot.env.example /etc/gridbot/gridbot.env
sudo -u gridbot "${EDITOR:-vi}" /etc/gridbot/gridbot.env
```

至少填写：

- `GRIDBOT_DATABASE_URL` 中的数据库密码；
- `GRIDBOT_SESSION_SECRET` 为上一步生成的随机串；
- 其余变量保持示例默认值即可（全部 `GRIDBOT_*` 变量及说明见文件内注释）。

完成后确认 `sudo ls -l /etc/gridbot/gridbot.env` 为 `gridbot:gridbot`、`600`。

## 6. 初始化数据库

`init-db` 需要 `GRIDBOT_DATABASE_URL` 与仓库根目录的 `alembic.ini`：

```bash
sudo -u gridbot bash -c 'cd /opt/gridbot && set -a && . /etc/gridbot/gridbot.env && set +a && .venv/bin/gridbot init-db'
```

等价于在 `/opt/gridbot` 下加载环境变量后执行 `.venv/bin/alembic upgrade head`。
确认默认风控上限已写入：

```bash
sudo -u postgres psql -d gridbot -c \
  "SELECT per_order_cap, exposure_cap, buy_cumulative_cap, window_hours FROM risk_limits;"
```

预期 `30 | 100 | 300 | 24`。

## 7. systemd 服务

```bash
sudo cp /opt/gridbot/deploy/gridbot-engine.service /opt/gridbot/deploy/gridbot-web.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now gridbot-engine gridbot-web
systemctl status gridbot-engine gridbot-web --no-pager
journalctl -u gridbot-engine -f
```

两个服务均 `Restart=always`、`RestartSec=3`；`ExecStart` 分别是
`/opt/gridbot/.venv/bin/python -m gridbot.engine` 与 `... -m gridbot.web`。
日志为 JSON 输出到 stderr，由 journald 收集与轮转。

## 8. Nginx 与 TLS

```bash
sudo cp /opt/gridbot/deploy/nginx-gridbot.conf.example /etc/nginx/conf.d/gridbot.conf
sudo "${EDITOR:-vi}" /etc/nginx/conf.d/gridbot.conf   # 替换域名与证书路径
sudo nginx -t && sudo systemctl reload nginx
```

示例配置：80 → 443 跳转，443 终止 TLS 后反代到 `http://127.0.0.1:8080`。
**只新增/修改本文件，不触碰服务器上其他站点配置。**

首次部署且尚无证书时，先签发证书再启用本配置（80 跳转配置需要证书已存在）：
可用 `sudo certbot certonly --standalone -d <domain>`（临时停用占用 80 的 nginx）或 DNS-01 方式，
然后替换配置中的域名与证书路径并 `nginx -t && systemctl reload nginx`。

## 9. 数据库备份

```bash
sudo cp /opt/gridbot/deploy/gridbot-backup.service /opt/gridbot/deploy/gridbot-backup.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now gridbot-backup.timer
sudo systemctl start gridbot-backup.service
sudo ls -l /var/backups/gridbot/
systemctl list-timers gridbot-backup.timer --no-pager
```

- 每日 03:30 执行，输出 `/var/backups/gridbot/gridbot-YYYY-MM-DD.sql`，保留 14 天
  （`find ... -mtime +14 -delete`），`umask 077` 保证备份文件仅 `gridbot` 可读。
- 恢复示例：`sudo -u gridbot psql "$(echo "$GRIDBOT_DATABASE_URL" | sed 's/^postgresql+asyncpg:/postgresql:/')" -f /var/backups/gridbot/gridbot-YYYY-MM-DD.sql`
  （先加载 `/etc/gridbot/gridbot.env`）。

## 10. 验收流程（设计 §15）

1. 本地/服务器上 `pytest` 全绿，`ruff check src tests` 无错误。
2. 以 **paper 模式**登录 Web（`https://<域名>/login`），启动策略（真实公共行情），
   观察挂单、成交、重启恢复（`systemctl restart gridbot-engine`）与紧急停止。
3. 核对风控不变量测试全绿、模拟端到端通过、重启/断线/离线紧急停止通过。
4. 检查 Web 登录、CSRF 校验、凭证脱敏（页面/日志不出现 Secret/Passphrase）。
5. 切换 **live** 前必须取得用户明确确认；在 Web 设置页填入只读+现货交易权限的
   API 凭证（禁用提现权限）。
6. live 冒烟：经用户明确批准后，用极小金额单档（如 `buy_levels=[(1.0004,1)]`，
   在 100 USDT 内）验证一笔真实挂单/成交，验证后恢复默认参数。

验收清单（全部满足才允许实盘）：

- [ ] 风控不变量测试全绿；模拟端到端通过；重启/断线/离线紧急停止通过
- [ ] Web 登录、CSRF、凭证脱敏检查通过
- [ ] `systemctl status gridbot-engine gridbot-web` 两个服务均为 `active`
- [ ] 对账状态 `ok`，日志/系统页无 `reconcile_warning`
- [ ] `/var/backups/gridbot/` 已产生备份文件，timer 已启用
- [ ] 切换 live 与真实下单冒烟均经过用户明确批准
