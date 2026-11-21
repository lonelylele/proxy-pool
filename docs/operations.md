# 运维

生产只部署在 HK VPS，目录 `/opt/zenpool`。

## 服务

```bash
ssh hk
systemctl status zenpool caddy
journalctl -u zenpool -f
```

端口：

| 服务 | 地址 |
|---|---|
| 池代理 | `127.0.0.1:28080` |
| 控制 API | `127.0.0.1:28082` |
| mihomo API | `127.0.0.1:19094` |

## 关键文件

```text
/opt/zenpool/
  zenpool/                    通用池核心
  scripts/pool_service.py     常驻服务
  scripts/pool_admin.py       项目管理
  subscriptions.txt           订阅地址（不要提交）
  work/pool/
    pool.sqlite3              节点/slot/全局状态
    tenants.sqlite3           项目/租约/项目级状态
    pool-proxies.txt          全局基础 proxyfile
    gateway-password.txt      代理密码
```

## 常用命令

```bash
# 状态
curl -sS http://127.0.0.1:28082/status
curl -sS http://127.0.0.1:28082/v1/status \
  python3 scripts/pool_admin.py list

# 项目
cd /opt/zenpool
python3 scripts/pool_admin.py list
python3 scripts/pool_admin.py create-project --name project-a --target site-a

# 重启
systemctl restart zenpool
```

如果运行 legacy 消费者，其代理文件变化也会自动热重载，无需手工重启。

## 刷新

- 订阅拉取 + 探测：默认每天 09:00 / 15:00
- 全量探测会重建 slot；`pool-proxies.txt` 是全局基础 proxyfile。
- 全局健康监控每 30 秒并发探测一次：经每个 slot 的 CONNECT/TLS 请求一个中性 HTTPS 目标，连续 3 次失败才全局移除

## 备份

重启或升级前：

```bash
cd /opt/zenpool
ts=$(date +%Y%m%d-%H%M%S)
cp work/pool/pool.sqlite3 work/pool/pool.sqlite3.bak-$ts
cp work/pool/tenants.sqlite3 work/pool/tenants.sqlite3.bak-$ts
cp bin/opencode2api bin/opencode2api.bak-$ts
```

## 安全

- `subscriptions.txt`、`opencode2api.env`、`feedback-token.txt`、`gateway-password.txt` 不要提交
- 控制 API 和代理入口只监听回环
- 外部项目优先走 SSH 隧道或 WireGuard；Caddy 只作为 API 入口示例
- 不要直接公网暴露 HTTP CONNECT 代理

## 刷新失败必须能把池子留住（2026-11-21 事故）

现象：某天 09:01 订阅刷新失败，日志只有一句 `refresh failed; keeping existing pool`，
但网关随即对所有请求返回 `503 No active proxy slots`，`/status` 变成 `active=0`
（40 -> 0），必须人工 `systemctl restart zenpool` 才恢复。

根因是三处叠加：

1. `PoolStore.sync_candidates()` 在启动任何 listener **之前**就落库，而且 upsert 的
   `CASE` 只保留 `degraded`，原来的 `active` 一律被打回 `ready` —— 此刻 active 已经是 0。
2. `PoolManager.reconcile()` 随后重载 mihomo，`wait_ports(timeout=12)` 没等到全部
   listener 起来就抛异常，于是 `set_states(active_ids)` 永远执行不到，也没回滚。
3. `HealthMonitor._tick()` 开头就是「没有 active 成员就 return」，而 `reconcile()` 的
   另一个触发点是每日刷新。0 active 意味着**再也没有任何重试**。

现在：

- `sync_candidates()` 保留既有 `active`（只由 `reconcile()` 决定谁真正在跑）；
- `accept_probe()` 先快照 `(state, slot_port)`，失败时 `restore_states()` 回滚并用旧集合
  重跑一次 `reconcile(force=True)`，只存在于失败探针里的节点被标 `retired`；
- `reconcile()` 的超时改为可配（`--slot-ready-timeout`，默认 30s），报错点名没起来的端口；
- `HealthMonitor` 在 active=0 时会主动 `reconcile(force=True)` 尝试自愈（每 interval 最多一次）。

验证方式（不需要重启）：

```bash
python3 - <<'EOF'
import sqlite3
db = sqlite3.connect("/opt/zenpool/work/pool/pool.sqlite3")
db.execute("update members set state='ready' where state='active'"); db.commit()
EOF
sleep 40 && curl -s http://127.0.0.1:28082/status | python3 -c 'import json,sys;print(json.load(sys.stdin)["active"])'
# 日志应出现：pool had no active slot; reconcile recovered active=40
```
