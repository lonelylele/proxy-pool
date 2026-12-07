# 多租户 API

控制面默认监听 `127.0.0.1:28082`。项目使用自己的 key：

```http
Authorization: Bearer <project-key>
```

## 默认值

| 参数 | 默认 | 说明 |
|---|---:|---|
| lease TTL | 300s | 项目可改，上限 7 天 |
| ban/cooldown/quota TTL | 3600s | 项目可改，上限 7 天 |
| auto_rotate | true | 封禁后自动给受影响会话换 slot |
| max_slots | 10 | 项目最多占用多少个不同 slot |
| max_leases | 100 | 项目最多同时多少个活跃会话 |
| max_leases_per_slot | 50 | 单个 slot 跨项目总并发 lease 上限 |

## 创建项目

```bash
python3 scripts/pool_admin.py create-project --name project-a --target site-a
python3 scripts/pool_admin.py create-project --name project-b --target site-b
python3 scripts/pool_admin.py list
```

key 只显示一次。可覆盖默认值：

```bash
python3 scripts/pool_admin.py create-project \
  --name project-a --target site-a \
  --max-slots 20 --max-leases 200 \
  --lease-ttl 600 --ban-ttl 7200 \
  --auto-rotate true
```

## 选点策略（2026-11-20 修正）

`_select()` 的排序键是 **先负载、后质量**：

```
(该 slot 已租数, 该出口 IP 已租数, 是否有成功记录, 延迟, 探测延迟, port)
```

即先把 lease 摊到不同 slot / 不同 `exit_ip` 上，同等负载下才比较快慢。

历史 bug：早期版本把 `latency` 放在 `slot_lease_counts` 之前，谁探测最快就谁通吃，
直到撞上 `max_leases_per_slot`。实测某项目要 24 个 lease，全部落在同一个 slot
（33 个 slot 里），所谓「24 个出口 IP」其实只有 1 个 —— 对按 IP 计配额的上游
（免费层、x402 预授权）等于把 24 路并发压成 1 路。回归测试：
`tests/test_tenant.py::test_leases_spread_across_slots` / `..._exit_ips`。

## 快速接入方式

### 方式一：免 API 直连（零代码，适合 curl / 爬虫 / Playwright / 任意 `HTTP_PROXY` 工具）

直接把**项目自己的 `PROJECT_KEY`** 作为代理密码、用户名写成 `<target>~<session>`（项目只有一个 target 时可直接写 `<session>`）：

```bash
export HTTP_PROXY="http://site-a~user-123:${PROJECT_KEY}@127.0.0.1:28080"
export HTTPS_PROXY="$HTTP_PROXY"
curl -sS https://api.ipify.org
```

网关自动校验 `PROJECT_KEY`、按 `(project, target, session)` 分配或复用粘性 slot（走内存缓存、完整受 `max_slots`/`max_leases`/项目封禁约束，无需调用 `/v1/lease`）。

跨机 / Docker / WireGuard 部署时，启动 `pool_service.py` 可指定 `--proxy-host <bind_ip> --proxy-public-host <advertised_ip>`，控制面返回的 `proxy`/`lease_proxy` 会自动使用该地址而非硬编码 `127.0.0.1`。

### 方式二：Python SDK（需要精确回报 `ok`/`ban`/`quota` 与轮换时推荐）

```python
import requests
from zenpool.client import ZenPoolClient

with ZenPoolClient("http://127.0.0.1:28082", project_key=PROJECT_KEY, target="site-a") as pool:
    lease = pool.get("user-123")          # 自动复用与提前续期
    resp = requests.get("https://target.example", proxies=lease.proxies, timeout=15)
    if resp.status_code == 403:
        pool.report(lease, "ban", reason="ip_abuse")  # 自动更新本地缓存为新 slot
    else:
        pool.report(lease, "ok")
```

### 方式三：原始 HTTP API

## 租借

```http
POST /v1/lease
Content-Type: application/json
```

```json
{
  "target": "site-a",
  "session": "user-123",
  "ttl_seconds": 300
}
```

返回：

```json
{
  "lease_id": "ls_...",
  "project": "prj_...",
  "target": "site-a",
  "session": "user-123",
  "slot": 31043,
  "node_id": "...",
  "exit_ip": "47.236.168.243",
  "proxy": "http://slot-31043:pw@127.0.0.1:28080",
  "expires_at": "2026-10-23T18:00:00+08:00",
  "reused": false
}
```

- 同一个 `project + target + session` 有效期内重复调用，返回同一个 lease，`reused=true`
- 无可用 slot：`429 no_eligible_slot` + `Retry-After`
- 项目/slot 容量满：`429 capacity_exceeded`
- 没有全局健康 slot：`503 no_healthy_slot`

## 回报

```http
POST /v1/leases/{lease_id}/report
Content-Type: application/json
```

```json
{
  "action": "ban",
  "reason": "ip_abuse",
  "ttl_seconds": 3600,
  "status": 403,
  "latency_ms": 1200,
  "auto_rotate": true
}
```

| action | 含义 | 作用域 | lease |
|---|---|---|---|
| `ok` | 成功 | 只更新统计 | 保留 |
| `ignore` | 项目自己的问题 | 只记录 | 保留 |
| `rotate` | 只换当前会话 | 不影响 slot 状态 | 换新 slot |
| `cooldown` | 临时冷却 | `project + target + slot` | 吊销/轮换 |
| `ban` | 长封禁 | `project + target + slot` | 吊销/轮换 |
| `quota` | 额度耗尽 | `project + target + slot` | 吊销/轮换 |

`ban/cooldown/quota` 返回：

```json
{
  "action": "ban",
  "state": {"slot": 31043, "state": "ban", "until": "2026-10-24T18:00:00+08:00"},
  "affected_leases": 2,
  "rotated": [
    {"lease_id": "ls_...", "session": "user-123", "slot": 31044,
     "proxy": "http://slot-31044:pw@127.0.0.1:28080"}
  ],
  "revoked": [
    {"lease_id": "ls_...", "session": "user-456", "reason": "no_eligible_slot"}
  ]
}
```

## 轮换 / 释放

```http
POST   /v1/leases/{lease_id}/rotate
DELETE /v1/leases/{lease_id}
```

## 项目状态

```http
GET /v1/status?target=site-a
```

```json
{
  "project": "prj_...",
  "name": "project-a",
  "targets": {
    "site-a": {
      "states": {"ok": 3, "ban": 1, "quota": 2},
      "leases": 5
    }
  },
  "leases": 5,
  "slots": 3,
  "capacity": {
    "max_slots": 10,
    "max_leases": 100,
    "max_leases_per_slot": 50
  }
}
```

项目只能看到自己的状态。

## 错误码

| HTTP | error | 说明 |
|---:|---|---|
| 400 | `invalid_action` / `invalid_session` | 请求参数错误 |
| 401 | `unauthorized` | key 缺失或无效 |
| 404 | `unknown_target` / `lease_not_found` | 目标或 lease 不存在 |
| 410 | `lease_expired` / `lease_revoked` | lease 已失效，重新租借 |
| 429 | `no_eligible_slot` / `capacity_exceeded` | 带 `Retry-After` |
| 503 | `no_healthy_slot` / `tenant_api_disabled` | 全局无健康 slot 或 API 未配置 |

