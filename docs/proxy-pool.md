# ZenPool 通用代理池

共享出口节点 + 多项目租约 + 项目级信誉隔离。

## 设计目标

- 同一批节点/出口 IP 可以同时被多个项目使用
- 项目 A 对某个目标的封禁、冷却、额度状态，不影响项目 B
- 项目按 `session` 粘性使用同一个 slot，触发自己的规则后再轮换
- 只有全局故障（节点断线、端口不可用）才从共享池移除
- 对外提供租借/回报/轮换/释放 API，而不是让项目直接读全局 proxyfile

## 三层状态

```text
全局层
  node / slot / 端口 / mihomo / 出口 IP / 端口健康 / 延迟

项目层
  project A + target A + session -> lease -> slot
  project B + target B + session -> lease -> slot

信誉层
  (project, target, slot) -> ok / cooling / banned / quota
```

| 层 | 示例 | 影响范围 |
|---|---|---|
| 全局 slot | 端口关闭、节点断线 | 所有项目 |
| 项目×目标 slot | 403 IP abuse、429 额度 | 只影响该项目+目标 |
| 租约 | 某个 session 当前粘在哪个 slot | 只影响该 session |

## 核心组件

| 模块 | 职责 |
|---|---|
| `zenpool/subparse.py` | 订阅解析、稳定 node_id、去重 |
| `zenpool/mihomo.py` | mihomo 配置生成、listener 端口、API |
| `zenpool/probe.py` | Stage1 连通性、出口 IP 采样、延迟 |
| `zenpool/store.py` | 节点/端口/全局状态持久化 |
| `zenpool/pool.py` | slot 选择、mihomo 应用、基础 proxyfile |
| `zenpool/gateway.py` | 本地 HTTP CONNECT 转发代理 |
| `zenpool/tenant.py` | 项目、目标、租约、项目级信誉、健康监控 |
| `scripts/pool_service.py` | 常驻服务、控制 API、定时刷新 |
| `scripts/pool_admin.py` | 创建项目/目标、轮换 key |

## 请求流程

```text
项目 A
  POST /v1/lease {target, session}
        │
        ▼
LeaseManager 选 slot
  - 全局 healthy
  - 未被 (A, target) 封禁/冷却
  - 项目 max_slots / max_leases 未超
  - slot 当前 lease 数未超上限
        │
        ▼
返回 proxy: http://slot-31043:pw@127.0.0.1:28080
        │
项目 A 使用该代理访问自己的目标
        │
        ▼
POST /v1/leases/{id}/report {action, ttl_seconds}
        │
        ▼
只写 (A, target, slot) 状态；必要时吊销/轮换 A 的会话
```

## 粘性与轮换

- 唯一键：`project + target + session`
- 有效期内重复 `lease` 返回同一个 slot，`reused=true`
- `rotate` 只换当前会话
- `ban/cooldown/quota` 命中后，该项目粘在该 slot 上的所有会话一起失效
- `auto_rotate=true` 时，池子尝试为这些会话分配新 slot；失败则返回 `revoked`

## 全局健康

`HealthMonitor` 每 30 秒通过每个 slot 的本地代理发起一次真实 HTTPS 请求（CONNECT + TLS + HTTP），不只看端口：

```text
经 slot → https://www.gstatic.com/generate_204
连续 3 次失败
  → 吊销所有项目在该 node 上的 lease
  → member 进入 degraded
  → reconcile 释放端口
  → 从 ready 补位
```

这能抓住“端口还在 listen，但 CONNECT/TLS 已经坏了”的节点。
项目回报的传输错误只写项目状态，不直接触发全局移除；目标级 429/403 也不会移除共享节点。

## 目录

```text
zenpool/                通用池核心
  contrib/              可选的目标策略（如 OpenCode S1–S5）
scripts/pool_service.py 常驻服务 + 控制 API
scripts/pool_admin.py   项目管理 CLI
docs/                   设计、API、运维
deploy/                 systemd / Caddy 示例
tests/                  Python 测试
work/                   运行时数据（不提交）
```

## 本地验证

```bash
python -m pip install -r requirements.txt
python -m unittest discover -s tests -t .
```

不要求本地常驻服务；生产只部署在 HK。
