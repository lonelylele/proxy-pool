# ZenPool

共享出口节点 + 多项目租约 + 项目级信誉隔离的通用代理池。

同一个 slot 可以同时被项目 A 和项目 B 使用；A 的目标把 IP 封了，只影响
`(project=A, target=A, slot)`，B 继续用。只有节点断线、端口不可用这类全局
故障才会从共享池移除。

## 能力

- 订阅拉取、Clash YAML 解析、稳定 node_id、去重
- mihomo listener 按端口绑定节点，一个 slot 一个固定出口
- 本地 HTTP CONNECT 转发代理
- 多项目 `lease`：`project + target + session` 粘性复用同一个 slot
- 项目级封禁/冷却/额度：`(project, target, slot)`，互不连累
- `ok / ignore / rotate / ban / cooldown / quota` 由项目自己决定
- 封禁后自动轮换该项目粘在该 slot 上的会话
- 项目配额、单 slot 并发上限
- 全局健康监控：每 30 秒用真实 HTTPS 探测每个 slot，连续 3 次失败才移除并补位
- 控制 API：租借、回报、轮换、释放、项目状态

## 结构

```text
zenpool/                    通用池核心
  subparse.py               订阅解析
  mihomo.py                 mihomo 配置/端口
  probe.py                  连通性/出口 IP/延迟
  store.py                  节点/slot/全局状态
  pool.py                   slot 选择、mihomo 应用、基础 proxyfile
  gateway.py                HTTP CONNECT 转发代理
  tenant.py                 项目/目标/租约/项目级信誉/健康监控
  contrib/
    opencode_policy.py      OpenCode 专用 S1–S5 分类（可选）

scripts/
  pool_service.py           常驻服务 + 控制 API
  pool_admin.py             项目/目标管理 CLI
  dev/                      一次性探测、smoke、stage1 实验脚本

docs/
  proxy-pool.md             通用池设计
  tenant-api.md             多租户 API
  operations.md             运维
  architecture-review.md    早期架构评审

deploy/                     systemd / Caddy / env 示例
tests/                      测试
tools/                      mihomo 等二进制（不提交）
work/                       运行时数据（不提交）
```

## 快速开始

```bash
python -m pip install -r requirements.txt
python -m unittest discover -s tests -t .
```

创建项目：

```bash
python3 scripts/pool_admin.py create-project --name project-a --target site-a
python3 scripts/pool_admin.py create-project --name project-b --target site-b
python3 scripts/pool_admin.py list
```

租借：

```bash
curl -sS http://127.0.0.1:28082/v1/lease \
  -H "Authorization: Bearer $PROJECT_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"target":"site-a","session":"user-123","ttl_seconds":300}'
```

回报：

```bash
curl -sS http://127.0.0.1:28082/v1/leases/$LEASE_ID/report \
  -H "Authorization: Bearer $PROJECT_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"action":"ban","ttl_seconds":3600,"reason":"ip_abuse","auto_rotate":true}'
```

默认值：lease 300s、ban 3600s、`auto_rotate=true`、项目 10 slots / 100 leases、
单 slot 50 leases。全部可由项目覆盖。

## 自定义策略

通用池只执行项目给的 `action`，不需要内置目标语义。

如果某个项目想回传原始 HTTP 响应，让池子代判，可以按
`zenpool/contrib/opencode_policy.py` 的方式实现一个纯函数分类器，再通过
`LeaseManager.report_legacy()` 或自己的适配层接入。核心不依赖它。

## 部署

生产模板见 `deploy/`。控制 API 和代理入口默认只监听回环：

```text
127.0.0.1:28082  控制 API
127.0.0.1:28080  代理入口
```

外部项目优先使用 SSH 隧道或 WireGuard；不要直接公网暴露 HTTP CONNECT 代理。

### 可选：legacy 消费者

如果某个消费者仍想回传原始响应，而不是自己判定 `action`，可以启用 legacy
入口：

```text
--legacy-project opencode
--legacy-target opencode
--legacy-proxyfile /opt/zenpool/work/pool/opencode2api-proxies.txt
```

启用后：

- `POST /report` 接受原始 `status` / `headers` / `body` / `model` / `ttft_ms`
- 池子用 `zenpool/contrib/opencode_policy.py` 分类
- 该消费者得到自己的过滤后 proxyfile，其封禁不影响其他项目

不启用时这是一个纯多租户池，没有 `/report` 兼容行为。

## 安全

不要提交：

- `订阅拉取地址.txt` / `subscriptions.txt`
- `opencode2api.env`
- `work/pool/feedback-token.txt`
- `work/pool/gateway-password.txt`
- 任何项目 key
