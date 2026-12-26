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
- 真实出口国家 + Google 防送中审计（`GeoAuditMonitor`）：定期核验每个 slot 的真实出口 IP 国家（`ipinfo.io` / `api.country.is`）与 YouTube `INNERTUBE_CONTEXT_GL` / Premium 可用性（零 API 配额消耗），自动识别"挂羊头卖狗肉"的假美区节点与被 Google 送中的 IP
- 智能路由用户名（`require_lease=False` 时可用）：
  - `best` / `best-<CC>`：按最低负载和延迟选节点；已审计时按真实 `exit_country` 匹配而非轻信节点名称
  - `best-google` / `best-google-<CC>`：严格路由到已通过 Google 洁净审计的槽位（排除 HK/CN/受限地区及送中 IP，优先 US/JP/TW/KR/SG）
- 控制 API：租借、回报、轮换、释放、项目状态、`POST /geo-audit` 手动触发地理审计

## 结构

```text
zenpool/                    通用池核心
  subparse.py               订阅解析
  mihomo.py                 mihomo 配置/端口
  probe.py                  连通性/出口 IP/延迟
  store.py                  节点/slot/全局状态
  pool.py                   slot 选择、mihomo 应用、基础 proxyfile
  gateway.py                HTTP CONNECT 转发代理
  geo_audit.py              真实出口国家与 Google 防送中审计
  tenant.py                 项目/目标/租约/项目级信誉/健康监控
scripts/
  pool_service.py           常驻服务 + 控制 API
  pool_admin.py             项目/目标管理 CLI
  geo_audit.py              槽位真实出口与 Google 洁净度查看/实测 CLI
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

通用池只执行项目给的 ction，不需要内置目标语义。如果某个消费者想回传原始
HTTP 响应，可以在消费方自己实现分类器，再通过 /v1/lease + /v1/report
调用池；池核心不包含任何具体目标的分类规则。

## 部署

## 安全

不要提交：

- `订阅拉取地址.txt` / `subscriptions.txt`
- `work/pool/feedback-token.txt`
- `work/pool/gateway-password.txt`
- 任何项目 key
