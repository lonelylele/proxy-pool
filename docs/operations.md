# 运维

生产只部署在 HK VPS，目录 `/opt/zenpool`。

## 服务

```bash
ssh hk
systemctl status zenpool opencode2api caddy
journalctl -u zenpool -f
journalctl -u opencode2api -f
```

端口：

| 服务 | 地址 |
|---|---|
| 池代理 | `127.0.0.1:28080` |
| 控制 API | `127.0.0.1:28082` |
| opencode2api | `127.0.0.1:8080` |
| mihomo API | `127.0.0.1:19094` |

## 关键文件

```text
/opt/zenpool/
  zenpool/                    通用池核心
  scripts/pool_service.py     常驻服务
  scripts/pool_admin.py       项目管理
  config.json                 opencode2api 配置
  opencode2api.env            反馈 token（不要提交）
  subscriptions.txt           订阅地址（不要提交）
  work/pool/
    pool.sqlite3              节点/slot/全局状态
    tenants.sqlite3           项目/租约/项目级状态
    pool-proxies.txt          全局基础 proxyfile
    opencode2api-proxies.txt  OpenCode 过滤后的 proxyfile
    feedback-token.txt        OpenCode/legacy 反馈 token
    gateway-password.txt      代理密码
```

## 常用命令

```bash
# 状态
curl -sS http://127.0.0.1:28082/status
curl -sS http://127.0.0.1:28082/v1/status \
  -H "Authorization: Bearer $(cat /opt/zenpool/work/pool/feedback-token.txt)"

# 项目
cd /opt/zenpool
python3 scripts/pool_admin.py list
python3 scripts/pool_admin.py create-project --name project-a --target site-a

# 重启
systemctl restart zenpool
systemctl restart opencode2api
```

`opencode2api` 监听 `opencode2api-proxies.txt` 的 mtime，proxyfile 变化自动热重载，无需手工重启。

## 刷新

- 订阅拉取 + 探测：默认每天 09:00 / 15:00
- 全量探测会重建 slot；`pool-proxies.txt` 更新后，`opencode2api-proxies.txt` 由后台线程每 5 秒重新过滤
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

## OpenCode

OpenCode 只是一个消费者：`project=opencode`、`target=opencode`。
它的反馈、patch 和历史运维细节在单独的 OpenCode 仓库：

- `docs/opencode.md`
- `integrations/opencode/`

本仓库的 `zenpool/contrib/opencode_policy.py` 只在兼容旧 `/report` 时使用；
新项目应直接传 `action`。

从旧的合并部署升级时，`zenpool.service` 必须显式加：

```text
--legacy-project opencode
--legacy-target opencode
--legacy-proxyfile /opt/zenpool/work/pool/opencode2api-proxies.txt
```

否则 `/report` 默认关闭。
