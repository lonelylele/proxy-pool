# 部署示例

这些是 HK 单机部署的模板，不包含凭据。

| 文件 | 用途 |
|---|---|
| `systemd/zenpool.service` | 代理池常驻服务 |
| `systemd/opencode2api.service` | OpenCode 消费者（可选） |
| `caddy/Caddyfile.example` | 只暴露多租户 API 的示例 |
| `env/opencode2api.env.example` | OpenCode 反馈 token 环境变量示例 |

安装：

```bash
sudo cp systemd/zenpool.service /etc/systemd/system/
sudo cp systemd/opencode2api.service /etc/systemd/system/   # 可选
sudo systemctl daemon-reload
sudo systemctl enable --now zenpool
```

目录约定：

```text
/opt/zenpool/
  .venv/
  bin/mihomo
  bin/opencode2api
  subscriptions.txt
  config.json
  opencode2api.env
  work/pool/
```

不要把这些文件提交到仓库：

- `subscriptions.txt`
- `opencode2api.env`
- `work/pool/feedback-token.txt`
- `work/pool/gateway-password.txt`
- `work/pool/*.sqlite3`

代理入口 `127.0.0.1:28080` 不要直接公网暴露。外部项目优先使用 SSH 隧道或
WireGuard；Caddy 示例只反代 `127.0.0.1:28082` 的 `/v1/*`。
