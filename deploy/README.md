# 部署示例

这些是代理池本体的部署模板，不包含凭据。

| 文件 | 用途 |
|---|---|
| `systemd/zenpool.service` | 代理池常驻服务 |
| `caddy/Caddyfile.example` | 只暴露多租户 API 的示例 |

安装：

```bash
sudo cp systemd/zenpool.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now zenpool
```

目录约定：

```text
/opt/zenpool/
  .venv/
  bin/mihomo
  subscriptions.txt
  work/pool/
```

不要把这些文件提交到仓库：

- `subscriptions.txt`
- `work/pool/feedback-token.txt`
- `work/pool/gateway-password.txt`
- `work/pool/*.sqlite3`

代理入口 `127.0.0.1:28080` 不要直接公网暴露。外部项目优先使用 SSH 隧道或
WireGuard；Caddy 示例只反代 `127.0.0.1:28082` 的 `/v1/*`。
