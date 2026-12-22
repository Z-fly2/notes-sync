# notes-sync

个人笔记服务的占位说明（实际是一个自用的 VLESS-over-WebSocket 中转入口，跑在 Render 免费 Web Service 上）。

- 根路径 `/` 返回 200 的静态占位页，平台健康检查走它。
- WebSocket 只认 `LINES_JSON.lines.*.path` 里登记的路径（默认 `/ws-us`），VLESS 头里的 uuid 不匹配直接断开。
- 出站：TLS 连上游 HTTPS 代理（URnetwork 家宽出口）→ 发 `CONNECT host:port` → 双向转发。只转 TCP。

## 环境变量

| 变量 | 说明 |
|---|---|
| `LINES_JSON` | 线路配置：`{"lines":{"us":{"uuid":"<uuid>","path":"/ws-us","ur_host":"<token>.<proxy-host>","ur_port":7143}}}`（含令牌主机名，只在 Render 后台 Secret 里配置，不要写进仓库） |
| `DIAL_WARM_DELAY_MS` | TLS 建连后等多久再发 CONNECT，默认 800；正常网络可设 0 |
| `CONFIG_URL` | 可选：用远程 JSON 代替 `LINES_JSON`（启动时拉取一次） |

## 部署（Render 免费档）

仓库根目录的 `render.yaml` 已写好：New → Blueprint → 选本仓库 → 填 `LINES_JSON` → Apply。
