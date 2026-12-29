# Komari WeCom Interactive Bot

轻量级 **Komari 监控面板** 企业微信双向交互机器人（与 MoviePilot / LyDeck / AVDB 完全解耦），同时提供：

1. **底部自定义快捷菜单**（启动自动同步）：`节点总览` / `监控工具`（离线节点、高负载排行、延迟监测、告警日志）/ `快捷帮助`。
2. **微信内随时查监控**：支持 `总览`、`1`（或节点名称）、`离线`、`排行`、`延迟 [编号]`、`流量 [编号]`、`日志`、`静音 1` / `恢复 1`。
3. **原生 Komari Webhook 接管（`POST /api/komari/webhook`）**：把 Komari 通知渠道 Webhook URL 指向本服务后，每条离线/高负载告警都会自动格式化成企业微信卡片并附带节点快捷编号（如「回复 `1` 查详情 · `静音 1` 关闭离线告警」）。

## 快速部署

1. 复制 `.env.example` 为 `.env`，填入新建的 **Komari 企业微信自建应用** 凭证与 `KOMARI_BASE_URL`、`KOMARI_PUBLIC_URL`（如需使用「日志 / 流量配额 / 静音告警」，再填入 `KOMARI_API_KEY` 或 `KOMARI_USERNAME` / `KOMARI_PASSWORD`）。
2. 启动容器（拉取 GHCR 预构建镜像，或加 `--build` 本地源码构建）：
   ```bash
   docker compose up -d
   ```
3. 在反代（Caddy / Nginx）将公网路径反代到 `127.0.0.1:8092`，例如：
   ```caddy
   handle_path /komari-bot/* {
       reverse_proxy 127.0.0.1:8092
   }
   ```
4. 在企业微信 **Komari 应用 → 接收消息 → 设置 API 接收** 中填写：
   - URL：`https://<你的域名>/komari-bot/api/wecom/callback`
   - Token / EncodingAESKey：与 `.env` 一致
5. （可选）把 Komari 后台「通知渠道 → Webhook URL」改为：
   `https://<你的域名>/komari-bot/api/komari/webhook`（若配置了 `WEBHOOK_SECRET`，追加 `?secret=你的密钥`），告警即可直接以带交互编号的企微卡片送达。
