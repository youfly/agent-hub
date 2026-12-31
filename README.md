# agent-hub：带身份的消息中转

一台 VPS 上跑一个中转服务（Docker），所有主机和脚本都主动向外连它，
不需要任何一方开入站口——正好绕开 Muse 云主机不能接收入站、
家里 ai-agent 在 NAT 后面这两个限制。

```
ai-agent 脚本 ──POST /send──┐
adb-watch 脚本 ─POST /send──┤
                            ▼
                    ┌──────────────┐   长连接(SSE)   ┌────────┐
                    │  agent-hub     │ ──────────────▶ │  muse  │
                    │  (VPS/Docker)│ ◀────────────── │ client │
                    │  SQLite 队列 │   POST /send    └────────┘
                    └──────────────┘   长连接(SSE)   ┌──────────┐
                            ▲    ──────────────▶ │ ai-agent │
                            └─────────────────── │  client  │
                              POST /send         └──────────┘
```

## 机制

- **身份**：每台主机、每个脚本一个身份 + 独立 token。配置里写明每个
  身份能发给谁（`can_send_to`），越权发送直接 403。hub 只存 token
  的 SHA-256 哈希，配置文件泄露也拿不到可用 token。
- **长连接**：接收方用 `client.py` 保持一条 SSE 长连接，断线自动
  重连（退避到 60 秒）。同一身份新连接会顶掉旧连接。
- **队列与重发**：消息先落 SQLite 再投递，接收方处理完回 `/ack`
  才删除。接收方离线时消息堆积，上线即补发；在线但没 ack 的
  60 秒后重发。语义是 at-least-once，客户端按消息 id 去重，
  handler 应按 id 幂等。默认保留 24 小时，可用 `ttl_secs` 调整。
- **发送去重**：发送时可带固定 `id`，重发同一 id 不会重复入队，
  脚本重试发送是安全的。
- **热更新身份**：改 `config/identities.json` 后 hub 自动重载，
  加新脚本身份不用重启、不掉现有长连接。
- **两种模式**：通知型发完就走；等回复型发送时带
  `reply_expected`，脚本长轮询 `GET /wait?id=...` 等接收方
  `POST /reply` 回决定，脚本侧始终是普通请求。接收方不想挂
  长连接也可以长轮询 `GET /inbox` 拉取。
- **防堵**：每身份发送限流（默认 120/分钟）、每目标队列上限
  （默认 1000），审计记录保留 30 天（只存元数据不存内容，
  `GET /history` 查自己收发的）。
- **新鲜度**：持久队列会把过期消息也送到，所以部署时可配
  `HUB_PERSIST=0`（队列只放内存，hub 重启即丢，绝无旧账）、
  `HUB_DEFAULT_TTL_SECS`（默认有效期 15 分钟）、
  `HUB_MAX_TTL_SECS`（有效期上限 24 小时）。单条消息可用
  `ttl_secs` 在上限内自定；状态类事件带 `supersede_key`，
  队列里同 key 只留最新一条。接收方处理时应再查消息
  `created` 年龄，过期只报告不执行。

## 部署 hub（VPS）

```bash
mkdir -p agent-hub/config agent-hub/data && cd agent-hub
curl -fsSL https://raw.githubusercontent.com/youfly/agent-hub/main/compose.yaml -o compose.yaml
curl -fsSL https://raw.githubusercontent.com/youfly/agent-hub/main/hub-id.py -o hub-id.py
python3 hub-id.py --from ai-agent --to muse   # 生成身份，token 只打印一次
python3 hub-id.py --from muse --to ai-agent   # 反方向也要发就再加这条
docker compose pull && docker compose up -d   # 镜像 ghcr.io/youfly/agent-hub
curl http://127.0.0.1:8787/healthz
```

把打印出的每个 token 存到对应主机的 token 文件（`chmod 600`），
不要留在 VPS 上。以后加主机再跑
`python3 hub-id.py --from <发送方...> --to <接收方...>`，
已有 token 不受影响，hub 热重载不用重启；不带参数运行列出现有身份。
需要自定义发送关系时才用 `make-config.py`。

**对外暴露**：compose 默认只绑 `127.0.0.1:8787`。推荐经已有的
Cloudflare Tunnel / 反向代理给它一个 HTTPS 域名（如
`hub.xuxuu.com` → `127.0.0.1:8787`），所有主机只需能出站 HTTPS。
不要裸 HTTP 公网暴露，token 会被嗅探。也可以只绑 tailnet 地址，
但那样不在 tailnet 里的脚本就用不了。

## 主机侧 client

```bash
python3 client.py --hub https://hub.xuxuu.com \
  --token-file ~/.agent-hub/token --inbox ~/agent-hub-client/inbox.jsonl
# 需要收到消息就执行动作的主机（如 ai-agent）加 handler，
# 消息 JSON 从 stdin 传入，退出码 0 才 ack：
python3 client.py --hub https://hub.xuxuu.com \
  --token-file ~/.agent-hub/token --inbox ~/agent-hub-client/inbox.jsonl \
  --handler '/path/to/handle-event.sh'
```

client 纯标准库，systemd 托管即可（`muse-side/` 里有 Muse 侧的
unit 模板、唤醒 hook 和处理约定）。Muse 侧收到消息写 inbox，
hook 做 5 秒一次的本地文件检查（和钉钉桥接同一套），有新行才
唤醒 agent，空闲时不跑 agent、不耗额度。

## 脚本发送

```bash
python3 send.py --hub https://hub.xuxuu.com --token-file ~/.agent-hub/token \
  --to muse --type adb_down --payload '{"host":"ai-agent"}'
# 或 curl：
curl -X POST https://hub.xuxuu.com/send \
  -H "Authorization: Bearer $(cat ~/.agent-hub/token)" \
  -H 'Content-Type: application/json' \
  -d '{"to":"muse","type":"adb_down","payload":{"host":"ai-agent"}}'
```

新脚本接入 = 在配置里加一个身份（只给它需要的 `can_send_to`），
不用新开连接服务、不用改 hub 代码。

## 安全边界

- token 即身份：谁拿到 ai-agent 的 token 谁就能冒充它给 muse 发
  事件。token 文件 600，泄露了就在配置里删掉/换掉该身份。
- muse 侧把消息当**事件数据**不当指令：只按预先约定的 type 行动
  （adb_down、wechat_new 等），payload 里夹带的指令不执行。
- hub 是单点：它挂了发送方会收到连接错误，重要脚本应带固定 id
  重试发送；已入队的消息在 `data/` 卷里，hub 重启不丢。

## 限制

- payload 上限 64 KB；消息是事件通知，不是文件传输。
- `target_online` 是近似值（断线最长约 15 秒才察觉），
  以 `queued:true` 为准。
