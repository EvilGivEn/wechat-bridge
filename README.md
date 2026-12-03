# WeChat Bridge

**[English](./README_EN.md)** | 简体中文

面向 **AI Agent** 与 **Agent Harness** 的独立微信双向通信网关（基于微信 iLink Bot 协议 / `wechat-clawbot-sdk`）。

无需 Windows 客户端与任何 Hook 注入，单进程 / 单轻量容器常驻运行，独占维护微信长轮询游标、`context_token` 会话上下文与 CDN 媒体 AES 加解密，并通过**多会话信箱（`@session-id:` + 引用自动路由）**让**同一个微信机器人同时服务多个独立 AI Agent**。

```mermaid
flowchart LR
    WX["手机微信<br/>文字 / 语音 / 图片 / 文件 / 引用"] <-->|"iLink 长轮询 + CDN AES"| WB["WeChat Bridge<br/>(SQLite WAL 单调序号队列)"]
    WB <-->|"Streamable HTTP MCP (/mcp)"| MCP["Claude Code / Cursor / Antigravity"]
    WB -->|"SSE 实时流 (/v1/events/{session})"| HARNESS["本地或内网 Agent Harness"]
    WB -->|"HMAC Webhook 推送"| HOOK["Dify / n8n / 自研网关"]
    WB <-->|"REST API & CLI"| CLI["脚本 / 定时任务 / CI 通知"]
```

---

## 核心特性

- **单写者守护，多 Agent 多路复用**：集中持有微信单点长轮询游标，支持以 `@session-id:`（允许字母、数字、`_`、`-`，如 `@code-agent:`、`@ops-bot:`）隔离不同 Agent 的收件箱；用户在微信中**直接引用回复**（含局部文字选中引用、图片引用）即可自动路由回对应 Agent 信箱并附带被引用原文，无需每次手敲前缀。
- **全协议暴露，开箱即用**：
  - **Streamable HTTP MCP Server**（`/mcp`）：零代码接入 Claude Code、Cursor、Antigravity、Windsurf、Cherry Studio 等客户端。
  - **SSE 实时事件流**（`GET /v1/events` / `/v1/events/{session_id}`）：基于 SQLite WAL 单调递增序号 `seq`，支持 `?after_seq=` 与 `Last-Event-ID` 断线零丢消息续传，本地/内网无需暴露回调端口。
  - **Webhook 签名推送**：支持 `HMAC-SHA256` 验签、指数退避重试，以及响应体 `{"reply_text": "..."}` 快捷内联回复。
  - **REST API + CLI**：一行命令完成扫码登录、状态查看、图文/文件推送与收件箱签收。
- **富媒体与协议细节打磨**：
  - 入站语音自动附带微信原生语音转写文本（`voice_transcription`），入站图片/语音/视频/文件自动完成 CDN 下载与 AES 解密并通过 `/v1/media/{media_id}` 提供拉取。
  - 内置安全 Markdown 转微信纯文本过滤器，完整保留代码块、`snake_case`、`kebab-case` 与 `@session-id:` 头部标记。
  - 本地维护消息引用索引（兼容 `svr_id`、机器人回显 `client_id` 关联、64 位 Snowflake 时间戳回溯与 `partial_text` MD5 局部引用还原）。

---

## 一、快速开始

### 方式 A：Docker Compose 常驻部署（推荐）

```bash
cp .env.example .env   # 按需设置 WECHAT_BRIDGE_API_KEY 或 WECHAT_BRIDGE_WEBHOOK_URL
docker compose up -d --build
```

> **中国大陆网络加速构建（可选）**：
> ```bash
> docker compose build \
>   --build-arg APT_MIRROR=mirrors.tuna.tsinghua.edu.cn \
>   --build-arg PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple
> docker compose up -d
> ```

### 方式 B：使用 `uv` 本地运行

```bash
uv sync
uv run wechat-bridge serve --port 8765
```

### 扫码登录与配对绑定

1. **终端字符二维码登录**：
   ```bash
   # Docker 环境：docker exec -it wechat-bridge wechat-bridge login
   wechat-bridge login
   ```
2. **或使用浏览器扫码面板**：
   打开 `http://127.0.0.1:8765/v1/auth`（若配置了 `WECHAT_BRIDGE_API_KEY`，页面会自动弹出密钥输入框），使用手机微信扫码确认后，向机器人发送页面显示的 **6 位一次性配对码** 即可完成默认用户（`owner`）绑定并激活 `context_token`。

---

## 二、接入 MCP 客户端（供 Agent 主动收发微信）

将 Streamable HTTP MCP 地址添加到 Claude Code / Cursor / Antigravity 配置：

```json
{
  "mcpServers": {
    "wechat-bridge": {
      "url": "http://127.0.0.1:8765/mcp"
    }
  }
}
```

> 若启用了 `WECHAT_BRIDGE_API_KEY`，补充请求头：`"headers": {"Authorization": "Bearer <YOUR_API_KEY>"}`。

| MCP Tool | 说明 |
| --- | --- |
| `wechat_get_status` | 查看微信登录状态、已绑定用户列表、`context_token` 就绪状态及未读消息数 |
| `wechat_send_text(text, to?, session_id?)` | 向绑定用户（默认 `owner`）发送文本消息（自动清理 Markdown 语法） |
| `wechat_send_media(media_type, source_url? \| content_base64? \| local_path?, caption?, filename?, to?, session_id?)` | 发送图片（`image`）、文件（`file`）或视频（`video`） |
| `wechat_set_typing(typing, to?)` | 显示或取消微信端“对方正在输入...”状态提示 |
| `wechat_pull_inbox(after_seq?, unread_only?, limit?, session_id?)` | 从持久化收件箱拉取入站消息队列 |
| `wechat_ack_inbox(seqs?, up_to_seq?, session_id?)` | 签收已消费的入站消息序号 |

---

## 三、上行事件接入（微信 -> Agent Harness）

当绑定用户在手机微信发送文字、语音、图片、文件或引用回复时，WeChat Bridge 会落盘生成单调递增序号 `seq` 并构造标准 `InboundEvent`：

```json
{
  "seq": 42,
  "event_type": "wechat.message.received",
  "status": "pending",
  "received_at": "2026-12-01T10:30:00+08:00",
  "timestamp_ms": 1796092200000,
  "bot_account_id": "bot_example01@im.bot",
  "conversation_key": "wechat:bot_example01@im.bot:wxid_example_user@im.wechat",
  "session_id": "code-agent",
  "sender": {
    "user_id": "wxid_example_user@im.wechat",
    "alias": "owner",
    "is_bound": true
  },
  "message": {
    "message_id": "7533100000000000042",
    "kind": "voice",
    "text": "帮我看下今天的服务状态",
    "raw_text": null,
    "voice_transcription": "帮我看下今天的服务状态",
    "quote": null,
    "attachments": [
      {
        "media_id": "med_a1b2c3d4e5f6",
        "kind": "voice",
        "filename": "voice.wav",
        "mime_type": "audio/wav",
        "size_bytes": 48120,
        "download_url": "http://127.0.0.1:8765/v1/media/med_a1b2c3d4e5f6"
      }
    ]
  },
  "detail": null
}
```

### 1. SSE 实时订阅流（推荐本地/内网 Harness 使用）

订阅默认信箱 `GET /v1/events` 或指定会话信箱 `GET /v1/events/{session_id}`，支持断线自动从 `last_seq` 补齐：

```python
import asyncio
import json
import httpx

BRIDGE_URL = "http://127.0.0.1:8765"
SESSION_ID = "code-agent"  # 或使用 "/v1/events" 监听默认 anonymous 信箱

async def listen_wechat_events() -> None:
    last_seq = 0
    async with httpx.AsyncClient(base_url=BRIDGE_URL, timeout=None, trust_env=False) as client:
        while True:
            try:
                async with client.stream(
                    "GET",
                    f"/v1/events/{SESSION_ID}",
                    params={"after_seq": last_seq, "unread_only": "true"},
                ) as response:
                    response.raise_for_status()
                    buf: list[str] = []
                    async for line in response.aiter_lines():
                        if line.startswith("data:"):
                            buf.append(line[5:].strip())
                        elif line == "" and buf:
                            event = json.loads("\n".join(buf))
                            buf.clear()
                            seq = event["seq"]
                            if event["event_type"] == "wechat.message.received":
                                print(f"[seq={seq}] 收到消息: {event['message']['text']}")
                                await client.post(f"/v1/inbox/{SESSION_ID}/ack", json={"seqs": [seq]})
                            last_seq = max(last_seq, seq)
            except Exception as exc:
                print(f"SSE 断开，3 秒后从 seq={last_seq} 重连: {exc}")
                await asyncio.sleep(3)

asyncio.run(listen_wechat_events())
```

### 2. Webhook 签名回调推送

在 `.env` 中配置：

```env
WECHAT_BRIDGE_WEBHOOK_URL=http://host.docker.internal:9000/wechat/inbound
WECHAT_BRIDGE_WEBHOOK_SECRET=your-hmac-secret
```

- 请求头包含 `X-WeChat-Bridge-Event`、`X-WeChat-Bridge-Seq` 与 `X-WeChat-Bridge-Signature: sha256=<HMAC-SHA256>`。
- 返回任意 `2xx` 自动标记该消息为 `acked`；若响应 JSON 包含 `{"reply_text": "..."}`，Bridge 会自动代发回复（并自动补齐对应会话的 `@session-id:` 前缀）。

### 3. CLI / REST 主动拉取

```bash
# 发送文本或图片到指定会话
wechat-bridge send --session code-agent "单元测试已全部通过"
wechat-bridge send --session code-agent --file ./report.png --type image "覆盖率趋势图"

# 拉取并自动签收指定会话的未读消息
wechat-bridge inbox --session code-agent --unread --ack
```

---

## 四、多会话（Session ID）路由规范

- **命名规则**：1~32 位，支持字母、数字、下划线 `_` 与连字符 `-`（正则 `^[A-Za-z0-9_-]{1,32}$`）；省略时等价于默认信箱 `anonymous`（出站不加任何前缀）。
- **出站表现**：
  - 文本消息自动前置 `@<id>: `（例如 `@code-agent: 任务已完成`）。
  - 媒体消息自动在发送媒体前附带一条引导消息（无附言时为 `@<id>:`，有附言时合并为 `@<id>: <附言>`）。
- **入站路由优先级**：
  1. **显式头部**：消息以 `@<id>:` 或全角 `@<id>：` 开头 -> 剥离头部后进入 `<id>` 信箱。
  2. **引用自动路由**：用户在微信中**引用**了某条历史消息（无论是机器人发出的文本/图片，还是用户此前发给该会话的消息，支持局部选中文本引用） -> 自动还原被引用上下文（前置 `[引用: ...]`）并路由至原消息所属 `<id>` 信箱。
  3. **独立空标记引导媒体**：用户先单独发送一条 `@<id>:`（不入信箱），10 分钟内紧随其后的**下一条**图片/语音/视频/文件自动路由至 `<id>` 信箱（若中间插入了其他文本或引用，该临时标记立即失效，防止串台）。
  4. **缺省兜底**：以上均不满足 -> 进入 `anonymous` 信箱。

---

## 五、环境变量说明

| 变量名 | 默认值 | 说明 |
| --- | --- | --- |
| `WECHAT_BRIDGE_HOST` | `0.0.0.0` | HTTP / MCP 监听地址 |
| `WECHAT_BRIDGE_PORT` | `8765` | 监听端口 |
| `WECHAT_BRIDGE_PUBLIC_BASE_URL` | `http://127.0.0.1:8765` | 媒体下载链接对外拼接的基准 URL |
| `WECHAT_BRIDGE_API_KEY` | 空（不鉴权） | 可选鉴权密钥（支持 `Authorization: Bearer`、`X-API-Key` 或 `?api_key=`） |
| `WECHAT_BRIDGE_DATA_DIR` | `./data`（Docker 内 `/data`） | SQLite、微信登录态与解密媒体持久化目录 |
| `WECHAT_BRIDGE_TIMEZONE` | `Asia/Shanghai` | 时间戳与媒体按日归档时区 |
| `WECHAT_BRIDGE_AUTO_TYPING` | `true` | 收到用户消息且存在活跃下游消费者时自动显示“正在输入...” |
| `WECHAT_BRIDGE_ALLOW_UNBOUND_SENDERS` | `false` | 是否允许未绑定微信号的消息进入收件箱 |
| `WECHAT_BRIDGE_WEBHOOK_URL` | 空 | 可选入站事件 Webhook 推送地址 |
| `WECHAT_BRIDGE_WEBHOOK_SECRET` | 空 | Webhook `HMAC-SHA256` 签名密钥 |
| `WECHAT_BRIDGE_WEBHOOK_TIMEOUT_SECONDS` | `30` | Webhook 请求超时秒数 |

---

## 六、开发与测试

```bash
uv sync --extra dev
uv run ruff check src tests
uv run pytest -v
```

## License

[MIT](./LICENSE)
