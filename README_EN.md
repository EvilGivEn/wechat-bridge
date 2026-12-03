# WeChat Bridge

English | **[简体中文](./README.md)**

A standalone, bidirectional WeChat communication gateway for **AI Agents** and **Agent Harnesses**, powered by the WeChat iLink Bot protocol (`wechat-clawbot-sdk`).

Runs headless as a single lightweight process or Docker container—no Windows desktop client or DLL hooks required. It exclusively manages the single-consumer WeChat long-polling cursor, `context_token` lifecycle, and CDN AES media encryption/decryption, while **multiplexing one WeChat bot across multiple independent AI Agents** via isolated `@session-id:` mailboxes and smart quote-reply routing.

```mermaid
flowchart LR
    WX["WeChat Mobile<br/>Text / Voice / Image / File / Quote"] <-->|"iLink Long-Poll + CDN AES"| WB["WeChat Bridge<br/>(SQLite WAL Monotonic Queue)"]
    WB <-->|"Streamable HTTP MCP (/mcp)"| MCP["Claude Code / Cursor / Antigravity"]
    WB -->|"SSE Stream (/v1/events/{session})"| HARNESS["Local / Private Agent Harness"]
    WB -->|"HMAC Webhook Push"| HOOK["Dify / n8n / HTTP Gateway"]
    WB <-->|"REST API & CLI"| CLI["Scripts / Cron / CI Alerts"]
```

---

## Key Features

- **Single-Writer Daemon, Multi-Agent Multiplexing**: Safely owns the WeChat iLink long-polling session and partitions inbound/outbound traffic into per-agent mailboxes using `@session-id:` (`[A-Za-z0-9_-]{1,32}`, e.g. `@code-agent:`, `@ops-bot:`). When a user **quotes** any message in WeChat (including partial text selections or images), the reply is automatically routed back to that session's mailbox with `[引用: ...]` context—no manual prefix typing needed.
- **Four Integration Surfaces Out of the Box**:
  - **Streamable HTTP MCP Server** (`/mcp`): Plug-and-play tools for Claude Code, Cursor, Antigravity, Windsurf, Cherry Studio, etc.
  - **Real-Time SSE Stream** (`GET /v1/events` & `/v1/events/{session_id}`): Backed by a SQLite WAL monotonic `seq` log with `?after_seq=` and `Last-Event-ID` lossless replay—no public callback port required.
  - **HMAC-Signed Webhooks**: Automatic `HMAC-SHA256` signing, exponential backoff retries, and optional inline `{"reply_text": "..."}` responses.
  - **REST API & CLI**: One-liner QR login, status checks, media uploads, and inbox acknowledgments.
- **Rich Media & Protocol Hardening**:
  - Native WeChat voice-to-text extraction (`voice_transcription`) plus automatic CDN AES decryption for images, voice notes, videos, and files (`/v1/media/{media_id}`).
  - Safe Markdown-to-WeChat plain text filter that preserves code blocks, `snake_case`, `kebab-case`, and `@session-id:` prefixes.
  - Local message/quote index supporting `svr_id`, bot-echo `client_id` linking, 64-bit Snowflake timestamp correlation, and `partial_text` MD5 resolution.

---

## Quick Start

### Option A: Docker Compose (Recommended)

```bash
cp .env.example .env   # Optionally set WECHAT_BRIDGE_API_KEY or WECHAT_BRIDGE_WEBHOOK_URL
docker compose up -d --build
```

### Option B: Run Locally with `uv`

```bash
uv sync
uv run wechat-bridge serve --port 8765
```

### QR Login & Pairing

1. **Terminal ASCII QR login**:
   ```bash
   # Inside Docker: docker exec -it wechat-bridge wechat-bridge login
   wechat-bridge login
   ```
2. **Or via Web Dashboard**:
   Open `http://127.0.0.1:8765/v1/auth` in your browser, scan the QR code with WeChat, and send the displayed **6-digit one-time pairing code** to the bot to bind the default `owner` account and activate `context_token`.

---

## Connect as an MCP Server

Add the Streamable HTTP endpoint to Claude Code, Cursor, Antigravity, or any MCP client:

```json
{
  "mcpServers": {
    "wechat-bridge": {
      "url": "http://127.0.0.1:8765/mcp"
    }
  }
}
```

> If `WECHAT_BRIDGE_API_KEY` is configured, add `"headers": {"Authorization": "Bearer <YOUR_API_KEY>"}`.

**Available MCP Tools**:
- `wechat_get_status`: Inspect login state, bound users, `context_token` readiness, and unread inbox count.
- `wechat_send_text(text, to?, session_id?)`: Send text to a bound user (defaults to `owner`).
- `wechat_send_media(media_type, source_url? | content_base64? | local_path?, caption?, filename?, to?, session_id?)`: Send an image, file, or video.
- `wechat_set_typing(typing, to?)`: Show or clear the `"Typing..."` indicator in WeChat.
- `wechat_pull_inbox(after_seq?, unread_only?, limit?, session_id?)`: Pull inbound events from the persistent SQLite queue.
- `wechat_ack_inbox(seqs?, up_to_seq?, session_id?)`: Acknowledge processed sequence numbers.

---

## Multi-Session (`session_id`) Routing Rules

- **Format**: 1–32 characters matching `^[A-Za-z0-9_-]{1,32}$` (letters, digits, `_`, `-`). Omitting `session_id` targets the default `anonymous` mailbox with no prefix.
- **Outbound**:
  - Text is prefixed with `@<id>: ` (e.g. `@code-agent: Build succeeded`).
  - Media sends an atomic lead message (`@<id>:` or `@<id>: <caption>`) immediately followed by the media item.
- **Inbound Routing Priority**:
  1. **Explicit Header**: Leading `@<id>:` (or full-width `@<id>：`) routes to `<id>` with the header stripped from `message.text`.
  2. **Quoted Message**: Quoting a message belonging to `<id>` (text, partial text selection, or media) routes the reply to `<id>` and prepends `[引用: ...]` to `message.text` (keeping raw reply text in `message.raw_text`).
  3. **Standalone Media Marker**: Sending an empty `@<id>:` message (not stored in inbox) routes the **immediately following** non-text media message within 10 minutes to `<id>`; any intervening non-media message cancels the marker.
  4. **Fallback**: Routes to `anonymous`.

---

## Development & Tests

```bash
uv sync --extra dev
uv run ruff check src tests
uv run pytest -v
```

## License

[MIT](./LICENSE)
