from __future__ import annotations

from typing import Any, Literal

from mcp.server.mcpserver import MCPServer
from mcp.server.transport_security import TransportSecuritySettings
from starlette.applications import Starlette

from . import __version__
from .config import BridgeSettings
from .models import AckInboxResponse, InboxQueryResponse
from .store import BridgeStore
from .worker import WeChatWorker

MCP_INSTRUCTIONS = """
WeChat Bridge MCP Server: bidirectional WeChat communication gateway for AI Agents.
- Use `wechat_send_text` or `wechat_send_media` to send messages, images, files, or videos to bound WeChat users (defaults to 'owner').
- Every send/pull/ack tool accepts an optional `session_id` (1..32 chars of [A-Za-z0-9_-]). Outbound messages with a `session_id` are prefixed with `@id:` in WeChat, and inbound user replies starting with `@id:` (or quoting a message from that session) route into that session's isolated mailbox. Omit `session_id` to use the default (`anonymous`) mailbox.
- Use `wechat_set_typing` to toggle the '对方正在输入...' indicator while working on a reply.
- Use `wechat_pull_inbox` and `wechat_ack_inbox` to consume inbound WeChat messages if your Agent Harness is not already consuming `/v1/events` (SSE) or Webhook callbacks.
- Use `wechat_get_status` to inspect login state, bound users, and unread inbox count.
""".strip()


def build_mcp_server(
    *,
    settings: BridgeSettings,
    store: BridgeStore,
    worker: WeChatWorker,
) -> tuple[MCPServer, Starlette]:
    mcp = MCPServer(
        name="wechat-bridge",
        title="WeChat Bridge",
        description="Send and receive WeChat messages with bound users via iLink Bot protocol",
        instructions=MCP_INSTRUCTIONS,
        version=__version__,
    )

    @mcp.tool(
        name="wechat_get_status",
        description="Get current WeChat login session state, bound users, context_token readiness, and unread inbox count.",
    )
    async def wechat_get_status() -> dict[str, Any]:
        status = await worker.get_status()
        return status.model_dump()

    @mcp.tool(
        name="wechat_send_text",
        description="Send a text message to a bound WeChat user (Markdown is converted to clean WeChat plain text).",
    )
    async def wechat_send_text(
        text: str,
        to: str | None = None,
        session_id: str | None = None,
    ) -> dict[str, Any]:
        res = await worker.send_text(text=text, to=to, session_id=session_id)
        return res.model_dump()

    @mcp.tool(
        name="wechat_send_media",
        description=(
            "Send an image, file, or video to a bound WeChat user. "
            "Provide exactly one of `source_url`, `content_base64`, or `local_path`."
        ),
    )
    async def wechat_send_media(
        media_type: Literal["image", "file", "video"] = "image",
        source_url: str | None = None,
        content_base64: str | None = None,
        local_path: str | None = None,
        filename: str | None = None,
        mime_type: str | None = None,
        caption: str | None = None,
        to: str | None = None,
        session_id: str | None = None,
    ) -> dict[str, Any]:
        res = await worker.send_media(
            media_type=media_type,
            source_url=source_url,
            content_base64=content_base64,
            local_path=local_path,
            filename=filename,
            mime_type=mime_type,
            caption=caption,
            to=to,
            session_id=session_id,
        )
        return res.model_dump()

    @mcp.tool(
        name="wechat_set_typing",
        description="Show (`typing=true`) or clear (`typing=false`) the '对方正在输入...' indicator in WeChat.",
    )
    async def wechat_set_typing(
        typing: bool = True,
        to: str | None = None,
    ) -> dict[str, Any]:
        res = await worker.set_typing(typing=typing, to=to)
        return res.model_dump()

    @mcp.tool(
        name="wechat_pull_inbox",
        description=(
            "Pull inbound WeChat messages (text, voice transcriptions, quotes, and decrypted attachment download URLs) "
            "from the persistent inbox queue."
        ),
    )
    async def wechat_pull_inbox(
        after_seq: int = 0,
        unread_only: bool = True,
        limit: int = 20,
        session_id: str | None = None,
    ) -> dict[str, Any]:
        events = store.query_inbox(
            after_seq=after_seq,
            unread_only=unread_only,
            limit=limit,
            public_base_url=settings.public_base_url,
            session_id=session_id,
        )
        resp = InboxQueryResponse(
            events=events,
            latest_seq=store.latest_seq(),
            pending_count=store.count_pending(session_id),
        )
        return resp.model_dump()

    @mcp.tool(
        name="wechat_ack_inbox",
        description="Acknowledge processed inbound WeChat message sequence numbers (`seqs` list or `up_to_seq`).",
    )
    async def wechat_ack_inbox(
        seqs: list[int] | None = None,
        up_to_seq: int | None = None,
        session_id: str | None = None,
    ) -> dict[str, Any]:
        acked = store.ack_events(seqs=seqs, up_to_seq=up_to_seq, session_id=session_id)
        resp = AckInboxResponse(
            acked_count=acked,
            pending_count=store.count_pending(session_id),
        )
        return resp.model_dump()

    # Disable strict localhost-only DNS rebinding check when listening in Docker / custom hostnames
    transport_security = TransportSecuritySettings(enable_dns_rebinding_protection=False)
    mcp_http_app = mcp.streamable_http_app(
        streamable_http_path="/mcp",
        transport_security=transport_security,
        host=settings.host,
    )
    return mcp, mcp_http_app
