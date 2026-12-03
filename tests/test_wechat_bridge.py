from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import time
from pathlib import Path
from typing import Any

import httpx
from httpx import ASGITransport
from mcp import Client
from wechat_clawbot_sdk import (
    AccountSession,
    AccountStatus,
    DownloadedMedia,
    InboundMessage,
    PollCursor,
    PollEvent,
    PollEventType,
    QRCodeSession,
    ValidationError,
)
from wechat_clawbot_sdk.api import MessageItemType, MessageType
from wechat_clawbot_sdk.messaging.service import AsyncMessageServiceImpl
from wechat_clawbot_sdk.models import OutboundMessage

from wechat_bridge.api import create_app
from wechat_bridge.config import BridgeSettings
from wechat_bridge.dispatcher import InboundDispatcher
from wechat_bridge.protocol import install_sdk_adapters
from wechat_bridge.store import BridgeStore

PNG_1X1_BYTES = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
)


class FakeWeChatClient:
    """In-memory mock of AsyncWeChatBotClient mirroring SDK send/poll/login semantics."""

    def __init__(self, *, logged_in_account: str | None = None, scanner_user_id: str | None = None) -> None:
        self.sessions: dict[str, AccountSession] = {}
        self.context_tokens: dict[tuple[str, str], str] = {}
        self.event_queues: dict[str, asyncio.Queue[PollEvent | None]] = {}
        self.sent_texts: list[dict[str, Any]] = []
        self.sent_medias: list[dict[str, Any]] = []
        self.typings: list[dict[str, Any]] = []
        self._login_ready = asyncio.Event()
        self._pending_login_account = "bot_new@im.bot"
        self._scanner_user_id = scanner_user_id
        self.next_send_receipt: dict[str, Any] | None = None
        self.closed = False

        if logged_in_account:
            self.sessions[logged_in_account] = AccountSession(
                account_id=logged_in_account,
                bot_id=logged_in_account,
                base_url="https://ilinkai.weixin.qq.com",
                bot_token="fake-bot-token",
            )
            self.event_queues[logged_in_account] = asyncio.Queue()

    def queue_for(self, account_id: str) -> asyncio.Queue[PollEvent | None]:
        if account_id not in self.event_queues:
            self.event_queues[account_id] = asyncio.Queue()
        return self.event_queues[account_id]

    async def push_inbound(
        self,
        account_id: str,
        *,
        user_id: str,
        message_id: str,
        text: str | None = None,
        item_list: list[dict[str, Any]] | None = None,
        context_token: str = "ctx_tok_123",
        raw_extra: dict[str, Any] | None = None,
        client_id: str | None = None,
    ) -> None:
        self.context_tokens[(account_id, user_id)] = context_token
        if item_list is None and text is not None:
            item_list = [{"type": int(MessageItemType.TEXT), "text_item": {"text": text}}]
        raw_message: dict[str, Any] = {
            "message_id": message_id,
            "from_user_id": user_id,
            "item_list": item_list or [],
        }
        if client_id is not None:
            raw_message["client_id"] = client_id
        if raw_extra:
            raw_message.update(raw_extra)
        msg = InboundMessage(
            account_id=account_id,
            user_id=user_id,
            message_id=message_id,
            context_token=context_token,
            client_id=client_id,
            timestamp_ms=1795797312000,
            text=text,
            command_body=text,
            raw_message=raw_message,
        )
        await self.queue_for(account_id).put(
            PollEvent(
                event_type=PollEventType.MESSAGE,
                account_id=account_id,
                cursor=PollCursor(get_updates_buf="cursor_1"),
                message=msg,
            )
        )

    def complete_qr_scan(self, account_id: str = "bot_new@im.bot", scanner_user_id: str | None = None) -> None:
        self._pending_login_account = account_id
        self._scanner_user_id = scanner_user_id
        self.sessions[account_id] = AccountSession(
            account_id=account_id,
            bot_id=account_id,
            base_url="https://ilinkai.weixin.qq.com",
            bot_token="token_after_scan",
            user_id=scanner_user_id,
        )
        self.queue_for(account_id)
        self._login_ready.set()

    async def get_account_status(self, account_id: str) -> AccountStatus:
        sess = self.sessions.get(account_id)
        return AccountStatus(account_id=account_id, logged_in=sess is not None, session=sess)

    async def get_context_token(self, *, account_id: str, user_id: str) -> str | None:
        return self.context_tokens.get((account_id, user_id))

    async def start_login(self, **_: Any) -> QRCodeSession:
        self._login_ready.clear()
        return QRCodeSession(
            qrcode="qr_id_001",
            qrcode_image_content="https://liteapp.weixin.qq.com/q/test?qrcode=qr_id_001",
            refresh_count=0,
        )

    async def wait_for_login(self, qrcode: str, **_: Any) -> AccountSession:
        del qrcode
        await self._login_ready.wait()
        return self.sessions[self._pending_login_account]

    async def poll_events(self, account_id: str):
        q = self.queue_for(account_id)
        while not self.closed:
            item = await q.get()
            if item is None:
                return
            yield item

    async def send_text(
        self, *, account_id: str, user_id: str, text: str, context_token: str | None = None
    ) -> dict[str, Any] | None:
        tok = context_token or self.context_tokens.get((account_id, user_id))
        if not tok:
            raise ValidationError("context_token is required for replies")
        self.sent_texts.append({"account_id": account_id, "user_id": user_id, "text": text})
        receipt = self.next_send_receipt
        self.next_send_receipt = None
        return receipt

    async def _send_media_kind(self, kind: str, **kwargs: Any) -> dict[str, Any] | None:
        lead_text = kwargs.get("text")
        if lead_text:
            await self.send_text(
                account_id=kwargs["account_id"],
                user_id=kwargs["user_id"],
                text=lead_text,
            )
        self.sent_medias.append({"kind": kind, **kwargs})
        receipt = self.next_send_receipt
        self.next_send_receipt = None
        return receipt

    async def send_image(self, **kwargs: Any) -> dict[str, Any] | None:
        return await self._send_media_kind("image", **kwargs)

    async def send_file(self, **kwargs: Any) -> dict[str, Any] | None:
        return await self._send_media_kind("file", **kwargs)

    async def send_video(self, **kwargs: Any) -> dict[str, Any] | None:
        return await self._send_media_kind("video", **kwargs)

    async def send_typing(self, *, account_id: str, user_id: str, status: int, **_: Any) -> bool:
        self.typings.append({"account_id": account_id, "user_id": user_id, "status": status})
        return True

    async def close(self) -> None:
        self.closed = True
        for q in self.event_queues.values():
            q.put_nowait(None)


async def fake_media_downloader(
    item: dict[str, Any],
    *,
    cdn_base_url: str,
    dest_dir: Path,
    **_: Any,
) -> DownloadedMedia | None:
    del cdn_base_url
    item_type = item.get("type")
    if item_type == int(MessageItemType.IMAGE):
        # Emulate SDK writing generic 'image.bin' with 'image/*' so magic-byte detection runs
        target = dest_dir / "image.bin"
        target.write_bytes(PNG_1X1_BYTES)
        return DownloadedMedia(local_path=target, mime_type="image/*")
    if item_type == int(MessageItemType.VOICE):
        target = dest_dir / "voice.wav"
        target.write_bytes(b"RIFF____WAVEfmt ")
        return DownloadedMedia(local_path=target, mime_type="audio/wav")
    return None


async def test_qr_login_pairing_inbound_media_and_ack(tmp_path: Path) -> None:
    fake_wx = FakeWeChatClient()
    settings = BridgeSettings(
        data_dir=tmp_path / "data",
        sdk_state_dir=tmp_path / "data" / "sdk-state",
        public_base_url="http://testserver",
    )
    app = create_app(
        settings,
        client_factory=lambda _: fake_wx,
        media_downloader=fake_media_downloader,
    )

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=ASGITransport(app=app), base_url="http://testserver") as client:
            st = (await client.get("/v1/status")).json()
            assert st["state"] == "unauthenticated"

            login_resp = (await client.post("/v1/auth/login")).json()
            assert login_resp["state"] == "qr_pending"
            pairing_code = login_resp["pairing_code"]
            assert len(pairing_code) == 6

            qr_png = await client.get("/v1/auth/qr.png")
            assert qr_png.status_code == 200
            assert qr_png.content.startswith(b"\x89PNG")

            fake_wx.complete_qr_scan("bot_new@im.bot")
            await asyncio.sleep(0.05)
            st2 = (await client.get("/v1/status")).json()
            assert st2["state"] == "pairing"

            # Stranger without pairing code is ignored
            await fake_wx.push_inbound(
                "bot_new@im.bot",
                user_id="stranger@im.wechat",
                message_id="m_stranger",
                text="hello",
            )
            await asyncio.sleep(0.05)
            assert (await client.get("/v1/status")).json()["state"] == "pairing"

            # Owner sends pairing code -> bound & connected
            await fake_wx.push_inbound(
                "bot_new@im.bot",
                user_id="owner@im.wechat",
                message_id="m_pair",
                text=f"绑定 {pairing_code}",
            )
            await asyncio.sleep(0.05)
            st3 = (await client.get("/v1/status")).json()
            assert st3["state"] == "connected"
            assert st3["bound_users"][0]["alias"] == "owner"
            assert st3["bound_users"][0]["has_context_token"] is True

            # Owner sends an image + voice message -> decrypted, magic-byte renamed to .png, queued
            await fake_wx.push_inbound(
                "bot_new@im.bot",
                user_id="owner@im.wechat",
                message_id="m_media_1",
                text=None,
                item_list=[
                    {"type": int(MessageItemType.IMAGE), "image_item": {"media": {"full_url": "https://cdn/img"}}},
                    {
                        "type": int(MessageItemType.VOICE),
                        "voice_item": {"text": "这是语音转写内容", "media": {"full_url": "https://cdn/v"}},
                    },
                ],
            )
            # Duplicate message_id is ignored idempotently
            await fake_wx.push_inbound(
                "bot_new@im.bot",
                user_id="owner@im.wechat",
                message_id="m_media_1",
                text="dup",
            )
            await asyncio.sleep(0.05)

            inbox = (await client.get("/v1/inbox", params={"unread_only": "true"})).json()
            msg_events = [e for e in inbox["events"] if e["event_type"] == "wechat.message.received"]
            assert len(msg_events) == 1
            ev = msg_events[0]
            assert ev["message"]["kind"] == "mixed"
            assert ev["message"]["text"] == "这是语音转写内容"
            assert ev["message"]["voice_transcription"] == "这是语音转写内容"
            assert len(ev["message"]["attachments"]) == 2

            img_att = ev["message"]["attachments"][0]
            assert img_att["filename"] == "image.png"
            assert img_att["mime_type"] == "image/png"

            dl = await client.get(f"/v1/media/{img_att['media_id']}")
            assert dl.status_code == 200
            assert dl.content == PNG_1X1_BYTES

            ack = (await client.post("/v1/inbox/ack", json={"up_to_seq": ev["seq"]})).json()
            assert ack["pending_count"] == 0


async def test_sse_stream_and_outbound_mcp_and_auth(tmp_path: Path) -> None:
    fake_wx = FakeWeChatClient(logged_in_account="bot_live@im.bot")
    fake_wx.context_tokens[("bot_live@im.bot", "owner@im.wechat")] = "ctx_live"

    settings = BridgeSettings(
        data_dir=tmp_path / "data",
        sdk_state_dir=tmp_path / "data" / "sdk-state",
        api_key="secret-token-123",
        public_base_url="http://testserver",
    )
    app = create_app(
        settings,
        client_factory=lambda _: fake_wx,
        media_downloader=fake_media_downloader,
    )
    app.state.store.set_active_account_id("bot_live@im.bot")
    app.state.store.upsert_binding(
        alias="owner",
        account_id="bot_live@im.bot",
        user_id="owner@im.wechat",
        is_default=True,
    )

    async with app.router.lifespan_context(app):
        headers = {"Authorization": "Bearer secret-token-123"}
        async with httpx.AsyncClient(transport=ASGITransport(app=app), base_url="http://testserver") as client:
            unauth = await client.get("/v1/status")
            assert unauth.status_code == 401
            unauth_mcp = await client.post("/mcp", json={})
            assert unauth_mcp.status_code == 401

            send_res = await client.post(
                "/v1/messages/send",
                headers=headers,
                json={"text": "**你好** Agent!"},
            )
            assert send_res.status_code == 200
            assert fake_wx.sent_texts[-1]["text"] == "**你好** Agent!"

            up_res = await client.post(
                "/v1/messages/upload",
                headers=headers,
                data={"media_type": "image", "caption": "架构示意图"},
                files={"file": ("arch.png", PNG_1X1_BYTES, "image/png")},
            )
            assert up_res.status_code == 200
            assert fake_wx.sent_texts[-1]["text"] == "架构示意图"
            assert fake_wx.sent_medias[-1]["kind"] == "image"

            # SSE replay + live push check via dispatcher subscription
            await fake_wx.push_inbound(
                "bot_live@im.bot",
                user_id="owner@im.wechat",
                message_id="m_sse_1",
                text="第一条离线积压消息",
            )
            await asyncio.sleep(0.05)

            received_seqs: list[int] = []

            async def _consume_two() -> None:
                async for ev in app.state.dispatcher.subscribe(after_seq=0, unread_only=True):
                    received_seqs.append(ev.seq)
                    if len(received_seqs) >= 2:
                        break

            consumer_task = asyncio.create_task(_consume_two())
            await asyncio.sleep(0.05)
            await fake_wx.push_inbound(
                "bot_live@im.bot",
                user_id="owner@im.wechat",
                message_id="m_sse_2",
                text="第二条实时到达消息",
            )
            await asyncio.wait_for(consumer_task, timeout=3.0)
            assert received_seqs == [1, 2]

            async with Client(app.state.mcp_server) as mcp_client:
                tools_result = await mcp_client.list_tools()
                tool_names = {t.name for t in tools_result.tools}
                assert {
                    "wechat_get_status",
                    "wechat_send_text",
                    "wechat_send_media",
                    "wechat_set_typing",
                    "wechat_pull_inbox",
                    "wechat_ack_inbox",
                }.issubset(tool_names)

                pull_res = await mcp_client.call_tool("wechat_pull_inbox", {"unread_only": True})
                pull_data = json.loads(pull_res.content[0].text)
                assert pull_data["pending_count"] == 2

                await mcp_client.call_tool(
                    "wechat_send_text",
                    {"text": "来自 MCP 工具的回复", "session_id": "mcp-agent"},
                )
                assert fake_wx.sent_texts[-1]["text"] == "@mcp-agent: 来自 MCP 工具的回复"

                ack_res = await mcp_client.call_tool("wechat_ack_inbox", {"up_to_seq": 2})
                ack_data = json.loads(ack_res.content[0].text)
                assert ack_data["pending_count"] == 0

            mcp_init = await client.post(
                "/mcp",
                headers={
                    **headers,
                    "Accept": "application/json, text/event-stream",
                },
                json={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-03-26",
                        "capabilities": {},
                        "clientInfo": {"name": "pytest", "version": "1.0"},
                    },
                },
            )
            assert mcp_init.status_code == 200
            assert "wechat-bridge" in mcp_init.text


async def test_webhook_hmac_delivery_and_inline_reply(tmp_path: Path) -> None:
    received_webhooks: list[tuple[dict[str, str], bytes]] = []
    quick_replies: list[tuple[str, str, str]] = []

    def webhook_handler(request: httpx.Request) -> httpx.Response:
        received_webhooks.append((dict(request.headers), request.content))
        return httpx.Response(
            200,
            json={"reply_text": "Harness 自动回复"},
            headers={"Content-Type": "application/json"},
        )

    settings = BridgeSettings(
        data_dir=tmp_path / "data",
        sdk_state_dir=tmp_path / "data" / "sdk-state",
        webhook_url="http://harness.local/hook",
        webhook_secret="my-hmac-key",
    )
    store = BridgeStore(settings.db_path, settings.timezone)

    async def on_reply(acc: str, uid: str, txt: str) -> None:
        quick_replies.append((acc, uid, txt))

    dispatcher = InboundDispatcher(settings=settings, store=store, quick_reply_callback=on_reply)
    try:
        ev, _ = store.append_inbound_event(
            event_type="wechat.message.received",
            bot_account_id="bot@im.bot",
            sender_user_id="u@im.wechat",
            sender_alias="owner",
            sender_is_bound=True,
            session_id="ops-agent",
        )
        async with httpx.AsyncClient(transport=httpx.MockTransport(webhook_handler)) as mock_http:
            ok = await dispatcher._deliver_single_webhook(mock_http, ev)
            assert ok is True

        assert len(received_webhooks) == 1
        hdrs, raw_body = received_webhooks[0]
        expected_sig = InboundDispatcher.compute_signature("my-hmac-key", raw_body)
        assert hdrs["x-wechat-bridge-signature"] == expected_sig
        assert store.count_pending() == 0
        assert quick_replies == [("bot@im.bot", "u@im.wechat", "@ops-agent: Harness 自动回复")]
    finally:
        store.close()


async def test_session_mailboxes_hyphen_ids_prefixes_and_routing(tmp_path: Path) -> None:
    fake_wx = FakeWeChatClient(logged_in_account="bot@im.bot")
    settings = BridgeSettings(
        data_dir=tmp_path / "data",
        sdk_state_dir=tmp_path / "data" / "sdk-state",
        public_base_url="http://testserver",
    )
    seed = BridgeStore(settings.db_path, settings.timezone)
    seed.upsert_binding(alias="owner", account_id="bot@im.bot", user_id="owner@im.wechat", is_default=True)
    seed.set_active_account_id("bot@im.bot")
    seed.close()

    app = create_app(settings, client_factory=lambda _: fake_wx, media_downloader=fake_media_downloader)
    owner = "owner@im.wechat"

    async def push(mid: str, text: str | None = None, **kw: Any) -> None:
        await fake_wx.push_inbound("bot@im.bot", user_id=owner, message_id=mid, text=text, **kw)
        await asyncio.sleep(0.05)

    image_item = [{"type": int(MessageItemType.IMAGE), "image_item": {"media": {"full_url": "https://cdn/img"}}}]

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=ASGITransport(app=app), base_url="http://testserver") as client:
            await push("m0", "init")
            await client.post("/v1/inbox/ack", json={"up_to_seq": 10_000})

            # ---- outbound text (hyphen, underscore, body session_id, anonymous) ----
            r = await client.post("/v1/messages/send/code-agent_1", json={"text": "hello"})
            assert r.status_code == 200
            r = await client.post("/v1/messages/send", json={"text": "from body", "session_id": "ops-bot"})
            assert r.status_code == 200
            r = await client.post("/v1/messages/send", json={"text": "plain"})
            assert r.status_code == 200
            r = await client.post("/v1/messages/send/anonymous", json={"text": "anon"})
            assert r.status_code == 200
            assert [t["text"] for t in fake_wx.sent_texts] == [
                "@code-agent_1: hello",
                "@ops-bot: from body",
                "plain",
                "anon",
            ]

            # Validation errors: invalid characters, >32 chars, conflicting path vs body session_id
            assert (await client.post("/v1/messages/send/bad!id", json={"text": "x"})).status_code == 400
            assert (await client.post(f"/v1/messages/send/{'a' * 33}", json={"text": "x"})).status_code == 400
            conflict = await client.post(
                "/v1/messages/send/agent-a",
                json={"text": "x", "session_id": "agent-b"},
            )
            assert conflict.status_code == 400

            # ---- outbound media (atomic "@id:" or "@id: caption" lead message) ----
            fake_wx.sent_texts.clear()
            fake_wx.sent_medias.clear()
            r = await client.post(
                "/v1/messages/upload/code-agent_1",
                files={"file": ("a.png", PNG_1X1_BYTES, "image/png")},
                data={"media_type": "image"},
            )
            assert r.status_code == 200
            r2 = await client.post(
                "/v1/messages/upload/code-agent_1",
                files={"file": ("b.png", PNG_1X1_BYTES, "image/png")},
                data={"media_type": "image", "caption": "测试报告"},
            )
            assert r2.status_code == 200
            assert [t["text"] for t in fake_wx.sent_texts] == [
                "@code-agent_1:",
                "@code-agent_1: 测试报告",
            ]
            assert len(fake_wx.sent_medias) == 2

            # ---- inbound routing with hyphenated session IDs ----
            await push("m1", "@code-agent_1: run unit tests")       # header
            await push("m2", "no header at all")                    # -> anonymous
            await push("m3", "@ops-bot: check logs")                # other session
            await push("m4", "@code-agent_1:")                      # standalone marker
            await push("m5", None, item_list=image_item)            # media follows marker -> code-agent_1
            await push("m6", None, item_list=image_item)            # marker consumed -> anonymous
            await push(
                "m7",
                None,
                item_list=[
                    {
                        "type": int(MessageItemType.TEXT),
                        "text_item": {"text": "reply by quote"},
                        "ref_msg": {"message_item": {"text_item": {"text": "@ops-bot: earlier output"}}},
                    }
                ],
            )

            def texts(body: dict[str, Any]) -> list[str]:
                return [e["message"]["text"] for e in body["events"] if e["event_type"] == "wechat.message.received"]

            dev = (await client.get("/v1/inbox/code-agent_1", params={"unread_only": "true"})).json()
            assert texts(dev) == ["run unit tests", ""]
            assert dev["events"][1]["message"]["attachments"] and dev["pending_count"] == 2
            assert all(e["session_id"] == "code-agent_1" for e in dev["events"])

            ops = (await client.get("/v1/inbox/ops-bot")).json()
            assert texts(ops) == ["check logs", "[引用: earlier output]\nreply by quote"]
            assert ops["events"][1]["message"]["raw_text"] == "reply by quote"
            assert ops["events"][1]["message"]["quote"]["text"] == "@ops-bot: earlier output"

            anon = (await client.get("/v1/inbox", params={"unread_only": "true"})).json()
            assert texts(anon) == ["no header at all", ""]
            assert all(e["session_id"] == "anonymous" for e in anon["events"])

            # Scoped ack only affects target session
            ack = (await client.post("/v1/inbox/code-agent_1/ack", json={"up_to_seq": 10_000})).json()
            assert ack["acked_count"] == 2 and ack["pending_count"] == 0
            assert (await client.get("/v1/inbox/ops-bot", params={"unread_only": "true"})).json()["pending_count"] == 2
            assert (await client.get("/v1/inbox", params={"unread_only": "true"})).json()["pending_count"] == 2


async def test_quote_cache_echo_snowflake_partial_quote_and_markdown(tmp_path: Path) -> None:
    # 1. Verify SDK adapter preserves @session-id: (with - and _), snake_case, and code spans
    sent_payloads: list[dict[str, Any]] = []

    class _DummyApiClient:
        async def send_message(self, session: Any, payload: dict[str, Any]) -> dict[str, Any]:
            del session
            sent_payloads.append(payload)
            return {"ret": 0}

    dummy_api = _DummyApiClient()
    dummy_holder = type("_Holder", (), {"_api_client": dummy_api})()
    install_sdk_adapters(dummy_holder)

    msg_svc = AsyncMessageServiceImpl(api_client=dummy_api)  # type: ignore[arg-type]
    dummy_session = AccountSession(
        account_id="bot@im.bot",
        bot_id="bot@im.bot",
        base_url="https://ilinkai.weixin.qq.com",
        bot_token="tok",
    )
    await msg_svc.send_text(
        dummy_session,
        OutboundMessage(
            account_id="bot@im.bot",
            user_id="owner@im.wechat",
            context_token="ctx",
            text="@review-agent_1: 请检查 **build_pipeline** 的 `max_retries` 与 retry_backoff_ms 参数",
        ),
    )
    await msg_svc.send_text(
        dummy_session,
        OutboundMessage(
            account_id="bot@im.bot",
            user_id="owner@im.wechat",
            context_token="ctx",
            text="@review-agent_1:",
        ),
    )
    assert (
        sent_payloads[0]["msg"]["item_list"][0]["text_item"]["text"]
        == "@review-agent_1: 请检查 build_pipeline 的 max_retries 与 retry_backoff_ms 参数"
    )
    assert sent_payloads[1]["msg"]["item_list"][0]["text_item"]["text"] == "@review-agent_1:"

    # 2. Verify quote resolution: direct svr_id receipt, bot echo client_id linking, self-quote,
    #    Snowflake timestamp correlation (no send receipt), and partial_text MD5 selection
    fake_wx = FakeWeChatClient(logged_in_account="bot@im.bot")
    settings = BridgeSettings(
        data_dir=tmp_path / "data",
        sdk_state_dir=tmp_path / "data" / "sdk-state",
        public_base_url="http://testserver",
    )
    seed = BridgeStore(settings.db_path, settings.timezone)
    seed.upsert_binding(alias="owner", account_id="bot@im.bot", user_id="owner@im.wechat", is_default=True)
    seed.set_active_account_id("bot@im.bot")
    seed.close()

    app = create_app(settings, client_factory=lambda _: fake_wx, media_downloader=fake_media_downloader)
    owner = "owner@im.wechat"

    async def push(mid: str, text: str | None = None, **kw: Any) -> None:
        await fake_wx.push_inbound("bot@im.bot", user_id=owner, message_id=mid, text=text, **kw)
        await asyncio.sleep(0.05)

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=ASGITransport(app=app), base_url="http://testserver") as client:
            await push("m_init", "init")
            await client.post("/v1/inbox/ack", json={"up_to_seq": 10_000})

            # (a) Outbound receipt returns message_id -> user quotes ONLY by svr_id
            fake_wx.next_send_receipt = {"message_id": "9000000000000000001"}
            r = await client.post("/v1/messages/send/review-agent", json={"text": "服务部署已完成"})
            assert r.status_code == 200
            await push(
                "m_quote_svrid",
                None,
                item_list=[
                    {
                        "type": int(MessageItemType.TEXT),
                        "text_item": {"text": "帮我看下延迟指标"},
                        "ref_msg": {"svr_id": "9000000000000000001", "message_item": {"type": 0}},
                    }
                ],
            )

            # (b) Outbound returns only client_id -> bot echo (message_type=BOT) links server msg_id
            fake_wx.next_send_receipt = {"client_id": "cli_out_echo_1"}
            r = await client.post("/v1/messages/send/review-agent", json={"text": "健康检查全部通过"})
            assert r.status_code == 200
            await push(
                "9000000000000000002",
                None,
                client_id="cli_out_echo_1",
                raw_extra={"message_type": int(MessageType.BOT)},
                item_list=[
                    {
                        "type": int(MessageItemType.TEXT),
                        "msg_id": "9000000000000000022",
                        "text_item": {"text": "@review-agent: 健康检查全部通过"},
                    }
                ],
            )
            assert (await client.get("/v1/inbox", params={"unread_only": "true"})).json()["pending_count"] == 0
            await push(
                "m_quote_echo",
                None,
                item_list=[
                    {
                        "type": int(MessageItemType.TEXT),
                        "text_item": {"text": "收到，继续观察"},
                        "ref_msg": {"message_item": {"msg_id": "9000000000000000022"}},
                    }
                ],
            )

            # (c) User sends full-width colon "@review-agent：..." and later quotes their own message
            self_mid = "7533100000000000001"
            await push(self_mid, "@review-agent：新建分支 feature-auth")
            await push(
                "m_quote_self",
                None,
                item_list=[
                    {
                        "type": int(MessageItemType.TEXT),
                        "text_item": {"text": "顺便加上单元测试"},
                        "ref_msg": {"svr_id": self_mid},
                    }
                ],
            )

            # (d) Outbound send with NO receipt + Snowflake timestamp correlation + partial_text quote
            fake_wx.next_send_receipt = None
            multi_line = "待处理任务列表：\n1. 数据库索引优化\n2. 缓存过期策略调整"
            send_r = await client.post("/v1/messages/send/review-agent", json={"text": multi_line})
            assert send_r.status_code == 200
            now_ms = int(time.time() * 1000)
            live_svrid = str(((now_ms + 80) << 22) | 0x175008)

            selected = "2. 缓存过期策略调整"
            md5_hex = hashlib.md5(selected.encode("utf-8")).hexdigest()
            await push(
                "m_quote_partial",
                None,
                item_list=[
                    {
                        "type": int(MessageItemType.TEXT),
                        "text_item": {"text": "优先处理这一项"},
                        "ref_msg": {
                            "svr_id": live_svrid,
                            "partial_text": {
                                "start": "2.",
                                "end": "调整",
                                "startindex": 0,
                                "endindex": 0,
                                "quotemd5": md5_hex,
                            },
                        },
                    }
                ],
            )

            inbox = (await client.get("/v1/inbox/review-agent", params={"unread_only": "true"})).json()
            assert inbox["pending_count"] == 5
            ev0, ev1, ev2, ev3, ev4 = inbox["events"]

            assert ev0["message"]["text"] == "[引用: 服务部署已完成]\n帮我看下延迟指标"
            assert ev0["message"]["raw_text"] == "帮我看下延迟指标"
            assert ev0["message"]["quote"]["session_id"] == "review-agent"

            assert ev1["message"]["text"] == "[引用: 健康检查全部通过]\n收到，继续观察"
            assert ev2["message"]["text"] == "新建分支 feature-auth"
            assert ev3["message"]["text"] == "[引用: 新建分支 feature-auth]\n顺便加上单元测试"

            assert ev4["message"]["text"] == "[引用: 2. 缓存过期策略调整]\n优先处理这一项"
            assert ev4["message"]["raw_text"] == "优先处理这一项"
            assert ev4["message"]["quote"]["session_id"] == "review-agent"

            assert (await client.get("/v1/inbox", params={"unread_only": "true"})).json()["pending_count"] == 0


async def test_empty_session_marker_invalidated_by_non_media_messages(tmp_path: Path) -> None:
    fake_wx = FakeWeChatClient(logged_in_account="bot@im.bot")
    settings = BridgeSettings(
        data_dir=tmp_path / "data",
        sdk_state_dir=tmp_path / "data" / "sdk-state",
        public_base_url="http://testserver",
    )
    seed = BridgeStore(settings.db_path, settings.timezone)
    seed.upsert_binding(alias="owner", account_id="bot@im.bot", user_id="owner@im.wechat", is_default=True)
    seed.set_active_account_id("bot@im.bot")
    seed.close()

    app = create_app(settings, client_factory=lambda _: fake_wx, media_downloader=fake_media_downloader)
    owner = "owner@im.wechat"
    image_item = [{"type": int(MessageItemType.IMAGE), "image_item": {"media": {"full_url": "https://cdn/img"}}}]

    async def push(mid: str, text: str | None = None, **kw: Any) -> None:
        await fake_wx.push_inbound("bot@im.bot", user_id=owner, message_id=mid, text=text, **kw)
        await asyncio.sleep(0.05)

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=ASGITransport(app=app), base_url="http://testserver") as client:
            await push("m0", "init")
            await client.post("/v1/inbox/ack", json={"up_to_seq": 10_000})

            # Case 1: empty @s-a: replaced by empty @s-b: -> following image goes to s-b
            await push("m1", "@s-a:")
            await push("m2", "@s-b:")
            await push("m3", None, item_list=image_item)

            # Case 2: empty @s-a: followed by non-empty @s-b: hi -> @s-a: discarded; subsequent image -> anonymous
            await push("m4", "@s-a:")
            await push("m5", "@s-b: hi")
            await push("m6", None, item_list=image_item)

            # Case 3: empty @s-a: followed by quote of @s-b: -> @s-a: discarded; subsequent image -> anonymous
            await push("m7", "@s-a:")
            await push(
                "m8",
                None,
                item_list=[
                    {
                        "type": int(MessageItemType.TEXT),
                        "text_item": {"text": "quote overrides marker"},
                        "ref_msg": {"message_item": {"text_item": {"text": "@s-b: old msg"}}},
                    }
                ],
            )
            await push("m9", None, item_list=image_item)

            # Case 4: empty @s-a: followed by plain anonymous text -> @s-a: discarded; subsequent image -> anonymous
            await push("m10", "@s-a:")
            await push("m11", "plain text cancels marker")
            await push("m12", None, item_list=image_item)

            # Case 5: empty @s-a: followed by image quoting @s-b: -> quote wins over marker, goes to s-b
            await push("m13", "@s-a:")
            await push(
                "m14",
                None,
                item_list=[
                    {
                        "type": int(MessageItemType.IMAGE),
                        "image_item": {"media": {"full_url": "https://cdn/img"}},
                        "ref_msg": {"message_item": {"text_item": {"text": "@s-b: send chart"}}},
                    }
                ],
            )

            sa = (await client.get("/v1/inbox/s-a", params={"unread_only": "true"})).json()
            sb = (await client.get("/v1/inbox/s-b", params={"unread_only": "true"})).json()
            anon = (await client.get("/v1/inbox", params={"unread_only": "true"})).json()

            assert sa["pending_count"] == 0 and sa["events"] == []
            assert [e["message"]["message_id"] for e in sb["events"]] == ["m3", "m5", "m8", "m14"]
            assert [e["message"]["message_id"] for e in anon["events"]] == ["m6", "m9", "m11", "m12"]
