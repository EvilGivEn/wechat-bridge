from __future__ import annotations

import asyncio
import base64
import logging
import secrets
import time
import uuid
from collections.abc import Awaitable, Callable
from datetime import datetime
from pathlib import Path
from typing import Any

from wechat_clawbot_sdk import (
    DEFAULT_CDN_BASE_URL,
    AsyncWeChatBotClient,
    DownloadedMedia,
    InboundMessage,
    PollEventType,
    QRCodeSession,
    SessionExpiredError,
    TransportError,
    ValidationError,
    download_inbound_media_item,
)
from wechat_clawbot_sdk.api import MessageItemType, MessageType, TypingStatus

from .config import BridgeSettings
from .dispatcher import InboundDispatcher
from .formatting import (
    format_quoted_text,
    format_session_prefix,
    parse_quoted_session_header,
    parse_session_header,
)
from .models import (
    ANONYMOUS_SESSION_ID,
    AttachmentInfo,
    BoundUser,
    BridgeStatusResponse,
    InboundMessageBody,
    LoginStartResponse,
    MediaKind,
    MessageKind,
    OutboundMediaKind,
    QuoteInfo,
    SendMessageResponse,
    SessionState,
    normalize_session_id,
)
from .protocol import (
    detect_image_ext_and_mime,
    extract_inbound_msg_ids,
    extract_ref_item_text,
    extract_ref_msg,
    extract_ref_msg_ids,
    extract_send_payload_client_ids,
    extract_send_response_ids,
    install_sdk_adapters,
    normalize_id_value,
    resolve_partial_quote,
    safe_filename,
)
from .qr import render_qr_ascii
from .store import BridgeStore, StoredMediaRecord

LOGGER = logging.getLogger("wechat_bridge.worker")

SESSION_MARKER_TTL_SECONDS = 600.0  # standalone "@id:" message routes only the next media message within 10 min

ClientFactory = Callable[[Path], Any]
MediaDownloader = Callable[..., Awaitable[DownloadedMedia | None]]


class WeChatWorker:
    """Singleton manager owning the WeChat iLink long-polling loop, session state, and serialized sends."""

    def __init__(
        self,
        *,
        settings: BridgeSettings,
        store: BridgeStore,
        dispatcher: InboundDispatcher,
        client_factory: ClientFactory | None = None,
        media_downloader: MediaDownloader | None = None,
    ) -> None:
        self.settings = settings
        self.store = store
        self.dispatcher = dispatcher
        self._client_factory = client_factory or self._default_client_factory
        self._media_downloader = media_downloader or download_inbound_media_item

        self._client: Any | None = None
        self._send_lock = asyncio.Lock()
        self._poll_task: asyncio.Task[None] | None = None
        self._login_task: asyncio.Task[None] | None = None

        self._state: SessionState = "unauthenticated"
        self._active_account_id: str | None = None
        self._session_error: str | None = None
        self._qrcode_id: str | None = None
        self._qrcode_content: str | None = None
        self._pairing_code: str | None = None
        self._expected_login_user_id: str | None = None
        self._closed = False
        # user_id -> (session_id, monotonic timestamp) set by a standalone "@id:" message preceding media
        self._session_markers: dict[str, tuple[str, float]] = {}
        # Receipts captured during a single locked outbound send: (msg_ids, client_ids)
        self._pending_send_receipts: list[tuple[list[str], list[str]]] = []

    @staticmethod
    def _default_client_factory(state_dir: Path) -> AsyncWeChatBotClient:
        return AsyncWeChatBotClient.create(
            state_dir=state_dir,
            logger=logging.getLogger("wechat_clawbot_sdk"),
        )

    def _record_send_receipt(self, payload: Any, response: Any) -> None:
        msg_ids = extract_send_response_ids(response)
        client_ids = extract_send_payload_client_ids(payload)
        if msg_ids or client_ids:
            self._pending_send_receipts.append((msg_ids, client_ids))

    @property
    def state(self) -> SessionState:
        return self._state

    @property
    def active_account_id(self) -> str | None:
        return self._active_account_id

    @property
    def qrcode_content(self) -> str | None:
        return self._qrcode_content

    @property
    def pairing_code(self) -> str | None:
        return self._pairing_code

    async def start(self) -> None:
        self.settings.ensure_dirs()
        self._closed = False
        self._client = self._client_factory(self.settings.sdk_state_dir)
        install_sdk_adapters(self._client, on_send_receipt=self._record_send_receipt)

        account_id = self.store.get_active_account_id() or self._discover_existing_account_id()
        if not account_id:
            self._state = "unauthenticated"
            LOGGER.info("No existing WeChat account session found; waiting for login.")
            return

        status = await self._client.get_account_status(account_id)
        if not status.logged_in or status.session is None:
            self._state = "unauthenticated"
            LOGGER.warning("Saved active_account_id=%s has no valid session file.", account_id)
            return

        self._active_account_id = account_id
        self.store.set_active_account_id(account_id)

        bindings = self.store.list_bindings(account_id)
        if bindings:
            self._state = "connected"
            LOGGER.info(
                "Resuming WeChat session account_id=%s with %s bound user(s)",
                account_id,
                len(bindings),
            )
        else:
            self._pairing_code = self._generate_pairing_code()
            self._expected_login_user_id = getattr(status.session, "user_id", None)
            self._state = "pairing"
            LOGGER.info(
                "WeChat account %s logged in but unbound; send pairing code %s on WeChat to bind.",
                account_id,
                self._pairing_code,
            )

        self._start_poll_task(account_id)

    async def stop(self) -> None:
        self._closed = True
        for task in (self._login_task, self._poll_task):
            if task is not None:
                task.cancel()
        for task in (self._login_task, self._poll_task):
            if task is not None:
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self._login_task = None
        self._poll_task = None
        if self._client is not None:
            await self._client.close()
            self._client = None

    def _discover_existing_account_id(self) -> str | None:
        accounts_dir = self.settings.sdk_state_dir / "accounts"
        if not accounts_dir.exists():
            return None
        candidates = [
            p.name[: -len(".json")]
            for p in sorted(accounts_dir.glob("*.json"))
            if not p.name.endswith((".sync.json", ".context-tokens.json"))
        ]
        return candidates[-1] if candidates else None

    @staticmethod
    def _generate_pairing_code() -> str:
        return f"{secrets.randbelow(900_000) + 100_000}"

    def _ensure_client(self) -> Any:
        if self._client is None:
            raise RuntimeError("WeChatWorker has not been started")
        return self._client

    # ---- Status & Auth ----

    async def get_status(self) -> BridgeStatusResponse:
        client = self._ensure_client()
        bindings = self.store.list_bindings(self._active_account_id)
        enriched: list[BoundUser] = []
        for binding in bindings:
            token = await client.get_context_token(account_id=binding.account_id, user_id=binding.user_id)
            enriched.append(binding.model_copy(update={"has_context_token": bool(token)}))

        return BridgeStatusResponse(
            state=self._state,
            active_account_id=self._active_account_id,
            session_error=self._session_error,
            pairing_code=self._pairing_code if self._state in {"qr_pending", "pairing"} else None,
            qrcode_content=self._qrcode_content if self._state == "qr_pending" else None,
            bound_users=enriched,
            pending_inbox_count=self.store.count_pending(),
            latest_seq=self.store.latest_seq(),
            sse_subscribers=self.dispatcher.subscriber_count,
            webhook_enabled=bool(self.settings.webhook_url),
            webhook_url=self.settings.webhook_url,
        )

    async def start_login_flow(self, *, public_base_url: str = "") -> LoginStartResponse:
        client = self._ensure_client()
        if self._login_task is not None and not self._login_task.done():
            self._login_task.cancel()
            try:
                await self._login_task
            except asyncio.CancelledError:
                pass

        qr_session: QRCodeSession = await client.start_login()
        self._qrcode_id = qr_session.qrcode
        self._qrcode_content = qr_session.qrcode_image_content
        self._pairing_code = self._generate_pairing_code()
        self._session_error = None
        self._state = "qr_pending"

        def _on_refresh(refreshed: QRCodeSession) -> None:
            self._qrcode_id = refreshed.qrcode
            self._qrcode_content = refreshed.qrcode_image_content
            LOGGER.info("WeChat login QR refreshed (count=%s)", refreshed.refresh_count)

        self._login_task = asyncio.create_task(
            self._wait_for_login_completion(qr_session.qrcode, _on_refresh),
            name="wechat-bridge-qr-login",
        )

        base = (public_base_url or self.settings.public_base_url).rstrip("/")
        return LoginStartResponse(
            state=self._state,
            qrcode_id=qr_session.qrcode,
            qrcode_content=qr_session.qrcode_image_content,
            pairing_code=self._pairing_code,
            qr_ascii=render_qr_ascii(qr_session.qrcode_image_content),
            qr_png_url=f"{base}/v1/auth/qr.png",
            auth_page_url=f"{base}/v1/auth",
        )

    async def _wait_for_login_completion(
        self,
        qrcode_id: str,
        on_refresh: Callable[[QRCodeSession], None],
    ) -> None:
        client = self._ensure_client()
        try:
            session = await client.wait_for_login(
                qrcode_id,
                on_qrcode_refresh=on_refresh,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._state = "error"
            self._session_error = f"二维码登录失败或超时: {exc}"
            LOGGER.warning("QR login failed: %s", exc)
            return

        new_account_id = session.account_id
        self._active_account_id = new_account_id
        self._expected_login_user_id = getattr(session, "user_id", None)
        self._qrcode_content = None
        self._session_error = None
        self.store.set_active_account_id(new_account_id)

        existing_bindings = self.store.list_bindings(new_account_id)
        has_ready_binding = False
        for binding in existing_bindings:
            if await client.get_context_token(account_id=new_account_id, user_id=binding.user_id):
                has_ready_binding = True
                break

        if has_ready_binding:
            self._pairing_code = None
            self._state = "connected"
            LOGGER.info("QR login succeeded and existing binding ready for %s", new_account_id)
        else:
            if not self._pairing_code:
                self._pairing_code = self._generate_pairing_code()
            self._state = "pairing"
            LOGGER.info(
                "QR login confirmed (account_id=%s). Send pairing code %s on WeChat to activate session.",
                new_account_id,
                self._pairing_code,
            )

        self._start_poll_task(new_account_id)

    # ---- Long-Polling Loop ----

    def _start_poll_task(self, account_id: str) -> None:
        if self._poll_task is not None and not self._poll_task.done():
            self._poll_task.cancel()
        self._poll_task = asyncio.create_task(
            self._poll_loop(account_id),
            name=f"wechat-bridge-poller-{account_id}",
        )

    async def _poll_loop(self, account_id: str) -> None:
        client = self._ensure_client()
        LOGGER.info("Starting WeChat long-poll loop for account_id=%s", account_id)

        while not self._closed and self._active_account_id == account_id:
            try:
                async for event in client.poll_events(account_id):
                    if self._closed or self._active_account_id != account_id:
                        return

                    if event.event_type is PollEventType.SESSION_EXPIRED:
                        await self._on_session_expired(account_id, str(event.error or "session expired"))
                        return

                    if event.event_type is PollEventType.ERROR:
                        self._session_error = str(event.error or "poll error")
                        continue

                    if event.event_type is PollEventType.TIMEOUT:
                        if self._state == "connected":
                            self._session_error = None
                        continue

                    if event.event_type is PollEventType.MESSAGE and event.message is not None:
                        self._session_error = None
                        await self._handle_inbound_message(account_id, event.message)
            except asyncio.CancelledError:
                raise
            except SessionExpiredError as exc:
                await self._on_session_expired(account_id, str(exc))
                return
            except Exception as exc:
                self._session_error = str(exc)
                LOGGER.exception("Unexpected error in WeChat poll loop; retrying in 5s")
                await asyncio.sleep(5.0)

    async def _on_session_expired(self, account_id: str, reason: str) -> None:
        self._state = "session_expired"
        self._session_error = f"微信会话已过期，请重新扫码登录 ({reason})"
        LOGGER.error("WeChat session expired for account_id=%s: %s", account_id, reason)
        event, created = self.store.append_inbound_event(
            event_type="wechat.session.expired",
            bot_account_id=account_id,
            sender_user_id="system",
            sender_alias="system",
            sender_is_bound=True,
            detail=self._session_error,
            public_base_url=self.settings.public_base_url,
        )
        if created:
            await self.dispatcher.publish(event)

    # ---- Inbound Processing ----

    async def _handle_inbound_message(self, account_id: str, msg: InboundMessage) -> None:
        raw_msg = msg.raw_message if isinstance(msg.raw_message, dict) else {}

        # 0. Index bot-echo messages (message_type == BOT) for quote lookup without emitting an inbound event
        if raw_msg.get("message_type") == int(MessageType.BOT):
            client_id = normalize_id_value(msg.client_id or raw_msg.get("client_id"))
            own_ids = extract_inbound_msg_ids(raw_msg, msg.message_id)
            if client_id and own_ids:
                self.store.attach_quote_cache_ids_by_client_id(
                    bot_account_id=account_id,
                    client_id=client_id,
                    msg_ids=own_ids,
                )
            return

        user_id = (msg.user_id or "").strip()
        if not user_id:
            return

        text = (msg.text or "").strip()

        # 1. Handle Pairing Handshake if in pairing state or explicit pairing code sent
        if self._state == "pairing" or (self._pairing_code and self._pairing_code in text):
            if await self._try_complete_pairing(account_id, user_id, text):
                return

        # 2. Verify Bound / Whitelist Status
        bound_user = self.store.find_binding_by_user(account_id, user_id)
        if bound_user is None:
            # Seamlessly migrate binding if the same WeChat user re-logged in with a new bot account_id
            any_prev = self.store.resolve_target(user_id)
            if any_prev is not None:
                bound_user = self.store.upsert_binding(
                    alias=any_prev.alias,
                    account_id=account_id,
                    user_id=user_id,
                    is_default=any_prev.is_default,
                    touch_seen=True,
                )
            elif not self.settings.allow_unbound_senders:
                LOGGER.info("Ignoring message from unbound user_id=%s on account=%s", user_id, account_id)
                return

        if bound_user is not None:
            self.store.touch_binding_last_seen(account_id, user_id)
            if self._state != "connected":
                self._state = "connected"

        # 3. Extract Text, Voice Transcription, Quote, and Decrypt Media
        body = await self._normalize_message_body(account_id, msg, user_id=user_id)

        # 3b. Session routing: "@id:" header > quoted message's session > preceding standalone "@id:" marker > anonymous
        header_sid, stripped_text = parse_session_header(body.text)
        has_media = bool(body.attachments) or body.kind != "text"
        if header_sid is not None:
            body.text = stripped_text
            if body.raw_text:
                body.raw_text = parse_session_header(body.raw_text)[1]
            if body.voice_transcription:
                body.voice_transcription = parse_session_header(body.voice_transcription)[1] or None
            if not stripped_text and not has_media and body.quote is None:
                prev = self._session_markers.get(user_id)
                self._session_markers[user_id] = (header_sid, time.monotonic())
                marker_ids = extract_inbound_msg_ids(raw_msg, msg.message_id)
                if marker_ids:
                    self.store.save_quote_cache(
                        bot_account_id=account_id,
                        user_id=user_id,
                        direction="inbound",
                        session_id=header_sid,
                        kind="text",
                        text=f"@{header_sid}:",
                        msg_ids=marker_ids,
                        timestamp_ms=msg.timestamp_ms,
                    )
                if prev is not None and prev[0] != header_sid:
                    LOGGER.info("Session marker @%s replaced by @%s for user_id=%s", prev[0], header_sid, user_id)
                else:
                    LOGGER.info("Session marker @%s set for user_id=%s", header_sid, user_id)
                return

        session_id = self._resolve_inbound_session(user_id, header_sid, body, has_media=has_media)

        if body.quote is not None:
            body.text = format_quoted_text(body.quote, body.text)

        event, created = self.store.append_inbound_event(
            event_type="wechat.message.received",
            bot_account_id=account_id,
            sender_user_id=user_id,
            sender_alias=bound_user.alias if bound_user else None,
            sender_is_bound=bound_user is not None,
            timestamp_ms=msg.timestamp_ms,
            wechat_message_id=msg.message_id,
            message=body,
            public_base_url=self.settings.public_base_url,
            session_id=session_id,
        )

        if not created:
            LOGGER.debug("Skipped duplicate WeChat message_id=%s", msg.message_id)
            return

        own_ids = extract_inbound_msg_ids(raw_msg, msg.message_id)
        if own_ids:
            self.store.save_quote_cache(
                bot_account_id=account_id,
                user_id=user_id,
                direction="inbound",
                session_id=session_id,
                kind=body.kind,
                text=body.raw_text or body.voice_transcription or body.text or None,
                title=body.attachments[0].filename if body.attachments else None,
                msg_ids=own_ids,
                timestamp_ms=msg.timestamp_ms,
            )

        LOGGER.info(
            "Inbound event seq=%s session=%s kind=%s from=%s quote=%s text=%r attachments=%s",
            event.seq,
            session_id,
            body.kind,
            bound_user.alias if bound_user else user_id,
            bool(body.quote),
            body.text[:80],
            len(body.attachments),
        )

        if self.settings.auto_typing and self.dispatcher.has_active_consumers():
            asyncio.create_task(self._safe_send_typing(account_id, user_id, typing=True))

        await self.dispatcher.publish(event)

    @staticmethod
    def _extract_quote_session(quote: QuoteInfo) -> str | None:
        if quote.session_id and quote.session_id != ANONYMOUS_SESSION_ID:
            return quote.session_id
        for candidate in (quote.text, quote.title):
            quoted_sid = parse_quoted_session_header(candidate)
            if quoted_sid is not None:
                return quoted_sid
        return None

    def _resolve_inbound_session(
        self,
        user_id: str,
        header_sid: str | None,
        body: InboundMessageBody,
        *,
        has_media: bool = False,
    ) -> str:
        # Always consume/invalidate any prior standalone "@id:" marker on the very next message.
        marker = self._session_markers.pop(user_id, None)

        if header_sid is not None:
            return header_sid
        if body.quote is not None:
            quoted_sid = self._extract_quote_session(body.quote)
            if quoted_sid is not None:
                return quoted_sid
        if marker is not None and (has_media or bool(body.attachments)):
            if time.monotonic() - marker[1] <= SESSION_MARKER_TTL_SECONDS:
                return marker[0]
        return ANONYMOUS_SESSION_ID

    async def _try_complete_pairing(self, account_id: str, user_id: str, text: str) -> bool:
        code_matched = bool(self._pairing_code and self._pairing_code in text)
        expected_scanner = bool(self._expected_login_user_id and user_id == self._expected_login_user_id)
        known_owner = self.store.resolve_target(user_id) is not None

        if not (code_matched or expected_scanner or known_owner):
            LOGGER.warning(
                "Pairing message rejected from user_id=%s (did not include pairing code %s)",
                user_id,
                self._pairing_code,
            )
            return True

        existing_owner = self.store.resolve_target("owner", account_id)
        alias = "owner" if existing_owner is None or existing_owner.user_id == user_id else f"user_{user_id[:6]}"
        bound = self.store.upsert_binding(
            alias=alias,
            account_id=account_id,
            user_id=user_id,
            is_default=(alias == "owner"),
            touch_seen=True,
        )
        self._pairing_code = None
        self._state = "connected"
        self._session_error = None

        LOGGER.info("Pairing completed: alias=%s account_id=%s user_id=%s", bound.alias, account_id, user_id)

        sys_event, created = self.store.append_inbound_event(
            event_type="wechat.login.connected",
            bot_account_id=account_id,
            sender_user_id=user_id,
            sender_alias=bound.alias,
            sender_is_bound=True,
            detail=f"Bound {bound.alias} ({user_id})",
            public_base_url=self.settings.public_base_url,
        )
        if created:
            await self.dispatcher.publish(sys_event)

        try:
            await self.send_text(
                text=f"WeChat Bridge 绑定成功（身份：{bound.alias}）。现在可以随时双向收发消息。",
                to=bound.alias,
            )
        except Exception:
            LOGGER.exception("Failed sending pairing confirmation reply")

        # If a known owner / scanner sent a real chat message rather than the pairing code, pass it through
        return code_matched or not text

    async def _normalize_message_body(
        self,
        account_id: str,
        msg: InboundMessage,
        *,
        user_id: str | None = None,
    ) -> InboundMessageBody:
        raw_msg = msg.raw_message if isinstance(msg.raw_message, dict) else {}
        raw_items = raw_msg.get("item_list")
        items: list[dict[str, Any]] = raw_items if isinstance(raw_items, list) else []

        raw_text: str | None = None
        voice_transcription: str | None = None
        quote: QuoteInfo | None = None
        attachments: list[AttachmentInfo] = []
        detected_kinds: list[str] = []

        msg_id = msg.message_id or f"local_{uuid.uuid4().hex[:12]}"
        date_folder = datetime.now(self.settings.timezone).strftime("%Y-%m-%d")

        for idx, item in enumerate(items):
            if not isinstance(item, dict):
                continue
            item_type = item.get("type")

            if item_type == int(MessageItemType.TEXT):
                detected_kinds.append("text")
                text_item = item.get("text_item")
                if isinstance(text_item, dict) and isinstance(text_item.get("text"), str):
                    raw_text = text_item["text"]

            elif item_type in {
                int(MessageItemType.IMAGE),
                int(MessageItemType.VOICE),
                int(MessageItemType.FILE),
                int(MessageItemType.VIDEO),
            }:
                if item_type == int(MessageItemType.VOICE):
                    detected_kinds.append("voice")
                    voice_item = item.get("voice_item")
                    if isinstance(voice_item, dict) and isinstance(voice_item.get("text"), str):
                        voice_transcription = voice_item["text"].strip() or None
                elif item_type == int(MessageItemType.IMAGE):
                    detected_kinds.append("image")
                elif item_type == int(MessageItemType.FILE):
                    detected_kinds.append("file")
                elif item_type == int(MessageItemType.VIDEO):
                    detected_kinds.append("video")

                att = await self._download_and_store_attachment(
                    item=item,
                    item_type=item_type,
                    date_folder=date_folder,
                    msg_id=msg_id,
                    idx=idx,
                )
                if att is not None:
                    attachments.append(att)

        ref = extract_ref_msg(raw_msg, items)
        if isinstance(ref, dict):
            ref_title = (
                ref.get("title").strip()
                if isinstance(ref.get("title"), str) and ref.get("title").strip()
                else None
            )
            ref_text = extract_ref_item_text(ref.get("message_item"))
            if not ref_text:
                for fallback_key in ("text", "content"):
                    val = ref.get(fallback_key)
                    if isinstance(val, str) and val.strip():
                        ref_text = val.strip()
                        break

            ref_ids = extract_ref_msg_ids(ref)
            cached_session_id: str | None = None
            if ref_ids:
                cached = self.store.lookup_quote_cache(
                    bot_account_id=account_id,
                    msg_ids=ref_ids,
                    user_id=user_id,
                )
                if cached is not None:
                    cached_session_id = cached.session_id
                    if (not cached_session_id or cached_session_id == ANONYMOUS_SESSION_ID) and cached.text:
                        inferred_sid = parse_quoted_session_header(cached.text)
                        if inferred_sid:
                            cached_session_id = inferred_sid
                    if not ref_text and cached.text:
                        partial_resolved = resolve_partial_quote(cached.text, ref.get("partial_text"))
                        ref_text = partial_resolved or cached.text
                    if not ref_title and cached.title:
                        ref_title = cached.title

            if ref_title or ref_text or ref_ids:
                quote = QuoteInfo(
                    title=ref_title,
                    text=ref_text,
                    message_id=ref_ids[0] if ref_ids else None,
                    session_id=cached_session_id,
                )

        primary_text = (
            raw_text
            if raw_text is not None
            else (voice_transcription or (msg.text if quote is None else "") or "")
        ).strip()
        unique_kinds = list(dict.fromkeys(detected_kinds))
        if not unique_kinds:
            kind: MessageKind = "text"
        elif len(unique_kinds) == 1:
            kind = unique_kinds[0]  # type: ignore[assignment]
        else:
            kind = "mixed"

        return InboundMessageBody(
            message_id=msg_id,
            kind=kind,
            text=primary_text,
            raw_text=raw_text,
            voice_transcription=voice_transcription,
            quote=quote,
            attachments=attachments,
        )

    async def _download_and_store_attachment(
        self,
        *,
        item: dict[str, Any],
        item_type: int,
        date_folder: str,
        msg_id: str,
        idx: int,
    ) -> AttachmentInfo | None:
        safe_msg_dir = safe_filename(msg_id)
        item_dir = self.settings.media_dir / date_folder / safe_msg_dir / f"item_{idx}"
        item_dir.mkdir(parents=True, exist_ok=True)

        try:
            downloaded = await self._media_downloader(
                item,
                cdn_base_url=DEFAULT_CDN_BASE_URL,
                dest_dir=item_dir,
            )
        except Exception:
            LOGGER.exception("Failed downloading inbound WeChat media msg_id=%s idx=%s", msg_id, idx)
            return None

        if downloaded is None or not downloaded.local_path.exists():
            return None

        local_path = downloaded.local_path
        mime_type = downloaded.mime_type

        kind_map: dict[int, MediaKind] = {
            int(MessageItemType.IMAGE): "image",
            int(MessageItemType.VOICE): "voice",
            int(MessageItemType.FILE): "file",
            int(MessageItemType.VIDEO): "video",
        }
        kind = kind_map.get(item_type, "file")

        # Fix SDK's generic 'image.bin' / 'image/*' using actual file header magic bytes
        if kind == "image" and (local_path.name == "image.bin" or mime_type == "image/*"):
            header_bytes = local_path.read_bytes()[:16]
            ext, detected_mime = detect_image_ext_and_mime(header_bytes)
            better_path = local_path.with_name(f"image{ext}")
            local_path.replace(better_path)
            local_path = better_path
            mime_type = detected_mime

        size_bytes = local_path.stat().st_size
        rel_path = local_path.relative_to(self.settings.media_dir).as_posix()
        media_id = f"med_{uuid.uuid4().hex[:12]}"
        now_iso = datetime.now(self.settings.timezone).isoformat(timespec="seconds")

        self.store.save_media_record(
            StoredMediaRecord(
                media_id=media_id,
                seq=None,
                kind=kind,
                filename=local_path.name,
                mime_type=mime_type,
                size_bytes=size_bytes,
                rel_path=rel_path,
                created_at=now_iso,
            )
        )

        base = self.settings.public_base_url.rstrip("/")
        return AttachmentInfo(
            media_id=media_id,
            kind=kind,
            filename=local_path.name,
            mime_type=mime_type,
            size_bytes=size_bytes,
            download_url=f"{base}/v1/media/{media_id}",
        )

    # ---- Outbound Sending ----

    def _resolve_recipient(self, to: str | None) -> tuple[str, str, str | None]:
        """Returns (account_id, user_id, alias)."""
        bound = self.store.resolve_target(to, self._active_account_id)
        if bound is not None:
            return bound.account_id, bound.user_id, bound.alias

        if to and "@" in to and self._active_account_id:
            return self._active_account_id, to.strip(), None

        if not self._active_account_id:
            raise ValueError("微信尚未登录，请先调用 /v1/auth/login 或运行 wechat-bridge login 完成扫码绑定")
        raise ValueError(f"找不到目标接收用户 {to!r}，请先在微信向机器人发送消息完成绑定")

    def _save_outbound_quote_cache(
        self,
        *,
        account_id: str,
        user_id: str,
        session_id: str | None,
        kind: str,
        text: str | None,
        title: str | None,
        receipts: list[tuple[list[str], list[str]]],
        timestamp_ms: int | None = None,
    ) -> None:
        all_msg_ids: list[str] = []
        all_client_ids: list[str] = []
        for msg_ids, client_ids in receipts:
            all_msg_ids.extend(msg_ids)
            all_client_ids.extend(client_ids)
        self.store.save_quote_cache(
            bot_account_id=account_id,
            user_id=user_id,
            direction="outbound",
            session_id=session_id,
            kind=kind,
            text=text,
            title=title,
            msg_ids=all_msg_ids,
            client_ids=all_client_ids,
            timestamp_ms=timestamp_ms,
        )

    async def send_text(
        self,
        *,
        text: str,
        to: str | None = None,
        session_id: str | None = None,
    ) -> SendMessageResponse:
        sid = normalize_session_id(session_id)
        prefix = format_session_prefix(sid)
        wire_text = f"{prefix} {text}" if prefix else text
        client = self._ensure_client()
        account_id, user_id, alias = self._resolve_recipient(to)

        _, receipts = await self._execute_with_retry(
            account_id=account_id,
            action=lambda: client.send_text(
                account_id=account_id,
                user_id=user_id,
                text=wire_text,
            ),
        )
        sent_dt = datetime.now(self.settings.timezone)
        sent_at = sent_dt.isoformat(timespec="seconds")
        sent_ts_ms = int(sent_dt.timestamp() * 1000)
        self._save_outbound_quote_cache(
            account_id=account_id,
            user_id=user_id,
            session_id=sid,
            kind="text",
            text=wire_text,
            title=None,
            receipts=receipts,
            timestamp_ms=sent_ts_ms,
        )
        await self._safe_send_typing(account_id, user_id, typing=False)

        return SendMessageResponse(
            ok=True,
            account_id=account_id,
            to_user_id=user_id,
            alias=alias,
            sent_at=sent_at,
        )

    async def send_media(
        self,
        *,
        media_type: OutboundMediaKind,
        source_url: str | None = None,
        content_base64: str | None = None,
        local_path: str | Path | None = None,
        filename: str | None = None,
        mime_type: str | None = None,
        caption: str | None = None,
        to: str | None = None,
        session_id: str | None = None,
    ) -> SendMessageResponse:
        sid = normalize_session_id(session_id)
        prefix = format_session_prefix(sid)
        client = self._ensure_client()
        account_id, user_id, alias = self._resolve_recipient(to)

        sources = [bool(source_url), bool(content_base64), local_path is not None]
        if sum(sources) != 1:
            raise ValueError("必须且只能提供 source_url、content_base64 或 local_path 其中之一")

        temp_file: Path | None = None
        resolved_local_path: Path | None = Path(local_path) if local_path is not None else None

        try:
            if content_base64:
                raw_b64 = content_base64.strip()
                if raw_b64.startswith("data:") and "," in raw_b64:
                    raw_b64 = raw_b64.split(",", 1)[1]
                decoded = base64.b64decode(raw_b64)
                default_ext = {"image": ".png", "video": ".mp4", "file": ".bin"}[media_type]
                safe_name = safe_filename(filename or f"upload_{uuid.uuid4().hex[:8]}{default_ext}")
                temp_file = self.settings.outbound_temp_dir / f"{uuid.uuid4().hex[:8]}_{safe_name}"
                temp_file.write_bytes(decoded)
                resolved_local_path = temp_file
                filename = filename or safe_name

            if resolved_local_path is not None and not resolved_local_path.exists():
                raise FileNotFoundError(f"本地媒体文件不存在: {resolved_local_path}")

            clean_caption = caption.strip() if caption and caption.strip() else None
            lead_text = (
                f"{prefix} {clean_caption}"
                if (prefix and clean_caption)
                else (clean_caption or prefix)
            )

            sender_fn = {
                "image": client.send_image,
                "video": client.send_video,
                "file": client.send_file,
            }[media_type]

            _, receipts = await self._execute_with_retry(
                account_id=account_id,
                action=lambda: sender_fn(
                    account_id=account_id,
                    user_id=user_id,
                    local_path=resolved_local_path,
                    remote_url=source_url,
                    filename=filename,
                    mime_type=mime_type,
                    text=lead_text,
                ),
            )
            sent_dt = datetime.now(self.settings.timezone)
            sent_at = sent_dt.isoformat(timespec="seconds")
            sent_ts_ms = int(sent_dt.timestamp() * 1000)
            media_label = filename or (resolved_local_path.name if resolved_local_path else None)
            self._save_outbound_quote_cache(
                account_id=account_id,
                user_id=user_id,
                session_id=sid,
                kind=media_type,
                text=clean_caption or (f"[{media_type}: {media_label}]" if media_label else f"[{media_type}]"),
                title=media_label,
                receipts=receipts,
                timestamp_ms=sent_ts_ms,
            )
            await self._safe_send_typing(account_id, user_id, typing=False)

            return SendMessageResponse(
                ok=True,
                account_id=account_id,
                to_user_id=user_id,
                alias=alias,
                sent_at=sent_at,
            )
        finally:
            if temp_file is not None:
                temp_file.unlink(missing_ok=True)

    async def set_typing(self, *, typing: bool = True, to: str | None = None) -> SendMessageResponse:
        account_id, user_id, alias = self._resolve_recipient(to)
        await self._safe_send_typing(account_id, user_id, typing=typing, raise_errors=True)
        sent_at = datetime.now(self.settings.timezone).isoformat(timespec="seconds")
        return SendMessageResponse(
            ok=True,
            account_id=account_id,
            to_user_id=user_id,
            alias=alias,
            sent_at=sent_at,
        )

    async def _safe_send_typing(
        self,
        account_id: str,
        user_id: str,
        *,
        typing: bool,
        raise_errors: bool = False,
    ) -> None:
        client = self._ensure_client()
        status_val = int(TypingStatus.TYPING if typing else TypingStatus.CANCEL)
        try:
            await client.send_typing(
                account_id=account_id,
                user_id=user_id,
                status=status_val,
            )
        except ValidationError as exc:
            if raise_errors:
                raise ValueError(str(exc)) from exc
        except SessionExpiredError as exc:
            await self._on_session_expired(account_id, str(exc))
            if raise_errors:
                raise RuntimeError("微信会话已过期，请重新扫码登录") from exc
        except Exception as exc:
            if raise_errors:
                raise RuntimeError(f"切换正在输入状态失败: {exc}") from exc
            LOGGER.debug("send_typing(%s) skipped/failed: %s", typing, exc)

    async def _execute_with_retry(
        self,
        *,
        account_id: str,
        action: Callable[[], Awaitable[Any]],
    ) -> tuple[Any, list[tuple[list[str], list[str]]]]:
        last_error: Exception | None = None
        for attempt in range(1, 4):
            try:
                async with self._send_lock:
                    self._pending_send_receipts.clear()
                    result = await action()
                    receipts = list(self._pending_send_receipts)
                    self._pending_send_receipts.clear()
                    direct_msg_ids = extract_send_response_ids(result)
                    direct_client_ids = extract_send_payload_client_ids(result)
                    if direct_msg_ids or direct_client_ids:
                        receipts.append((direct_msg_ids, direct_client_ids))
                    return result, receipts
            except ValidationError as exc:
                if "context_token" in str(exc):
                    raise ValueError(
                        "当前用户尚未建立微信会话上下文 (context_token)，请先从手机微信给机器人发送任意一条消息激活会话。"
                    ) from exc
                raise ValueError(str(exc)) from exc
            except SessionExpiredError as exc:
                await self._on_session_expired(account_id, str(exc))
                raise RuntimeError("微信会话已过期，请重新扫码登录") from exc
            except TransportError as exc:
                last_error = exc
                if attempt < 3:
                    await asyncio.sleep(2.0 * attempt)
                    continue
            except Exception as exc:
                last_error = exc
                break
        raise RuntimeError(f"发送微信消息失败: {last_error}") from last_error
