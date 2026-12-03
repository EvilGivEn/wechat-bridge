from __future__ import annotations

import asyncio
import hashlib
import hmac
import logging
from collections.abc import AsyncIterator, Awaitable, Callable

import httpx

from .config import BridgeSettings, should_trust_proxy_env
from .formatting import format_session_prefix
from .models import InboundEvent, normalize_session_id
from .store import ALL_SESSIONS, BridgeStore

LOGGER = logging.getLogger("wechat_bridge.dispatcher")

QuickReplyCallback = Callable[[str, str, str], Awaitable[None]]

WEBHOOK_BACKOFF_SCHEDULE = (2.0, 5.0, 15.0, 60.0)
MAX_IMMEDIATE_ATTEMPTS = 5


class InboundDispatcher:
    """Delivers SQLite-persisted InboundEvents to live SSE subscribers and optional Webhook consumer."""

    def __init__(
        self,
        *,
        settings: BridgeSettings,
        store: BridgeStore,
        quick_reply_callback: QuickReplyCallback | None = None,
    ) -> None:
        self.settings = settings
        self.store = store
        self._quick_reply_callback = quick_reply_callback
        self._subscribers: set[asyncio.Event] = set()
        self._webhook_wakeup = asyncio.Event()
        self._webhook_task: asyncio.Task[None] | None = None
        self._closed = False

    @property
    def subscriber_count(self) -> int:
        return len(self._subscribers)

    def has_active_consumers(self) -> bool:
        return bool(self._subscribers) or bool(self.settings.webhook_url)

    async def start(self) -> None:
        self._closed = False
        if self.settings.webhook_url and self._webhook_task is None:
            self._webhook_wakeup.set()
            self._webhook_task = asyncio.create_task(
                self._webhook_delivery_loop(),
                name="wechat-bridge-webhook-dispatcher",
            )
            LOGGER.info("Webhook dispatcher enabled -> %s", self.settings.webhook_url)

    async def stop(self) -> None:
        self._closed = True
        for wakeup in list(self._subscribers):
            wakeup.set()
        if self._webhook_task is not None:
            self._webhook_task.cancel()
            try:
                await self._webhook_task
            except asyncio.CancelledError:
                pass
            self._webhook_task = None

    async def publish(self, event: InboundEvent) -> None:
        del event  # SQLite store is the single source of truth; wake active consumers
        for wakeup in list(self._subscribers):
            wakeup.set()
        if self.settings.webhook_url:
            self._webhook_wakeup.set()

    async def subscribe(
        self,
        *,
        after_seq: int = 0,
        unread_only: bool = False,
        public_base_url: str = "",
        session_id: str | None = None,
    ) -> AsyncIterator[InboundEvent]:
        """Replay events of one session mailbox with seq > after_seq from SQLite, then stream live events."""
        sid = normalize_session_id(session_id)
        base = (public_base_url or self.settings.public_base_url).rstrip("/")
        last_seq = after_seq

        wakeup = asyncio.Event()
        wakeup.set()
        self._subscribers.add(wakeup)
        try:
            while not self._closed:
                await wakeup.wait()
                wakeup.clear()
                while not self._closed:
                    batch = self.store.query_inbox(
                        after_seq=last_seq,
                        unread_only=unread_only,
                        limit=200,
                        public_base_url=base,
                        session_id=sid,
                    )
                    if not batch:
                        break
                    for item in batch:
                        last_seq = item.seq
                        yield item
        finally:
            self._subscribers.discard(wakeup)

    @staticmethod
    def compute_signature(secret: str, body: bytes) -> str:
        digest = hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()
        return f"sha256={digest}"

    async def _webhook_delivery_loop(self) -> None:
        timeout = httpx.Timeout(self.settings.webhook_timeout_seconds)
        trust_env = should_trust_proxy_env(self.settings.webhook_url or "")
        async with httpx.AsyncClient(timeout=timeout, trust_env=trust_env) as http_client:
            while not self._closed:
                try:
                    await asyncio.wait_for(self._webhook_wakeup.wait(), timeout=30.0)
                except TimeoutError:
                    pass
                self._webhook_wakeup.clear()

                if not self.settings.webhook_url:
                    continue

                pending = self.store.query_inbox(
                    after_seq=0,
                    unread_only=True,
                    limit=100,
                    public_base_url=self.settings.public_base_url,
                    session_id=ALL_SESSIONS,
                )
                for event in pending:
                    if self._closed:
                        return
                    delivered = await self._deliver_single_webhook(http_client, event)
                    if not delivered:
                        await asyncio.sleep(5.0)
                        self._webhook_wakeup.set()
                        break

    async def _deliver_single_webhook(
        self,
        http_client: httpx.AsyncClient,
        event: InboundEvent,
    ) -> bool:
        assert self.settings.webhook_url is not None
        body_bytes = event.model_dump_json().encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "X-WeChat-Bridge-Event": event.event_type,
            "X-WeChat-Bridge-Seq": str(event.seq),
        }
        if self.settings.webhook_secret:
            headers["X-WeChat-Bridge-Signature"] = self.compute_signature(
                self.settings.webhook_secret,
                body_bytes,
            )

        for local_try in range(len(WEBHOOK_BACKOFF_SCHEDULE)):
            attempt_no = self.store.increment_webhook_attempt(event.seq)
            if attempt_no > MAX_IMMEDIATE_ATTEMPTS and local_try > 0:
                return False
            try:
                response = await http_client.post(
                    self.settings.webhook_url,
                    content=body_bytes,
                    headers=headers,
                )
                if 200 <= response.status_code < 300:
                    self.store.ack_events(seqs=[event.seq], session_id=ALL_SESSIONS)
                    await self._maybe_handle_inline_reply(event, response)
                    return True
                LOGGER.warning(
                    "Webhook returned HTTP %s for seq=%s (attempt %s)",
                    response.status_code,
                    event.seq,
                    attempt_no,
                )
            except Exception as exc:
                LOGGER.warning(
                    "Webhook delivery error for seq=%s (attempt %s): %s",
                    event.seq,
                    attempt_no,
                    exc,
                )

            delay = WEBHOOK_BACKOFF_SCHEDULE[min(local_try, len(WEBHOOK_BACKOFF_SCHEDULE) - 1)]
            await asyncio.sleep(delay)

        return False

    async def _maybe_handle_inline_reply(
        self,
        event: InboundEvent,
        response: httpx.Response,
    ) -> None:
        if self._quick_reply_callback is None or event.event_type != "wechat.message.received":
            return
        content_type = response.headers.get("content-type", "").lower()
        reply_text = ""
        if "application/json" in content_type:
            try:
                payload = response.json()
                if isinstance(payload, dict):
                    candidate = payload.get("reply_text") or payload.get("text")
                    if isinstance(candidate, str):
                        reply_text = candidate.strip()
            except Exception:
                return
        if reply_text:
            prefix = format_session_prefix(event.session_id)
            if prefix:
                reply_text = f"{prefix} {reply_text}"
            try:
                await self._quick_reply_callback(
                    event.bot_account_id,
                    event.sender.user_id,
                    reply_text,
                )
            except Exception:
                LOGGER.exception("Failed sending inline webhook reply for seq=%s", event.seq)
