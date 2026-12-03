from __future__ import annotations

import re
from typing import Literal

from pydantic import BaseModel, Field

ANONYMOUS_SESSION_ID = "anonymous"
SESSION_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,32}$")


def normalize_session_id(session_id: str | None) -> str:
    """Validate a session id (1..32 chars of [A-Za-z0-9_-]); None or blank maps to 'anonymous'."""
    if session_id is None or not session_id.strip():
        return ANONYMOUS_SESSION_ID
    clean = session_id.strip()
    if not SESSION_ID_PATTERN.fullmatch(clean):
        raise ValueError("session_id 只能包含字母、数字、下划线(_)和连字符(-)，且长度不超过 32 位")
    return clean


SessionState = Literal[
    "unauthenticated",
    "qr_pending",
    "pairing",
    "connected",
    "session_expired",
    "error",
]

MediaKind = Literal["image", "voice", "file", "video"]
OutboundMediaKind = Literal["image", "file", "video"]
MessageKind = Literal["text", "voice", "image", "file", "video", "mixed"]
EventType = Literal[
    "wechat.message.received",
    "wechat.session.expired",
    "wechat.login.connected",
]


class BoundUser(BaseModel):
    alias: str
    account_id: str
    user_id: str
    is_default: bool = False
    has_context_token: bool = False
    created_at: str
    last_seen_at: str | None = None


class LoginStartResponse(BaseModel):
    state: SessionState
    qrcode_id: str
    qrcode_content: str
    pairing_code: str
    qr_ascii: str
    qr_png_url: str
    auth_page_url: str


class BridgeStatusResponse(BaseModel):
    state: SessionState
    active_account_id: str | None = None
    session_error: str | None = None
    pairing_code: str | None = None
    qrcode_content: str | None = None
    bound_users: list[BoundUser] = Field(default_factory=list)
    pending_inbox_count: int = 0
    latest_seq: int = 0
    sse_subscribers: int = 0
    webhook_enabled: bool = False
    webhook_url: str | None = None


class AttachmentInfo(BaseModel):
    media_id: str
    kind: MediaKind
    filename: str
    mime_type: str
    size_bytes: int
    download_url: str


class QuoteInfo(BaseModel):
    title: str | None = None
    text: str | None = None
    message_id: str | None = None
    session_id: str | None = None


class SenderInfo(BaseModel):
    user_id: str
    alias: str | None = None
    is_bound: bool = True


class InboundMessageBody(BaseModel):
    message_id: str
    kind: MessageKind
    text: str = ""
    raw_text: str | None = None
    voice_transcription: str | None = None
    quote: QuoteInfo | None = None
    attachments: list[AttachmentInfo] = Field(default_factory=list)


class InboundEvent(BaseModel):
    seq: int
    event_type: EventType = "wechat.message.received"
    status: Literal["pending", "acked"] = "pending"
    received_at: str
    timestamp_ms: int
    bot_account_id: str
    conversation_key: str
    session_id: str = ANONYMOUS_SESSION_ID
    sender: SenderInfo
    message: InboundMessageBody | None = None
    detail: str | None = None


class SendTextRequest(BaseModel):
    text: str = Field(..., min_length=1)
    to: str | None = Field(
        default=None,
        description="Target user alias (e.g. 'owner') or raw WeChat user_id. Defaults to primary bound user.",
    )
    session_id: str | None = Field(
        default=None,
        description="Optional session mailbox id (<=32 chars of [A-Za-z0-9_-]).",
    )


class SendMediaRequest(BaseModel):
    media_type: OutboundMediaKind = "image"
    source_url: str | None = None
    content_base64: str | None = None
    local_path: str | None = None
    filename: str | None = None
    mime_type: str | None = None
    caption: str | None = None
    to: str | None = None
    session_id: str | None = None


class TypingRequest(BaseModel):
    typing: bool = True
    to: str | None = None


class SendMessageResponse(BaseModel):
    ok: bool = True
    account_id: str
    to_user_id: str
    alias: str | None = None
    sent_at: str


class InboxQueryResponse(BaseModel):
    events: list[InboundEvent]
    latest_seq: int
    pending_count: int


class AckInboxRequest(BaseModel):
    seqs: list[int] | None = None
    up_to_seq: int | None = None


class AckInboxResponse(BaseModel):
    acked_count: int
    pending_count: int


class UpsertBindingRequest(BaseModel):
    alias: str = Field(..., min_length=1)
    user_id: str = Field(..., min_length=1)
    account_id: str | None = None
    is_default: bool = False
