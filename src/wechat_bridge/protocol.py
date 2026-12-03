from __future__ import annotations

import hashlib
import logging
import re
from collections.abc import Callable
from typing import Any

import wechat_clawbot_sdk.messaging.service as _sdk_messaging_service
from wechat_clawbot_sdk import ProtocolError, SessionExpiredError

from .formatting import markdown_to_wechat_text, parse_session_header

LOGGER = logging.getLogger("wechat_bridge.protocol")

# Valid range for WeChat 64-bit Snowflake timestamps (id >> 22): 2020-01-01 .. 2100-01-01 in ms
_MIN_WECHAT_SNOWFLAKE_TS_MS = 1_577_836_800_000
_MAX_WECHAT_SNOWFLAKE_TS_MS = 4_102_444_800_000

_ID_DICT_KEYS = ("svr_id", "msg_id", "message_id", "new_msg_id", "svrid", "msgid")
_CLIENT_ID_TS_RE = re.compile(r":(\d{12,14})-[0-9a-fA-F]+$")


def normalize_id_value(value: Any) -> str | None:
    if value is None or isinstance(value, bool):
        return None
    cleaned = str(value).strip()
    if not cleaned or cleaned == "0":
        return None
    return cleaned


def _dedup_ids(values: list[str | None]) -> list[str]:
    seen: dict[str, None] = {}
    for val in values:
        if val:
            seen[val] = None
    return list(seen.keys())


def _extract_dict_ids(obj: Any, *, keys: tuple[str, ...] = _ID_DICT_KEYS) -> list[str]:
    if not isinstance(obj, dict):
        return []
    return _dedup_ids([normalize_id_value(obj.get(k)) for k in keys])


def extract_inbound_msg_ids(raw_msg: dict[str, Any], message_id: str | None) -> list[str]:
    """Extract all message IDs belonging to an inbound message itself (excluding quoted ref_msg)."""
    ids: list[str | None] = [normalize_id_value(message_id), *_extract_dict_ids(raw_msg)]
    raw_items = raw_msg.get("item_list")
    if isinstance(raw_items, list):
        for item in raw_items:
            if isinstance(item, dict):
                ids.extend(_extract_dict_ids(item))
    return _dedup_ids(ids)


def extract_send_response_ids(response: Any) -> list[str]:
    if not isinstance(response, dict):
        single = normalize_id_value(response) if isinstance(response, (str, int)) else None
        return [single] if single else []
    ids: list[str | None] = [*_extract_dict_ids(response)]
    for nested_key in ("msg", "data", "message"):
        nested = response.get(nested_key)
        if isinstance(nested, dict):
            ids.extend(_extract_dict_ids(nested))
            nested_items = nested.get("item_list")
            if isinstance(nested_items, list):
                for item in nested_items:
                    ids.extend(_extract_dict_ids(item))
    raw_items = response.get("item_list")
    if isinstance(raw_items, list):
        for item in raw_items:
            ids.extend(_extract_dict_ids(item))
    return _dedup_ids(ids)


def extract_send_payload_client_ids(payload: Any) -> list[str]:
    if not isinstance(payload, dict):
        return []
    ids: list[str | None] = [normalize_id_value(payload.get("client_id"))]
    msg_part = payload.get("msg")
    if isinstance(msg_part, dict):
        ids.append(normalize_id_value(msg_part.get("client_id")))
    return _dedup_ids(ids)


def extract_client_id_ts_ms(client_id: str) -> int | None:
    """Extract embedded millisecond timestamp from SDK client_id ('prefix:<ms>-<rand>')."""
    match = _CLIENT_ID_TS_RE.search(client_id.strip())
    return int(match.group(1)) if match else None


def extract_wechat_msg_ts_ms(msg_id: str | int | None) -> int | None:
    """Decode Unix epoch milliseconds from a 64-bit WeChat iLink message_id / svr_id (id >> 22)."""
    if msg_id is None or isinstance(msg_id, bool):
        return None
    raw = str(msg_id).strip()
    if not raw.isdigit():
        return None
    ts_ms = int(raw) >> 22
    if _MIN_WECHAT_SNOWFLAKE_TS_MS <= ts_ms <= _MAX_WECHAT_SNOWFLAKE_TS_MS:
        return ts_ms
    return None


def extract_ref_msg(raw_msg: dict[str, Any], items: list[dict[str, Any]]) -> dict[str, Any] | None:
    for item in items:
        if isinstance(item, dict) and isinstance(item.get("ref_msg"), dict):
            return item["ref_msg"]
    top_ref = raw_msg.get("ref_msg")
    return top_ref if isinstance(top_ref, dict) else None


def extract_ref_msg_ids(ref: dict[str, Any]) -> list[str]:
    ids: list[str | None] = [*_extract_dict_ids(ref)]
    ref_item = ref.get("message_item")
    if isinstance(ref_item, dict):
        ids.extend(_extract_dict_ids(ref_item))
    return _dedup_ids(ids)


def extract_ref_item_text(ref_item: Any) -> str | None:
    if not isinstance(ref_item, dict):
        return None
    for item_key, field_key in (
        ("text_item", "text"),
        ("voice_item", "text"),
        ("file_item", "file_name"),
    ):
        sub = ref_item.get(item_key)
        if isinstance(sub, dict) and isinstance(sub.get(field_key), str):
            val = sub[field_key].strip()
            if val:
                return val
    return None


def _nth_index_of(text: str, needle: str, occurrence: int, start_pos: int = 0) -> int:
    if not needle or occurrence < 0:
        return -1
    pos = start_pos
    for cur in range(occurrence + 1):
        pos = text.find(needle, pos)
        if pos < 0:
            return -1
        if cur < occurrence:
            pos += len(needle)
    return pos


def resolve_partial_quote(full_text: str | None, partial: dict[str, Any] | None) -> str | None:
    """Resolve WeChat partial_text quote metadata ({start, end, startindex, endindex, quotemd5}) against cached text."""
    if not full_text or not isinstance(partial, dict):
        return None
    start_tok = partial.get("start")
    end_tok = partial.get("end")
    start_idx = partial.get("startindex", 0)
    end_idx = partial.get("endindex", 0)
    quote_md5 = partial.get("quotemd5")
    if (
        not isinstance(start_tok, str)
        or not start_tok
        or not isinstance(end_tok, str)
        or not end_tok
        or not isinstance(start_idx, int)
        or not isinstance(end_idx, int)
    ):
        return None

    stripped_body = parse_session_header(full_text)[1]
    source_texts = [full_text]
    if stripped_body and stripped_body != full_text:
        source_texts.append(stripped_body)

    candidates: list[str] = []
    for src in source_texts:
        s_pos = _nth_index_of(src, start_tok, start_idx)
        if s_pos < 0:
            continue
        for relative in (False, True):
            e_pos = (
                _nth_index_of(src, end_tok, end_idx, s_pos + len(start_tok))
                if relative
                else _nth_index_of(src, end_tok, end_idx)
            )
            if e_pos >= s_pos:
                sub = src[s_pos : e_pos + len(end_tok)]
                if sub and sub not in candidates:
                    candidates.append(sub)

    if not candidates:
        return None
    if isinstance(quote_md5, str) and quote_md5.strip():
        expected = quote_md5.strip().lower()
        for cand in candidates:
            if hashlib.md5(cand.encode("utf-8")).hexdigest() == expected:
                return cand
        return None
    return candidates[0]


def detect_image_ext_and_mime(data: bytes) -> tuple[str, str]:
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return ".png", "image/png"
    if data.startswith(b"\xff\xd8\xff"):
        return ".jpg", "image/jpeg"
    if data.startswith((b"GIF87a", b"GIF89a")):
        return ".gif", "image/gif"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return ".webp", "image/webp"
    return ".jpg", "image/jpeg"


def safe_filename(name: str) -> str:
    cleaned = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", name.strip())
    return cleaned[:180] or "attachment.bin"


def install_sdk_adapters(
    client: Any,
    *,
    on_send_receipt: Callable[[Any, Any], None] | None = None,
) -> None:
    """Install safe Markdown formatting and non-zero `ret` checking onto wechat-clawbot-sdk."""
    if _sdk_messaging_service.markdown_to_plain_text is not markdown_to_wechat_text:
        _sdk_messaging_service.markdown_to_plain_text = markdown_to_wechat_text

    api_client = getattr(client, "_api_client", None)
    orig_send = getattr(api_client, "send_message", None)
    if api_client is None or not callable(orig_send) or getattr(orig_send, "_wechat_bridge_hooked", False):
        return

    async def _checked_send_message(session: Any, payload: dict[str, Any]) -> dict[str, Any]:
        response = await orig_send(session, payload)
        if isinstance(response, dict):
            code = response.get("errcode")
            if code in (None, 0):
                code = response.get("ret")
            if isinstance(code, int) and code != 0:
                errmsg = str(response.get("errmsg") or f"ret={code}")
                if code == -14:
                    raise SessionExpiredError(errmsg, errcode=code)
                raise ProtocolError(
                    f"iLink sendmessage rejected (ret={code}, errmsg={errmsg}); "
                    "context_token may have expired or bot was unbound—send a message from WeChat or re-login.",
                    errcode=code,
                )
        if on_send_receipt is not None:
            try:
                on_send_receipt(payload, response)
            except Exception:
                LOGGER.debug("Failed capturing outbound send receipt", exc_info=True)
        return response

    _checked_send_message._wechat_bridge_hooked = True  # type: ignore[attr-defined]
    api_client.send_message = _checked_send_message
