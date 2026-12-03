from __future__ import annotations

import re

from .models import ANONYMOUS_SESSION_ID, QuoteInfo, normalize_session_id

_SESSION_HEADER_RE = re.compile(r"^\s*@([A-Za-z0-9_-]{1,32})\s*[:：][ \t]*")
_SENDER_PREFIX_RE = re.compile(r"^[^:\n：]{1,40}[:：]\s*")


def parse_session_header(text: str | None) -> tuple[str | None, str]:
    """Parse a leading '@id:' (or full-width '@id：') header. Returns (session_id | None, remaining_text)."""
    if not text:
        return None, text or ""
    match = _SESSION_HEADER_RE.match(text)
    if not match:
        return None, text
    return match.group(1), text[match.end() :].strip()


def parse_quoted_session_header(text: str | None) -> str | None:
    """Extract session_id from quoted text/title, tolerating a leading 'Nickname: ' or 'Nickname\\n' prefix."""
    if not text:
        return None
    sid, _ = parse_session_header(text)
    if sid is not None:
        return sid
    match = _SENDER_PREFIX_RE.match(text)
    if match:
        sid, _ = parse_session_header(text[match.end() :])
        if sid is not None:
            return sid
    if "\n" in text:
        _, rest = text.split("\n", 1)
        sid, _ = parse_session_header(rest)
        if sid is not None:
            return sid
    return None


def format_session_prefix(session_id: str | None) -> str | None:
    """Prefix shown in WeChat for a named session; anonymous traffic has no prefix."""
    sid = normalize_session_id(session_id)
    return None if sid == ANONYMOUS_SESSION_ID else f"@{sid}:"


def format_quoted_text(quote: QuoteInfo | None, reply_text: str) -> str:
    """Prepend '[引用: ...]' to reply_text when quote carries readable text or title."""
    if quote is None:
        return reply_text
    clean_text = parse_session_header(quote.text)[1].strip() if quote.text else ""
    clean_title = parse_session_header(quote.title)[1].strip() if quote.title else ""

    parts: list[str] = []
    if clean_title and clean_text:
        if clean_title in clean_text:
            parts.append(clean_text)
        elif clean_text in clean_title:
            parts.append(clean_title)
        else:
            parts.extend([clean_title, clean_text])
    elif clean_text:
        parts.append(clean_text)
    elif clean_title:
        parts.append(clean_title)

    if not parts:
        return reply_text
    quote_line = f"[引用: {' | '.join(parts)}]"
    return f"{quote_line}\n{reply_text}" if reply_text else quote_line


def markdown_to_wechat_text(text: str) -> str:
    """Convert Markdown to readable WeChat plain text while preserving '@session-id:' headers and identifiers."""
    if not text:
        return ""

    header_match = _SESSION_HEADER_RE.match(text)
    prefix = ""
    body = text
    if header_match:
        sid = header_match.group(1)
        body = text[header_match.end() :]
        if not body.strip():
            return f"@{sid}:"
        sep = "\n" if body.startswith("\n") else " "
        prefix = f"@{sid}:{sep}"
        body = body.lstrip(" \t\n")

    code_blocks: list[str] = []

    def _stash_code(match: re.Match[str]) -> str:
        idx = len(code_blocks)
        code_blocks.append(match.group(1).strip() if match.lastindex else match.group(0))
        return f"\x00CODEBLOCK{idx}\x00"

    result = re.sub(r"```[^\n]*\n?([\s\S]*?)```", _stash_code, body)
    result = re.sub(r"`([^`\n]+)`", _stash_code, result)
    result = re.sub(r"!\[[^\]]*\]\([^)]*\)", "", result)
    result = re.sub(r"\[([^\]]+)\]\([^)]*\)", r"\1", result)
    result = re.sub(r"^\|[\s:|-]+\|$", "", result, flags=re.MULTILINE)
    result = re.sub(
        r"^\|(.+)\|$",
        lambda m: "  ".join(cell.strip() for cell in m.group(1).split("|")),
        result,
        flags=re.MULTILINE,
    )
    result = re.sub(r"^#{1,6}\s*", "", result, flags=re.MULTILINE)
    result = re.sub(r"\*\*(.+?)\*\*", r"\1", result)
    result = re.sub(r"(?<![A-Za-z0-9_-])__(.+?)__(?![A-Za-z0-9_-])", r"\1", result)
    result = re.sub(r"(?<!\*)\*(?!\s|\*)(.+?)(?<!\s|\*)\*(?!\*)", r"\1", result)
    result = re.sub(r"(?<![A-Za-z0-9_-])_(?!\s|_)(.+?)(?<!\s|_)_(?![A-Za-z0-9_-])", r"\1", result)
    result = re.sub(r"~~(.+?)~~", r"\1", result)
    result = re.sub(r"^>\s?", "", result, flags=re.MULTILINE)

    for idx, code_txt in enumerate(code_blocks):
        result = result.replace(f"\x00CODEBLOCK{idx}\x00", code_txt)

    cleaned = result.strip()
    if prefix:
        return f"{prefix}{cleaned}" if cleaned else prefix.rstrip()
    return cleaned
