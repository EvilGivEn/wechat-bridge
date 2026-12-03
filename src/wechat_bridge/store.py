from __future__ import annotations

import json
import sqlite3
import threading
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, tzinfo
from pathlib import Path

from .models import (
    ANONYMOUS_SESSION_ID,
    BoundUser,
    EventType,
    InboundEvent,
    InboundMessageBody,
    MediaKind,
    SenderInfo,
    normalize_session_id,
)
from .protocol import extract_client_id_ts_ms, extract_wechat_msg_ts_ms

ALL_SESSIONS = "*"  # internal sentinel (not a valid session_id); never exposed via API
QUOTE_CACHE_MAX_PER_ACCOUNT = 10_000
# Clock + HTTP RTT tolerance when correlating a WeChat 64-bit Snowflake svr_id (id >> 22) to local send time
_SNOWFLAKE_MATCH_EARLY_MS = 15_000
_SNOWFLAKE_MATCH_LATE_MS = 25_000


@dataclass(slots=True)
class StoredMediaRecord:
    media_id: str
    seq: int | None
    kind: MediaKind
    filename: str
    mime_type: str
    size_bytes: int
    rel_path: str
    created_at: str


@dataclass(slots=True)
class CachedQuoteMessage:
    bot_account_id: str
    user_id: str
    direction: str
    session_id: str
    kind: str
    text: str | None
    title: str | None
    created_at: str


class BridgeStore:
    """Thread-safe SQLite WAL store for bindings, inbound event queue, media records, and quote index."""

    def __init__(self, db_path: Path, timezone: tzinfo) -> None:
        self.db_path = db_path
        self.timezone = timezone
        self._lock = threading.RLock()
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute("PRAGMA foreign_keys=ON")
            self._create_tables()

    def _now_iso(self) -> str:
        return datetime.now(self.timezone).isoformat(timespec="seconds")

    def _create_tables(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS kv_settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS bindings (
                alias TEXT PRIMARY KEY,
                account_id TEXT NOT NULL,
                user_id TEXT NOT NULL,
                is_default INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL,
                last_seen_at TEXT,
                UNIQUE(account_id, user_id)
            );

            CREATE TABLE IF NOT EXISTS inbound_events (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                event_type TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending', 'acked')),
                bot_account_id TEXT NOT NULL,
                sender_user_id TEXT NOT NULL,
                sender_alias TEXT,
                sender_is_bound INTEGER NOT NULL DEFAULT 1,
                conversation_key TEXT NOT NULL,
                session_id TEXT NOT NULL DEFAULT 'anonymous',
                wechat_message_id TEXT,
                timestamp_ms INTEGER NOT NULL,
                received_at TEXT NOT NULL,
                message_json TEXT,
                detail TEXT,
                webhook_attempts INTEGER NOT NULL DEFAULT 0,
                acked_at TEXT,
                UNIQUE(bot_account_id, wechat_message_id)
            );

            CREATE INDEX IF NOT EXISTS idx_inbound_events_status_seq
            ON inbound_events(status, seq);

            CREATE INDEX IF NOT EXISTS idx_inbound_events_session_status_seq
            ON inbound_events(session_id, status, seq);

            CREATE TABLE IF NOT EXISTS media_files (
                media_id TEXT PRIMARY KEY,
                seq INTEGER,
                kind TEXT NOT NULL,
                filename TEXT NOT NULL,
                mime_type TEXT NOT NULL,
                size_bytes INTEGER NOT NULL,
                rel_path TEXT NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS quote_messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                bot_account_id TEXT NOT NULL,
                user_id TEXT NOT NULL,
                direction TEXT NOT NULL,
                session_id TEXT NOT NULL,
                kind TEXT NOT NULL,
                text TEXT,
                title TEXT,
                created_at TEXT NOT NULL,
                created_at_ms INTEGER NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_quote_messages_account_id
            ON quote_messages(bot_account_id, id);

            CREATE INDEX IF NOT EXISTS idx_quote_messages_account_user_ts
            ON quote_messages(bot_account_id, user_id, created_at_ms);

            CREATE TABLE IF NOT EXISTS quote_message_refs (
                bot_account_id TEXT NOT NULL,
                ref_type TEXT NOT NULL,
                ref_key TEXT NOT NULL,
                quote_row_id INTEGER NOT NULL REFERENCES quote_messages(id) ON DELETE CASCADE,
                PRIMARY KEY (bot_account_id, ref_type, ref_key)
            );
            """
        )
        self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # ---- KV Settings ----

    def get_setting(self, key: str) -> str | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT value FROM kv_settings WHERE key = ?",
                (key,),
            ).fetchone()
            return str(row["value"]) if row else None

    def set_setting(self, key: str, value: str | None) -> None:
        with self._lock:
            if value is None:
                self._conn.execute("DELETE FROM kv_settings WHERE key = ?", (key,))
            else:
                self._conn.execute(
                    """
                    INSERT INTO kv_settings(key, value, updated_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(key) DO UPDATE SET
                        value = excluded.value,
                        updated_at = excluded.updated_at
                    """,
                    (key, value, self._now_iso()),
                )
            self._conn.commit()

    def get_active_account_id(self) -> str | None:
        return self.get_setting("active_account_id")

    def set_active_account_id(self, account_id: str | None) -> None:
        self.set_setting("active_account_id", account_id)

    # ---- Bindings ----

    def upsert_binding(
        self,
        *,
        alias: str,
        account_id: str,
        user_id: str,
        is_default: bool = False,
        touch_seen: bool = False,
    ) -> BoundUser:
        clean_alias = alias.strip()
        clean_account = account_id.strip()
        clean_user = user_id.strip()
        now = self._now_iso()

        with self._lock:
            existing_by_user = self._conn.execute(
                "SELECT alias, is_default, created_at, last_seen_at FROM bindings WHERE account_id = ? AND user_id = ?",
                (clean_account, clean_user),
            ).fetchone()

            total_count = self._conn.execute(
                "SELECT COUNT(*) AS cnt FROM bindings WHERE account_id = ?",
                (clean_account,),
            ).fetchone()["cnt"]

            make_default = is_default or (total_count == 0)
            if make_default:
                self._conn.execute(
                    "UPDATE bindings SET is_default = 0 WHERE account_id = ?",
                    (clean_account,),
                )

            if existing_by_user and existing_by_user["alias"] != clean_alias:
                self._conn.execute(
                    "DELETE FROM bindings WHERE account_id = ? AND user_id = ?",
                    (clean_account, clean_user),
                )

            created_at = str(existing_by_user["created_at"]) if existing_by_user else now
            last_seen_at = (
                now
                if touch_seen
                else (
                    str(existing_by_user["last_seen_at"])
                    if existing_by_user and existing_by_user["last_seen_at"]
                    else None
                )
            )
            effective_default = (
                1
                if make_default
                else (int(existing_by_user["is_default"]) if existing_by_user else 0)
            )

            self._conn.execute(
                """
                INSERT INTO bindings(alias, account_id, user_id, is_default, created_at, last_seen_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(alias) DO UPDATE SET
                    account_id = excluded.account_id,
                    user_id = excluded.user_id,
                    is_default = excluded.is_default,
                    last_seen_at = COALESCE(excluded.last_seen_at, bindings.last_seen_at)
                """,
                (clean_alias, clean_account, clean_user, effective_default, created_at, last_seen_at),
            )
            self._conn.commit()
            row = self._conn.execute(
                "SELECT * FROM bindings WHERE alias = ?",
                (clean_alias,),
            ).fetchone()
            return self._row_to_bound_user(row)

    def touch_binding_last_seen(self, account_id: str, user_id: str) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE bindings SET last_seen_at = ? WHERE account_id = ? AND user_id = ?",
                (self._now_iso(), account_id, user_id),
            )
            self._conn.commit()

    def list_bindings(self, account_id: str | None = None) -> list[BoundUser]:
        with self._lock:
            if account_id:
                rows = self._conn.execute(
                    "SELECT * FROM bindings WHERE account_id = ? ORDER BY is_default DESC, alias ASC",
                    (account_id,),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM bindings ORDER BY is_default DESC, alias ASC"
                ).fetchall()
            return [self._row_to_bound_user(r) for r in rows]

    def find_binding_by_user(self, account_id: str, user_id: str) -> BoundUser | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM bindings WHERE account_id = ? AND user_id = ?",
                (account_id, user_id),
            ).fetchone()
            return self._row_to_bound_user(row) if row else None

    def delete_binding(self, alias: str) -> bool:
        with self._lock:
            cur = self._conn.execute("DELETE FROM bindings WHERE alias = ?", (alias,))
            self._conn.commit()
            return cur.rowcount > 0

    def resolve_target(self, target: str | None, account_id: str | None = None) -> BoundUser | None:
        """Resolve None -> default binding, or match by alias first, then raw user_id."""
        with self._lock:
            if not target or not target.strip():
                if account_id:
                    row = self._conn.execute(
                        "SELECT * FROM bindings WHERE account_id = ? ORDER BY is_default DESC, created_at ASC LIMIT 1",
                        (account_id,),
                    ).fetchone()
                else:
                    row = self._conn.execute(
                        "SELECT * FROM bindings ORDER BY is_default DESC, created_at ASC LIMIT 1"
                    ).fetchone()
                return self._row_to_bound_user(row) if row else None

            clean = target.strip()
            row = self._conn.execute(
                "SELECT * FROM bindings WHERE alias = ?",
                (clean,),
            ).fetchone()
            if row:
                return self._row_to_bound_user(row)

            if account_id:
                row = self._conn.execute(
                    "SELECT * FROM bindings WHERE account_id = ? AND user_id = ?",
                    (account_id, clean),
                ).fetchone()
            else:
                row = self._conn.execute(
                    "SELECT * FROM bindings WHERE user_id = ? LIMIT 1",
                    (clean,),
                ).fetchone()
            return self._row_to_bound_user(row) if row else None

    @staticmethod
    def _row_to_bound_user(row: sqlite3.Row) -> BoundUser:
        return BoundUser(
            alias=str(row["alias"]),
            account_id=str(row["account_id"]),
            user_id=str(row["user_id"]),
            is_default=bool(row["is_default"]),
            created_at=str(row["created_at"]),
            last_seen_at=str(row["last_seen_at"]) if row["last_seen_at"] else None,
        )

    # ---- Media Files ----

    def save_media_record(self, record: StoredMediaRecord) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO media_files(
                    media_id, seq, kind, filename, mime_type, size_bytes, rel_path, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    record.media_id,
                    record.seq,
                    record.kind,
                    record.filename,
                    record.mime_type,
                    record.size_bytes,
                    record.rel_path,
                    record.created_at,
                ),
            )
            self._conn.commit()

    def attach_media_to_seq(self, media_ids: list[str], seq: int) -> None:
        if not media_ids:
            return
        with self._lock:
            placeholders = ",".join("?" for _ in media_ids)
            self._conn.execute(
                f"UPDATE media_files SET seq = ? WHERE media_id IN ({placeholders})",
                [seq, *media_ids],
            )
            self._conn.commit()

    def get_media_record(self, media_id: str) -> StoredMediaRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM media_files WHERE media_id = ?",
                (media_id,),
            ).fetchone()
            if not row:
                return None
            return StoredMediaRecord(
                media_id=str(row["media_id"]),
                seq=int(row["seq"]) if row["seq"] is not None else None,
                kind=row["kind"],
                filename=str(row["filename"]),
                mime_type=str(row["mime_type"]),
                size_bytes=int(row["size_bytes"]),
                rel_path=str(row["rel_path"]),
                created_at=str(row["created_at"]),
            )

    # ---- Inbound Event Queue ----

    def append_inbound_event(
        self,
        *,
        event_type: EventType,
        bot_account_id: str,
        sender_user_id: str,
        sender_alias: str | None,
        sender_is_bound: bool,
        timestamp_ms: int | None = None,
        wechat_message_id: str | None = None,
        message: InboundMessageBody | None = None,
        detail: str | None = None,
        public_base_url: str = "",
        session_id: str | None = None,
    ) -> tuple[InboundEvent, bool]:
        """Insert event idempotently. Returns (event, created_new)."""
        now_dt = datetime.now(self.timezone)
        received_at = now_dt.isoformat(timespec="seconds")
        effective_ts = timestamp_ms if timestamp_ms is not None else int(now_dt.timestamp() * 1000)
        conversation_key = f"wechat:{bot_account_id}:{sender_user_id}"
        sid = normalize_session_id(session_id)
        message_json = message.model_dump_json() if message is not None else None

        with self._lock:
            if wechat_message_id:
                existing = self._conn.execute(
                    "SELECT * FROM inbound_events WHERE bot_account_id = ? AND wechat_message_id = ?",
                    (bot_account_id, wechat_message_id),
                ).fetchone()
                if existing:
                    return self._row_to_inbound_event(existing, public_base_url=public_base_url), False

            cur = self._conn.execute(
                """
                INSERT INTO inbound_events(
                    event_type, status, bot_account_id, sender_user_id, sender_alias,
                    sender_is_bound, conversation_key, wechat_message_id, timestamp_ms,
                    received_at, message_json, detail, session_id
                ) VALUES (?, 'pending', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event_type,
                    bot_account_id,
                    sender_user_id,
                    sender_alias,
                    1 if sender_is_bound else 0,
                    conversation_key,
                    wechat_message_id,
                    effective_ts,
                    received_at,
                    message_json,
                    detail,
                    sid,
                ),
            )
            seq = int(cur.lastrowid)
            if message is not None and message.attachments:
                self.attach_media_to_seq([a.media_id for a in message.attachments], seq)
            self._conn.commit()
            row = self._conn.execute(
                "SELECT * FROM inbound_events WHERE seq = ?",
                (seq,),
            ).fetchone()
            return self._row_to_inbound_event(row, public_base_url=public_base_url), True

    def query_inbox(
        self,
        *,
        after_seq: int = 0,
        unread_only: bool = False,
        limit: int = 50,
        public_base_url: str = "",
        session_id: str | None = None,
    ) -> list[InboundEvent]:
        """Query one session mailbox (None -> 'anonymous'); ALL_SESSIONS reads across all mailboxes."""
        capped_limit = max(1, min(limit, 500))
        sql = "SELECT * FROM inbound_events WHERE seq > ?"
        params: list[object] = [after_seq]
        if session_id != ALL_SESSIONS:
            sql += " AND session_id = ?"
            params.append(normalize_session_id(session_id))
        if unread_only:
            sql += " AND status = 'pending'"
        sql += " ORDER BY seq ASC LIMIT ?"
        params.append(capped_limit)
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
            return [self._row_to_inbound_event(r, public_base_url=public_base_url) for r in rows]

    def ack_events(
        self,
        *,
        seqs: list[int] | None = None,
        up_to_seq: int | None = None,
        session_id: str | None = None,
    ) -> int:
        """Ack events inside one session mailbox (None -> 'anonymous'); ALL_SESSIONS acks across all mailboxes."""
        if not seqs and up_to_seq is None:
            raise ValueError("必须提供 seqs 或 up_to_seq")
        now = self._now_iso()
        acked = 0
        scope_sql = ""
        scope_params: list[object] = []
        if session_id != ALL_SESSIONS:
            scope_sql = " AND session_id = ?"
            scope_params = [normalize_session_id(session_id)]
        with self._lock:
            if up_to_seq is not None:
                cur = self._conn.execute(
                    "UPDATE inbound_events SET status = 'acked', acked_at = ? "
                    "WHERE seq <= ? AND status = 'pending'" + scope_sql,
                    [now, up_to_seq, *scope_params],
                )
                acked += cur.rowcount
            if seqs:
                placeholders = ",".join("?" for _ in seqs)
                cur = self._conn.execute(
                    "UPDATE inbound_events SET status = 'acked', acked_at = ? "
                    f"WHERE seq IN ({placeholders}) AND status = 'pending'" + scope_sql,
                    [now, *seqs, *scope_params],
                )
                acked += cur.rowcount
            self._conn.commit()
        return acked

    def increment_webhook_attempt(self, seq: int) -> int:
        with self._lock:
            self._conn.execute(
                "UPDATE inbound_events SET webhook_attempts = webhook_attempts + 1 WHERE seq = ?",
                (seq,),
            )
            self._conn.commit()
            row = self._conn.execute(
                "SELECT webhook_attempts FROM inbound_events WHERE seq = ?",
                (seq,),
            ).fetchone()
            return int(row["webhook_attempts"]) if row else 0

    def count_pending(self, session_id: str | None = ALL_SESSIONS) -> int:
        """Pending count; defaults to all sessions (status page). Pass a session_id for one mailbox."""
        with self._lock:
            if session_id == ALL_SESSIONS:
                row = self._conn.execute(
                    "SELECT COUNT(*) AS cnt FROM inbound_events WHERE status = 'pending'"
                ).fetchone()
            else:
                row = self._conn.execute(
                    "SELECT COUNT(*) AS cnt FROM inbound_events WHERE status = 'pending' AND session_id = ?",
                    (normalize_session_id(session_id),),
                ).fetchone()
            return int(row["cnt"])

    def latest_seq(self) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COALESCE(MAX(seq), 0) AS max_seq FROM inbound_events"
            ).fetchone()
            return int(row["max_seq"])

    # ---- Quote Message Index ----

    @staticmethod
    def _clean_ref_keys(values: Sequence[str]) -> list[str]:
        seen: dict[str, None] = {}
        for raw in values:
            key = str(raw).strip()
            if key and key != "0":
                seen[key] = None
        return list(seen.keys())

    def save_quote_cache(
        self,
        *,
        bot_account_id: str,
        user_id: str,
        direction: str,
        session_id: str | None,
        kind: str,
        text: str | None = None,
        title: str | None = None,
        msg_ids: Sequence[str] = (),
        client_ids: Sequence[str] = (),
        timestamp_ms: int | None = None,
    ) -> int | None:
        clean_msg_ids = self._clean_ref_keys(msg_ids)
        clean_client_ids = self._clean_ref_keys(client_ids)
        sid = normalize_session_id(session_id)
        stored_text = text[:4000] if text else None
        stored_title = title[:500] if title else None

        if (
            not clean_msg_ids
            and not clean_client_ids
            and not stored_text
            and not stored_title
            and sid == ANONYMOUS_SESSION_ID
        ):
            return None

        now_dt = datetime.now(self.timezone)
        now = now_dt.isoformat(timespec="seconds")
        resolved_ms = timestamp_ms
        if resolved_ms is None:
            for cid in clean_client_ids:
                cid_ms = extract_client_id_ts_ms(cid)
                if cid_ms is not None:
                    resolved_ms = cid_ms
                    break
        if resolved_ms is None:
            resolved_ms = int(now_dt.timestamp() * 1000)

        with self._lock:
            cur = self._conn.execute(
                """
                INSERT INTO quote_messages(
                    bot_account_id, user_id, direction, session_id, kind, text, title, created_at, created_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    bot_account_id,
                    user_id,
                    direction,
                    sid,
                    kind,
                    stored_text,
                    stored_title,
                    now,
                    resolved_ms,
                ),
            )
            row_id = int(cur.lastrowid)
            for mid in clean_msg_ids:
                self._conn.execute(
                    """
                    INSERT OR REPLACE INTO quote_message_refs(bot_account_id, ref_type, ref_key, quote_row_id)
                    VALUES (?, 'msg_id', ?, ?)
                    """,
                    (bot_account_id, mid, row_id),
                )
            for cid in clean_client_ids:
                self._conn.execute(
                    """
                    INSERT OR REPLACE INTO quote_message_refs(bot_account_id, ref_type, ref_key, quote_row_id)
                    VALUES (?, 'client_id', ?, ?)
                    """,
                    (bot_account_id, cid, row_id),
                )
            if row_id % 100 == 0:
                self._conn.execute(
                    """
                    DELETE FROM quote_messages
                    WHERE bot_account_id = ?
                      AND id NOT IN (
                          SELECT id FROM quote_messages
                          WHERE bot_account_id = ?
                          ORDER BY id DESC
                          LIMIT ?
                      )
                    """,
                    (bot_account_id, bot_account_id, QUOTE_CACHE_MAX_PER_ACCOUNT),
                )
            self._conn.commit()
            return row_id

    def attach_quote_cache_ids_by_client_id(
        self,
        *,
        bot_account_id: str,
        client_id: str,
        msg_ids: Sequence[str],
    ) -> bool:
        clean_cid = client_id.strip()
        clean_msg_ids = self._clean_ref_keys(msg_ids)
        if not clean_cid or not clean_msg_ids:
            return False

        with self._lock:
            row = self._conn.execute(
                """
                SELECT quote_row_id FROM quote_message_refs
                WHERE bot_account_id = ? AND ref_type = 'client_id' AND ref_key = ?
                """,
                (bot_account_id, clean_cid),
            ).fetchone()
            if not row:
                return False
            row_id = int(row["quote_row_id"])
            for mid in clean_msg_ids:
                self._conn.execute(
                    """
                    INSERT OR REPLACE INTO quote_message_refs(bot_account_id, ref_type, ref_key, quote_row_id)
                    VALUES (?, 'msg_id', ?, ?)
                    """,
                    (bot_account_id, mid, row_id),
                )
            self._conn.commit()
            return True

    def lookup_quote_cache(
        self,
        *,
        bot_account_id: str,
        msg_ids: Sequence[str],
        user_id: str | None = None,
    ) -> CachedQuoteMessage | None:
        clean_msg_ids = self._clean_ref_keys(msg_ids)
        if not clean_msg_ids:
            return None

        with self._lock:
            # Tier 1: Exact msg_id match in quote_message_refs
            for mid in clean_msg_ids:
                user_clause = "AND q.user_id = ?" if user_id else ""
                params: list[object] = [bot_account_id, mid]
                if user_id:
                    params.append(user_id)
                row = self._conn.execute(
                    f"""
                    SELECT q.*
                    FROM quote_message_refs r
                    JOIN quote_messages q ON q.id = r.quote_row_id
                    WHERE r.bot_account_id = ? AND r.ref_type = 'msg_id' AND r.ref_key = ?
                      {user_clause}
                    """,
                    params,
                ).fetchone()
                if row:
                    return self._row_to_cached_quote(row)

            # Tier 2: Exact wechat_message_id match in inbound_events
            for mid in clean_msg_ids:
                user_clause = "AND sender_user_id = ?" if user_id else ""
                params = [bot_account_id, mid]
                if user_id:
                    params.append(user_id)
                row = self._conn.execute(
                    f"""
                    SELECT * FROM inbound_events
                    WHERE bot_account_id = ? AND wechat_message_id = ? {user_clause}
                    LIMIT 1
                    """,
                    params,
                ).fetchone()
                if row and row["message_json"]:
                    body = InboundMessageBody.model_validate_json(str(row["message_json"]))
                    return CachedQuoteMessage(
                        bot_account_id=str(row["bot_account_id"]),
                        user_id=str(row["sender_user_id"]),
                        direction="inbound",
                        session_id=str(row["session_id"]),
                        kind=body.kind,
                        text=body.raw_text or body.voice_transcription or body.text or None,
                        title=body.attachments[0].filename if body.attachments else None,
                        created_at=str(row["received_at"]),
                    )

            # Tier 3: WeChat 64-bit Snowflake timestamp correlation (svr_id >> 22) for unlinked outbound sends
            for mid in clean_msg_ids:
                svr_ts_ms = extract_wechat_msg_ts_ms(mid)
                if svr_ts_ms is None:
                    continue
                min_ts = svr_ts_ms - _SNOWFLAKE_MATCH_EARLY_MS
                max_ts = svr_ts_ms + _SNOWFLAKE_MATCH_LATE_MS
                user_clause = "AND q.user_id = ?" if user_id else ""
                q_params: list[object] = [bot_account_id, min_ts, max_ts]
                if user_id:
                    q_params.append(user_id)
                q_params.append(svr_ts_ms)
                q_row = self._conn.execute(
                    f"""
                    SELECT q.*
                    FROM quote_messages q
                    WHERE q.bot_account_id = ?
                      AND q.created_at_ms BETWEEN ? AND ?
                      {user_clause}
                      AND NOT EXISTS (
                          SELECT 1 FROM quote_message_refs r
                          WHERE r.bot_account_id = q.bot_account_id
                            AND r.quote_row_id = q.id
                            AND r.ref_type = 'msg_id'
                      )
                    ORDER BY ABS(q.created_at_ms - ?) ASC, q.id DESC
                    LIMIT 1
                    """,
                    q_params,
                ).fetchone()
                if q_row:
                    self._conn.execute(
                        """
                        INSERT OR IGNORE INTO quote_message_refs(bot_account_id, ref_type, ref_key, quote_row_id)
                        VALUES (?, 'msg_id', ?, ?)
                        """,
                        (bot_account_id, mid, int(q_row["id"])),
                    )
                    self._conn.commit()
                    return self._row_to_cached_quote(q_row)

        return None

    @staticmethod
    def _row_to_cached_quote(row: sqlite3.Row) -> CachedQuoteMessage:
        return CachedQuoteMessage(
            bot_account_id=str(row["bot_account_id"]),
            user_id=str(row["user_id"]),
            direction=str(row["direction"]),
            session_id=str(row["session_id"]),
            kind=str(row["kind"]),
            text=str(row["text"]) if row["text"] else None,
            title=str(row["title"]) if row["title"] else None,
            created_at=str(row["created_at"]),
        )

    @staticmethod
    def _row_to_inbound_event(row: sqlite3.Row, *, public_base_url: str = "") -> InboundEvent:
        base = public_base_url.rstrip("/")
        msg_body: InboundMessageBody | None = None
        if row["message_json"]:
            raw_dict = json.loads(str(row["message_json"]))
            msg_body = InboundMessageBody.model_validate(raw_dict)
            if base and msg_body.attachments:
                for att in msg_body.attachments:
                    att.download_url = f"{base}/v1/media/{att.media_id}"

        return InboundEvent(
            seq=int(row["seq"]),
            event_type=row["event_type"],
            status=row["status"],
            received_at=str(row["received_at"]),
            timestamp_ms=int(row["timestamp_ms"]),
            bot_account_id=str(row["bot_account_id"]),
            conversation_key=str(row["conversation_key"]),
            session_id=str(row["session_id"]),
            sender=SenderInfo(
                user_id=str(row["sender_user_id"]),
                alias=str(row["sender_alias"]) if row["sender_alias"] else None,
                is_bound=bool(row["sender_is_bound"]),
            ),
            message=msg_body,
            detail=str(row["detail"]) if row["detail"] else None,
        )
