from __future__ import annotations

import json
import sqlite3
import threading
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional


@dataclass(frozen=True)
class UserSettings:
    thumb_mode: str = "old"        # "old" | "off"
    album_mode: bool = True
    topic_filter: bool = True
    instant_cache: bool = True
    auto_unreact: bool = True
    custom_caption: Optional[str] = None
    replace_words: dict[str, str] = field(default_factory=dict)
    delete_words: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class UserRecord:
    user_id: int
    is_authorized: bool
    has_session: bool         # True only when session_status == 'active'
    has_stored_session: bool  # True when session_string exists (active OR inactive)
    session_status: str       # 'active' | 'inactive' | 'none'
    phone_masked: Optional[str]
    account_name: Optional[str]
    username: Optional[str]
    target_chat_id: Optional[int | str]
    download_count: int
    added_by: Optional[int]
    updated_at: str


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _mask_phone(phone: Optional[str]) -> Optional[str]:
    if not phone:
        return None
    cleaned = phone.strip()
    if len(cleaned) <= 5:
        return "***"
    return f"{cleaned[:4]}***{cleaned[-2:]}"


def _parse_chat_ref(raw: Optional[str]) -> Optional[int | str]:
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError:
        return raw


def _parse_json_dict(raw: Optional[str]) -> dict[str, str]:
    if not raw:
        return {}
    try:
        data = json.loads(raw)
        if isinstance(data, dict):
            return {str(k): str(v) for k, v in data.items()}
    except Exception:
        pass
    return {}


def _parse_json_list(raw: Optional[str]) -> list[str]:
    if not raw:
        return []
    try:
        data = json.loads(raw)
        if isinstance(data, list):
            return [str(item) for item in data if str(item)]
    except Exception:
        pass
    return []


def _row_to_record(row: sqlite3.Row) -> UserRecord:
    has_str = bool(row["session_string"])
    status = (row["session_status"] or "none").strip().lower()
    if not has_str:
        status = "none"
    elif status not in {"active", "inactive"}:
        status = "active"
    return UserRecord(
        user_id=row["user_id"],
        is_authorized=bool(row["is_authorized"]),
        has_session=(has_str and status == "active"),
        has_stored_session=has_str,
        session_status=status,
        phone_masked=row["phone"],
        account_name=row["account_name"],
        username=row["username"],
        target_chat_id=_parse_chat_ref(row["target_chat_id"]),
        download_count=int(row["download_count"] or 0),
        added_by=row["added_by"],
        updated_at=row["updated_at"],
    )


class UserStorage:
    """Thread-safe SQLite store for users, sessions, per-user settings, and stats."""

    def __init__(self, db_path: Path) -> None:
        self._db_path = db_path
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(str(db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock, self._conn:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id INTEGER PRIMARY KEY,
                    is_authorized INTEGER NOT NULL DEFAULT 0,
                    session_string TEXT,
                    session_status TEXT NOT NULL DEFAULT 'none',
                    phone TEXT,
                    account_name TEXT,
                    username TEXT,
                    target_chat_id TEXT,
                    download_count INTEGER NOT NULL DEFAULT 0,
                    added_by INTEGER,
                    updated_at TEXT NOT NULL,
                    thumb_mode TEXT NOT NULL DEFAULT 'old',
                    album_mode INTEGER NOT NULL DEFAULT 1,
                    topic_filter INTEGER NOT NULL DEFAULT 1,
                    instant_cache INTEGER NOT NULL DEFAULT 1,
                    auto_unreact INTEGER NOT NULL DEFAULT 1,
                    custom_caption TEXT,
                    replace_words TEXT NOT NULL DEFAULT '{}',
                    delete_words TEXT NOT NULL DEFAULT '[]'
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS bot_settings (
                    key TEXT PRIMARY KEY,
                    value TEXT
                )
                """
            )
            existing_cols = {
                row["name"]
                for row in self._conn.execute("PRAGMA table_info(users)").fetchall()
            }
            migrations = {
                "account_name": "ALTER TABLE users ADD COLUMN account_name TEXT",
                "username": "ALTER TABLE users ADD COLUMN username TEXT",
                "target_chat_id": "ALTER TABLE users ADD COLUMN target_chat_id TEXT",
                "download_count": "ALTER TABLE users ADD COLUMN download_count INTEGER NOT NULL DEFAULT 0",
                "session_status": "ALTER TABLE users ADD COLUMN session_status TEXT NOT NULL DEFAULT 'none'",
                "thumb_mode": "ALTER TABLE users ADD COLUMN thumb_mode TEXT NOT NULL DEFAULT 'old'",
                "album_mode": "ALTER TABLE users ADD COLUMN album_mode INTEGER NOT NULL DEFAULT 1",
                "topic_filter": "ALTER TABLE users ADD COLUMN topic_filter INTEGER NOT NULL DEFAULT 1",
                "instant_cache": "ALTER TABLE users ADD COLUMN instant_cache INTEGER NOT NULL DEFAULT 1",
                "auto_unreact": "ALTER TABLE users ADD COLUMN auto_unreact INTEGER NOT NULL DEFAULT 1",
                "custom_caption": "ALTER TABLE users ADD COLUMN custom_caption TEXT",
                "replace_words": "ALTER TABLE users ADD COLUMN replace_words TEXT NOT NULL DEFAULT '{}'",
                "delete_words": "ALTER TABLE users ADD COLUMN delete_words TEXT NOT NULL DEFAULT '[]'",
            }
            added_status_col = False
            for col, sql in migrations.items():
                if col not in existing_cols:
                    self._conn.execute(sql)
                    if col == "session_status":
                        added_status_col = True

            if added_status_col:
                self._conn.execute(
                    """
                    UPDATE users
                    SET session_status = 'active'
                    WHERE session_string IS NOT NULL AND session_string != ''
                    """
                )

    def ensure_owners(self, owner_ids: frozenset[int]) -> None:
        if not owner_ids:
            return
        now = _utc_now()
        with self._lock, self._conn:
            for owner_id in owner_ids:
                self._conn.execute(
                    """
                    INSERT INTO users (user_id, is_authorized, added_by, updated_at)
                    VALUES (?, 1, ?, ?)
                    ON CONFLICT(user_id) DO UPDATE SET is_authorized = 1
                    """,
                    (owner_id, owner_id, now),
                )

    def _ensure_row_locked(self, user_id: int) -> None:
        self._conn.execute(
            """
            INSERT OR IGNORE INTO users (user_id, is_authorized, updated_at)
            VALUES (?, 1, ?)
            """,
            (user_id, _utc_now()),
        )

    def is_authorized(self, user_id: int, owner_ids: frozenset[int]) -> bool:
        if user_id in owner_ids:
            return True
        with self._lock:
            row = self._conn.execute(
                "SELECT is_authorized FROM users WHERE user_id = ?",
                (user_id,),
            ).fetchone()
            return bool(row and row["is_authorized"])

    def authorize_user(self, user_id: int, added_by: int) -> None:
        now = _utc_now()
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO users (user_id, is_authorized, added_by, updated_at)
                VALUES (?, 1, ?, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    is_authorized = 1,
                    added_by = excluded.added_by,
                    updated_at = excluded.updated_at
                """,
                (user_id, added_by, now),
            )

    def revoke_user(self, user_id: int) -> bool:
        now = _utc_now()
        with self._lock, self._conn:
            cur = self._conn.execute(
                """
                UPDATE users
                SET is_authorized = 0,
                    session_status = CASE
                        WHEN session_string IS NOT NULL AND session_string != '' THEN 'inactive'
                        ELSE 'none'
                    END,
                    updated_at = ?
                WHERE user_id = ?
                """,
                (now, user_id),
            )
            return cur.rowcount > 0

    def get_session(self, user_id: int, *, include_inactive: bool = False) -> Optional[str]:
        with self._lock:
            row = self._conn.execute(
                "SELECT session_string, session_status FROM users WHERE user_id = ?",
                (user_id,),
            ).fetchone()
            if not row or not row["session_string"]:
                return None
            status = (row["session_status"] or "none").strip().lower()
            if include_inactive:
                return row["session_string"]
            return row["session_string"] if status == "active" else None

    def set_session(
        self,
        user_id: int,
        session_string: str,
        phone: str,
        account_name: str = "",
        username: Optional[str] = None,
    ) -> None:
        now = _utc_now()
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO users (
                    user_id, is_authorized, session_string, session_status,
                    phone, account_name, username, updated_at
                )
                VALUES (?, 1, ?, 'active', ?, ?, ?, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    session_string = excluded.session_string,
                    session_status = 'active',
                    phone = excluded.phone,
                    account_name = excluded.account_name,
                    username = excluded.username,
                    updated_at = excluded.updated_at
                """,
                (user_id, session_string, _mask_phone(phone), account_name or None, username, now),
            )

    def update_profile(
        self,
        user_id: int,
        account_name: Optional[str],
        username: Optional[str],
    ) -> None:
        if not account_name and not username:
            return
        now = _utc_now()
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO users (user_id, is_authorized, account_name, username, updated_at)
                VALUES (?, 1, ?, ?, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    account_name = COALESCE(excluded.account_name, users.account_name),
                    username = COALESCE(excluded.username, users.username),
                    updated_at = excluded.updated_at
                """,
                (user_id, account_name, username, now),
            )

    def soft_clear_session(self, user_id: int) -> bool:
        now = _utc_now()
        with self._lock, self._conn:
            cur = self._conn.execute(
                """
                UPDATE users
                SET session_status = 'inactive', updated_at = ?
                WHERE user_id = ? AND session_string IS NOT NULL AND session_string != ''
                  AND session_status = 'active'
                """,
                (now, user_id),
            )
            return cur.rowcount > 0

    def hard_clear_session(self, user_id: int) -> None:
        now = _utc_now()
        with self._lock, self._conn:
            self._conn.execute(
                """
                UPDATE users
                SET session_string = NULL, session_status = 'none', phone = NULL, updated_at = ?
                WHERE user_id = ?
                """,
                (now, user_id),
            )

    def set_target_chat(self, user_id: int, chat_ref: Optional[int | str]) -> None:
        now = _utc_now()
        raw_val = str(chat_ref) if chat_ref is not None else None
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO users (user_id, is_authorized, target_chat_id, updated_at)
                VALUES (?, 1, ?, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    target_chat_id = excluded.target_chat_id,
                    updated_at = excluded.updated_at
                """,
                (user_id, raw_val, now),
            )

    def get_target_chat(self, user_id: int) -> Optional[int | str]:
        with self._lock:
            row = self._conn.execute(
                "SELECT target_chat_id FROM users WHERE user_id = ?",
                (user_id,),
            ).fetchone()
            return _parse_chat_ref(row["target_chat_id"]) if row else None

    # ---------------- Per-User Settings ----------------
    def get_user_settings(self, user_id: int) -> UserSettings:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT thumb_mode, album_mode, topic_filter, instant_cache,
                       auto_unreact, custom_caption, replace_words, delete_words
                FROM users
                WHERE user_id = ?
                """,
                (user_id,),
            ).fetchone()
        if not row:
            return UserSettings()
        thumb_mode = (row["thumb_mode"] or "old").strip().lower()
        if thumb_mode not in {"old", "off"}:
            thumb_mode = "old"
        return UserSettings(
            thumb_mode=thumb_mode,
            album_mode=bool(row["album_mode"]),
            topic_filter=bool(row["topic_filter"]),
            instant_cache=bool(row["instant_cache"]),
            auto_unreact=bool(row["auto_unreact"]),
            custom_caption=row["custom_caption"] if row["custom_caption"] else None,
            replace_words=_parse_json_dict(row["replace_words"]),
            delete_words=_parse_json_list(row["delete_words"]),
        )

    def toggle_thumb_mode(self, user_id: int) -> str:
        cur = self.get_user_settings(user_id).thumb_mode
        nxt = "off" if cur == "old" else "old"
        with self._lock, self._conn:
            self._ensure_row_locked(user_id)
            self._conn.execute(
                "UPDATE users SET thumb_mode = ?, updated_at = ? WHERE user_id = ?",
                (nxt, _utc_now(), user_id),
            )
        return nxt

    def toggle_bool_setting(self, user_id: int, column: str) -> bool:
        if column not in {"album_mode", "topic_filter", "instant_cache", "auto_unreact"}:
            raise ValueError(f"Unsupported setting column: {column}")
        with self._lock, self._conn:
            self._ensure_row_locked(user_id)
            row = self._conn.execute(
                f"SELECT {column} FROM users WHERE user_id = ?",
                (user_id,),
            ).fetchone()
            new_val = 0 if (row and row[column]) else 1
            self._conn.execute(
                f"UPDATE users SET {column} = ?, updated_at = ? WHERE user_id = ?",
                (new_val, _utc_now(), user_id),
            )
            return bool(new_val)

    def set_custom_caption(self, user_id: int, caption: Optional[str]) -> None:
        cleaned = caption.strip() if caption and caption.strip() else None
        with self._lock, self._conn:
            self._ensure_row_locked(user_id)
            self._conn.execute(
                "UPDATE users SET custom_caption = ?, updated_at = ? WHERE user_id = ?",
                (cleaned, _utc_now(), user_id),
            )

    def add_replace_word(self, user_id: int, old_word: str, new_word: str) -> dict[str, str]:
        current = self.get_user_settings(user_id).replace_words
        current[old_word] = new_word
        with self._lock, self._conn:
            self._ensure_row_locked(user_id)
            self._conn.execute(
                "UPDATE users SET replace_words = ?, updated_at = ? WHERE user_id = ?",
                (json.dumps(current, ensure_ascii=False), _utc_now(), user_id),
            )
        return current

    def remove_replace_word(self, user_id: int, target: Optional[str] = None) -> tuple[bool, dict[str, str]]:
        current = self.get_user_settings(user_id).replace_words
        if target is None or target.strip().lower() == "all":
            removed = bool(current)
            current = {}
        else:
            removed = current.pop(target, None) is not None
        with self._lock, self._conn:
            self._ensure_row_locked(user_id)
            self._conn.execute(
                "UPDATE users SET replace_words = ?, updated_at = ? WHERE user_id = ?",
                (json.dumps(current, ensure_ascii=False), _utc_now(), user_id),
            )
        return removed, current

    def add_delete_word(self, user_id: int, word: str) -> list[str]:
        current = self.get_user_settings(user_id).delete_words
        if word not in current:
            current.append(word)
        with self._lock, self._conn:
            self._ensure_row_locked(user_id)
            self._conn.execute(
                "UPDATE users SET delete_words = ?, updated_at = ? WHERE user_id = ?",
                (json.dumps(current, ensure_ascii=False), _utc_now(), user_id),
            )
        return current

    def remove_delete_word(self, user_id: int, target: Optional[str] = None) -> tuple[bool, list[str]]:
        current = self.get_user_settings(user_id).delete_words
        if target is None or target.strip().lower() == "all":
            removed = bool(current)
            current = []
        else:
            if target in current:
                current.remove(target)
                removed = True
            else:
                removed = False
        with self._lock, self._conn:
            self._ensure_row_locked(user_id)
            self._conn.execute(
                "UPDATE users SET delete_words = ?, updated_at = ? WHERE user_id = ?",
                (json.dumps(current, ensure_ascii=False), _utc_now(), user_id),
            )
        return removed, current

    # ---------------- Stats & Records ----------------
    def increment_downloads(self, user_id: int, count: int) -> None:
        if count <= 0:
            return
        now = _utc_now()
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO users (user_id, is_authorized, download_count, updated_at)
                VALUES (?, 1, ?, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    download_count = users.download_count + excluded.download_count,
                    updated_at = excluded.updated_at
                """,
                (user_id, count, now),
            )

    def get_user(self, user_id: int) -> Optional[UserRecord]:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT user_id, is_authorized, session_string, session_status, phone,
                       account_name, username, target_chat_id, download_count,
                       added_by, updated_at
                FROM users
                WHERE user_id = ?
                """,
                (user_id,),
            ).fetchone()
        return _row_to_record(row) if row else None

    def list_users(self) -> list[UserRecord]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT user_id, is_authorized, session_string, session_status, phone,
                       account_name, username, target_chat_id, download_count,
                       added_by, updated_at
                FROM users
                WHERE is_authorized = 1
                   OR (session_string IS NOT NULL AND session_string != '')
                   OR download_count > 0
                ORDER BY
                    CASE session_status WHEN 'active' THEN 0 WHEN 'inactive' THEN 1 ELSE 2 END,
                    download_count DESC,
                    user_id ASC
                """
            ).fetchall()
        return [_row_to_record(row) for row in rows]

    def set_log_channel_override(self, chat_ref: Optional[int | str]) -> None:
        val = str(chat_ref) if chat_ref is not None else ""
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO bot_settings (key, value)
                VALUES ('log_channel_id', ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value
                """,
                (val,),
            )

    def get_effective_log_channel(self, default_channel: Optional[int | str]) -> Optional[int | str]:
        with self._lock:
            row = self._conn.execute(
                "SELECT value FROM bot_settings WHERE key = 'log_channel_id'"
            ).fetchone()
        if row is None:
            return default_channel
        raw = (row["value"] or "").strip()
        if not raw or raw.lower() in {"off", "none", "disabled", "-"}:
            return None
        return _parse_chat_ref(raw)

    def close(self) -> None:
        with self._lock:
            self._conn.close()