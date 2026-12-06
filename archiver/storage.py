from __future__ import annotations

import sqlite3
import threading
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional


@dataclass(frozen=True)
class UserRecord:
    user_id: int
    is_authorized: bool
    has_session: bool
    phone_masked: Optional[str]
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


class UserStorage:
    """Thread-safe SQLite store for authorized users and encrypted-at-rest StringSessions."""

    def __init__(self, db_path: Path) -> None:
        self._db_path = db_path
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(str(db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock, self._conn:
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id INTEGER PRIMARY KEY,
                    is_authorized INTEGER NOT NULL DEFAULT 0,
                    session_string TEXT,
                    phone TEXT,
                    added_by INTEGER,
                    updated_at TEXT NOT NULL
                )
                """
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
                SET is_authorized = 0, session_string = NULL, phone = NULL, updated_at = ?
                WHERE user_id = ?
                """,
                (now, user_id),
            )
            return cur.rowcount > 0

    def get_session(self, user_id: int) -> Optional[str]:
        with self._lock:
            row = self._conn.execute(
                "SELECT session_string FROM users WHERE user_id = ?",
                (user_id,),
            ).fetchone()
            return row["session_string"] if row and row["session_string"] else None

    def set_session(self, user_id: int, session_string: str, phone: str) -> None:
        now = _utc_now()
        with self._lock, self._conn:
            self._conn.execute(
                """
                INSERT INTO users (user_id, is_authorized, session_string, phone, updated_at)
                VALUES (?, 1, ?, ?, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    session_string = excluded.session_string,
                    phone = excluded.phone,
                    updated_at = excluded.updated_at
                """,
                (user_id, session_string, _mask_phone(phone), now),
            )

    def clear_session(self, user_id: int) -> None:
        now = _utc_now()
        with self._lock, self._conn:
            self._conn.execute(
                "UPDATE users SET session_string = NULL, phone = NULL, updated_at = ? WHERE user_id = ?",
                (now, user_id),
            )

    def list_users(self) -> list[UserRecord]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT user_id, is_authorized, session_string, phone, added_by, updated_at
                FROM users
                WHERE is_authorized = 1 OR session_string IS NOT NULL
                ORDER BY user_id ASC
                """
            ).fetchall()
        return [
            UserRecord(
                user_id=row["user_id"],
                is_authorized=bool(row["is_authorized"]),
                has_session=bool(row["session_string"]),
                phone_masked=row["phone"],
                added_by=row["added_by"],
                updated_at=row["updated_at"],
            )
            for row in rows
        ]

    def close(self) -> None:
        with self._lock:
            self._conn.close()