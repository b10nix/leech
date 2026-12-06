from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

LOG = logging.getLogger(__name__)


def _parse_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "y", "on"}


def _parse_csv(name: str) -> set[str]:
    raw = os.getenv(name, "")
    return {item.strip() for item in raw.split(",") if item.strip()}


def _parse_int_csv(name: str) -> frozenset[int]:
    values: set[int] = set()
    for item in _parse_csv(name):
        try:
            values.add(int(item))
        except ValueError:
            LOG.warning("Ignoring non-integer entry in %s: %r", name, item)
    return frozenset(values)


def _clamp_int(name: str, default: int, minimum: int, maximum: int) -> int:
    raw = os.getenv(name)
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise RuntimeError(f"{name} must be an integer, got {raw!r}") from exc
    if value < minimum or value > maximum:
        clamped = max(minimum, min(value, maximum))
        LOG.warning("%s=%s out of safe range [%s, %s]; clamping to %s", name, value, minimum, maximum, clamped)
        return clamped
    return value


@dataclass(frozen=True)
class Settings:
    api_id: int
    api_hash: str
    bot_token: str
    user_session: str | None
    user_session_file: Path
    bot_session_file: Path
    owner_ids: frozenset[int]
    allowed_chat_ids: frozenset[str]
    allow_any_chat: bool
    concurrent_io: int
    transfer_workers: int
    min_parallel_size_bytes: int
    tmp_download_dir: Path
    log_level: str

    @classmethod
    def from_env(cls) -> Settings:
        load_dotenv()

        missing = [k for k in ("API_ID", "API_HASH", "BOT_TOKEN") if not os.getenv(k)]
        if missing:
            raise RuntimeError(f"Missing required environment variable(s): {', '.join(missing)}")

        try:
            api_id = int(os.environ["API_ID"])
        except ValueError as exc:
            raise RuntimeError("API_ID must be an integer") from exc

        user_session_file = Path(os.getenv("USER_SESSION_FILE", "sessions/user"))
        bot_session_file = Path(os.getenv("BOT_SESSION_FILE", "sessions/bot"))
        tmp_download_dir = Path(os.getenv("TMP_DOWNLOAD_DIR", "tmp_media"))

        # Ensure working directories exist
        user_session_file.parent.mkdir(parents=True, exist_ok=True)
        bot_session_file.parent.mkdir(parents=True, exist_ok=True)
        tmp_download_dir.mkdir(parents=True, exist_ok=True)

        min_parallel_mb = _clamp_int("MIN_PARALLEL_SIZE_MB", default=5, minimum=1, maximum=100)

        return cls(
            api_id=api_id,
            api_hash=os.environ["API_HASH"].strip(),
            bot_token=os.environ["BOT_TOKEN"].strip(),
            user_session=(os.getenv("USER_SESSION") or "").strip() or None,
            user_session_file=user_session_file,
            bot_session_file=bot_session_file,
            owner_ids=_parse_int_csv("OWNER_IDS"),
            allowed_chat_ids=frozenset(item.lower() for item in _parse_csv("ALLOWED_CHAT_IDS")),
            allow_any_chat=_parse_bool("ALLOW_ANY_CHAT", default=False),
            concurrent_io=_clamp_int("CONCURRENT_IO", default=4, minimum=1, maximum=8),
            transfer_workers=_clamp_int("TRANSFER_WORKERS", default=8, minimum=1, maximum=16),
            min_parallel_size_bytes=min_parallel_mb * 1024 * 1024,
            tmp_download_dir=tmp_download_dir,
            log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        )
