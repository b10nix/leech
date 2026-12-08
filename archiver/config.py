from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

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


def _parse_optional_chat_ref(name: str) -> Optional[int | str]:
    raw = (os.getenv(name) or "").strip()
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError:
        return raw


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
        LOG.warning(
            "%s=%s out of safe range [%s, %s]; clamping to %s",
            name,
            value,
            minimum,
            maximum,
            clamped,
        )
        return clamped
    return value


def _clamp_float(name: str, default: float, minimum: float, maximum: float) -> float:
    raw = os.getenv(name)
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError as exc:
        raise RuntimeError(f"{name} must be a number, got {raw!r}") from exc
    return max(minimum, min(value, maximum))


@dataclass(frozen=True)
class Settings:
    api_id: int
    api_hash: str
    bot_token: str
    bot_session_file: Path
    db_path: Path
    owner_ids: frozenset[int]
    log_channel_id: Optional[int | str]
    allowed_chat_ids: frozenset[str]
    allow_any_chat: bool
    web_enabled: bool
    web_host: str
    web_port: int
    web_public_url: Optional[str]
    web_session_ttl_minutes: int
    concurrent_io: int
    buffer_maxsize: int
    transfer_workers: int
    min_parallel_size_bytes: int
    enable_ram_relay: bool
    max_batch_size: int
    batch_delay_seconds: float
    tmp_download_dir: Path
    log_level: str

    @classmethod
    def from_env(cls) -> Settings:
        load_dotenv(override=True)

        missing = [k for k in ("API_ID", "API_HASH", "BOT_TOKEN") if not os.getenv(k)]
        if missing:
            raise RuntimeError(f"Missing required environment variable(s): {', '.join(missing)}")

        try:
            api_id = int(os.environ["API_ID"])
        except ValueError as exc:
            raise RuntimeError("API_ID must be an integer") from exc

        bot_session_file = Path(os.getenv("BOT_SESSION_FILE", "sessions/bot"))
        db_path = Path(os.getenv("DB_PATH", "data/archiver.db"))
        tmp_download_dir = Path(os.getenv("TMP_DOWNLOAD_DIR", "tmp_media"))

        bot_session_file.parent.mkdir(parents=True, exist_ok=True)
        db_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_download_dir.mkdir(parents=True, exist_ok=True)

        min_parallel_mb = _clamp_int("MIN_PARALLEL_SIZE_MB", default=5, minimum=1, maximum=100)
        public_url = (os.getenv("WEB_PUBLIC_URL") or "").strip().rstrip("/") or None

        return cls(
            api_id=api_id,
            api_hash=os.environ["API_HASH"].strip(),
            bot_token=os.environ["BOT_TOKEN"].strip(),
            bot_session_file=bot_session_file,
            db_path=db_path,
            owner_ids=_parse_int_csv("OWNER_IDS"),
            log_channel_id=_parse_optional_chat_ref("LOG_CHANNEL_ID"),
            allowed_chat_ids=frozenset(item.lower() for item in _parse_csv("ALLOWED_CHAT_IDS")),
            allow_any_chat=_parse_bool("ALLOW_ANY_CHAT", default=False),
            web_enabled=_parse_bool("WEB_ENABLED", default=True),
            web_host=(os.getenv("WEB_HOST") or "0.0.0.0").strip(),
            web_port=_clamp_int("WEB_PORT", default=8888, minimum=1024, maximum=65535),
            web_public_url=public_url,
            web_session_ttl_minutes=_clamp_int("WEB_SESSION_TTL_MINUTES", default=30, minimum=5, maximum=720),
            concurrent_io=_clamp_int("CONCURRENT_IO", default=2, minimum=1, maximum=6),
            buffer_maxsize=_clamp_int("BUFFER_MAXSIZE", default=10, minimum=2, maximum=32),
            transfer_workers=_clamp_int("TRANSFER_WORKERS", default=10, minimum=1, maximum=16),
            min_parallel_size_bytes=min_parallel_mb * 1024 * 1024,
            enable_ram_relay=_parse_bool("ENABLE_RAM_RELAY", default=True),
            max_batch_size=_clamp_int("MAX_BATCH_SIZE", default=100, minimum=1, maximum=500),
            batch_delay_seconds=_clamp_float("BATCH_DELAY_SECONDS", default=1.5, minimum=0.0, maximum=30.0),
            tmp_download_dir=tmp_download_dir,
            log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        )