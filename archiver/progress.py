from __future__ import annotations

import asyncio
import logging
import time

from telethon.errors import FloodWaitError, MessageNotModifiedError
from telethon.tl.custom.message import Message

LOG = logging.getLogger(__name__)


def format_bytes(num_bytes: float) -> str:
    units = ("B", "KB", "MB", "GB", "TB")
    size = float(max(0.0, num_bytes))
    for unit in units:
        if size < 1024.0 or unit == units[-1]:
            return f"{size:.2f} {unit}" if unit != "B" else f"{int(size)} B"
        size /= 1024.0
    return f"{size:.2f} TB"


def format_duration(seconds: float) -> str:
    if seconds <= 0 or seconds == float("inf"):
        return "0s"
    total = int(seconds)
    hours, rem = divmod(total, 3600)
    minutes, secs = divmod(rem, 60)
    if hours:
        return f"{hours}h {minutes:02d}m {secs:02d}s"
    if minutes:
        return f"{minutes}m {secs:02d}s"
    return f"{secs}s"


def render_bar(ratio: float, width: int = 12) -> str:
    clamped = max(0.0, min(1.0, ratio))
    filled = int(round(clamped * width))
    return f"[{'█' * filled}{'░' * (width - filled)}]"


class _SpeedMeter:
    """Exponential moving average (EMA) throughput tracker for smooth MB/s and ETA."""

    def __init__(self, alpha: float = 0.35) -> None:
        self._alpha = alpha
        self._last_bytes = 0
        self._last_time = time.monotonic()
        self.speed_bps = 0.0

    def update(self, total_bytes: int, now: float) -> float:
        dt = now - self._last_time
        if dt >= 0.5:
            delta = max(0, total_bytes - self._last_bytes)
            instant_bps = delta / dt
            if self.speed_bps == 0.0:
                self.speed_bps = instant_bps
            else:
                self.speed_bps = self._alpha * instant_bps + (1.0 - self._alpha) * self.speed_bps
            self._last_bytes = total_bytes
            self._last_time = now
        return self.speed_bps


class ProgressTracker:
    """Unified rate-limited progress renderer for single files, RAM relay, albums, and batches."""

    def __init__(
        self,
        status_msg: Message,
        file_sizes: dict[int, int],
        *,
        header_prefix: str = "",
        update_interval: float = 2.5,
    ) -> None:
        self._status_msg = status_msg
        self._total_files = len(file_sizes)
        self._header_prefix = header_prefix.strip()
        self._update_interval = update_interval

        self._dl_done: dict[int, int] = {idx: 0 for idx in file_sizes}
        self._dl_total: dict[int, int] = dict(file_sizes)
        self._ul_done: dict[int, int] = {idx: 0 for idx in file_sizes}
        self._ul_total: dict[int, int] = dict(file_sizes)
        self._completed_items: set[int] = set()

        self._dl_meter = _SpeedMeter()
        self._ul_meter = _SpeedMeter()
        self._phase = "download"

        self._lock = asyncio.Lock()
        self._next_allowed_edit = 0.0
        self._last_text = ""

    async def update_download(self, index: int, current: int, total: int) -> None:
        self._dl_done[index] = current
        if total > 0:
            self._dl_total[index] = total
            if self._ul_total.get(index, 0) == 0:
                self._ul_total[index] = total
        self._phase = "download"
        await self._maybe_render()

    async def update_upload(self, index: int, current: int, total: int) -> None:
        self._ul_done[index] = current
        if total > 0:
            self._ul_total[index] = total
        self._phase = "upload"
        await self._maybe_render()

    async def mark_item_done(self, index: int) -> None:
        self._completed_items.add(index)
        if index in self._ul_total:
            self._ul_done[index] = self._ul_total[index]
        await self._maybe_render(force=True)

    async def _maybe_render(self, *, force: bool = False) -> None:
        now = time.monotonic()
        if not force and now < self._next_allowed_edit:
            return
        if self._lock.locked() and not force:
            return

        async with self._lock:
            now = time.monotonic()
            if not force and now < self._next_allowed_edit:
                return

            text = self._build_text(now)
            if text == self._last_text:
                return

            try:
                await self._status_msg.edit(text)
                self._last_text = text
                self._next_allowed_edit = time.monotonic() + self._update_interval
            except MessageNotModifiedError:
                self._next_allowed_edit = time.monotonic() + self._update_interval
            except FloodWaitError as exc:
                self._next_allowed_edit = time.monotonic() + exc.seconds + 1.0
                LOG.warning("Progress edit rate-limited; backing off for %ss", exc.seconds)
            except Exception as exc:
                self._next_allowed_edit = time.monotonic() + self._update_interval * 2
                LOG.debug("Progress edit skipped: %s", exc)

    def _build_text(self, now: float) -> str:
        dl_done = sum(self._dl_done.values())
        dl_total = max(1, sum(self._dl_total.values()))
        ul_done = sum(self._ul_done.values())
        ul_total = max(1, sum(self._ul_total.values()))

        dl_speed = self._dl_meter.update(dl_done, now)
        ul_speed = self._ul_meter.update(ul_done, now)
        prefix = f"{self._header_prefix}\n" if self._header_prefix else ""

        if self._total_files == 1:
            if ul_done > 0 and dl_done < dl_total:
                ratio = (dl_done + ul_done) / (dl_total + ul_total)
                eta = (ul_total - ul_done) / ul_speed if ul_speed > 0 else 0.0
                return (
                    f"{prefix}"
                    f"⚡ **Streaming Relay (Zero-Disk)...**\n"
                    f"`{render_bar(ratio)}` **{ratio * 100:.1f}%**\n"
                    f"⬇️ DL: {format_bytes(dl_done)} / {format_bytes(dl_total)} (`{format_bytes(dl_speed)}/s`)\n"
                    f"⬆️ UL: {format_bytes(ul_done)} / {format_bytes(ul_total)} (`{format_bytes(ul_speed)}/s`)\n"
                    f"⏳ ETA: `{format_duration(eta)}`"
                )

            if self._phase == "download" and ul_done == 0:
                ratio = dl_done / dl_total
                eta = (dl_total - dl_done) / dl_speed if dl_speed > 0 else 0.0
                return (
                    f"{prefix}"
                    f"⬇️ **Downloading...**\n"
                    f"`{render_bar(ratio)}` **{ratio * 100:.1f}%**\n"
                    f"💾 {format_bytes(dl_done)} of {format_bytes(dl_total)}\n"
                    f"🚀 Speed: `{format_bytes(dl_speed)}/s`\n"
                    f"⏳ ETA: `{format_duration(eta)}`"
                )

            ratio = ul_done / ul_total
            eta = (ul_total - ul_done) / ul_speed if ul_speed > 0 else 0.0
            return (
                f"{prefix}"
                f"⬆️ **Uploading...**\n"
                f"`{render_bar(ratio)}` **{ratio * 100:.1f}%**\n"
                f"💾 {format_bytes(ul_done)} of {format_bytes(ul_total)}\n"
                f"🚀 Speed: `{format_bytes(ul_speed)}/s`\n"
                f"⏳ ETA: `{format_duration(eta)}`"
            )

        combined_done = dl_done + ul_done
        combined_total = dl_total + ul_total
        ratio = combined_done / combined_total
        active_speed = dl_speed + ul_speed
        eta = (combined_total - combined_done) / active_speed if active_speed > 0 else 0.0

        return (
            f"{prefix}"
            f"⚡ **Processing Album** ({len(self._completed_items)}/{self._total_files} ready)\n"
            f"`{render_bar(ratio)}` **{ratio * 100:.1f}%**\n"
            f"⬇️ DL: {format_bytes(dl_done)} / {format_bytes(dl_total)} (`{format_bytes(dl_speed)}/s`)\n"
            f"⬆️ UL: {format_bytes(ul_done)} / {format_bytes(ul_total)} (`{format_bytes(ul_speed)}/s`)\n"
            f"⏳ ETA: `{format_duration(eta)}`"
        )