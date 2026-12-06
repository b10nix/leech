from __future__ import annotations

import asyncio
import importlib.util
import logging
import signal
from collections import defaultdict
from typing import Sequence

from telethon import TelegramClient, events
from telethon.errors import FloodWaitError, RPCError
from telethon.sessions import StringSession
from telethon.tl.custom.message import Message

from archiver import __version__
from archiver.config import Settings
from archiver.fast_transfer import fast_download, fast_upload, with_flood_retry
from archiver.media import (
    ParsedLink,
    UploadedMedia,
    cleanup_uploads,
    collect_album_or_single,
    extract_filename,
    fetch_target_message,
    first_caption_message,
    is_chat_allowed,
    is_downloadable_media,
    parse_message_link,
    safe_remove,
    send_album_media,
    send_single_media,
    send_text_only,
    temp_path_for,
    transfer_thumbnail,
)
from archiver.progress import ProgressTracker

LOG = logging.getLogger(__name__)


def _has_module(name: str) -> bool:
    return importlib.util.find_spec(name) is not None


class ArchiverBot:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._io_semaphore = asyncio.Semaphore(settings.concurrent_io)
        self._chat_tasks: dict[int, set[asyncio.Task[None]]] = defaultdict(set)
        self._shutdown_event = asyncio.Event()

        user_session = (
            StringSession(settings.user_session)
            if settings.user_session
            else str(settings.user_session_file)
        )
        self.user_client = TelegramClient(user_session, settings.api_id, settings.api_hash)
        self.bot_client = TelegramClient(
            str(settings.bot_session_file),
            settings.api_id,
            settings.api_hash,
        )

    def _is_authorized_user(self, sender_id: int | None) -> bool:
        if not self.settings.owner_ids:
            return True
        return sender_id in self.settings.owner_ids

    def _register_handlers(self) -> None:
        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/(start|help)\b"))
        async def on_start(event: events.NewMessage.Event) -> None:
            if not self._is_authorized_user(event.sender_id):
                await event.reply("🚫 Unauthorized.")
                return
            await event.reply(
                f"**Telegram Media Archiver v{__version__}**\n\n"
                "Send any Telegram message link (public, private, or forum topic) to archive it.\n\n"
                "**Commands:**\n"
                "• `/status` — Show active jobs & VPS acceleration status\n"
                "• `/cancel` — Cancel active transfers in this chat"
            )

        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/status\b"))
        async def on_status(event: events.NewMessage.Event) -> None:
            if not self._is_authorized_user(event.sender_id):
                await event.reply("🚫 Unauthorized.")
                return
            total_active = sum(len(tasks) for tasks in self._chat_tasks.values())
            chat_active = len(self._chat_tasks.get(event.chat_id, set()))
            cryptg_state = "ON" if _has_module("cryptg") else "OFF (install cryptg!)"
            uvloop_state = "ON" if _has_module("uvloop") else "OFF"
            await event.reply(
                f"📊 **System Status (v{__version__})**\n"
                f"• Active jobs (this chat / total): `{chat_active}` / `{total_active}`\n"
                f"• Concurrent album files: `{self.settings.concurrent_io}`\n"
                f"• Parallel connections/file: `{self.settings.transfer_workers}`\n"
                f"• `cryptg` acceleration: `{cryptg_state}`\n"
                f"• `uvloop` event loop: `{uvloop_state}`"
            )

        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/cancel\b"))
        async def on_cancel(event: events.NewMessage.Event) -> None:
            if not self._is_authorized_user(event.sender_id):
                await event.reply("🚫 Unauthorized.")
                return
            tasks = list(self._chat_tasks.get(event.chat_id, set()))
            if not tasks:
                await event.reply("ℹ️ No active transfers to cancel in this chat.")
                return
            for task in tasks:
                task.cancel()
            await event.reply(f"🛑 Cancelling `{len(tasks)}` active transfer(s)...")

        @self.bot_client.on(events.NewMessage(incoming=True))
        async def on_message(event: events.NewMessage.Event) -> None:
            text = event.raw_text or ""
            if not text or text.startswith("/"):
                return
            if not self._is_authorized_user(event.sender_id):
                await event.reply("🚫 You are not authorized to use this bot.")
                return

            parsed = parse_message_link(text)
            if not parsed:
                await event.reply(
                    "ℹ️ Send a valid Telegram message link.\n"
                    "Example: `https://t.me/channel/123` or `https://t.me/c/1234567890/42`"
                )
                return

            task = asyncio.create_task(
                self._process_link_request(event, parsed),
                name=f"req-{event.chat_id}-{parsed.message_id}",
            )
            self._chat_tasks[event.chat_id].add(task)
            task.add_done_callback(lambda t: self._chat_tasks[event.chat_id].discard(t))

    async def _prepare_single_item(
        self,
        index: int,
        message: Message,
        tracker: ProgressTracker,
    ) -> UploadedMedia:
        local_path = temp_path_for(message, index, self.settings.tmp_download_dir)
        file_name = extract_filename(message)

        async def on_dl(current: int, total: int) -> None:
            await tracker.update_download(index, current, total)

        async def on_ul(current: int, total: int) -> None:
            await tracker.update_upload(index, current, total)

        async with self._io_semaphore:
            try:
                downloaded_path = await fast_download(
                    self.user_client,
                    message,
                    local_path,
                    workers=self.settings.transfer_workers,
                    min_parallel_bytes=self.settings.min_parallel_size_bytes,
                    progress_cb=on_dl,
                )
                local_path = downloaded_path

                uploaded_file, uploaded_thumb = await asyncio.gather(
                    fast_upload(
                        self.bot_client,
                        local_path,
                        file_name,
                        workers=self.settings.transfer_workers,
                        min_parallel_bytes=self.settings.min_parallel_size_bytes,
                        progress_cb=on_ul,
                    ),
                    transfer_thumbnail(message, self.user_client, self.bot_client),
                )

                await tracker.mark_item_done(index)
                return UploadedMedia(
                    index=index,
                    message=message,
                    local_path=local_path,
                    uploaded_file=uploaded_file,
                    uploaded_thumb=uploaded_thumb,
                )
            except BaseException:
                await safe_remove(local_path)
                raise

    async def _upload_album(
        self,
        messages: Sequence[Message],
        tracker: ProgressTracker,
    ) -> list[UploadedMedia]:
        tasks = [
            asyncio.create_task(
                self._prepare_single_item(idx, msg, tracker),
                name=f"item-{msg.id}",
            )
            for idx, msg in enumerate(messages)
        ]
        try:
            results = await asyncio.gather(*tasks, return_exceptions=True)
        except asyncio.CancelledError:
            for task in tasks:
                if not task.done():
                    task.cancel()
            cleanup_results = await asyncio.gather(*tasks, return_exceptions=True)
            await cleanup_uploads(r for r in cleanup_results if isinstance(r, UploadedMedia))
            raise

        uploaded: list[UploadedMedia] = []
        for res in results:
            if isinstance(res, UploadedMedia):
                uploaded.append(res)
            elif isinstance(res, asyncio.CancelledError):
                await cleanup_uploads(uploaded)
                raise res
            else:
                LOG.warning("Album item failed (continuing with remaining items): %s", res)

        return sorted(uploaded, key=lambda item: item.index)

    async def _process_link_request(
        self,
        event: events.NewMessage.Event,
        parsed: ParsedLink,
    ) -> None:
        status = await event.reply("🔍 Resolving link...")
        destination = event.chat_id
        uploaded_items: list[UploadedMedia] = []

        try:
            entity = await with_flood_retry(
                lambda: self.user_client.get_entity(parsed.entity_ref),
                f"resolve {parsed.entity_ref}",
            )
            if not is_chat_allowed(entity, parsed, self.settings):
                await status.edit(
                    "❌ This chat is not in `ALLOWED_CHAT_IDS`.\n"
                    "Add it to the allowlist or set `ALLOW_ANY_CHAT=true`."
                )
                return

            await status.edit("📥 Fetching message metadata...")
            target = await fetch_target_message(self.user_client, entity, parsed.message_id)
            messages = await collect_album_or_single(self.user_client, entity, target)

            media_messages = [m for m in messages if is_downloadable_media(m)]
            caption_source = first_caption_message(messages)

            if not media_messages:
                await status.edit("📤 Sending text...")
                await send_text_only(self.bot_client, destination, caption_source)
                await status.edit("✅ Done.")
                return

            file_sizes = {
                idx: (msg.file.size or 0) if msg.file else 0
                for idx, msg in enumerate(media_messages)
            }
            tracker = ProgressTracker(status, file_sizes)

            if len(media_messages) == 1:
                item = await self._prepare_single_item(0, media_messages[0], tracker)
                uploaded_items = [item]
                await status.edit("🚀 Delivering media...")
                await send_single_media(self.bot_client, destination, item, caption_source)
                await status.edit("✅ Done.")
            else:
                uploaded_items = await self._upload_album(media_messages, tracker)
                if not uploaded_items:
                    raise RuntimeError("All media items in the album failed to transfer.")

                await status.edit(
                    f"🚀 Delivering album ({len(uploaded_items)}/{len(media_messages)} items)..."
                )
                await send_album_media(self.bot_client, destination, uploaded_items, caption_source)
                if len(uploaded_items) < len(media_messages):
                    await status.edit(
                        f"⚠️ Done with partial success ({len(uploaded_items)}/{len(media_messages)} items sent)."
                    )
                else:
                    await status.edit("✅ Done.")

        except asyncio.CancelledError:
            LOG.info("Transfer cancelled for %s", parsed.original)
            try:
                await status.edit("🛑 Transfer cancelled.")
            except Exception:
                pass
            raise
        except FloodWaitError as exc:
            LOG.exception("FloodWait exhausted for %s", parsed.original)
            await status.edit(f"⏳ Telegram rate-limited this request for `{exc.seconds}s`.")
        except LookupError as exc:
            await status.edit(f"❌ {exc}")
        except RPCError as exc:
            LOG.exception("Telegram RPC error for %s", parsed.original)
            await status.edit(f"❌ Telegram rejected the request: `{exc.__class__.__name__}`")
        except Exception as exc:
            LOG.exception("Unexpected error for %s", parsed.original)
            await status.edit(f"❌ Unexpected error: `{str(exc)[:180]}`")
        finally:
            await cleanup_uploads(uploaded_items)

    def _cleanup_stale_temp_files(self) -> None:
        removed = 0
        for item in self.settings.tmp_download_dir.iterdir():
            if item.is_file():
                try:
                    item.unlink()
                    removed += 1
                except OSError:
                    pass
        if removed:
            LOG.info("Cleaned %s leftover temp file(s) from previous run", removed)

    def _install_signal_handlers(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self._shutdown_event.set)
            except NotImplementedError:
                pass

    async def run(self) -> None:
        self._cleanup_stale_temp_files()
        self._register_handlers()
        self._install_signal_handlers()

        try:
            await self.user_client.start()
            await self.bot_client.start(bot_token=self.settings.bot_token)

            me = await self.bot_client.get_me()
            LOG.info("Bot v%s online as @%s", __version__, getattr(me, "username", None) or me.id)
            LOG.info(
                "Tuning: CONCURRENT_IO=%s, TRANSFER_WORKERS=%s, cryptg=%s, uvloop=%s",
                self.settings.concurrent_io,
                self.settings.transfer_workers,
                _has_module("cryptg"),
                _has_module("uvloop"),
            )

            if not self.settings.owner_ids:
                LOG.warning("OWNER_IDS is empty — anyone who finds this bot can trigger transfers!")
            if not self.settings.allowed_chat_ids and not self.settings.allow_any_chat:
                LOG.warning("ALLOWED_CHAT_IDS is empty and ALLOW_ANY_CHAT=false — all links will be denied")

            disconnect_task = asyncio.create_task(self.bot_client.run_until_disconnected())
            shutdown_task = asyncio.create_task(self._shutdown_event.wait())
            _, pending = await asyncio.wait(
                {disconnect_task, shutdown_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)

        finally:
            LOG.info("Shutting down gracefully...")
            all_tasks = [t for tasks in self._chat_tasks.values() for t in tasks if not t.done()]
            for task in all_tasks:
                task.cancel()
            if all_tasks:
                await asyncio.gather(*all_tasks, return_exceptions=True)

            await asyncio.gather(
                self.user_client.disconnect(),
                self.bot_client.disconnect(),
                return_exceptions=True,
            )
            LOG.info("Shutdown complete.")
