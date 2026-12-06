from __future__ import annotations

import asyncio
import importlib.util
import logging
import signal
from collections import defaultdict
from typing import Sequence

from telethon import TelegramClient, events
from telethon.errors import FloodWaitError, RPCError
from telethon.tl.custom.message import Message

from archiver import __version__
from archiver.auth import SessionManager, SessionRequiredError
from archiver.config import Settings
from archiver.fast_transfer import fast_download, fast_upload, with_flood_retry
from archiver.media import (
    ParsedLink,
    UploadedMedia,
    cleanup_uploads,
    collect_album_or_single,
    collect_batch_units,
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
from archiver.storage import UserStorage

LOG = logging.getLogger(__name__)


def _has_module(name: str) -> bool:
    return importlib.util.find_spec(name) is not None


class ArchiverBot:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.storage = UserStorage(settings.db_path)
        self.sessions = SessionManager(settings, self.storage)

        self._io_semaphore = asyncio.Semaphore(settings.concurrent_io)
        self._chat_tasks: dict[int, set[asyncio.Task[None]]] = defaultdict(set)
        self._shutdown_event = asyncio.Event()

        self.bot_client = TelegramClient(
            str(settings.bot_session_file),
            settings.api_id,
            settings.api_hash,
        )

    def _is_owner(self, user_id: int | None) -> bool:
        return user_id is not None and user_id in self.settings.owner_ids

    def _is_authorized(self, user_id: int | None) -> bool:
        if user_id is None:
            return False
        if not self.settings.owner_ids:
            return True
        return self.storage.is_authorized(user_id, self.settings.owner_ids)

    def _track_task(self, chat_id: int, task: asyncio.Task[None]) -> None:
        self._chat_tasks[chat_id].add(task)
        task.add_done_callback(lambda t: self._chat_tasks[chat_id].discard(t))

    def _register_handlers(self) -> None:
        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/(start|help)\b"))
        async def on_start(event: events.NewMessage.Event) -> None:
            if not self._is_authorized(event.sender_id):
                await event.reply(
                    f"🚫 You are not authorized to use this bot.\n"
                    f"Send your User ID `{event.sender_id}` to the admin to request access."
                )
                return

            admin_help = ""
            if self._is_owner(event.sender_id):
                admin_help = (
                    "\n\n**Admin Commands:**\n"
                    "• `/auth <user_id>` — Authorize a user\n"
                    "• `/unauth <user_id>` — Revoke user access & clear session\n"
                    "• `/users` — List authorized users & login states"
                )

            await event.reply(
                f"**Telegram Media Archiver v{__version__}**\n\n"
                "**1. Account Setup:**\n"
                "• `/login` — Sign in with your own Telegram account inside the bot\n"
                "• `/logout` — Disconnect & delete your saved session\n\n"
                "**2. Archiving:**\n"
                "• Send any Telegram message link (public, private, or album)\n"
                "• `/batch <start_link> <end_link>` — Download a range of messages\n"
                "• `/batch <start_link> <count>` — Download N messages from start link\n\n"
                "**3. Controls:**\n"
                "• `/status` — Active jobs & VPS acceleration status\n"
                "• `/cancel` — Cancel active transfers in this chat"
                f"{admin_help}"
            )

        # ---------------- Account Login / Logout ----------------
        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/login\b"))
        async def on_login(event: events.NewMessage.Event) -> None:
            if not self._is_authorized(event.sender_id):
                await event.reply("🚫 Unauthorized.")
                return
            await self.sessions.start_login(event)

        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/cancel_login\b"))
        async def on_cancel_login(event: events.NewMessage.Event) -> None:
            if event.sender_id and await self.sessions.cancel_login(event.sender_id):
                await event.reply("🛑 Login cancelled.")
            else:
                await event.reply("ℹ️ No active login flow.")

        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/logout\b"))
        async def on_logout(event: events.NewMessage.Event) -> None:
            if not self._is_authorized(event.sender_id) or not event.sender_id:
                await event.reply("🚫 Unauthorized.")
                return
            removed = await self.sessions.logout(event.sender_id)
            if removed:
                await event.reply("✅ Logged out and removed your saved session.")
            else:
                await event.reply("ℹ️ You are not currently logged in.")

        # ---------------- Admin Multi-User Management ----------------
        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/auth(?:\s+(\d+))?\s*$"))
        async def on_auth(event: events.NewMessage.Event) -> None:
            if not self._is_owner(event.sender_id):
                await event.reply("🚫 Admin only command.")
                return
            target_raw = event.pattern_match.group(1)
            if not target_raw:
                await event.reply("Usage: `/auth <telegram_user_id>`")
                return
            target_id = int(target_raw)
            self.storage.authorize_user(target_id, added_by=event.sender_id)
            await event.reply(f"✅ Authorized user `{target_id}`. They can now run `/login`.")

        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/unauth(?:\s+(\d+))?\s*$"))
        async def on_unauth(event: events.NewMessage.Event) -> None:
            if not self._is_owner(event.sender_id):
                await event.reply("🚫 Admin only command.")
                return
            target_raw = event.pattern_match.group(1)
            if not target_raw:
                await event.reply("Usage: `/unauth <telegram_user_id>`")
                return
            target_id = int(target_raw)
            if target_id in self.settings.owner_ids:
                await event.reply("❌ Cannot unauthorize an OWNER_ID defined in `.env`.")
                return
            await self.sessions.logout(target_id)
            self.storage.revoke_user(target_id)
            await event.reply(f"🛑 Revoked access & cleared session for `{target_id}`.")

        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/users\b"))
        async def on_users(event: events.NewMessage.Event) -> None:
            if not self._is_owner(event.sender_id):
                await event.reply("🚫 Admin only command.")
                return
            records = self.storage.list_users()
            lines = [f"👑 **Admins (`.env`):** {', '.join(f'`{i}`' for i in sorted(self.settings.owner_ids)) or 'None'}"]
            lines.append("\n👥 **Registered Users:**")
            if not records:
                lines.append("_(No users yet)_")
            else:
                for rec in records:
                    role = "👑" if rec.user_id in self.settings.owner_ids else ("✅" if rec.is_authorized else "🚫")
                    sess = f"Logged in ({rec.phone_masked})" if rec.has_session else "Not logged in"
                    lines.append(f"• {role} `{rec.user_id}` — {sess}")
            await event.reply("\n".join(lines))

        # ---------------- Status & Cancel ----------------
        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/status\b"))
        async def on_status(event: events.NewMessage.Event) -> None:
            if not self._is_authorized(event.sender_id):
                await event.reply("🚫 Unauthorized.")
                return
            total_active = sum(len(tasks) for tasks in self._chat_tasks.values())
            chat_active = len(self._chat_tasks.get(event.chat_id, set()))
            logged_in = bool(event.sender_id and self.storage.get_session(event.sender_id))
            await event.reply(
                f"📊 **System Status (v{__version__})**\n"
                f"• Your account session: `{'Logged in' if logged_in else 'Not logged in (/login)'}`\n"
                f"• Active user sessions online: `{self.sessions.active_session_count()}`\n"
                f"• Active jobs (this chat / total): `{chat_active}` / `{total_active}`\n"
                f"• Concurrent album files: `{self.settings.concurrent_io}`\n"
                f"• Parallel connections/file: `{self.settings.transfer_workers}`\n"
                f"• Max batch size: `{self.settings.max_batch_size}`\n"
                f"• `cryptg`: `{'ON' if _has_module('cryptg') else 'OFF'}` | `uvloop`: `{'ON' if _has_module('uvloop') else 'OFF'}`"
            )

        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/cancel\b"))
        async def on_cancel(event: events.NewMessage.Event) -> None:
            if not self._is_authorized(event.sender_id):
                await event.reply("🚫 Unauthorized.")
                return
            tasks = list(self._chat_tasks.get(event.chat_id, set()))
            if not tasks:
                await event.reply("ℹ️ No active transfers to cancel in this chat.")
                return
            for task in tasks:
                task.cancel()
            await event.reply(f"🛑 Cancelling `{len(tasks)}` active transfer(s)...")

        # ---------------- Batch Command ----------------
        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/batch\b"))
        async def on_batch(event: events.NewMessage.Event) -> None:
            if not self._is_authorized(event.sender_id) or not event.sender_id:
                await event.reply("🚫 Unauthorized.")
                return

            parts = (event.raw_text or "").split()
            if len(parts) < 3:
                await event.reply(
                    "**Batch Usage:**\n"
                    "• `/batch <start_link> <end_link>`\n"
                    "• `/batch <start_link> <count>`\n\n"
                    "**Examples:**\n"
                    "`/batch https://t.me/c/1880765707/100 https://t.me/c/1880765707/120`\n"
                    "`/batch https://t.me/c/1880765707/100 15`"
                )
                return

            start_parsed = parse_message_link(parts[1])
            if not start_parsed:
                await event.reply("❌ First argument must be a valid Telegram message link.")
                return

            end_arg = parts[2]
            if end_arg.isdigit():
                count = int(end_arg)
                if count < 1:
                    await event.reply("❌ Count must be at least 1.")
                    return
                end_id = start_parsed.message_id + count - 1
            else:
                end_parsed = parse_message_link(end_arg)
                if not end_parsed:
                    await event.reply("❌ Second argument must be an end message link or a number.")
                    return
                if end_parsed.entity_ref != start_parsed.entity_ref:
                    await event.reply("❌ Start link and end link must be from the same chat/channel.")
                    return
                end_id = end_parsed.message_id

            start_id = min(start_parsed.message_id, end_id)
            final_end_id = max(start_parsed.message_id, end_id)
            span = final_end_id - start_id + 1

            if span > self.settings.max_batch_size:
                await event.reply(
                    f"❌ Batch span (`{span}` messages) exceeds `MAX_BATCH_SIZE={self.settings.max_batch_size}`."
                )
                return

            task = asyncio.create_task(
                self._process_batch_request(event, start_parsed, start_id, final_end_id),
                name=f"batch-{event.chat_id}-{start_id}-{final_end_id}",
            )
            self._track_task(event.chat_id, task)

        # ---------------- Catch-All: Login Input & Single Links ----------------
        @self.bot_client.on(events.NewMessage(incoming=True))
        async def on_message(event: events.NewMessage.Event) -> None:
            text = (event.raw_text or "").strip()
            if not text or not event.sender_id:
                return

            # Intercept active login flow first (allows 2FA passwords starting with '/')
            if self.sessions.has_active_login(event.sender_id):
                if text.startswith("/cancel_login"):
                    return
                await self.sessions.handle_login_input(event)
                return

            if text.startswith("/"):
                return

            if not self._is_authorized(event.sender_id):
                await event.reply(
                    f"🚫 You are not authorized.\nYour User ID: `{event.sender_id}`"
                )
                return

            parsed = parse_message_link(text)
            if not parsed:
                await event.reply(
                    "ℹ️ Send a Telegram message link, `/batch`, or `/help`."
                )
                return

            task = asyncio.create_task(
                self._process_link_request(event, parsed),
                name=f"req-{event.chat_id}-{parsed.message_id}",
            )
            self._track_task(event.chat_id, task)

    # ---------------- Core Transfer Helpers ----------------
    async def _prepare_single_item(
        self,
        index: int,
        message: Message,
        user_client: TelegramClient,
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
                    user_client,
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
                    transfer_thumbnail(message, user_client, self.bot_client),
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
        user_client: TelegramClient,
        tracker: ProgressTracker,
    ) -> list[UploadedMedia]:
        tasks = [
            asyncio.create_task(
                self._prepare_single_item(idx, msg, user_client, tracker),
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

    async def _transfer_unit(
        self,
        *,
        messages: Sequence[Message],
        user_client: TelegramClient,
        destination: object,
        status: Message,
        header_prefix: str = "",
    ) -> tuple[int, int]:
        """Transfer one logical post (text, single media, or album). Returns (sent, expected)."""
        media_messages = [m for m in messages if is_downloadable_media(m)]
        caption_source = first_caption_message(messages)
        prefix = f"{header_prefix}\n" if header_prefix else ""

        if not media_messages:
            await status.edit(f"{prefix}📤 Sending text...")
            await send_text_only(self.bot_client, destination, caption_source)
            return (1, 1)

        file_sizes = {
            idx: (msg.file.size or 0) if msg.file else 0
            for idx, msg in enumerate(media_messages)
        }
        tracker = ProgressTracker(status, file_sizes, header_prefix=header_prefix)
        uploaded_items: list[UploadedMedia] = []

        try:
            if len(media_messages) == 1:
                item = await self._prepare_single_item(0, media_messages[0], user_client, tracker)
                uploaded_items = [item]
                await status.edit(f"{prefix}🚀 Delivering media...")
                await send_single_media(self.bot_client, destination, item, caption_source)
                return (1, 1)

            uploaded_items = await self._upload_album(media_messages, user_client, tracker)
            if not uploaded_items:
                raise RuntimeError("All media items in the album failed to transfer.")

            await status.edit(
                f"{prefix}🚀 Delivering album ({len(uploaded_items)}/{len(media_messages)} items)..."
            )
            await send_album_media(self.bot_client, destination, uploaded_items, caption_source)
            return (len(uploaded_items), len(media_messages))
        finally:
            await cleanup_uploads(uploaded_items)

    # ---------------- Request Handlers ----------------
    async def _process_link_request(
        self,
        event: events.NewMessage.Event,
        parsed: ParsedLink,
    ) -> None:
        status = await event.reply("🔍 Resolving link...")
        try:
            assert event.sender_id is not None
            user_client = await self.sessions.get_client(event.sender_id)

            entity = await with_flood_retry(
                lambda: user_client.get_entity(parsed.entity_ref),
                f"resolve {parsed.entity_ref}",
            )
            if not is_chat_allowed(entity, parsed, self.settings):
                await status.edit(
                    "❌ This chat is not in `ALLOWED_CHAT_IDS`.\n"
                    "Add it to the allowlist or set `ALLOW_ANY_CHAT=true`."
                )
                return

            await status.edit("📥 Fetching message metadata...")
            target = await fetch_target_message(user_client, entity, parsed.message_id)
            messages = await collect_album_or_single(user_client, entity, target)

            sent, expected = await self._transfer_unit(
                messages=messages,
                user_client=user_client,
                destination=event.chat_id,
                status=status,
            )
            if sent < expected:
                await status.edit(f"⚠️ Done with partial success (`{sent}/{expected}` items sent).")
            else:
                await status.edit("✅ Done.")

        except asyncio.CancelledError:
            LOG.info("Transfer cancelled for %s", parsed.original)
            try:
                await status.edit("🛑 Transfer cancelled.")
            except Exception:
                pass
            raise
        except SessionRequiredError as exc:
            await status.edit(f"🔐 {exc}")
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

    async def _process_batch_request(
        self,
        event: events.NewMessage.Event,
        start_parsed: ParsedLink,
        start_id: int,
        end_id: int,
    ) -> None:
        status = await event.reply(f"📦 Preparing batch `{start_id}` → `{end_id}`...")
        sent_units = 0
        failed_units = 0

        try:
            assert event.sender_id is not None
            user_client = await self.sessions.get_client(event.sender_id)

            entity = await with_flood_retry(
                lambda: user_client.get_entity(start_parsed.entity_ref),
                f"resolve batch {start_parsed.entity_ref}",
            )
            if not is_chat_allowed(entity, start_parsed, self.settings):
                await status.edit("❌ This chat is not in `ALLOWED_CHAT_IDS`.")
                return

            await status.edit(f"📥 Scanning messages `{start_id}`..`{end_id}`...")
            units = await collect_batch_units(user_client, entity, start_id, end_id)
            if not units:
                await status.edit("ℹ️ No downloadable messages or text found in that range.")
                return

            total_units = len(units)
            for idx, unit_msgs in enumerate(units, start=1):
                header = f"📦 **Batch [{idx}/{total_units}]** (msg `{unit_msgs[0].id}`)"
                try:
                    await self._transfer_unit(
                        messages=unit_msgs,
                        user_client=user_client,
                        destination=event.chat_id,
                        status=status,
                        header_prefix=header,
                    )
                    sent_units += 1
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    failed_units += 1
                    LOG.warning("Batch item %s/%s (msg %s) failed: %s", idx, total_units, unit_msgs[0].id, exc)

                if idx < total_units and self.settings.batch_delay_seconds > 0:
                    await asyncio.sleep(self.settings.batch_delay_seconds)

            await status.edit(
                f"✅ **Batch Complete!**\n"
                f"• Sent: `{sent_units}` post(s)\n"
                f"• Failed: `{failed_units}` post(s)"
            )

        except asyncio.CancelledError:
            LOG.info("Batch %s-%s cancelled after %s sent", start_id, end_id, sent_units)
            try:
                await status.edit(
                    f"🛑 **Batch Cancelled**\n"
                    f"• Completed before cancel: `{sent_units}` post(s)\n"
                    f"• Failed: `{failed_units}` post(s)"
                )
            except Exception:
                pass
            raise
        except SessionRequiredError as exc:
            await status.edit(f"🔐 {exc}")
        except FloodWaitError as exc:
            await status.edit(f"⏳ Batch stopped due to Telegram FloodWait (`{exc.seconds}s`). Sent `{sent_units}` so far.")
        except RPCError as exc:
            LOG.exception("Batch RPC error")
            await status.edit(f"❌ Telegram RPC error: `{exc.__class__.__name__}`")
        except Exception as exc:
            LOG.exception("Batch unexpected error")
            await status.edit(f"❌ Batch error: `{str(exc)[:180]}`")

    # ---------------- Lifecycle ----------------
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
            await self.bot_client.start(bot_token=self.settings.bot_token)

            me = await self.bot_client.get_me()
            LOG.info("Bot v%s online as @%s", __version__, getattr(me, "username", None) or me.id)
            LOG.info(
                "Tuning: CONCURRENT_IO=%s, TRANSFER_WORKERS=%s, MAX_BATCH=%s, cryptg=%s, uvloop=%s",
                self.settings.concurrent_io,
                self.settings.transfer_workers,
                self.settings.max_batch_size,
                _has_module("cryptg"),
                _has_module("uvloop"),
            )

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

            await self.sessions.disconnect_all()
            await self.bot_client.disconnect()
            self.storage.close()
            LOG.info("Shutdown complete.")