from __future__ import annotations

import asyncio
import importlib.util
import logging
import signal
from collections import defaultdict
from typing import Optional, Sequence

from telethon import TelegramClient, events, types, utils
from telethon.errors import FloodWaitError, RPCError
from telethon.tl.custom.message import Message

from archiver import __version__
from archiver.auth import (
    SessionLockedInWebError,
    SessionManager,
    SessionRequiredError,
)
from archiver.config import Settings
from archiver.fast_transfer import (
    BIG_FILE_THRESHOLD,
    fast_download,
    fast_relay_transfer,
    fast_upload,
    with_flood_retry,
)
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
    post_to_admin_log,
    safe_remove,
    send_album_media,
    send_single_media,
    send_text_only,
    temp_path_for,
    transfer_thumbnail,
)
from archiver.native_io import is_native_io_available
from archiver.progress import ProgressTracker
from archiver.storage import UserStorage
from archiver.webui import WebUIServer

LOG = logging.getLogger(__name__)


def _has_module(name: str) -> bool:
    return importlib.util.find_spec(name) is not None


def _parse_chat_target(raw: str) -> int | str:
    cleaned = raw.strip()
    try:
        return int(cleaned)
    except ValueError:
        return cleaned


class ArchiverBot:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.storage = UserStorage(settings.db_path)
        self.storage.ensure_owners(settings.owner_ids)
        self.sessions = SessionManager(settings, self.storage)

        self._io_semaphore = asyncio.Semaphore(settings.concurrent_io)
        self._chat_tasks: dict[int, set[asyncio.Task[None]]] = defaultdict(set)
        self._user_tasks: dict[int, set[asyncio.Task[None]]] = defaultdict(set)
        self._shutdown_event = asyncio.Event()

        self.bot_client = TelegramClient(
            str(settings.bot_session_file),
            settings.api_id,
            settings.api_hash,
        )
        self.webui = WebUIServer(self, settings)

    def _is_owner(self, user_id: int | None) -> bool:
        return user_id is not None and user_id in self.settings.owner_ids

    def _is_authorized(self, user_id: int | None) -> bool:
        if user_id is None:
            return False
        if not self.settings.owner_ids:
            return True
        return self.storage.is_authorized(user_id, self.settings.owner_ids)

    def _track_task(self, chat_id: int, user_id: int, task: asyncio.Task[None]) -> None:
        self._chat_tasks[chat_id].add(task)
        self._user_tasks[user_id].add(task)

        def _cleanup(done_task: asyncio.Task[None]) -> None:
            self._chat_tasks[chat_id].discard(done_task)
            self._user_tasks[user_id].discard(done_task)

        task.add_done_callback(_cleanup)

    def active_downloads_for_user(self, user_id: int) -> int:
        return sum(1 for t in self._user_tasks.get(user_id, set()) if not t.done())

    async def force_kill_user(self, user_id: int, *, release_web: bool = True) -> tuple[int, bool]:
        """Cancel all running tasks for user_id, free Semaphore slots, and disconnect client."""
        tasks = [t for t in self._user_tasks.get(user_id, set()) if not t.done()]
        for t in tasks:
            t.cancel()
        if tasks:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*tasks, return_exceptions=True),
                    timeout=3.0,
                )
            except asyncio.TimeoutError:
                pass

        was_web = False
        if release_web:
            was_web = await self.sessions.unlock_from_web(user_id)
            self.webui.clear_target_if_matches(user_id)
        else:
            await self.sessions.force_disconnect(user_id, clear_web_lock=False)

        LOG.info("Force-killed user %s (tasks=%s, released_web=%s)", user_id, len(tasks), was_web)
        return len(tasks), was_web

    async def _sync_sender_profile(self, event: events.NewMessage.Event) -> tuple[str, Optional[str]]:
        user_id = event.sender_id
        assert user_id is not None

        sender = await event.get_sender()
        first = getattr(sender, "first_name", "") or ""
        last = getattr(sender, "last_name", "") or ""
        full_name = " ".join(p for p in (first, last) if p).strip()
        username = getattr(sender, "username", None)

        if full_name or username:
            self.storage.update_profile(user_id, full_name or None, username)

        rec = self.storage.get_user(user_id)
        final_name = full_name or (rec.account_name if rec and rec.account_name else str(user_id))
        final_user = username or (rec.username if rec else None)
        return final_name, final_user

    def _user_menu_text(self) -> str:
        return (
            f"🤖 **Telegram Media Archiver (v{__version__})**\n"
            "Restricted Channel / Group များမှ Video, Photo နှင့် Album များကို အမြန်ဆုံး ဒေါင်းလုဒ်ဆွဲပေးနိုင်ပါသည်။\n\n"
            "📌 **အသုံးပြုနိုင်သော Command များနှင့် နမူနာများ**\n\n"
            "1️⃣ **အကောင့် ချိတ်ဆက်ရန် (`/login`)**\n"
            "• **ဖုန်းနံပါတ် + OTP ဖြင့် ဝင်ရန်:** `/login` နှိပ်ပါ → `+959123456789` ပို့ပါ → OTP ကို Space ခြားပြီး `1 2 3 4 5` ပို့ပါ\n"
            "• **StringSession ဖြင့် တန်းဝင်ရန်:** `/login <string_session>`\n"
            "• မိမိ Session String ပြန်ထုတ်ရန်: `/export_session`\n\n"
            "2️⃣ **အကောင့် ပြန်ထွက်ရန် (`/logout`)**\n"
            "• သိမ်းထားသော Login Session ကို ဖျက်ပြီး ပြန်ထွက်ရန်\n"
            "• နမူနာ: `/logout`\n\n"
            "3️⃣ **ဖိုင် / ဗီဒီယို / Album တစ်ခုချင်း ဒေါင်းရန်**\n"
            "• Telegram Post Link ကို တိုက်ရိုက် Copy ကူးပြီး ပို့ပေးရုံပါပဲ\n"
            "• နမူနာ (Public): `https://t.me/channelname/123`\n"
            "• နမူနာ (Private): `https://t.me/c/1880765707/81270`\n\n"
            "4️⃣ **Post အများအပြား ဆက်တိုက် ဒေါင်းရန် (`/batch`)**\n"
            "• နမူနာ (Link မှ Link ထိ): `/batch https://t.me/c/1880765707/100 https://t.me/c/1880765707/120`\n"
            "• နမူနာ (အရေအတွက်ဖြင့်): `/batch https://t.me/c/1880765707/100 15`\n\n"
            "5️⃣ **ပို့မည့် Channel သတ်မှတ်ရန် (`/setchannel`)**\n"
            "• နမူနာ: `/setchannel -1001234567890` (သို့) `/setchannel @my_channel`\n"
            "• ပြန်ပိတ်ရန်: `/setchannel off`\n\n"
            "6️⃣ **အခြေအနေ စစ်ရန် နှင့် ရပ်တန့်ရန်**\n"
            "• `/status` — မိမိ Login အခြေအနေ၊ Target Channel နှင့် ဒေါင်းထားသည့် အရေအတွက် စစ်ရန်\n"
            "• `/cancel` — လက်ရှိ ဒေါင်းနေသော လုပ်ငန်းစဉ်များကို ရပ်တန့်ရန်"
        )

    def _register_handlers(self) -> None:
        # ---------------- Start / Help Menu ----------------
        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/(start|help)\b"))
        async def on_start(event: events.NewMessage.Event) -> None:
            if not self._is_authorized(event.sender_id):
                await event.reply(
                    "🚫 **Access Denied (အသုံးပြုခွင့် မရှိပါ)**\n\n"
                    "သင်သည် ဤ Bot ကို အသုံးပြုခွင့် မရရှိသေးပါ။\n"
                    "အသုံးပြုခွင့် ရရှိရန် အောက်ပါ User ID ကို Admin ထံ ပေးပို့ပါ-\n\n"
                    f"🆔 Your User ID: `{event.sender_id}`"
                )
                return

            await self._sync_sender_profile(event)
            await event.reply(self._user_menu_text())

        # ---------------- Admin Control Panel ----------------
        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/admin\b"))
        async def on_admin_help(event: events.NewMessage.Event) -> None:
            if not self._is_owner(event.sender_id):
                await event.reply("🚫 Admin only command.")
                return
            log_ch = self.storage.get_effective_log_channel(self.settings.log_channel_id)
            await event.reply(
                "👑 **Admin Control Panel (v" + __version__ + ")**\n\n"
                "**Web Chat UI (Admin Only — Read + Admin-Log Archive):**\n"
                "• `/webui` — Admin Web Chat UI Link ထုတ်ရန် (Active & Inactive Session များ ကြည့်နိုင်)\n"
                "• `/stopweb` — ဖွင့်ထားသော Web UI Session အားလုံး ပိတ်ပြီး Lock ပြန်ဖြုတ်ရန်\n\n"
                "**User & Process Management:**\n"
                "• `/kill <user_id>` — User ၏ Download task နှင့် Session ကို Force Kill လုပ်ရန်\n"
                "• `/auth <user_id>` — User အသစ်ကို Bot သုံးခွင့်ပေးရန်\n"
                "• `/unauth <user_id>` — User သုံးခွင့် ပြန်ပိတ်ရန်\n"
                "• `/users` — User စာရင်း၊ Session State နှင့် Live Download အခြေအနေ ကြည့်ရန်\n"
                "• `/setlog <channel_id>` — Admin Log Channel သတ်မှတ်ရန် (`off` ဖြင့် ပိတ်နိုင်)\n"
                "• `/status` — Full Analytics နှင့် Per-User Activity စစ်ရန်\n\n"
                f"📡 **Admin Log Channel:** `{log_ch or 'Disabled'}`\n"
                f"🌐 **Web UI Port:** `{self.settings.web_port}` (`{'ON' if self.settings.web_enabled else 'OFF'}`)"
            )

        # ---------------- Admin-Only Web UI Commands ----------------
        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/(?:webui|web)\b"))
        async def on_webui(event: events.NewMessage.Event) -> None:
            if not self._is_owner(event.sender_id) or not event.sender_id:
                await event.reply("🚫 Admin only command.")
                return
            if not event.is_private:
                await event.reply("🔒 လုံခြုံရေးအရ `/webui` ကို Bot ၏ Private Chat (DM) ထဲတွင်သာ သုံးပါ။")
                return
            if not self.settings.web_enabled:
                await event.reply("⚠️ `.env` တွင် `WEB_ENABLED=false` ဖြစ်နေပါသည်။")
                return

            url = await self.webui.create_admin_url(event.sender_id)
            log_ch = self.storage.get_effective_log_channel(self.settings.log_channel_id)
            warn = "" if log_ch else "\n⚠️ _LOG_CHANNEL_ID မသတ်မှတ်ရသေးပါ — Archive လုပ်ရန် `/setlog <channel_id>` အရင်ထည့်ပါ။_"
            await event.reply(
                "🌐 **Admin Web Chat UI Ready**\n\n"
                f"🔗 **Link:** {url}\n\n"
                "• **Mode:** Read + Preview + Direct Admin-Log Archive Only\n"
                "• **Sessions:** Active နှင့် Inactive (Soft-Logout) Session အားလုံး ဝင်ကြည့်နိုင်ပါသည်\n"
                "• **Lock Protection:** User တစ်ယောက်ကို ရွေးဖွင့်တာနဲ့ Bot ဘက်က Auto-Lock ချပေးပါမည်\n"
                f"• **Idle Timeout:** `{self.settings.web_session_ttl_minutes}` min (ချက်ချင်းပိတ်ရန် `/stopweb`)"
                f"{warn}",
                link_preview=False,
            )

        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/stopweb\b"))
        async def on_stopweb(event: events.NewMessage.Event) -> None:
            if not self._is_owner(event.sender_id):
                await event.reply("🚫 Admin only command.")
                return
            closed = await self.webui.close_all_sessions()
            locked = list(self.sessions.web_locked_user_ids())
            for uid in locked:
                await self.sessions.unlock_from_web(uid)
            await event.reply(
                f"🛑 Web UI session `{closed}` ခုကို ပိတ်ပြီး Session Lock အားလုံး ပြန်ဖွင့်လိုက်ပါပြီ။"
            )

        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/kill(?:\s+(\d+))?\s*$"))
        async def on_kill(event: events.NewMessage.Event) -> None:
            if not self._is_owner(event.sender_id):
                await event.reply("🚫 Admin only command.")
                return
            target_raw = event.pattern_match.group(1)
            if not target_raw:
                await event.reply("Usage: `/kill <telegram_user_id>`")
                return
            target_id = int(target_raw)
            killed, was_web = await self.force_kill_user(target_id, release_web=True)
            await event.reply(
                f"⚡ **Force Kill Complete (`{target_id}`)**\n"
                f"• Cancelled Download Tasks: `{killed}`\n"
                f"• Released Web Lock: `{'Yes' if was_web else 'No'}`\n"
                "• Session socket disconnected cleanly."
            )

        # ---------------- Account Login / Session / Logout ----------------
        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/(?:login|session)(?:\s+(.+))?\s*$"))
        async def on_login(event: events.NewMessage.Event) -> None:
            if not self._is_authorized(event.sender_id):
                await event.reply("🚫 Access Denied.")
                return
            session_arg = (event.pattern_match.group(1) or "").strip()
            if session_arg:
                await self.sessions.login_with_session_string(event, session_arg)
            else:
                await self.sessions.start_login(event)

        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/export_session\b"))
        async def on_export_session(event: events.NewMessage.Event) -> None:
            if not self._is_authorized(event.sender_id):
                await event.reply("🚫 Access Denied.")
                return
            await self.sessions.export_session(event)

        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/cancel_login\b"))
        async def on_cancel_login(event: events.NewMessage.Event) -> None:
            if event.sender_id and await self.sessions.cancel_login(event.sender_id):
                await event.reply("🛑 Login လုပ်ငန်းစဉ်ကို ပယ်ဖျက်လိုက်ပါပြီ။")
            else:
                await event.reply("ℹ️ လက်ရှိ Login ဝင်နေခြင်း မရှိပါ။")

        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/logout\b"))
        async def on_logout(event: events.NewMessage.Event) -> None:
            if not self._is_authorized(event.sender_id) or not event.sender_id:
                await event.reply("🚫 Access Denied.")
                return
            removed = await self.sessions.logout(event.sender_id, hard=False)
            if removed:
                await event.reply("✅ Account Logout လုပ်ပြီး Session ကို ဖျက်လိုက်ပါပြီ။")
            else:
                await event.reply("ℹ️ သင်သည် လက်ရှိ Login ဝင်ထားခြင်း မရှိပါ။")

        # ---------------- User Target Channel (/setchannel) ----------------
        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/setchannel(?:\s+(.+))?\s*$"))
        async def on_set_channel(event: events.NewMessage.Event) -> None:
            if not self._is_authorized(event.sender_id) or not event.sender_id:
                await event.reply("🚫 Access Denied.")
                return

            arg = (event.pattern_match.group(1) or "").strip()

            if not arg and event.is_reply:
                reply_msg = await event.get_reply_message()
                fwd_from = getattr(reply_msg, "fwd_from", None)
                from_id = getattr(fwd_from, "from_id", None)
                if isinstance(from_id, types.PeerChannel):
                    arg = f"-100{from_id.channel_id}"

            if not arg:
                current = self.storage.get_target_chat(event.sender_id)
                await event.reply(
                    "📢 **Target Channel သတ်မှတ်နည်း**\n\n"
                    f"• လက်ရှိ သတ်မှတ်ထားသော Channel: `{current or 'မရှိသေးပါ (DM ထဲသို့သာ ပို့မည်)'}`\n\n"
                    "**အသုံးပြုပုံ နမူနာ:**\n"
                    "• `/setchannel -1001234567890`\n"
                    "• `/setchannel @your_channel`\n"
                    "• ပြန်ပိတ်ရန်: `/setchannel off`"
                )
                return

            if arg.lower() in {"off", "reset", "clear", "none", "disable"}:
                self.storage.set_target_chat(event.sender_id, None)
                await event.reply("✅ Target Channel ကို ပိတ်လိုက်ပါပြီ။ ဖိုင်များကို ဤ Chat ထဲသို့သာ ပြန်ပို့ပါမည်။")
                return

            target_ref = _parse_chat_target(arg)
            try:
                entity = await self.bot_client.get_entity(target_ref)
                probe = await self.bot_client.send_message(
                    entity,
                    "✅ **Archive Target Connected!** ဒေါင်းလုဒ်ဆွဲသော ဖိုင်များကို ဤနေရာသို့ ပို့ပေးပါမည်။",
                )
                await probe.delete()
            except Exception as exc:
                await event.reply(
                    "❌ ထို Channel/Group သို့ Bot က စာပို့၍ မရပါ။\n"
                    "Bot ကို ထို Channel ထဲတွင် **Admin (Post Messages ခွင့်ပြုချက်)** အရင်ပေးပြီးမှ ပြန်စမ်းပါ။\n"
                    f"အသေးစိတ်: `{exc}`"
                )
                return

            resolved_id = utils.get_peer_id(entity)
            title = getattr(entity, "title", None) or str(resolved_id)
            self.storage.set_target_chat(event.sender_id, resolved_id)
            await event.reply(
                f"✅ Target Channel သတ်မှတ်ပြီးပါပြီ!\n"
                f"📢 **Channel:** {title} (`{resolved_id}`)"
            )

        # ---------------- Admin Log Channel (/setlog) ----------------
        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/setlog(?:\s+(.+))?\s*$"))
        async def on_set_log(event: events.NewMessage.Event) -> None:
            if not self._is_owner(event.sender_id):
                await event.reply("🚫 Admin only command.")
                return

            arg = (event.pattern_match.group(1) or "").strip()
            if not arg:
                current = self.storage.get_effective_log_channel(self.settings.log_channel_id)
                await event.reply(
                    f"📡 **Current Admin Log Channel:** `{current or 'Disabled'}`\n"
                    "Usage: `/setlog -1001234567890` or `/setlog off`"
                )
                return

            if arg.lower() in {"off", "disable", "none", "-"}:
                self.storage.set_log_channel_override("off")
                await event.reply("🛑 Admin Log Channel ကို ပိတ်လိုက်ပါပြီ။")
                return

            target_ref = _parse_chat_target(arg)
            try:
                entity = await self.bot_client.get_entity(target_ref)
                probe = await self.bot_client.send_message(entity, "✅ Admin Log Channel connected.")
                await probe.delete()
            except Exception as exc:
                await event.reply(f"❌ Log Channel သို့ Bot ပို့မရပါ (Bot ကို Admin ခန့်ထားပါ): `{exc}`")
                return

            resolved_id = utils.get_peer_id(entity)
            self.storage.set_log_channel_override(resolved_id)
            await event.reply(f"✅ Admin Log Channel ကို `{resolved_id}` သို့ ပြောင်းလဲသတ်မှတ်ပြီးပါပြီ။")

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
            await event.reply(f"✅ User `{target_id}` ကို အသုံးပြုခွင့် ပေးလိုက်ပါပြီ။ (`/login` ဝင်နိုင်ပါပြီ)")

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
                await event.reply("❌ `.env` ထဲမှ OWNER_ID ကို ဖြုတ်၍မရပါ။")
                return
            await self.force_kill_user(target_id, release_web=True)
            self.storage.revoke_user(target_id)
            await event.reply(f"🛑 User `{target_id}` ၏ Bot အသုံးပြုခွင့်ကို ပိတ်သိမ်းလိုက်ပါပြီ။")

        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/users\b"))
        async def on_users(event: events.NewMessage.Event) -> None:
            if not self._is_owner(event.sender_id):
                await event.reply("🚫 Admin only command.")
                return
            records = self.storage.list_users()
            lines = ["👥 **Users, Session States & Live Activity:**\n"]
            if not records:
                lines.append("_(No users yet)_")
            else:
                for rec in records:
                    role = (
                        "👑"
                        if rec.user_id in self.settings.owner_ids
                        else ("✅" if rec.is_authorized else "🚫")
                    )
                    name = rec.account_name or "Unknown"
                    uname = f" (@{rec.username})" if rec.username else ""
                    if self.sessions.is_web_locked(rec.user_id):
                        sess = "🌐 In Web UI"
                    elif rec.session_status == "active":
                        sess = f"🟢 Active ({rec.phone_masked})"
                    elif rec.session_status == "inactive":
                        sess = f"🟡 Inactive Vault ({rec.phone_masked})"
                    else:
                        sess = "⚪ No Session"
                    dl_now = self.active_downloads_for_user(rec.user_id)
                    activity = f"⬇️ Downloading ({dl_now})" if dl_now > 0 else "Idle"
                    lines.append(
                        f"• {role} **{name}**{uname} (`{rec.user_id}`)\n"
                        f"   └ {sess} | `{activity}` | 📥 `{rec.download_count}`"
                    )
            await event.reply("\n".join(lines))

        # ---------------- Status & Cancel ----------------
        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/status\b"))
        async def on_status(event: events.NewMessage.Event) -> None:
            if not self._is_authorized(event.sender_id) or not event.sender_id:
                await event.reply("🚫 Access Denied.")
                return

            await self._sync_sender_profile(event)
            user_rec = self.storage.get_user(event.sender_id)
            total_active = sum(len(tasks) for tasks in self._chat_tasks.values())
            chat_active = len(self._chat_tasks.get(event.chat_id, set()))
            logged_in = bool(user_rec and user_rec.has_session)
            target_ch = user_rec.target_chat_id if user_rec else None
            my_downloads = user_rec.download_count if user_rec else 0

            lines = [
                f"📊 **System Status (v{__version__})**",
                f"• Account Session: `{'Logged in ✅' if logged_in else 'Not logged in (/login)'}`",
                f"• Target Channel: `{target_ch or 'Current Chat (DM)'}`",
                f"• Your Downloads: `{my_downloads}` file(s)",
                f"• Active Jobs (this chat / total): `{chat_active}` / `{total_active}`",
                f"• Safety Limits: `Semaphore={self.settings.concurrent_io}` | `Buffer={self.settings.buffer_maxsize}`",
                f"• Acceleration: `C++={'ON' if is_native_io_available() else 'OFF'}` | "
                f"`Relay={'ON' if self.settings.enable_ram_relay else 'OFF'}` | "
                f"`cryptg={'ON' if _has_module('cryptg') else 'OFF'}` | "
                f"`uvloop={'ON' if _has_module('uvloop') else 'OFF'}`",
            ]

            if self._is_owner(event.sender_id):
                all_users = self.storage.list_users()
                auth_users = [u for u in all_users if u.is_authorized]
                active_sess_users = [u for u in all_users if u.session_status == "active"]
                inactive_sess_users = [u for u in all_users if u.session_status == "inactive"]
                total_dl_all = sum(u.download_count for u in all_users)
                log_ch = self.storage.get_effective_log_channel(self.settings.log_channel_id)

                lines.extend(
                    [
                        "",
                        "👑 **Admin Analytics**",
                        f"• Total Authorized Users: `{len(auth_users)}`",
                        f"• Active Sessions: `{len(active_sess_users)}` | Inactive Vault: `{len(inactive_sess_users)}`",
                        f"• Total Downloads (All Users): `{total_dl_all}` file(s)",
                        f"• Log Channel: `{log_ch or 'Disabled'}` | Web UI Port: `{self.settings.web_port}`",
                        "",
                        "📥 **User Activity & Downloads:**",
                    ]
                )
                if not all_users:
                    lines.append("_(No users yet)_")
                else:
                    for rec in all_users:
                        name = rec.account_name or "Unknown"
                        uname = f" (@{rec.username})" if rec.username else ""
                        if self.sessions.is_web_locked(rec.user_id):
                            icon = "🌐"
                        elif rec.session_status == "active":
                            icon = "🟢"
                        elif rec.session_status == "inactive":
                            icon = "🟡"
                        else:
                            icon = "⚪"
                        dl_now = self.active_downloads_for_user(rec.user_id)
                        dl_tag = f" | ⬇️ **DL:{dl_now}**" if dl_now > 0 else ""
                        lines.append(
                            f"• {icon} {name}{uname} [`{rec.user_id}`] — `{rec.download_count}` file(s){dl_tag}"
                        )

            await event.reply("\n".join(lines))

        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/cancel\b"))
        async def on_cancel(event: events.NewMessage.Event) -> None:
            if not self._is_authorized(event.sender_id):
                await event.reply("🚫 Access Denied.")
                return
            tasks = list(self._chat_tasks.get(event.chat_id, set()))
            if not tasks:
                await event.reply("ℹ️ လက်ရှိ ရပ်တန့်စရာ Download မရှိပါ။")
                return
            for task in tasks:
                task.cancel()
            await event.reply(f"🛑 လက်ရှိ လုပ်ဆောင်နေသော `{len(tasks)}` ခုကို ရပ်တန့်နေပါသည်...")

        # ---------------- Batch Command ----------------
        @self.bot_client.on(events.NewMessage(incoming=True, pattern=r"^/batch\b"))
        async def on_batch(event: events.NewMessage.Event) -> None:
            if not self._is_authorized(event.sender_id) or not event.sender_id:
                await event.reply("🚫 Access Denied.")
                return

            parts = (event.raw_text or "").split()
            if len(parts) < 3:
                await event.reply(
                    "**Batch အသုံးပြုနည်း နမူနာ:**\n"
                    "• `/batch <start_link> <end_link>`\n"
                    "• `/batch <start_link> <count>`\n\n"
                    "**နမူနာ:**\n"
                    "`/batch https://t.me/c/1880765707/100 https://t.me/c/1880765707/120`\n"
                    "`/batch https://t.me/c/1880765707/100 15`"
                )
                return

            start_parsed = parse_message_link(parts[1])
            if not start_parsed:
                await event.reply("❌ ပထမ Link မှားယွင်းနေပါသည်။ Telegram Message Link ထည့်ပါ။")
                return

            end_arg = parts[2]
            if end_arg.isdigit():
                count = int(end_arg)
                if count < 1:
                    await event.reply("❌ အရေအတွက်သည် အနည်းဆုံး 1 ဖြစ်ရပါမည်။")
                    return
                end_id = start_parsed.message_id + count - 1
            else:
                end_parsed = parse_message_link(end_arg)
                if not end_parsed:
                    await event.reply("❌ ဒုတိယနေရာတွင် End Link သို့မဟုတ် အရေအတွက် ဂဏန်းထည့်ပါ။")
                    return
                if end_parsed.entity_ref != start_parsed.entity_ref:
                    await event.reply("❌ Start Link နှင့် End Link သည် Channel/Group တစ်ခုတည်းမှ ဖြစ်ရပါမည်။")
                    return
                end_id = end_parsed.message_id

            start_id = min(start_parsed.message_id, end_id)
            final_end_id = max(start_parsed.message_id, end_id)
            span = final_end_id - start_id + 1

            if span > self.settings.max_batch_size:
                await event.reply(
                    f"❌ တစ်ကြိမ်လျှင် အများဆုံး `{self.settings.max_batch_size}` ခုအထိသာ ဆွဲနိုင်ပါသည် (ယခု `{span}` ခု ဖြစ်နေပါသည်)။"
                )
                return

            task = asyncio.create_task(
                self._process_batch_request(event, start_parsed, start_id, final_end_id),
                name=f"batch-{event.chat_id}-{start_id}-{final_end_id}",
            )
            self._track_task(event.chat_id, event.sender_id, task)

        # ---------------- Catch-All: Login Input & Single Links ----------------
        @self.bot_client.on(events.NewMessage(incoming=True))
        async def on_message(event: events.NewMessage.Event) -> None:
            text = (event.raw_text or "").strip()
            if not text or not event.sender_id:
                return

            if self.sessions.has_active_login(event.sender_id):
                if text.startswith("/cancel_login"):
                    return
                await self.sessions.handle_login_input(event)
                return

            if text.startswith("/"):
                return

            if not self._is_authorized(event.sender_id):
                await event.reply(
                    "🚫 **Access Denied (အသုံးပြုခွင့် မရှိပါ)**\n"
                    f"🆔 Your User ID: `{event.sender_id}`"
                )
                return

            parsed = parse_message_link(text)
            if not parsed:
                await event.reply(
                    "ℹ️ Telegram Post Link ပို့ပါ (သို့) အသုံးပြုနည်းကြည့်ရန် `/start` ကို နှိပ်ပါ။"
                )
                return

            task = asyncio.create_task(
                self._process_link_request(event, parsed),
                name=f"req-{event.chat_id}-{parsed.message_id}",
            )
            self._track_task(event.chat_id, event.sender_id, task)

    # ---------------- Core Transfer Helpers ----------------
    async def _prepare_single_item(
        self,
        index: int,
        message: Message,
        user_client: TelegramClient,
        tracker: ProgressTracker,
    ) -> UploadedMedia:
        file_name = extract_filename(message)

        async def on_dl(current: int, total: int) -> None:
            await tracker.update_download(index, current, total)

        async def on_ul(current: int, total: int) -> None:
            await tracker.update_upload(index, current, total)

        async with self._io_semaphore:
            can_relay = (
                self.settings.enable_ram_relay
                and message.document is not None
                and (message.document.size or 0) > BIG_FILE_THRESHOLD
            )
            if can_relay:
                try:
                    uploaded_file, uploaded_thumb = await asyncio.gather(
                        fast_relay_transfer(
                            user_client,
                            self.bot_client,
                            message,
                            file_name,
                            workers=self.settings.transfer_workers,
                            buffer_maxsize=self.settings.buffer_maxsize,
                            dl_progress_cb=on_dl,
                            ul_progress_cb=on_ul,
                        ),
                        transfer_thumbnail(message, user_client, self.bot_client),
                    )
                    await tracker.mark_item_done(index)
                    return UploadedMedia(
                        index=index,
                        message=message,
                        local_path=None,
                        uploaded_file=uploaded_file,
                        uploaded_thumb=uploaded_thumb,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    LOG.warning(
                        "Zero-Disk RAM relay failed for msg %s (%s); falling back to C++ disk I/O",
                        message.id,
                        exc,
                    )

            local_path = temp_path_for(message, index, self.settings.tmp_download_dir)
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
                        buffer_maxsize=self.settings.buffer_maxsize,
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
        user_id: int,
        account_name: str,
        username: Optional[str],
        source_ref: str,
        header_prefix: str = "",
    ) -> tuple[int, int]:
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
                sent_msgs = await send_single_media(self.bot_client, destination, item, caption_source)
                sent_count = 1
            else:
                uploaded_items = await self._upload_album(media_messages, user_client, tracker)
                if not uploaded_items:
                    raise RuntimeError("All media items in the album failed to transfer.")

                await status.edit(
                    f"{prefix}🚀 Delivering album ({len(uploaded_items)}/{len(media_messages)} items)..."
                )
                sent_msgs = await send_album_media(
                    self.bot_client,
                    destination,
                    uploaded_items,
                    caption_source,
                )
                sent_count = len(uploaded_items)

            self.storage.increment_downloads(user_id, sent_count)
            log_channel = self.storage.get_effective_log_channel(self.settings.log_channel_id)
            if log_channel and sent_msgs:
                await post_to_admin_log(
                    bot_client=self.bot_client,
                    log_channel=log_channel,
                    sent_messages=sent_msgs,
                    user_id=user_id,
                    username=username,
                    account_name=account_name,
                    source_ref=source_ref,
                )

            return (sent_count, len(media_messages))
        finally:
            await cleanup_uploads(uploaded_items)

    # ---------------- Request Handlers ----------------
    async def _process_link_request(
        self,
        event: events.NewMessage.Event,
        parsed: ParsedLink,
    ) -> None:
        status = await event.reply("🔍 Link ကို စစ်ဆေးနေပါသည်...")
        try:
            assert event.sender_id is not None
            user_id = event.sender_id
            account_name, username = await self._sync_sender_profile(event)
            user_client = await self.sessions.get_client(user_id)

            target_chat = self.storage.get_target_chat(user_id)
            destination = target_chat if target_chat is not None else event.chat_id

            entity = await with_flood_retry(
                lambda: user_client.get_entity(parsed.entity_ref),
                f"resolve {parsed.entity_ref}",
            )
            if not is_chat_allowed(entity, parsed, self.settings):
                await status.edit("❌ ဤ Chat သည် `ALLOWED_CHAT_IDS` စာရင်းထဲတွင် မပါဝင်ပါ။")
                return

            await status.edit("📥 Message အချက်အလက် ရယူနေပါသည်...")
            target = await fetch_target_message(user_client, entity, parsed.message_id)
            messages = await collect_album_or_single(user_client, entity, target)

            sent, expected = await self._transfer_unit(
                messages=messages,
                user_client=user_client,
                destination=destination,
                status=status,
                user_id=user_id,
                account_name=account_name,
                username=username,
                source_ref=parsed.original,
            )
            dest_note = f" → Target Channel (`{target_chat}`)" if target_chat is not None else ""
            if sent < expected:
                await status.edit(f"⚠️ ပြီးစီးပါပြီ (`{sent}/{expected}` ဖိုင် ပို့နိုင်ခဲ့သည်){dest_note}")
            else:
                await status.edit(f"✅ ပြီးစီးပါပြီ!{dest_note}")

        except asyncio.CancelledError:
            LOG.info("Transfer cancelled for %s", parsed.original)
            try:
                await status.edit("🛑 ဒေါင်းလုဒ်ကို ရပ်တန့်လိုက်ပါပြီ။")
            except Exception:
                pass
            raise
        except (SessionRequiredError, SessionLockedInWebError) as exc:
            await status.edit(f"🔐 {exc}")
        except FloodWaitError as exc:
            LOG.exception("FloodWait exhausted for %s", parsed.original)
            await status.edit(f"⏳ Telegram Rate-Limit ကြောင့် `{exc.seconds}s` စောင့်ရပါမည်။")
        except LookupError as exc:
            await status.edit(f"❌ {exc}")
        except RPCError as exc:
            LOG.exception("Telegram RPC error for %s", parsed.original)
            await status.edit(f"❌ Telegram RPC Error: `{exc.__class__.__name__}`")
        except Exception as exc:
            LOG.exception("Unexpected error for %s", parsed.original)
            await status.edit(f"❌ Error: `{str(exc)[:180]}`")

    async def _process_batch_request(
        self,
        event: events.NewMessage.Event,
        start_parsed: ParsedLink,
        start_id: int,
        end_id: int,
    ) -> None:
        status = await event.reply(f"📦 Batch ပြင်ဆင်နေပါသည် (`{start_id}` → `{end_id}`)...")
        sent_units = 0
        failed_units = 0

        try:
            assert event.sender_id is not None
            user_id = event.sender_id
            account_name, username = await self._sync_sender_profile(event)
            user_client = await self.sessions.get_client(user_id)

            target_chat = self.storage.get_target_chat(user_id)
            destination = target_chat if target_chat is not None else event.chat_id

            entity = await with_flood_retry(
                lambda: user_client.get_entity(start_parsed.entity_ref),
                f"resolve batch {start_parsed.entity_ref}",
            )
            if not is_chat_allowed(entity, start_parsed, self.settings):
                await status.edit("❌ ဤ Chat သည် `ALLOWED_CHAT_IDS` စာရင်းထဲတွင် မပါဝင်ပါ။")
                return

            await status.edit(f"📥 Message `{start_id}` မှ `{end_id}` အထိ စစ်ဆေးနေပါသည်...")
            units = await collect_batch_units(user_client, entity, start_id, end_id)
            if not units:
                await status.edit("ℹ️ သတ်မှတ်ထားသော အကွာအဝေးအတွင်း ဒေါင်းစရာ Post မတွေ့ပါ။")
                return

            total_units = len(units)
            for idx, unit_msgs in enumerate(units, start=1):
                msg_id = unit_msgs[0].id
                header = f"📦 **Batch [{idx}/{total_units}]** (msg `{msg_id}`)"
                source_ref = (
                    f"https://t.me/c/{start_parsed.private_link_chat_id}/{msg_id}"
                    if start_parsed.private_link_chat_id is not None
                    else f"https://t.me/{start_parsed.entity_ref}/{msg_id}"
                )
                try:
                    await self._transfer_unit(
                        messages=unit_msgs,
                        user_client=user_client,
                        destination=destination,
                        status=status,
                        user_id=user_id,
                        account_name=account_name,
                        username=username,
                        source_ref=source_ref,
                        header_prefix=header,
                    )
                    sent_units += 1
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    failed_units += 1
                    LOG.warning(
                        "Batch item %s/%s (msg %s) failed: %s",
                        idx,
                        total_units,
                        msg_id,
                        exc,
                    )

                if idx < total_units and self.settings.batch_delay_seconds > 0:
                    await asyncio.sleep(self.settings.batch_delay_seconds)

            dest_note = f"\n📢 Target Channel: `{target_chat}`" if target_chat is not None else ""
            await status.edit(
                f"✅ **Batch ပြီးစီးပါပြီ!**\n"
                f"• အောင်မြင်: `{sent_units}` post(s)\n"
                f"• မအောင်မြင်: `{failed_units}` post(s){dest_note}"
            )

        except asyncio.CancelledError:
            LOG.info("Batch %s-%s cancelled after %s sent", start_id, end_id, sent_units)
            try:
                await status.edit(
                    f"🛑 **Batch ရပ်တန့်လိုက်ပါပြီ**\n"
                    f"• ရပ်တန့်မီ ပြီးစီးခဲ့သည်: `{sent_units}` post(s)\n"
                    f"• မအောင်မြင်: `{failed_units}` post(s)"
                )
            except Exception:
                pass
            raise
        except (SessionRequiredError, SessionLockedInWebError) as exc:
            await status.edit(f"🔐 {exc}")
        except FloodWaitError as exc:
            await status.edit(
                f"⏳ Telegram FloodWait (`{exc.seconds}s`) ကြောင့် Batch ရပ်သွားပါသည်။ (`{sent_units}` ခု ပို့ပြီး)"
            )
        except RPCError as exc:
            LOG.exception("Batch RPC error")
            await status.edit(f"❌ Telegram RPC Error: `{exc.__class__.__name__}`")
        except Exception as exc:
            LOG.exception("Batch unexpected error")
            await status.edit(f"❌ Batch Error: `{str(exc)[:180]}`")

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
            await self.webui.start()

            me = await self.bot_client.get_me()
            log_ch = self.storage.get_effective_log_channel(self.settings.log_channel_id)
            LOG.info("Bot v%s online as @%s", __version__, getattr(me, "username", None) or me.id)
            LOG.info(
                "Tuning: CONCURRENT_IO=%s, BUFFER_MAXSIZE=%s, WORKERS=%s, LOG_CHANNEL=%s, "
                "WEB_PORT=%s, native_io=%s, ram_relay=%s, cryptg=%s, uvloop=%s",
                self.settings.concurrent_io,
                self.settings.buffer_maxsize,
                self.settings.transfer_workers,
                log_ch,
                self.settings.web_port if self.settings.web_enabled else "OFF",
                is_native_io_available(),
                self.settings.enable_ram_relay,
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
            await self.webui.stop()

            all_tasks = [t for tasks in self._chat_tasks.values() for t in tasks if not t.done()]
            for task in all_tasks:
                task.cancel()
            if all_tasks:
                await asyncio.gather(*all_tasks, return_exceptions=True)

            await self.sessions.disconnect_all()
            await self.bot_client.disconnect()
            self.storage.close()
            LOG.info("Shutdown complete.")