from __future__ import annotations

import asyncio
import logging
import re
import time
from dataclasses import dataclass, field

from telethon import TelegramClient, events
from telethon.errors import (
    FloodWaitError,
    PasswordHashInvalidError,
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
    PhoneNumberInvalidError,
    SessionPasswordNeededError,
)
from telethon.sessions import StringSession

from archiver.config import Settings
from archiver.storage import UserStorage

LOG = logging.getLogger(__name__)

LOGIN_TIMEOUT_SECONDS = 300.0


class SessionRequiredError(RuntimeError):
    """Raised when a user tries to archive content before logging in via /login."""


class SessionLockedInWebError(RuntimeError):
    """Raised when a user's session is exclusively locked by the Admin Web UI."""


@dataclass
class _LoginFlow:
    stage: str  # "phone" | "code" | "password"
    client: TelegramClient
    phone: str = ""
    phone_code_hash: str = ""
    updated_at: float = field(default_factory=time.monotonic)


class SessionManager:
    """Manages per-user Telethon sessions with Exclusive Web UI Locking & Soft-Logout Vault."""

    def __init__(self, settings: Settings, storage: UserStorage) -> None:
        self._settings = settings
        self._storage = storage
        self._clients: dict[int, TelegramClient] = {}
        self._locks: dict[int, asyncio.Lock] = {}
        self._flows: dict[int, _LoginFlow] = {}
        self._web_locked_users: set[int] = set()

    def _lock_for(self, user_id: int) -> asyncio.Lock:
        lock = self._locks.get(user_id)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[user_id] = lock
        return lock

    def is_web_locked(self, user_id: int) -> bool:
        return user_id in self._web_locked_users

    def web_locked_user_ids(self) -> set[int]:
        return set(self._web_locked_users)

    async def lock_for_web(self, user_id: int) -> TelegramClient:
        """
        Disconnect any bot-side client for user_id, acquire exclusive Web UI lock,
        and open a single TelegramClient (works for BOTH 'active' and 'inactive' sessions).
        """
        async with self._lock_for(user_id):
            old = self._clients.pop(user_id, None)
            if old is not None:
                try:
                    await old.disconnect()
                except Exception:
                    pass

            session_str = self._storage.get_session(user_id, include_inactive=True)
            if not session_str:
                raise SessionRequiredError(f"User {user_id} တွင် သိမ်းထားသော Session မရှိပါ။")

            client = TelegramClient(
                StringSession(session_str),
                self._settings.api_id,
                self._settings.api_hash,
            )
            await client.connect()
            if not await client.is_user_authorized():
                await client.disconnect()
                self._storage.hard_clear_session(user_id)
                self._web_locked_users.discard(user_id)
                raise SessionRequiredError(
                    f"User {user_id} ၏ Telegram Session သည် Telegram ဘက်မှ Revoke/Expired ဖြစ်သွားပါပြီ။"
                )

            self._clients[user_id] = client
            self._web_locked_users.add(user_id)
            LOG.info("Session for user %s locked exclusively for Admin Web UI", user_id)
            return client

    async def unlock_from_web(self, user_id: int) -> bool:
        """Release Web UI lock and disconnect client so bot-side tasks can resume safely."""
        async with self._lock_for(user_id):
            was_locked = user_id in self._web_locked_users
            self._web_locked_users.discard(user_id)
            client = self._clients.pop(user_id, None)
            if client is not None:
                try:
                    await client.disconnect()
                except Exception:
                    pass
            if was_locked:
                LOG.info("Session for user %s released from Admin Web UI", user_id)
            return was_locked

    async def get_web_client(self, user_id: int) -> TelegramClient:
        """Return the active TelegramClient currently locked by the Admin Web UI."""
        if user_id not in self._web_locked_users:
            raise SessionLockedInWebError("Session is not locked in Web UI. Select the user again.")
        return await self._connect_client_internal(user_id, include_inactive=True)

    async def get_client(self, user_id: int) -> TelegramClient:
        """Return a connected TelegramClient for normal Bot commands (blocked during Web UI lock)."""
        if user_id in self._web_locked_users:
            raise SessionLockedInWebError(
                "⏳ လက်ရှိ အမှားအယွင်းဖြစ်သွားပုံရသည်။ ခဏအကြာမှ ပြန်စမ်းကြည့်ပါ။"
            )
        return await self._connect_client_internal(user_id, include_inactive=False)

    async def _connect_client_internal(
        self,
        user_id: int,
        *,
        include_inactive: bool,
    ) -> TelegramClient:
        async with self._lock_for(user_id):
            existing = self._clients.get(user_id)
            if existing is not None:
                if not existing.is_connected():
                    await existing.connect()
                if await existing.is_user_authorized():
                    return existing
                await existing.disconnect()
                self._clients.pop(user_id, None)

            session_str = self._storage.get_session(user_id, include_inactive=include_inactive)
            if not session_str:
                raise SessionRequiredError(
                    "သင် Account Login မဝင်ရသေးပါ။ `/login` ကို အရင်နှိပ်ပြီး ဝင်ပေးပါ။"
                )

            client = TelegramClient(
                StringSession(session_str),
                self._settings.api_id,
                self._settings.api_hash,
            )
            await client.connect()
            if not await client.is_user_authorized():
                await client.disconnect()
                self._storage.hard_clear_session(user_id)
                self._web_locked_users.discard(user_id)
                raise SessionRequiredError(
                    "သင့် Telegram Session သက်တမ်းကုန်သွားပါပြီ။ `/login` ဖြင့် ပြန်ဝင်ပေးပါ။"
                )

            self._clients[user_id] = client
            return client

    async def force_disconnect(self, user_id: int, *, clear_web_lock: bool = False) -> None:
        """Disconnect active client socket without deleting stored StringSession."""
        async with self._lock_for(user_id):
            if clear_web_lock:
                self._web_locked_users.discard(user_id)
            client = self._clients.pop(user_id, None)
            if client is not None:
                try:
                    await client.disconnect()
                except Exception:
                    pass

    def has_active_login(self, user_id: int) -> bool:
        flow = self._flows.get(user_id)
        if not flow:
            return False
        if time.monotonic() - flow.updated_at > LOGIN_TIMEOUT_SECONDS:
            asyncio.create_task(self.cancel_login(user_id))
            return False
        return True

    async def login_with_session_string(
        self,
        event: events.NewMessage.Event,
        session_str: str,
    ) -> None:
        user_id = event.sender_id
        assert user_id is not None

        try:
            await event.delete()
        except Exception:
            pass

        if not event.is_private:
            await event.respond(
                "🔒 လုံခြုံရေးအရ StringSession ကို Bot ရဲ့ Private Chat (DM) ထဲမှာပဲ ပို့ပါ။"
            )
            return

        cleaned = session_str.strip()
        status = await event.respond("🔄 StringSession ကို စစ်ဆေးချိတ်ဆက်နေပါသည်...")

        try:
            string_sess = StringSession(cleaned)
        except Exception:
            await status.edit("❌ Telethon StringSession ပုံစံ မှားယွင်းနေပါသည်။")
            return

        client = TelegramClient(
            string_sess,
            self._settings.api_id,
            self._settings.api_hash,
        )
        try:
            await client.connect()
            if not await client.is_user_authorized():
                await client.disconnect()
                await status.edit(
                    "❌ ဤ StringSession သည် သက်တမ်းကုန်နေပါပြီ (သို့) API_ID/API_HASH မတူညီပါ။"
                )
                return

            me = await client.get_me()
            display_name = (
                " ".join(
                    part
                    for part in (getattr(me, "first_name", ""), getattr(me, "last_name", ""))
                    if part
                )
                or str(me.id)
            )
            username = getattr(me, "username", None)
            phone = getattr(me, "phone", "") or "SessionLogin"
            if phone != "SessionLogin" and not phone.startswith("+"):
                phone = f"+{phone}"

            await self.cancel_login(user_id)
            async with self._lock_for(user_id):
                self._web_locked_users.discard(user_id)
                old = self._clients.pop(user_id, None)
                if old is not None:
                    await old.disconnect()
                self._clients[user_id] = client
                self._storage.set_session(
                    user_id,
                    cleaned,
                    phone,
                    account_name=display_name,
                    username=username,
                )

            username_str = f" (@{username})" if username else ""
            LOG.info("User %s logged in via StringSession as %s%s", user_id, display_name, username_str)
            await status.edit(
                f"✅ **StringSession Login အောင်မြင်ပါပြီ!**\n"
                f"👤 Account: **{display_name}**{username_str}\n\n"
                "ယခု Telegram Post Link များ (သို့) `/batch` ကို စတင်အသုံးပြုနိုင်ပါပြီ။"
            )
        except Exception as exc:
            try:
                await client.disconnect()
            except Exception:
                pass
            await status.edit(f"❌ StringSession ချိတ်ဆက်မရပါ: `{exc}`")

    async def export_session(self, event: events.NewMessage.Event) -> None:
        user_id = event.sender_id
        assert user_id is not None

        if not event.is_private:
            await event.reply("🔒 လုံခြုံရေးအရ `/export_session` ကို Private Chat (DM) ထဲမှာပဲ သုံးပါ။")
            return

        session_str = self._storage.get_session(user_id, include_inactive=False)
        if not session_str:
            await event.reply("ℹ️ သင်သည် လက်ရှိ Login ဝင်ထားခြင်း မရှိသေးပါ။")
            return

        await event.reply(
            "🔑 **သင်၏ Telethon StringSession:**\n\n"
            f"`{session_str}`\n\n"
            "⚠️ _ဤ String ကို မည်သူ့ကိုမျှ မမျှဝေပါနှင့်။_"
        )

    async def start_login(self, event: events.NewMessage.Event) -> None:
        user_id = event.sender_id
        assert user_id is not None

        if not event.is_private:
            await event.reply(
                "🔒 လုံခြုံရေးအရ `/login` ကို Bot ရဲ့ Private Chat (DM) ထဲမှာပဲ အသုံးပြုပါ။"
            )
            return

        await self.cancel_login(user_id)

        client = TelegramClient(
            StringSession(),
            self._settings.api_id,
            self._settings.api_hash,
        )
        await client.connect()
        self._flows[user_id] = _LoginFlow(stage="phone", client=client)

        await event.reply(
            "📱 **Telegram Login (အဆင့် ၁/၃)**\n\n"
            "• **ဖုန်းနံပါတ်ဖြင့် ဝင်ရန်:** `+959123456789` ပုံစံအတိုင်း ပို့ပေးပါ\n"
            "• **StringSession ရှိပြီးသားဆိုပါက:** StringSession စာသားကို တိုက်ရိုက် Paste လုပ်ပြီး ပို့ပေးပါ\n\n"
            "ပယ်ဖျက်လိုပါက `/cancel_login` ကို ရိုက်ပါ။"
        )

    async def cancel_login(self, user_id: int) -> bool:
        flow = self._flows.pop(user_id, None)
        if not flow:
            return False
        try:
            await flow.client.disconnect()
        except Exception:
            pass
        return True

    async def handle_login_input(self, event: events.NewMessage.Event) -> None:
        user_id = event.sender_id
        assert user_id is not None

        flow = self._flows.get(user_id)
        if not flow:
            return
        flow.updated_at = time.monotonic()
        text = (event.raw_text or "").strip()

        if flow.stage == "phone":
            if len(text) > 100 and not text.startswith("+") and " " not in text:
                await self.login_with_session_string(event, text)
                return
            await self._handle_phone_step(event, flow, text)
        elif flow.stage == "code":
            await self._handle_code_step(event, flow, text)
        elif flow.stage == "password":
            await self._handle_password_step(event, flow, text)

    async def _handle_phone_step(
        self,
        event: events.NewMessage.Event,
        flow: _LoginFlow,
        text: str,
    ) -> None:
        phone = re.sub(r"[\s\-()]", "", text)
        if not re.fullmatch(r"\+?\d{7,15}", phone):
            await event.reply(
                "❌ ဖုန်းနံပါတ် (သို့) StringSession ပုံစံမှားနေပါသည်။\n"
                "ဥပမာ - `+959123456789` (သို့ `/cancel_login`)"
            )
            return
        if not phone.startswith("+"):
            phone = f"+{phone}"

        try:
            sent = await flow.client.send_code_request(phone)
        except PhoneNumberInvalidError:
            await event.reply("❌ Telegram က ဤဖုန်းနံပါတ်ကို လက်မခံပါ။ ပြန်စစ်ပြီး ထပ်ပို့ပါ။")
            return
        except FloodWaitError as exc:
            await self.cancel_login(event.sender_id)
            await event.reply(f"⏳ Telegram Rate-Limit ကြောင့် `{exc.seconds}s` စောင့်ပြီးမှ ပြန်ကြိုးစားပါ။")
            return
        except Exception as exc:
            await self.cancel_login(event.sender_id)
            await event.reply(f"❌ OTP ပို့မရပါ: `{exc}`")
            return

        flow.phone = phone
        flow.phone_code_hash = sent.phone_code_hash
        flow.stage = "code"

        await event.reply(
            "🔑 **Telegram Login (အဆင့် ၂/၃)**\n\n"
            "Telegram ထဲသို့ ဝင်လာသော OTP Code ကို **ဂဏန်းတစ်လုံးချင်း Space ခြားပြီး** ရိုက်ပို့ပါ\n"
            "(ဥပမာ - `1 2 3 4 5`)။\n\n"
            "⚠️ _Space မခြားဘဲ တိုက်ရိုက်ပို့ပါက Telegram က OTP ကို ချက်ချင်း Expire လုပ်ပစ်ပါမည်။_"
        )

    async def _handle_code_step(
        self,
        event: events.NewMessage.Event,
        flow: _LoginFlow,
        text: str,
    ) -> None:
        code = re.sub(r"\D", "", text)
        try:
            await event.delete()
        except Exception:
            pass

        if len(code) < 4:
            await event.reply("❌ OTP ပုံစံမှားနေပါသည်။ Space ခြားပြီး ပြန်ပို့ပါ (ဥပမာ - `1 2 3 4 5`)။")
            return

        try:
            await flow.client.sign_in(
                phone=flow.phone,
                code=code,
                phone_code_hash=flow.phone_code_hash,
            )
        except SessionPasswordNeededError:
            flow.stage = "password"
            await event.reply(
                "🔐 **Telegram Login (အဆင့် ၃/၃ — 2FA Password)**\n\n"
                "သင့်အကောင့်တွင် Two-Step Verification ခံထားပါသည်။ 2FA Password ကို ရိုက်ပို့ပေးပါ။\n"
                "_(လုံခြုံရေးအရ သင်ပို့လိုက်သော စာကို ချက်ချင်း ပြန်ဖျက်ပေးပါမည်။)_"
            )
            return
        except PhoneCodeInvalidError:
            await event.reply("❌ OTP Code မှားနေပါသည်။ Space ခြားပြီး ပြန်ရိုက်ပို့ပါ (ဥပမာ - `1 2 3 4 5`)။")
            return
        except PhoneCodeExpiredError:
            await self.cancel_login(event.sender_id)
            await event.reply("⌛ OTP သက်တမ်းကုန်သွားပါပြီ။ `/login` ကို ပြန်နှိပ်ပြီး အစမှ ပြန်ဝင်ပါ။")
            return
        except FloodWaitError as exc:
            await self.cancel_login(event.sender_id)
            await event.reply(f"⏳ `{exc.seconds}s` စောင့်ပြီးမှ ပြန်ကြိုးစားပါ။")
            return
        except Exception as exc:
            await self.cancel_login(event.sender_id)
            await event.reply(f"❌ Login မအောင်မြင်ပါ: `{exc}`")
            return

        await self._finalize_login(event, flow)

    async def _handle_password_step(
        self,
        event: events.NewMessage.Event,
        flow: _LoginFlow,
        password: str,
    ) -> None:
        try:
            await event.delete()
        except Exception:
            pass

        try:
            await flow.client.sign_in(password=password)
        except PasswordHashInvalidError:
            await event.reply("❌ 2FA Password မှားနေပါသည်။ ပြန်ရိုက်ပို့ပါ (သို့ `/cancel_login`)။")
            return
        except FloodWaitError as exc:
            await self.cancel_login(event.sender_id)
            await event.reply(f"⏳ `{exc.seconds}s` စောင့်ပြီးမှ ပြန်ကြိုးစားပါ။")
            return
        except Exception as exc:
            await self.cancel_login(event.sender_id)
            await event.reply(f"❌ 2FA Login မအောင်မြင်ပါ: `{exc}`")
            return

        await self._finalize_login(event, flow)

    async def _finalize_login(
        self,
        event: events.NewMessage.Event,
        flow: _LoginFlow,
    ) -> None:
        user_id = event.sender_id
        assert user_id is not None

        self._flows.pop(user_id, None)
        session_str = flow.client.session.save()
        me = await flow.client.get_me()

        display_name = (
            " ".join(
                part
                for part in (getattr(me, "first_name", ""), getattr(me, "last_name", ""))
                if part
            )
            or str(me.id)
        )
        username = getattr(me, "username", None)

        async with self._lock_for(user_id):
            self._web_locked_users.discard(user_id)
            old = self._clients.pop(user_id, None)
            if old is not None:
                await old.disconnect()
            self._clients[user_id] = flow.client
            self._storage.set_session(
                user_id,
                session_str,
                flow.phone,
                account_name=display_name,
                username=username,
            )

        username_str = f" (@{username})" if username else ""
        LOG.info("User %s logged in as %s%s", user_id, display_name, username_str)

        await event.reply(
            f"✅ **Login အောင်မြင်ပါပြီ!**\n"
            f"👤 Account: **{display_name}**{username_str}\n\n"
            "ယခု Telegram Post Link များ (သို့) `/batch` ကို စတင်အသုံးပြုနိုင်ပါပြီ။"
        )

    async def logout(self, user_id: int, *, hard: bool = False) -> bool:
        """
        User /logout (hard=False): disconnect bot-side client and move session to 'inactive'
        so Admin Web UI can still inspect it later.
        """
        await self.cancel_login(user_id)
        async with self._lock_for(user_id):
            had_active = self._storage.get_session(user_id, include_inactive=False) is not None
            if hard:
                self._web_locked_users.discard(user_id)
                client = self._clients.pop(user_id, None)
                if client is not None:
                    try:
                        await client.disconnect()
                    except Exception:
                        pass
                self._storage.hard_clear_session(user_id)
                return had_active or client is not None

            # Soft-logout: if Admin is not currently inspecting in Web UI, close socket cleanly
            if user_id not in self._web_locked_users:
                client = self._clients.pop(user_id, None)
                if client is not None:
                    try:
                        await client.disconnect()
                    except Exception:
                        pass
            changed = self._storage.soft_clear_session(user_id)
            return had_active or changed

    def active_session_count(self) -> int:
        return len(self._clients)

    async def disconnect_all(self) -> None:
        self._web_locked_users.clear()
        flow_clients = [flow.client for flow in self._flows.values()]
        self._flows.clear()
        user_clients = list(self._clients.values())
        self._clients.clear()
        await asyncio.gather(
            *(c.disconnect() for c in (*flow_clients, *user_clients)),
            return_exceptions=True,
        )