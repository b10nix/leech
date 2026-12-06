from __future__ import annotations

import asyncio
import logging
import re
import time
from dataclasses import dataclass, field
from typing import Optional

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


@dataclass
class _LoginFlow:
    stage: str  # "phone" | "code" | "password"
    client: TelegramClient
    phone: str = ""
    phone_code_hash: str = ""
    updated_at: float = field(default_factory=time.monotonic)


class SessionManager:
    """Manages per-user Telethon user-client sessions and interactive in-bot login flows."""

    def __init__(self, settings: Settings, storage: UserStorage) -> None:
        self._settings = settings
        self._storage = storage
        self._clients: dict[int, TelegramClient] = {}
        self._locks: dict[int, asyncio.Lock] = {}
        self._flows: dict[int, _LoginFlow] = {}

    def _lock_for(self, user_id: int) -> asyncio.Lock:
        lock = self._locks.get(user_id)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[user_id] = lock
        return lock

    def has_active_login(self, user_id: int) -> bool:
        flow = self._flows.get(user_id)
        if not flow:
            return False
        if time.monotonic() - flow.updated_at > LOGIN_TIMEOUT_SECONDS:
            asyncio.create_task(self.cancel_login(user_id))
            return False
        return True

    async def get_client(self, user_id: int) -> TelegramClient:
        """Return a connected, authorized user TelegramClient for user_id."""
        async with self._lock_for(user_id):
            existing = self._clients.get(user_id)
            if existing is not None:
                if not existing.is_connected():
                    await existing.connect()
                if await existing.is_user_authorized():
                    return existing
                await existing.disconnect()
                self._clients.pop(user_id, None)

            session_str = self._storage.get_session(user_id)
            if not session_str:
                raise SessionRequiredError("You are not logged in yet. Run `/login` first.")

            client = TelegramClient(
                StringSession(session_str),
                self._settings.api_id,
                self._settings.api_hash,
            )
            await client.connect()
            if not await client.is_user_authorized():
                await client.disconnect()
                self._storage.clear_session(user_id)
                raise SessionRequiredError(
                    "Your saved Telegram session expired or was revoked. Run `/login` again."
                )

            self._clients[user_id] = client
            return client

    async def start_login(self, event: events.NewMessage.Event) -> None:
        user_id = event.sender_id
        assert user_id is not None

        if not event.is_private:
            await event.reply("🔒 For security, please use `/login` in a private chat with the bot.")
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
            "📱 **Telegram Login (Step 1/3)**\n\n"
            "Send your phone number in international format (e.g. `+959123456789`).\n"
            "Send `/cancel_login` anytime to abort."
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
            await event.reply("❌ Invalid phone format. Example: `+959123456789` (or `/cancel_login`).")
            return
        if not phone.startswith("+"):
            phone = f"+{phone}"

        try:
            sent = await flow.client.send_code_request(phone)
        except PhoneNumberInvalidError:
            await event.reply("❌ Telegram rejected that phone number. Check it and try again.")
            return
        except FloodWaitError as exc:
            await self.cancel_login(event.sender_id)
            await event.reply(f"⏳ Telegram rate-limited login for `{exc.seconds}s`. Try again later.")
            return
        except Exception as exc:
            await self.cancel_login(event.sender_id)
            await event.reply(f"❌ Failed to send OTP: `{exc}`")
            return

        flow.phone = phone
        flow.phone_code_hash = sent.phone_code_hash
        flow.stage = "code"

        await event.reply(
            "🔑 **Telegram Login (Step 2/3)**\n\n"
            "Enter the OTP code you received from Telegram **WITH SPACES** between digits "
            "(for example: `1 2 3 4 5`).\n\n"
            "⚠️ _If you send the code without spaces, Telegram automatically expires it!_"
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
            await event.reply("❌ Invalid OTP format. Send digits with spaces, e.g. `1 2 3 4 5`.")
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
                "🔐 **Telegram Login (Step 3/3 — 2FA)**\n\n"
                "Your account has Two-Step Verification enabled. Send your cloud password.\n"
                "_(Your message will be deleted immediately after reading.)_"
            )
            return
        except PhoneCodeInvalidError:
            await event.reply("❌ Wrong OTP code. Try entering it again with spaces (e.g. `1 2 3 4 5`).")
            return
        except PhoneCodeExpiredError:
            await self.cancel_login(event.sender_id)
            await event.reply("⌛ OTP expired. Run `/login` again and send the new code with spaces.")
            return
        except FloodWaitError as exc:
            await self.cancel_login(event.sender_id)
            await event.reply(f"⏳ Rate-limited for `{exc.seconds}s`. Try again later.")
            return
        except Exception as exc:
            await self.cancel_login(event.sender_id)
            await event.reply(f"❌ Login failed: `{exc}`")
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
            await event.reply("❌ Wrong 2FA password. Try again or send `/cancel_login`.")
            return
        except FloodWaitError as exc:
            await self.cancel_login(event.sender_id)
            await event.reply(f"⏳ Rate-limited for `{exc.seconds}s`. Try again later.")
            return
        except Exception as exc:
            await self.cancel_login(event.sender_id)
            await event.reply(f"❌ 2FA login failed: `{exc}`")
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

        async with self._lock_for(user_id):
            old = self._clients.pop(user_id, None)
            if old is not None:
                await old.disconnect()
            self._clients[user_id] = flow.client
            self._storage.set_session(user_id, session_str, flow.phone)

        display_name = " ".join(
            part for part in (getattr(me, "first_name", ""), getattr(me, "last_name", "")) if part
        ) or str(me.id)
        username = f" (@{me.username})" if getattr(me, "username", None) else ""
        LOG.info("User %s logged in as %s%s", user_id, display_name, username)

        await event.reply(
            f"✅ **Login Successful!**\n"
            f"Signed in as **{display_name}**{username}.\n\n"
            "You can now send any Telegram message link or use `/batch`."
        )

    async def logout(self, user_id: int, *, remote_logout: bool = False) -> bool:
        await self.cancel_login(user_id)
        async with self._lock_for(user_id):
            had_session = self._storage.get_session(user_id) is not None
            client = self._clients.pop(user_id, None)
            if client is not None:
                if remote_logout:
                    try:
                        await client.log_out()
                    except Exception:
                        pass
                await client.disconnect()
            self._storage.clear_session(user_id)
            return had_session or client is not None

    def active_session_count(self) -> int:
        return len(self._clients)

    async def disconnect_all(self) -> None:
        flow_clients = [flow.client for flow in self._flows.values()]
        self._flows.clear()
        user_clients = list(self._clients.values())
        self._clients.clear()
        await asyncio.gather(
            *(c.disconnect() for c in (*flow_clients, *user_clients)),
            return_exceptions=True,
        )