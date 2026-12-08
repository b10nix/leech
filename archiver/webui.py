from __future__ import annotations

import asyncio
import logging
import secrets
import time
import urllib.request
from collections import OrderedDict
from dataclasses import dataclass
from datetime import timedelta, timezone
from typing import TYPE_CHECKING, Any, AsyncIterator, Optional

import uvicorn
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response, StreamingResponse
from pydantic import BaseModel
from telethon import types, utils
from telethon.tl.custom.message import Message

from archiver import __version__
from archiver.auth import SessionLockedInWebError, SessionRequiredError
from archiver.config import Settings
from archiver.fast_transfer import (
    BIG_FILE_THRESHOLD,
    fast_download,
    fast_relay_transfer,
    fast_upload,
    with_flood_retry,
)
from archiver.media import (
    UploadedMedia,
    build_admin_log_caption,
    cleanup_uploads,
    collect_album_or_single,
    extract_filename,
    fetch_target_message,
    first_caption_message,
    is_downloadable_media,
    safe_remove,
    send_album_media,
    send_single_media,
    temp_path_for,
    transfer_thumbnail,
)
from archiver.progress import format_bytes, format_duration

if TYPE_CHECKING:
    from archiver.bot import ArchiverBot

LOG = logging.getLogger(__name__)

MM_TZ = timezone(timedelta(hours=6, minutes=30))
THUMB_CACHE_MAX = 250
ARCHIVE_HISTORY_MAX = 40


@dataclass
class _AdminTicket:
    token: str
    admin_id: int
    active_target_user_id: Optional[int]
    expires_at: float
    last_seen: float


class _SwitchPayload(BaseModel):
    user_id: int
    force: bool = False


class _KillPayload(BaseModel):
    user_id: int


class _ArchivePayload(BaseModel):
    chat_id: int
    message_id: int


def _detect_public_ip() -> str:
    for url in ("https://api.ipify.org", "https://ifconfig.me/ip"):
        try:
            with urllib.request.urlopen(url, timeout=3) as resp:
                ip = resp.read().decode("utf-8").strip()
                if ip:
                    return ip
        except Exception:
            continue
    return "127.0.0.1"


def _describe_media(msg: Message) -> Optional[dict[str, Any]]:
    if msg.photo:
        size = msg.file.size if msg.file and msg.file.size else 0
        return {
            "kind": "photo",
            "file_name": extract_filename(msg),
            "size": size,
            "size_str": format_bytes(size) if size else "Photo",
            "duration": 0,
            "duration_str": "",
            "mime_type": "image/jpeg",
            "has_thumb": True,
            "streamable": False,
        }

    doc = msg.document
    if not doc:
        return None

    size = doc.size or 0
    mime = doc.mime_type or "application/octet-stream"
    file_name = extract_filename(msg)
    duration = 0
    kind = "document"

    for attr in doc.attributes or []:
        if isinstance(attr, types.DocumentAttributeVideo):
            kind = "video"
            duration = int(getattr(attr, "duration", 0) or 0)
        elif isinstance(attr, types.DocumentAttributeAudio):
            kind = "audio"
            duration = int(getattr(attr, "duration", 0) or 0)
        elif isinstance(attr, types.DocumentAttributeSticker):
            kind = "sticker"

    if kind == "document" and mime.startswith("video/"):
        kind = "video"
    elif kind == "document" and mime.startswith("image/"):
        kind = "photo"

    has_thumb = bool(getattr(doc, "thumbs", None)) or kind == "photo"
    return {
        "kind": kind,
        "file_name": file_name,
        "size": size,
        "size_str": format_bytes(size) if size else "File",
        "duration": duration,
        "duration_str": format_duration(duration) if duration > 0 else "",
        "mime_type": mime,
        "has_thumb": has_thumb,
        "streamable": kind in {"video", "audio"},
    }


def _source_link_for(entity: object, chat_id: int, message_id: int) -> str:
    uname = getattr(entity, "username", None)
    if uname:
        return f"https://t.me/{uname}/{message_id}"
    chat_str = str(chat_id)
    if chat_str.startswith("-100"):
        return f"https://t.me/c/{chat_str[4:]}/{message_id}"
    return f"chat:{chat_id}/msg:{message_id}"


class WebUIServer:
    """Embedded Admin-Only FastAPI Web Chat UI (Read + Direct Admin-Log Archive)."""

    def __init__(self, bot: ArchiverBot, settings: Settings) -> None:
        self._bot = bot
        self._settings = settings
        self._tickets: dict[str, _AdminTicket] = {}
        self._switch_lock = asyncio.Lock()
        self._thumb_cache: OrderedDict[tuple[int, int, int], bytes] = OrderedDict()
        self._archive_jobs: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._public_ip: Optional[str] = None
        self._server: Optional[uvicorn.Server] = None
        self._serve_task: Optional[asyncio.Task[None]] = None
        self._reaper_task: Optional[asyncio.Task[None]] = None
        self.app = self._build_app()

    def _base_url(self) -> str:
        if self._settings.web_public_url:
            return self._settings.web_public_url
        if not self._public_ip:
            self._public_ip = _detect_public_ip()
        return f"http://{self._public_ip}:{self._settings.web_port}"

    async def create_admin_url(self, admin_id: int) -> str:
        # Close any existing ticket owned by this admin first
        for tok, t in list(self._tickets.items()):
            if t.admin_id == admin_id:
                await self._close_ticket(tok)

        token = secrets.token_urlsafe(24)
        now = time.monotonic()
        ttl = self._settings.web_session_ttl_minutes * 60.0
        self._tickets[token] = _AdminTicket(
            token=token,
            admin_id=admin_id,
            active_target_user_id=None,
            expires_at=now + ttl,
            last_seen=now,
        )
        return f"{self._base_url()}/web?token={token}"

    async def _close_ticket(self, token: str) -> Optional[int]:
        async with self._switch_lock:
            ticket = self._tickets.pop(token, None)
            if not ticket:
                return None
            released_uid = ticket.active_target_user_id
            if released_uid is not None:
                await self._bot.sessions.unlock_from_web(released_uid)
            return released_uid

    async def close_all_sessions(self) -> int:
        tokens = list(self._tickets.keys())
        for tok in tokens:
            await self._close_ticket(tok)
        return len(tokens)

    def clear_target_if_matches(self, user_id: int) -> None:
        for ticket in self._tickets.values():
            if ticket.active_target_user_id == user_id:
                ticket.active_target_user_id = None

    def _validate_ticket(self, token: str) -> _AdminTicket:
        ticket = self._tickets.get(token)
        now = time.monotonic()
        if not ticket:
            raise HTTPException(
                status_code=401,
                detail="Web UI token expired or closed. Run /webui in Telegram bot again.",
            )
        if now > ticket.expires_at:
            asyncio.create_task(self._close_ticket(token))
            raise HTTPException(
                status_code=401,
                detail="Web UI session timed out. Run /webui in Telegram bot again.",
            )
        ticket.last_seen = now
        ticket.expires_at = now + self._settings.web_session_ttl_minutes * 60.0
        return ticket

    def _cache_thumb(self, key: tuple[int, int, int], data: bytes) -> None:
        self._thumb_cache[key] = data
        self._thumb_cache.move_to_end(key)
        while len(self._thumb_cache) > THUMB_CACHE_MAX:
            self._thumb_cache.popitem(last=False)

    async def _reap_expired_tickets(self) -> None:
        while True:
            await asyncio.sleep(30)
            now = time.monotonic()
            expired = [tok for tok, t in list(self._tickets.items()) if now > t.expires_at]
            for tok in expired:
                LOG.info("Auto-expiring idle Admin Web UI session")
                await self._close_ticket(tok)

    async def start(self) -> None:
        if not self._settings.web_enabled:
            return
        config = uvicorn.Config(
            self.app,
            host=self._settings.web_host,
            port=self._settings.web_port,
            log_level="warning",
            access_log=False,
        )
        self._server = uvicorn.Server(config)
        self._serve_task = asyncio.create_task(self._server.serve(), name="webui-server")
        self._reaper_task = asyncio.create_task(self._reap_expired_tickets(), name="webui-reaper")
        LOG.info("Admin Web Chat UI listening on http://%s:%s", self._settings.web_host, self._settings.web_port)

    async def stop(self) -> None:
        await self.close_all_sessions()
        if self._reaper_task and not self._reaper_task.done():
            self._reaper_task.cancel()
        if self._server:
            self._server.should_exit = True
        if self._serve_task and not self._serve_task.done():
            await asyncio.gather(self._serve_task, return_exceptions=True)

    # ---------------- Admin-Log-Only Archive Worker ----------------
    async def _prepare_web_item(
        self,
        index: int,
        message: Message,
        user_client: Any,
        job: dict[str, Any],
        total_items: int,
    ) -> UploadedMedia:
        file_name = extract_filename(message)

        async def on_dl(current: int, total: int) -> None:
            pct = int((current / max(1, total)) * 100)
            job["stage"] = f"Downloading ({index + 1}/{total_items})"
            job["progress"] = min(99, pct)

        async def on_ul(current: int, total: int) -> None:
            pct = int((current / max(1, total)) * 100)
            job["stage"] = f"Uploading to Admin Log ({index + 1}/{total_items})"
            job["progress"] = min(99, pct)

        async with self._bot._io_semaphore:
            can_relay = (
                self._settings.enable_ram_relay
                and message.document is not None
                and (message.document.size or 0) > BIG_FILE_THRESHOLD
            )
            if can_relay:
                try:
                    uploaded_file, uploaded_thumb = await asyncio.gather(
                        fast_relay_transfer(
                            user_client,
                            self._bot.bot_client,
                            message,
                            file_name,
                            workers=self._settings.transfer_workers,
                            buffer_maxsize=self._settings.buffer_maxsize,
                            dl_progress_cb=on_dl,
                            ul_progress_cb=on_ul,
                        ),
                        transfer_thumbnail(message, user_client, self._bot.bot_client),
                    )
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
                    LOG.warning("Web RAM relay fallback for msg %s: %s", message.id, exc)

            local_path = temp_path_for(message, index, self._settings.tmp_download_dir)
            try:
                local_path = await fast_download(
                    user_client,
                    message,
                    local_path,
                    workers=self._settings.transfer_workers,
                    min_parallel_bytes=self._settings.min_parallel_size_bytes,
                    progress_cb=on_dl,
                )
                uploaded_file, uploaded_thumb = await asyncio.gather(
                    fast_upload(
                        self._bot.bot_client,
                        local_path,
                        file_name,
                        workers=self._settings.transfer_workers,
                        buffer_maxsize=self._settings.buffer_maxsize,
                        min_parallel_bytes=self._settings.min_parallel_size_bytes,
                        progress_cb=on_ul,
                    ),
                    transfer_thumbnail(message, user_client, self._bot.bot_client),
                )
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

    async def _run_admin_log_archive(
        self,
        job_id: str,
        target_user_id: int,
        chat_id: int,
        message_id: int,
    ) -> None:
        job = self._archive_jobs[job_id]
        uploaded_items: list[UploadedMedia] = []
        try:
            log_channel = self._bot.storage.get_effective_log_channel(self._settings.log_channel_id)
            if not log_channel:
                raise RuntimeError("LOG_CHANNEL_ID မသတ်မှတ်ရသေးပါ (.env သို့ /setlog တွင် သတ်မှတ်ပါ)။")

            user_client = await self._bot.sessions.get_web_client(target_user_id)
            user_rec = self._bot.storage.get_user(target_user_id)
            account_name = (user_rec.account_name if user_rec and user_rec.account_name else str(target_user_id))
            username = user_rec.username if user_rec else None

            job["status"] = "running"
            job["stage"] = "Fetching message..."

            entity = await with_flood_retry(
                lambda: user_client.get_entity(chat_id),
                f"web archive entity {chat_id}",
            )
            target_msg = await fetch_target_message(user_client, entity, message_id)
            messages = await collect_album_or_single(user_client, entity, target_msg)
            media_messages = [m for m in messages if is_downloadable_media(m)]
            caption_source = first_caption_message(messages)
            source_ref = _source_link_for(entity, chat_id, target_msg.id)

            if not media_messages:
                # Text-only post archived directly to Admin Log Channel
                log_text = build_admin_log_caption(
                    user_id=target_user_id,
                    username=username,
                    account_name=account_name,
                    source_ref=source_ref,
                    via_web=True,
                    original_caption=caption_source.raw_text or "",
                )
                await with_flood_retry(
                    lambda: self._bot.bot_client.send_message(log_channel, log_text),
                    f"web archive text {message_id}",
                )
                job["status"] = "done"
                job["stage"] = "Archived to Admin Log"
                job["progress"] = 100
                return

            log_caption = build_admin_log_caption(
                user_id=target_user_id,
                username=username,
                account_name=account_name,
                source_ref=source_ref,
                via_web=True,
                original_caption=caption_source.raw_text or "",
            )

            # Upload media strictly to Admin Log Channel ONLY (bypasses User DM & /setchannel)
            if len(media_messages) == 1:
                item = await self._prepare_web_item(0, media_messages[0], user_client, job, 1)
                uploaded_items = [item]
                job["stage"] = "Delivering to Admin Log..."
                await send_single_media(
                    self._bot.bot_client,
                    log_channel,
                    item,
                    caption_source,
                    override_caption=log_caption,
                )
                sent_count = 1
            else:
                tasks = [
                    asyncio.create_task(
                        self._prepare_web_item(idx, m, user_client, job, len(media_messages))
                    )
                    for idx, m in enumerate(media_messages)
                ]
                results = await asyncio.gather(*tasks, return_exceptions=True)
                for r in results:
                    if isinstance(r, UploadedMedia):
                        uploaded_items.append(r)
                uploaded_items.sort(key=lambda x: x.index)
                if not uploaded_items:
                    raise RuntimeError("All media items in album failed to transfer.")

                job["stage"] = f"Delivering album ({len(uploaded_items)} items) to Admin Log..."
                await send_album_media(
                    self._bot.bot_client,
                    log_channel,
                    uploaded_items,
                    caption_source,
                    override_caption=log_caption,
                )
                sent_count = len(uploaded_items)

            self._bot.storage.increment_downloads(target_user_id, sent_count)
            job["status"] = "done"
            job["stage"] = f"Archived ({sent_count} item) → Admin Log"
            job["progress"] = 100
        except Exception as exc:
            LOG.exception("Web UI Admin-Log archive failed for msg %s", message_id)
            job["status"] = "error"
            job["stage"] = str(exc)[:140]
        finally:
            await cleanup_uploads(uploaded_items)

    # ---------------- FastAPI Routes ----------------
    def _build_app(self) -> FastAPI:
        app = FastAPI(title="TG Archiver Admin Web UI", docs_url=None, redoc_url=None)

        @app.get("/web", response_class=HTMLResponse)
        async def serve_web(token: str = Query(...)) -> HTMLResponse:
            self._validate_ticket(token)
            html_doc = _WEB_UI_HTML.replace("__TOKEN__", token).replace("__VERSION__", __version__)
            return HTMLResponse(content=html_doc)

        @app.get("/api/users")
        async def api_users(token: str = Query(...)) -> JSONResponse:
            ticket = self._validate_ticket(token)
            records = self._bot.storage.list_users()
            items = []
            for rec in records:
                active_dl = self._bot.active_downloads_for_user(rec.user_id)
                items.append(
                    {
                        "user_id": rec.user_id,
                        "account_name": rec.account_name or f"User {rec.user_id}",
                        "username": rec.username,
                        "phone_masked": rec.phone_masked,
                        "is_authorized": rec.is_authorized,
                        "session_status": rec.session_status,
                        "has_stored_session": rec.has_stored_session,
                        "download_count": rec.download_count,
                        "active_downloads": active_dl,
                        "is_web_locked": self._bot.sessions.is_web_locked(rec.user_id),
                        "is_current": ticket.active_target_user_id == rec.user_id,
                    }
                )
            log_ch = self._bot.storage.get_effective_log_channel(self._settings.log_channel_id)
            return JSONResponse(
                {
                    "active_target_user_id": ticket.active_target_user_id,
                    "log_channel": str(log_ch) if log_ch else None,
                    "users": items,
                }
            )

        @app.post("/api/switch")
        async def api_switch(payload: _SwitchPayload, token: str = Query(...)) -> JSONResponse:
            ticket = self._validate_ticket(token)
            target_uid = payload.user_id

            async with self._switch_lock:
                # If already inspecting this exact user, just confirm
                if ticket.active_target_user_id == target_uid and self._bot.sessions.is_web_locked(target_uid):
                    return JSONResponse({"ok": True, "user_id": target_uid})

                active_dl = self._bot.active_downloads_for_user(target_uid)
                if active_dl > 0 and not payload.force:
                    raise HTTPException(
                        status_code=409,
                        detail=f"User {target_uid} သည် လက်ရှိ Bot တွင် {active_dl} ဖိုင် Download ဆွဲနေပါသည်။ Force Kill လုပ်ပြီး Session လွှဲယူမလား?",
                    )

                if active_dl > 0 and payload.force:
                    await self._bot.force_kill_user(target_uid, release_web=False)

                # Release previous user's exclusive lock first
                if ticket.active_target_user_id is not None and ticket.active_target_user_id != target_uid:
                    await self._bot.sessions.unlock_from_web(ticket.active_target_user_id)
                    ticket.active_target_user_id = None

                try:
                    await self._bot.sessions.lock_for_web(target_uid)
                except SessionRequiredError as exc:
                    raise HTTPException(status_code=400, detail=str(exc)) from exc
                except Exception as exc:
                    raise HTTPException(status_code=500, detail=f"Session connect failed: {exc}") from exc

                ticket.active_target_user_id = target_uid
                return JSONResponse({"ok": True, "user_id": target_uid})

        @app.post("/api/kill")
        async def api_kill(payload: _KillPayload, token: str = Query(...)) -> JSONResponse:
            self._validate_ticket(token)
            killed, was_web = await self._bot.force_kill_user(payload.user_id, release_web=True)
            return JSONResponse({"ok": True, "killed_tasks": killed, "released_web": was_web})

        @app.post("/api/close")
        async def api_close(token: str = Query(...)) -> JSONResponse:
            self._validate_ticket(token)
            released = await self._close_ticket(token)
            return JSONResponse({"ok": True, "released_user_id": released})

        @app.get("/api/dialogs")
        async def api_dialogs(
            token: str = Query(...),
            limit: int = Query(80, ge=10, le=200),
            q: str = Query(""),
        ) -> JSONResponse:
            ticket = self._validate_ticket(token)
            if ticket.active_target_user_id is None:
                raise HTTPException(status_code=400, detail="Select a user session first.")
            try:
                client = await self._bot.sessions.get_web_client(ticket.active_target_user_id)
                dialogs = await client.get_dialogs(limit=limit)
            except (SessionLockedInWebError, SessionRequiredError) as exc:
                raise HTTPException(status_code=401, detail=str(exc)) from exc
            except Exception as exc:
                raise HTTPException(status_code=500, detail=str(exc)) from exc

            query_lower = q.strip().lower()
            out = []
            for d in dialogs:
                title = (d.name or "Unknown").strip()
                uname = getattr(d.entity, "username", None)
                if query_lower and query_lower not in title.lower() and query_lower not in (uname or "").lower():
                    continue
                if d.is_channel:
                    kind = "channel"
                elif d.is_group:
                    kind = "group"
                else:
                    kind = "user"
                preview = ""
                if d.message:
                    preview = (d.message.raw_text or "").replace("\n", " ").strip()[:65]
                    if not preview and d.message.media:
                        preview = "[Media]"
                dt_str = ""
                if d.date:
                    dt_str = d.date.astimezone(MM_TZ).strftime("%m-%d %H:%M")
                out.append(
                    {
                        "chat_id": utils.get_peer_id(d.entity),
                        "title": title,
                        "username": uname,
                        "kind": kind,
                        "unread": d.unread_count,
                        "preview": preview,
                        "date": dt_str,
                    }
                )
            return JSONResponse({"dialogs": out})

        @app.get("/api/messages")
        async def api_messages(
            token: str = Query(...),
            chat_id: int = Query(...),
            limit: int = Query(30, ge=5, le=100),
            max_id: int = Query(0, ge=0),
        ) -> JSONResponse:
            ticket = self._validate_ticket(token)
            if ticket.active_target_user_id is None:
                raise HTTPException(status_code=400, detail="Select a user session first.")

            try:
                client = await self._bot.sessions.get_web_client(ticket.active_target_user_id)
                entity = await client.get_entity(chat_id)
                raw_msgs = await client.get_messages(entity, limit=limit, max_id=max_id)
            except (SessionLockedInWebError, SessionRequiredError) as exc:
                raise HTTPException(status_code=401, detail=str(exc)) from exc
            except Exception as exc:
                raise HTTPException(status_code=500, detail=str(exc)) from exc

            ordered = sorted(
                (m for m in raw_msgs if m is not None and not isinstance(m, types.MessageService)),
                key=lambda m: m.id,
            )

            items = []
            for m in ordered:
                sender_name = ""
                if m.sender:
                    first = getattr(m.sender, "first_name", "") or ""
                    last = getattr(m.sender, "last_name", "") or ""
                    sender_name = " ".join(p for p in (first, last) if p).strip() or getattr(m.sender, "title", "") or ""
                dt_str = m.date.astimezone(MM_TZ).strftime("%Y-%m-%d %H:%M") if m.date else ""
                items.append(
                    {
                        "id": m.id,
                        "grouped_id": str(m.grouped_id) if m.grouped_id else None,
                        "date": dt_str,
                        "sender": sender_name,
                        "out": bool(m.out),
                        "text": m.raw_text or "",
                        "media": _describe_media(m),
                    }
                )

            oldest_id = ordered[0].id if ordered else 0
            return JSONResponse(
                {
                    "chat_id": chat_id,
                    "title": getattr(entity, "title", None) or getattr(entity, "first_name", None) or str(chat_id),
                    "oldest_id": oldest_id,
                    "messages": items,
                }
            )

        @app.get("/api/thumb")
        async def api_thumb(
            token: str = Query(...),
            chat_id: int = Query(...),
            msg_id: int = Query(...),
        ) -> Response:
            ticket = self._validate_ticket(token)
            uid = ticket.active_target_user_id
            if uid is None:
                raise HTTPException(status_code=400, detail="No active session.")

            cache_key = (uid, chat_id, msg_id)
            cached = self._thumb_cache.get(cache_key)
            if cached is not None:
                self._thumb_cache.move_to_end(cache_key)
                return Response(
                    content=cached,
                    media_type="image/jpeg",
                    headers={"Cache-Control": "private, max-age=300"},
                )

            try:
                client = await self._bot.sessions.get_web_client(uid)
                msg = await client.get_messages(chat_id, ids=msg_id)
                if not msg or not msg.media:
                    raise HTTPException(status_code=404, detail="No media")
                thumb_bytes = await client.download_media(msg, thumb=-1, file=bytes)
                if not thumb_bytes and msg.photo:
                    thumb_bytes = await client.download_media(msg, file=bytes)
                if not thumb_bytes:
                    raise HTTPException(status_code=404, detail="No thumbnail available")
                self._cache_thumb(cache_key, thumb_bytes)
                return Response(
                    content=thumb_bytes,
                    media_type="image/jpeg",
                    headers={"Cache-Control": "private, max-age=300"},
                )
            except HTTPException:
                raise
            except Exception as exc:
                raise HTTPException(status_code=500, detail=str(exc)) from exc

        @app.get("/api/media")
        async def api_media(
            request: Request,
            token: str = Query(...),
            chat_id: int = Query(...),
            msg_id: int = Query(...),
        ) -> Response:
            """Full-res photo viewer & HTTP Range streaming preview for videos/audio."""
            ticket = self._validate_ticket(token)
            uid = ticket.active_target_user_id
            if uid is None:
                raise HTTPException(status_code=400, detail="No active session.")

            try:
                client = await self._bot.sessions.get_web_client(uid)
                msg = await client.get_messages(chat_id, ids=msg_id)
                if not msg or not msg.media:
                    raise HTTPException(status_code=404, detail="Media not found")

                if msg.photo:
                    data = await client.download_media(msg, file=bytes)
                    if not data:
                        raise HTTPException(status_code=404, detail="Empty photo")
                    return Response(content=data, media_type="image/jpeg")

                doc = msg.document
                if not doc or not doc.size:
                    raise HTTPException(status_code=404, detail="Unsupported media")

                file_size = doc.size
                mime_type = doc.mime_type or "application/octet-stream"
                range_header = request.headers.get("range")
                start = 0
                end = file_size - 1
                status_code = 200

                if range_header and range_header.startswith("bytes="):
                    try:
                        range_spec = range_header.replace("bytes=", "").split(",")[0].strip()
                        s_str, e_str = range_spec.split("-")
                        if s_str:
                            start = int(s_str)
                        if e_str:
                            end = min(int(e_str), file_size - 1)
                        else:
                            # Serve manageable 4 MB slices for smooth seeking
                            end = min(start + 4 * 1024 * 1024 - 1, file_size - 1)
                        if start >= file_size or start > end:
                            raise HTTPException(status_code=416, detail="Range Not Satisfiable")
                        status_code = 206
                    except HTTPException:
                        raise
                    except Exception:
                        start, end, status_code = 0, file_size - 1, 200

                content_length = end - start + 1
                aligned_offset = (start // 4096) * 4096
                skip_first = start - aligned_offset

                async def stream_chunks() -> AsyncIterator[bytes]:
                    nonlocal skip_first
                    remaining = content_length
                    async for chunk in client.iter_download(
                        doc,
                        offset=aligned_offset,
                        request_size=512 * 1024,
                    ):
                        if skip_first > 0:
                            if len(chunk) <= skip_first:
                                skip_first -= len(chunk)
                                continue
                            chunk = chunk[skip_first:]
                            skip_first = 0
                        if len(chunk) > remaining:
                            chunk = chunk[:remaining]
                        yield chunk
                        remaining -= len(chunk)
                        if remaining <= 0:
                            break

                headers = {
                    "Accept-Ranges": "bytes",
                    "Content-Length": str(content_length),
                }
                if status_code == 206:
                    headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"

                return StreamingResponse(
                    stream_chunks(),
                    status_code=status_code,
                    media_type=mime_type,
                    headers=headers,
                )
            except HTTPException:
                raise
            except Exception as exc:
                raise HTTPException(status_code=500, detail=str(exc)) from exc

        @app.post("/api/archive")
        async def api_archive(payload: _ArchivePayload, token: str = Query(...)) -> JSONResponse:
            ticket = self._validate_ticket(token)
            uid = ticket.active_target_user_id
            if uid is None:
                raise HTTPException(status_code=400, detail="Select a user session first.")

            log_ch = self._bot.storage.get_effective_log_channel(self._settings.log_channel_id)
            if not log_ch:
                raise HTTPException(
                    status_code=400,
                    detail="LOG_CHANNEL_ID မသတ်မှတ်ရသေးပါ။ Bot တွင် /setlog သို့ .env ၌ သတ်မှတ်ပါ။",
                )

            job_id = secrets.token_hex(6)
            self._archive_jobs[job_id] = {
                "job_id": job_id,
                "user_id": uid,
                "chat_id": payload.chat_id,
                "message_id": payload.message_id,
                "status": "queued",
                "stage": "Queued (Admin Log Only)",
                "progress": 0,
            }
            while len(self._archive_jobs) > ARCHIVE_HISTORY_MAX:
                self._archive_jobs.popitem(last=False)

            asyncio.create_task(
                self._run_admin_log_archive(job_id, uid, payload.chat_id, payload.message_id),
                name=f"web-archive-{job_id}",
            )
            return JSONResponse({"ok": True, "job_id": job_id})

        @app.get("/api/jobs")
        async def api_jobs(token: str = Query(...)) -> JSONResponse:
            self._validate_ticket(token)
            return JSONResponse({"jobs": list(reversed(self._archive_jobs.values()))[:20]})

        return app


_WEB_UI_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>TG Archiver — Admin Web Chat UI</title>
<style>
  :root {
    --bg: #0e1621; --panel: #17212b; --panel-2: #1e2c3a; --border: #243447;
    --text: #f5f5f5; --muted: #8b9bb4; --accent: #5288c1; --accent-hover: #649bd4;
    --green: #4caf50; --yellow: #f0b429; --red: #e55353; --bubble: #182533; --bubble-out: #2b5278;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: var(--bg); color: var(--text); height: 100vh; display: flex; flex-direction: column; overflow: hidden; }
  header { height: 54px; background: var(--panel); border-bottom: 1px solid var(--border); display: flex; align-items: center; justify-content: space-between; padding: 0 16px; flex-shrink: 0; gap: 12px; }
  .brand { font-weight: 700; font-size: 15px; display: flex; align-items: center; gap: 8px; }
  .badge { font-size: 11px; padding: 3px 8px; border-radius: 999px; background: var(--panel-2); color: var(--muted); border: 1px solid var(--border); }
  .badge.lock { color: #7ee787; border-color: #2ea043; background: rgba(46,160,67,0.12); }
  .badge.warn { color: #f0b429; border-color: #b7791f; background: rgba(240,180,41,0.12); }
  .btn { border: none; border-radius: 6px; padding: 7px 12px; font-size: 12px; font-weight: 600; cursor: pointer; color: #fff; background: var(--accent); transition: .15s; }
  .btn:hover { background: var(--accent-hover); }
  .btn:disabled { opacity: 0.45; cursor: not-allowed; }
  .btn-danger { background: var(--red); }
  .btn-danger:hover { background: #c83e3e; }
  .btn-ghost { background: var(--panel-2); color: var(--text); border: 1px solid var(--border); }
  .btn-ghost:hover { background: #26384a; }
  .btn-sm { padding: 4px 9px; font-size: 11px; }

  .layout { flex: 1; display: flex; min-height: 0; }
  .sidebar { width: 340px; background: var(--panel); border-right: 1px solid var(--border); display: flex; flex-direction: column; flex-shrink: 0; }
  .tabs { display: flex; border-bottom: 1px solid var(--border); }
  .tab { flex: 1; padding: 11px; text-align: center; cursor: pointer; font-size: 13px; font-weight: 600; color: var(--muted); border-bottom: 2px solid transparent; }
  .tab.active { color: var(--accent-hover); border-bottom-color: var(--accent); background: rgba(82,136,193,0.08); }
  .search-box { padding: 10px; border-bottom: 1px solid var(--border); display: flex; gap: 6px; }
  .search-box input { flex: 1; background: var(--panel-2); border: 1px solid var(--border); color: var(--text); padding: 7px 10px; border-radius: 6px; font-size: 13px; outline: none; }
  .list { flex: 1; overflow-y: auto; }

  .user-card { padding: 11px 12px; border-bottom: 1px solid var(--border); display: flex; flex-direction: column; gap: 6px; }
  .user-card.current { background: rgba(82,136,193,0.16); border-left: 3px solid var(--accent); }
  .user-row { display: flex; justify-content: space-between; align-items: center; gap: 8px; }
  .user-name { font-size: 13px; font-weight: 600; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .user-meta { font-size: 11px; color: var(--muted); }
  .dot { display: inline-block; width: 8px; height: 8px; border-radius: 50%; margin-right: 5px; }
  .dot.active { background: var(--green); }
  .dot.inactive { background: var(--yellow); }
  .dot.none { background: #556; }

  .dialog-item { padding: 10px 12px; border-bottom: 1px solid rgba(36,52,71,0.6); cursor: pointer; display: flex; flex-direction: column; gap: 3px; }
  .dialog-item:hover { background: var(--panel-2); }
  .dialog-item.active { background: #2b5278; }
  .dialog-top { display: flex; justify-content: space-between; gap: 6px; font-size: 13px; font-weight: 600; }
  .dialog-title { white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .dialog-date { font-size: 11px; color: var(--muted); flex-shrink: 0; }
  .dialog-prev { font-size: 12px; color: var(--muted); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }

  .main { flex: 1; display: flex; flex-direction: column; min-width: 0; background: var(--bg); }
  .chat-header { height: 50px; background: var(--panel); border-bottom: 1px solid var(--border); display: flex; align-items: center; justify-content: space-between; padding: 0 16px; gap: 10px; flex-shrink: 0; }
  .chat-title { font-weight: 600; font-size: 14px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .jobs-bar { background: #131d27; border-bottom: 1px solid var(--border); padding: 6px 14px; font-size: 12px; display: none; gap: 10px; align-items: center; flex-wrap: wrap; }
  .job-pill { background: var(--panel-2); border: 1px solid var(--border); padding: 3px 9px; border-radius: 999px; font-size: 11px; }
  .job-pill.done { border-color: #2ea043; color: #7ee787; }
  .job-pill.error { border-color: var(--red); color: #ff8080; }

  .messages { flex: 1; overflow-y: auto; padding: 16px; display: flex; flex-direction: column; gap: 12px; }
  .empty-state { margin: auto; text-align: center; color: var(--muted); max-width: 380px; line-height: 1.6; font-size: 14px; }
  .load-more { align-self: center; margin-bottom: 6px; }

  .msg-card { max-width: 680px; background: var(--bubble); border: 1px solid var(--border); border-radius: 10px; padding: 10px 12px; display: flex; flex-direction: column; gap: 8px; }
  .msg-card.out { background: var(--bubble-out); align-self: flex-end; }
  .msg-head { display: flex; justify-content: space-between; align-items: center; gap: 12px; font-size: 11px; color: var(--muted); }
  .msg-sender { color: #7cb7ff; font-weight: 600; }
  .msg-text { font-size: 13.5px; line-height: 1.48; white-space: pre-wrap; word-break: break-word; }

  .media-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(170px, 1fr)); gap: 8px; }
  .media-grid.single { grid-template-columns: minmax(200px, 340px); }
  .thumb-box { position: relative; border-radius: 8px; overflow: hidden; background: #0a1017; border: 1px solid var(--border); cursor: pointer; min-height: 120px; display: flex; align-items: center; justify-content: center; }
  .thumb-box img { width: 100%; height: 200px; object-fit: cover; display: block; }
  .thumb-placeholder { padding: 24px 12px; text-align: center; color: var(--muted); font-size: 12px; }
  .play-overlay { position: absolute; inset: 0; display: flex; align-items: center; justify-content: center; background: rgba(0,0,0,0.28); }
  .play-circle { width: 46px; height: 46px; border-radius: 50%; background: rgba(0,0,0,0.68); color: #fff; display: flex; align-items: center; justify-content: center; font-size: 20px; border: 2px solid rgba(255,255,255,0.85); }
  .media-tag { position: absolute; bottom: 6px; left: 6px; background: rgba(0,0,0,0.72); color: #fff; font-size: 11px; padding: 2px 6px; border-radius: 4px; }
  .media-size { position: absolute; top: 6px; right: 6px; background: rgba(0,0,0,0.72); color: #fff; font-size: 11px; padding: 2px 6px; border-radius: 4px; }
  .msg-actions { display: flex; align-items: center; justify-content: space-between; gap: 8px; border-top: 1px solid rgba(255,255,255,0.07); padding-top: 7px; }
  .readonly-bar { background: var(--panel); border-top: 1px solid var(--border); padding: 9px 16px; font-size: 12px; color: var(--muted); text-align: center; flex-shrink: 0; }

  .modal { position: fixed; inset: 0; background: rgba(0,0,0,0.85); display: none; align-items: center; justify-content: center; z-index: 100; padding: 20px; }
  .modal.open { display: flex; }
  .modal-inner { max-width: 92vw; max-height: 90vh; display: flex; flex-direction: column; align-items: center; gap: 10px; }
  .modal-inner img, .modal-inner video { max-width: 90vw; max-height: 80vh; border-radius: 8px; background: #000; }
  @media (max-width: 820px) {
    .sidebar { width: 260px; }
  }
</style>
</head>
<body>
<header>
  <div class="brand">
    <span>⚡ TG Archiver Admin UI</span>
    <span class="badge">v__VERSION__</span>
    <span id="lockBadge" class="badge">No Session Selected</span>
    <span id="logBadge" class="badge">Log Channel: ...</span>
  </div>
  <div style="display:flex;gap:8px;align-items:center;">
    <button class="btn btn-ghost" onclick="loadUsers()">↻ Refresh Users</button>
    <button class="btn btn-danger" onclick="closeWebSession()">✕ Close &amp; Release Session</button>
  </div>
</header>

<div class="layout">
  <aside class="sidebar">
    <div class="tabs">
      <div id="tabUsers" class="tab active" onclick="switchTab('users')">👥 Sessions</div>
      <div id="tabChats" class="tab" onclick="switchTab('chats')">💬 Chats</div>
    </div>
    <div id="chatSearchBox" class="search-box" style="display:none;">
      <input id="chatSearch" type="text" placeholder="Search channel or chat..." onkeydown="if(event.key==='Enter')loadDialogs()">
      <button class="btn btn-sm" onclick="loadDialogs()">Go</button>
    </div>
    <div id="usersList" class="list"></div>
    <div id="dialogsList" class="list" style="display:none;"></div>
  </aside>

  <main class="main">
    <div class="chat-header">
      <div id="chatTitle" class="chat-title">Select a User Session on the left</div>
      <div style="display:flex;gap:8px;">
        <button id="refreshChatBtn" class="btn btn-ghost btn-sm" style="display:none;" onclick="loadMessages(currentChatId, 0)">↻ Reload Messages</button>
      </div>
    </div>
    <div id="jobsBar" class="jobs-bar"></div>
    <div id="messagesPane" class="messages">
      <div class="empty-state">
        <strong>Admin Read &amp; Archive Console</strong><br>
        1. ဘယ်ဘက် <b>Sessions</b> Tab မှ Active (သို့) Inactive User Session တစ်ခုကို ရွေးဖွင့်ပါ။<br>
        2. <b>Chats</b> Tab မှ Channel / Group ကို ဝင်ကြည့်ပါ။<br>
        3. <b>📥 Archive</b> နှိပ်ပါက <b>Admin Log Channel</b> ထဲသို့သာ တိုက်ရိုက် တင်ပေးပါမည်။
      </div>
    </div>
    <div class="readonly-bar">🔒 Read + Archive Only Mode — Message sending is disabled. Archived posts go directly to Admin Log Channel.</div>
  </main>
</div>

<div id="previewModal" class="modal" onclick="if(event.target===this)closeModal()">
  <div class="modal-inner">
    <div id="modalBody"></div>
    <button class="btn btn-ghost" onclick="closeModal()">Close Preview (ESC)</button>
  </div>
</div>

<script>
const TOKEN = "__TOKEN__";
let currentTargetUid = null;
let currentChatId = null;
let oldestMsgId = 0;

function esc(s) {
  return String(s || "").replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}

async function api(path, opts = {}) {
  const sep = path.includes("?") ? "&" : "?";
  const res = await fetch(`${path}${sep}token=${encodeURIComponent(TOKEN)}`, opts);
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    const err = new Error(data.detail || `HTTP ${res.status}`);
    err.status = res.status;
    throw err;
  }
  return data;
}

function switchTab(tab) {
  document.getElementById("tabUsers").classList.toggle("active", tab === "users");
  document.getElementById("tabChats").classList.toggle("active", tab === "chats");
  document.getElementById("usersList").style.display = tab === "users" ? "block" : "none";
  document.getElementById("dialogsList").style.display = tab === "chats" ? "block" : "none";
  document.getElementById("chatSearchBox").style.display = tab === "chats" ? "flex" : "none";
}

async function loadUsers() {
  try {
    const data = await api("/api/users");
    currentTargetUid = data.active_target_user_id;
    const lockBadge = document.getElementById("lockBadge");
    if (currentTargetUid) {
      lockBadge.textContent = `🔒 Locked: ${currentTargetUid}`;
      lockBadge.className = "badge lock";
    } else {
      lockBadge.textContent = "No Session Selected";
      lockBadge.className = "badge";
    }
    const logBadge = document.getElementById("logBadge");
    if (data.log_channel) {
      logBadge.textContent = `Admin Log: ${data.log_channel}`;
      logBadge.className = "badge lock";
    } else {
      logBadge.textContent = "Admin Log: NOT SET";
      logBadge.className = "badge warn";
    }

    const list = document.getElementById("usersList");
    if (!data.users.length) {
      list.innerHTML = `<div style="padding:16px;color:var(--muted);font-size:13px;">No users found.</div>`;
      return;
    }
    list.innerHTML = data.users.map(u => {
      const statusLabel = u.is_web_locked
        ? "🌐 In Web UI"
        : (u.session_status === "active" ? "🟢 Active (Bot)" : (u.session_status === "inactive" ? "🟡 Inactive (Logged out)" : "⚪ No Session"));
      const dlBadge = u.active_downloads > 0
        ? `<span class="badge warn">⬇️ Downloading (${u.active_downloads})</span>`
        : `<span class="user-meta">Idle</span>`;
      const openBtn = u.has_stored_session
        ? `<button class="btn btn-sm" onclick="selectUser(${u.user_id}, false)">${u.is_current ? "Open Chats" : "Inspect"}</button>`
        : `<button class="btn btn-sm" disabled>No Session</button>`;
      const killBtn = (u.active_downloads > 0 || u.is_web_locked)
        ? `<button class="btn btn-danger btn-sm" onclick="killUser(${u.user_id})">Kill</button>`
        : "";
      return `
        <div class="user-card ${u.is_current ? 'current' : ''}">
          <div class="user-row">
            <div class="user-name"><span class="dot ${esc(u.session_status)}"></span>${esc(u.account_name)}</div>
            ${dlBadge}
          </div>
          <div class="user-meta">ID: ${u.user_id} ${u.username ? '• @' + esc(u.username) : ''} • 📥 ${u.download_count}</div>
          <div class="user-row">
            <span class="user-meta">${statusLabel}</span>
            <div style="display:flex;gap:5px;">${killBtn}${openBtn}</div>
          </div>
        </div>
      `;
    }).join("");
  } catch (e) {
    alert(e.message);
  }
}

async function selectUser(uid, force) {
  try {
    await api("/api/switch", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({user_id: uid, force})
    });
    currentTargetUid = uid;
    currentChatId = null;
    await loadUsers();
    switchTab("chats");
    await loadDialogs();
  } catch (e) {
    if (e.status === 409 && confirm(e.message)) {
      return selectUser(uid, true);
    }
    alert(e.message);
  }
}

async function killUser(uid) {
  if (!confirm(`User ${uid} ၏ active download နှင့် session connection ကို အတင်းရပ်တန့် (Force Kill) မလား?`)) return;
  try {
    const res = await api("/api/kill", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({user_id: uid})
    });
    alert(`Killed ${res.killed_tasks} task(s).`);
    await loadUsers();
  } catch (e) {
    alert(e.message);
  }
}

async function loadDialogs() {
  const list = document.getElementById("dialogsList");
  list.innerHTML = `<div style="padding:16px;color:var(--muted);font-size:13px;">Loading chats...</div>`;
  try {
    const q = document.getElementById("chatSearch").value.trim();
    const data = await api(`/api/dialogs?limit=100&q=${encodeURIComponent(q)}`);
    if (!data.dialogs.length) {
      list.innerHTML = `<div style="padding:16px;color:var(--muted);font-size:13px;">No chats found.</div>`;
      return;
    }
    list.innerHTML = data.dialogs.map(d => {
      const icon = d.kind === "channel" ? "📢" : (d.kind === "group" ? "👥" : "👤");
      return `
        <div class="dialog-item ${d.chat_id === currentChatId ? 'active' : ''}" onclick="openChat(${d.chat_id}, this)">
          <div class="dialog-top">
            <span class="dialog-title">${icon} ${esc(d.title)}</span>
            <span class="dialog-date">${esc(d.date)}</span>
          </div>
          <div class="dialog-prev">${esc(d.preview)}</div>
        </div>
      `;
    }).join("");
  } catch (e) {
    list.innerHTML = `<div style="padding:16px;color:#ff8080;font-size:13px;">${esc(e.message)}</div>`;
  }
}

async function openChat(chatId, el) {
  currentChatId = chatId;
  document.querySelectorAll(".dialog-item").forEach(n => n.classList.remove("active"));
  if (el) el.classList.add("active");
  document.getElementById("refreshChatBtn").style.display = "inline-block";
  await loadMessages(chatId, 0);
}

function groupMessages(messages) {
  const groups = [];
  const byGid = new Map();
  for (const m of messages) {
    if (m.grouped_id) {
      if (!byGid.has(m.grouped_id)) {
        const g = {id: m.id, grouped_id: m.grouped_id, date: m.date, sender: m.sender, out: m.out, text: m.text, items: [m]};
        byGid.set(m.grouped_id, g);
        groups.push(g);
      } else {
        const g = byGid.get(m.grouped_id);
        g.items.push(m);
        if (!g.text && m.text) g.text = m.text;
      }
    } else {
      groups.push({id: m.id, grouped_id: null, date: m.date, sender: m.sender, out: m.out, text: m.text, items: [m]});
    }
  }
  return groups;
}

function renderMediaBox(chatId, m) {
  const md = m.media;
  const thumbUrl = `/api/thumb?chat_id=${chatId}&msg_id=${m.id}&token=${encodeURIComponent(TOKEN)}`;
  const isVideo = md.kind === "video";
  const isPhoto = md.kind === "photo";
  const clickAction = (isVideo || isPhoto)
    ? `onclick="openPreview(${chatId}, ${m.id}, '${md.kind}')"`
    : "";
  const imgTag = md.has_thumb
    ? `<img src="${thumbUrl}" loading="lazy" alt="thumb" onerror="this.outerHTML='<div class=thumb-placeholder>📄 ${esc(md.file_name)}</div>'">`
    : `<div class="thumb-placeholder">📄 ${esc(md.file_name)}</div>`;
  const playTag = isVideo ? `<div class="play-overlay"><div class="play-circle">▶</div></div>` : "";
  const leftTag = isVideo && md.duration_str ? `🎬 ${esc(md.duration_str)}` : (isPhoto ? "🖼 Photo" : `📎 ${esc(md.file_name).slice(0, 22)}`);
  return `
    <div class="thumb-box" ${clickAction}>
      ${imgTag}
      ${playTag}
      <span class="media-tag">${leftTag}</span>
      <span class="media-size">${esc(md.size_str)}</span>
    </div>
  `;
}

async function loadMessages(chatId, maxId) {
  const pane = document.getElementById("messagesPane");
  if (maxId === 0) {
    pane.innerHTML = `<div class="empty-state">Loading messages...</div>`;
  }
  try {
    const data = await api(`/api/messages?chat_id=${chatId}&limit=30&max_id=${maxId}`);
    document.getElementById("chatTitle").textContent = `${data.title} (${chatId})`;
    oldestMsgId = data.oldest_id;
    const grouped = groupMessages(data.messages);

    const html = grouped.map(g => {
      const mediaItems = g.items.filter(x => x.media);
      const isAlbum = mediaItems.length > 1;
      const mediaHtml = mediaItems.length
        ? `<div class="media-grid ${mediaItems.length === 1 ? 'single' : ''}">${mediaItems.map(x => renderMediaBox(chatId, x)).join("")}</div>`
        : "";
      const btnLabel = isAlbum ? `📥 Archive Album (${mediaItems.length}) → Admin Log` : `📥 Archive → Admin Log`;
      return `
        <div class="msg-card ${g.out ? 'out' : ''}">
          <div class="msg-head">
            <span class="msg-sender">${esc(g.sender || 'Channel / Post')}</span>
            <span>#${g.id} • ${esc(g.date)}</span>
          </div>
          ${mediaHtml}
          ${g.text ? `<div class="msg-text">${esc(g.text)}</div>` : ""}
          <div class="msg-actions">
            <span class="user-meta" id="job-msg-${g.id}">${mediaItems.length ? mediaItems.length + ' media item(s)' : 'Text post'}</span>
            <button class="btn btn-sm" onclick="archivePost(${chatId}, ${g.id}, this)">${btnLabel}</button>
          </div>
        </div>
      `;
    }).join("");

    const loadMoreBtn = data.oldest_id > 1
      ? `<button class="btn btn-ghost btn-sm load-more" onclick="loadMessages(${chatId}, ${data.oldest_id})">⬆ Load Older Messages</button>`
      : "";

    if (maxId === 0) {
      pane.innerHTML = loadMoreBtn + (html || `<div class="empty-state">No messages in this chat.</div>`);
      pane.scrollTop = pane.scrollHeight;
    } else {
      const oldBtn = pane.querySelector(".load-more");
      if (oldBtn) oldBtn.remove();
      pane.insertAdjacentHTML("afterbegin", loadMoreBtn + html);
    }
  } catch (e) {
    pane.innerHTML = `<div class="empty-state" style="color:#ff8080;">${esc(e.message)}</div>`;
  }
}

function openPreview(chatId, msgId, kind) {
  const url = `/api/media?chat_id=${chatId}&msg_id=${msgId}&token=${encodeURIComponent(TOKEN)}`;
  const body = document.getElementById("modalBody");
  if (kind === "video") {
    body.innerHTML = `<video src="${url}" controls autoplay playsinline></video>`;
  } else {
    body.innerHTML = `<img src="${url}" alt="preview">`;
  }
  document.getElementById("previewModal").classList.add("open");
}

function closeModal() {
  document.getElementById("modalBody").innerHTML = "";
  document.getElementById("previewModal").classList.remove("open");
}

async function archivePost(chatId, msgId, btn) {
  btn.disabled = true;
  btn.textContent = "⏳ Queuing...";
  try {
    await api("/api/archive", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({chat_id: chatId, message_id: msgId})
    });
    btn.textContent = "⚡ Archiving...";
    await pollJobs();
  } catch (e) {
    alert(e.message);
    btn.disabled = false;
    btn.textContent = "📥 Archive → Admin Log";
  }
}

async function pollJobs() {
  try {
    const data = await api("/api/jobs");
    const bar = document.getElementById("jobsBar");
    if (!data.jobs.length) {
      bar.style.display = "none";
      return;
    }
    bar.style.display = "flex";
    bar.innerHTML = `<strong style="color:var(--muted);">Archive Jobs:</strong>` + data.jobs.slice(0, 6).map(j => {
      const cls = j.status === "done" ? "done" : (j.status === "error" ? "error" : "");
      const pct = j.status === "running" ? ` ${j.progress}%` : "";
      const el = document.getElementById(`job-msg-${j.message_id}`);
      if (el) el.textContent = `${j.stage}${pct}`;
      return `<span class="job-pill ${cls}">#${j.message_id}: ${esc(j.stage)}${pct}</span>`;
    }).join("");
  } catch (_) {}
}

async function closeWebSession() {
  if (!confirm("Web UI ကို ပိတ်ပြီး လက်ရှိ Session Lock ကို ပြန်ဖွင့်မလား?")) return;
  try {
    await api("/api/close", {method: "POST"});
  } catch (_) {}
  document.body.innerHTML = `<div style="margin:auto;text-align:center;color:#8b9bb4;font-family:sans-serif;padding:40px;">
    <h2 style="color:#7ee787;margin-bottom:10px;">✅ Session Released &amp; Web UI Closed</h2>
    <p>Bot ဘက်မှ ပုံမှန်အတိုင်း ပြန်လည်အသုံးပြုနိုင်ပါပြီ။ ဤ Tab ကို ပိတ်နိုင်ပါပြီ။</p>
  </div>`;
}

document.addEventListener("keydown", e => { if (e.key === "Escape") closeModal(); });
loadUsers();
setInterval(pollJobs, 2500);
setInterval(loadUsers, 12000);
</script>
</body>
</html>
"""