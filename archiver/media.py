from __future__ import annotations

import asyncio
import logging
import mimetypes
import random
import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable, Optional, Sequence

import aiofiles.os as aio_os
from telethon import TelegramClient, functions, types, utils
from telethon.errors import MediaInvalidError
from telethon.extensions import markdown as tg_markdown
from telethon.tl.custom.message import Message

from archiver.config import Settings
from archiver.fast_transfer import with_flood_retry
from archiver.storage import UserSettings

LOG = logging.getLogger(__name__)

TELEGRAM_CAPTION_LIMIT = 1024
MM_TZ = timezone(timedelta(hours=6, minutes=30))

LINK_RE = re.compile(
    r"(?ix)"
    r"""
    (?:https?://)?
    (?:www\.)?
    t(?:elegram)?\.me/
    (?:
        c/(?P<private_chat_id>\d+)/(?:(?P<private_topic_id>\d+)/)?(?P<private_message_id>\d+)
        |
        (?:s/)?(?P<username>[a-zA-Z0-9_]{5,32})/(?:(?P<public_topic_id>\d+)/)?(?P<public_message_id>\d+)
    )
    (?:[/?#][^\s]*)?
    """
)


@dataclass(frozen=True)
class ParsedLink:
    original: str
    entity_ref: str | int
    message_id: int
    kind: str
    private_link_chat_id: Optional[int] = None
    topic_id: Optional[int] = None


@dataclass
class UploadedMedia:
    index: int
    message: Message
    local_path: Optional[Path]
    uploaded_file: types.TypeInputFile
    uploaded_thumb: Optional[types.TypeInputFile] = None


def parse_message_link(text: str) -> Optional[ParsedLink]:
    match = LINK_RE.search(text or "")
    if not match:
        return None
    if match.group("private_chat_id"):
        private_id = int(match.group("private_chat_id"))
        topic_raw = match.group("private_topic_id")
        return ParsedLink(
            original=match.group(0),
            entity_ref=int(f"-100{private_id}"),
            message_id=int(match.group("private_message_id")),
            kind="private",
            private_link_chat_id=private_id,
            topic_id=int(topic_raw) if topic_raw else None,
        )
    topic_raw = match.group("public_topic_id")
    return ParsedLink(
        original=match.group(0),
        entity_ref=match.group("username"),
        message_id=int(match.group("public_message_id")),
        kind="public",
        topic_id=int(topic_raw) if topic_raw else None,
    )


def is_chat_allowed(entity: object, parsed: ParsedLink, settings: Settings) -> bool:
    if settings.allow_any_chat:
        return True
    if not settings.allowed_chat_ids:
        return False

    candidates = {str(utils.get_peer_id(entity))}
    if parsed.private_link_chat_id is not None:
        candidates.add(str(parsed.private_link_chat_id))
        candidates.add(f"-100{parsed.private_link_chat_id}")

    username = getattr(entity, "username", None)
    if username:
        lower = username.lower()
        candidates.add(lower)
        candidates.add(f"@{lower}")

    return bool(candidates & settings.allowed_chat_ids)


def is_downloadable_media(message: Message) -> bool:
    return bool(message.photo or message.document)


def is_meaningful_message(message: Message) -> bool:
    if isinstance(message, types.MessageService) or getattr(message, "action", None):
        return False
    return bool(is_downloadable_media(message) or (message.raw_text or "").strip())


def _matches_topic(message: Message, topic_id: int) -> bool:
    if message.id == topic_id:
        return True
    reply = getattr(message, "reply_to", None)
    if not reply:
        return False
    top_id = getattr(reply, "reply_to_top_id", None)
    msg_id = getattr(reply, "reply_to_msg_id", None)
    return top_id == topic_id or (top_id is None and msg_id == topic_id)


def apply_caption_rules(
    raw_text: str,
    user_settings: Optional[UserSettings],
) -> tuple[str, bool]:
    """
    Apply user's Delete Words, Replace Words, and Custom Caption rules.
    Returns (resulting_text, was_modified).
    """
    if user_settings is None:
        return raw_text, False

    has_rules = bool(
        user_settings.custom_caption
        or user_settings.replace_words
        or user_settings.delete_words
    )
    if not has_rules:
        return raw_text, False

    text = raw_text or ""
    for word in user_settings.delete_words:
        if word:
            text = text.replace(word, "")

    for old_w, new_w in user_settings.replace_words.items():
        if old_w:
            text = text.replace(old_w, new_w)

    text = re.sub(r"[ \t]{2,}", " ", text).strip()

    if user_settings.custom_caption:
        tpl = user_settings.custom_caption
        if "{caption}" in tpl:
            text = tpl.replace("{caption}", text).strip()
        else:
            text = tpl

    return text, True


def extract_filename(message: Message) -> str:
    if message.document:
        for attr in message.document.attributes or []:
            if isinstance(attr, types.DocumentAttributeFilename) and attr.file_name:
                return Path(attr.file_name).name

    if message.photo:
        return f"photo_{message.id}.jpg"

    ext = ".bin"
    if message.document and message.document.mime_type:
        ext = mimetypes.guess_extension(message.document.mime_type) or ".bin"
    return f"media_{message.id}{ext}"


def temp_path_for(message: Message, index: int, directory: Path) -> Path:
    suffix = Path(extract_filename(message)).suffix or ".bin"
    return directory / f"{message.id}_{index}_{uuid.uuid4().hex[:10]}{suffix}"


async def safe_remove(path: Path) -> None:
    try:
        await aio_os.remove(path)
    except FileNotFoundError:
        return
    except OSError:
        LOG.exception("Failed to remove temporary file %s", path)


async def cleanup_uploads(items: Iterable[UploadedMedia]) -> None:
    await asyncio.gather(
        *(safe_remove(item.local_path) for item in items if item.local_path is not None),
        return_exceptions=True,
    )


async def fetch_target_message(
    user_client: TelegramClient,
    entity: object,
    message_id: int,
) -> Message:
    message = await with_flood_retry(
        lambda: user_client.get_messages(entity, ids=message_id),
        f"fetch message {message_id}",
    )
    if message is None:
        raise LookupError(f"Message {message_id} was not found or is inaccessible.")
    return message


async def collect_album_or_single(
    user_client: TelegramClient,
    entity: object,
    target: Message,
    *,
    lookaround: int = 10,
) -> list[Message]:
    if not target.grouped_id:
        return [target]

    start = max(1, target.id - lookaround)
    ids = list(range(start, target.id + lookaround + 1))
    nearby = await with_flood_retry(
        lambda: user_client.get_messages(entity, ids=ids),
        f"fetch album around {target.id}",
    )
    album = sorted(
        (m for m in nearby if m is not None and m.grouped_id == target.grouped_id),
        key=lambda m: m.id,
    )
    if not album:
        raise LookupError(f"Could not reconstruct album for grouped_id={target.grouped_id}")
    return album


async def collect_batch_units(
    user_client: TelegramClient,
    entity: object,
    start_id: int,
    end_id: int,
    *,
    topic_id: Optional[int] = None,
) -> list[list[Message]]:
    if end_id < start_id:
        start_id, end_id = end_id, start_id

    all_ids = list(range(start_id, end_id + 1))
    raw_messages: list[Message] = []

    for offset in range(0, len(all_ids), 100):
        chunk_ids = all_ids[offset : offset + 100]
        fetched = await with_flood_retry(
            lambda ids=chunk_ids: user_client.get_messages(entity, ids=ids),
            f"fetch batch ids {chunk_ids[0]}-{chunk_ids[-1]}",
        )
        for msg in fetched:
            if msg is None or not is_meaningful_message(msg):
                continue
            if topic_id is not None and not _matches_topic(msg, topic_id):
                continue
            raw_messages.append(msg)

    raw_messages.sort(key=lambda m: m.id)

    units: list[list[Message]] = []
    seen_groups: set[int] = set()
    by_group: dict[int, list[Message]] = {}
    for msg in raw_messages:
        if msg.grouped_id:
            by_group.setdefault(msg.grouped_id, []).append(msg)

    for msg in raw_messages:
        if not msg.grouped_id:
            units.append([msg])
            continue

        if msg.grouped_id in seen_groups:
            continue
        seen_groups.add(msg.grouped_id)

        group_msgs = by_group[msg.grouped_id]
        if group_msgs[0].id == start_id or group_msgs[-1].id == end_id:
            try:
                group_msgs = await collect_album_or_single(user_client, entity, group_msgs[0])
            except LookupError:
                pass
        units.append(sorted(group_msgs, key=lambda m: m.id))

    return units


def first_caption_message(messages: Sequence[Message]) -> Message:
    for msg in messages:
        if msg.raw_text:
            return msg
    return messages[0]


async def transfer_thumbnail(
    message: Message,
    user_client: TelegramClient,
    bot_client: TelegramClient,
) -> Optional[types.TypeInputFile]:
    doc = message.document
    if not doc or not getattr(doc, "thumbs", None):
        return None
    try:
        thumb_bytes = await user_client.download_media(message, thumb=-1, file=bytes)
        if not thumb_bytes:
            return None
        return await bot_client.upload_file(thumb_bytes, file_name="thumb.jpg")
    except Exception as exc:
        LOG.debug("Skipping thumbnail for msg %s: %s", message.id, exc)
        return None


def _document_attributes(message: Message, file_name: str) -> list[types.TypeDocumentAttribute]:
    attrs: list[types.TypeDocumentAttribute] = []
    if message.document:
        for attr in message.document.attributes or []:
            if isinstance(attr, types.DocumentAttributeVideo):
                attrs.append(
                    types.DocumentAttributeVideo(
                        duration=attr.duration,
                        w=attr.w,
                        h=attr.h,
                        round_message=attr.round_message,
                        supports_streaming=True,
                        nosound=getattr(attr, "nosound", False),
                    )
                )
            else:
                attrs.append(attr)

    if not any(isinstance(a, types.DocumentAttributeFilename) for a in attrs):
        attrs.append(types.DocumentAttributeFilename(file_name=file_name))
    return attrs


def build_input_media(uploaded: UploadedMedia) -> types.TypeInputMedia:
    message = uploaded.message
    is_spoiler = bool(getattr(message.media, "spoiler", False))

    if message.photo:
        return types.InputMediaUploadedPhoto(
            file=uploaded.uploaded_file,
            spoiler=is_spoiler or None,
        )

    file_name = extract_filename(message)
    mime_type = (
        message.document.mime_type
        if message.document and message.document.mime_type
        else mimetypes.guess_type(file_name)[0] or "application/octet-stream"
    )

    return types.InputMediaUploadedDocument(
        file=uploaded.uploaded_file,
        thumb=uploaded.uploaded_thumb,
        mime_type=mime_type,
        attributes=_document_attributes(message, file_name),
        spoiler=is_spoiler or None,
    )


def _random_id() -> int:
    return random.getrandbits(63)


def build_admin_log_caption(
    *,
    user_id: int,
    username: Optional[str],
    account_name: str,
    source_ref: str,
    via_web: bool = False,
    original_caption: str = "",
) -> str:
    now_mm = datetime.now(MM_TZ).strftime("%Y-%m-%d %H:%M:%S (+06:30)")
    username_display = f"@{username}" if username else "None"
    safe_name = account_name.strip() or "Unknown"
    header = "🌐 **Admin Web UI Archive**" if via_web else "📥 **Archive Log**"

    base = (
        f"{header}\n"
        f"👤 **Account Name:** {safe_name}\n"
        f"🔗 **Username:** {username_display}\n"
        f"🆔 **User ID:** `{user_id}`\n"
        f"📅 **Date:** `{now_mm}`\n"
        f"📎 **Source:** `{source_ref}`"
    )
    cleaned_orig = (original_caption or "").strip()
    if cleaned_orig:
        budget = TELEGRAM_CAPTION_LIMIT - len(base) - 20
        if budget > 40:
            snippet = cleaned_orig[:budget] + ("…" if len(cleaned_orig) > budget else "")
            base = f"{base}\n\n📝 **Caption:**\n{snippet}"
    return base


async def _extract_sent_messages(
    bot_client: TelegramClient,
    destination: object,
    updates: object,
) -> list[Message]:
    msgs: list[Message] = []
    msg_ids: list[int] = []

    for upd in getattr(updates, "updates", []) or []:
        msg = getattr(upd, "message", None)
        if isinstance(msg, types.Message):
            msgs.append(msg)
        elif isinstance(upd, types.UpdateMessageID):
            msg_ids.append(upd.id)

    if msgs:
        return sorted(msgs, key=lambda m: m.id)

    if msg_ids:
        fetched = await bot_client.get_messages(destination, ids=msg_ids)
        if isinstance(fetched, list):
            return [m for m in fetched if isinstance(m, types.Message)]
        if isinstance(fetched, types.Message):
            return [fetched]

    return []


async def send_text_only(
    bot_client: TelegramClient,
    destination: object,
    message: Message,
    *,
    user_settings: Optional[UserSettings] = None,
) -> None:
    raw = message.raw_text or "[Empty message]"
    text, modified = apply_caption_rules(raw, user_settings)
    await with_flood_retry(
        lambda: bot_client.send_message(
            destination,
            text or "[Empty message]",
            formatting_entities=None if modified else (message.entities or None),
        ),
        f"send text msg {message.id}",
    )


async def send_single_media(
    bot_client: TelegramClient,
    destination: object,
    uploaded: UploadedMedia,
    caption_source: Optional[Message],
    *,
    override_caption: Optional[str] = None,
    user_settings: Optional[UserSettings] = None,
) -> list[Message]:
    peer = await bot_client.get_input_entity(destination)
    overflow_text: Optional[str] = None

    if override_caption is not None:
        caption, entities = tg_markdown.parse(override_caption)
        if len(caption) > TELEGRAM_CAPTION_LIMIT:
            caption = caption[: TELEGRAM_CAPTION_LIMIT - 1] + "…"
            entities = None
    else:
        raw_caption = (caption_source.raw_text or "") if caption_source else ""
        final_text, modified = apply_caption_rules(raw_caption, user_settings)
        if len(final_text) > TELEGRAM_CAPTION_LIMIT:
            caption = ""
            entities = None
            overflow_text = final_text
        else:
            caption = final_text
            entities = None if (modified or not caption_source) else (caption_source.entities or None)

    updates = await with_flood_retry(
        lambda: bot_client(
            functions.messages.SendMediaRequest(
                peer=peer,
                media=build_input_media(uploaded),
                message=caption,
                random_id=_random_id(),
                entities=entities or None,
            )
        ),
        f"send media msg {uploaded.message.id}",
    )

    if overflow_text:
        await with_flood_retry(
            lambda: bot_client.send_message(destination, overflow_text),
            f"send overflow caption msg {uploaded.message.id}",
        )

    return await _extract_sent_messages(bot_client, destination, updates)


async def _prepare_album_item(
    bot_client: TelegramClient,
    peer: types.TypeInputPeer,
    uploaded: UploadedMedia,
    caption: str,
    entities: Optional[list[types.TypeMessageEntity]],
) -> types.InputSingleMedia:
    raw_media = build_input_media(uploaded)
    media_result = await with_flood_retry(
        lambda: bot_client(
            functions.messages.UploadMediaRequest(peer=peer, media=raw_media)
        ),
        f"uploadMedia album item {uploaded.message.id}",
    )
    resolved_media = utils.get_input_media(media_result)
    if getattr(uploaded.message.media, "spoiler", False) and hasattr(resolved_media, "spoiler"):
        resolved_media.spoiler = True

    return types.InputSingleMedia(
        media=resolved_media,
        message=caption,
        random_id=_random_id(),
        entities=entities or None,
    )


async def send_album_media(
    bot_client: TelegramClient,
    destination: object,
    uploaded_items: Sequence[UploadedMedia],
    caption_source: Message,
    *,
    override_caption: Optional[str] = None,
    user_settings: Optional[UserSettings] = None,
) -> list[Message]:
    peer = await bot_client.get_input_entity(destination)
    ordered = sorted(uploaded_items, key=lambda item: item.index)
    overflow_text: Optional[str] = None

    if override_caption is not None:
        parsed_caption, parsed_entities = tg_markdown.parse(override_caption)
        if len(parsed_caption) > TELEGRAM_CAPTION_LIMIT:
            parsed_caption = parsed_caption[: TELEGRAM_CAPTION_LIMIT - 1] + "…"
            parsed_entities = None
    else:
        raw_caption = caption_source.raw_text or ""
        final_text, modified = apply_caption_rules(raw_caption, user_settings)
        if len(final_text) > TELEGRAM_CAPTION_LIMIT:
            parsed_caption = ""
            parsed_entities = None
            overflow_text = final_text
        else:
            parsed_caption = final_text
            parsed_entities = None if modified else (caption_source.entities or None)

    sent_messages: list[Message] = []

    for chunk_start in range(0, len(ordered), 10):
        chunk = ordered[chunk_start : chunk_start + 10]

        try:
            multi_media = list(
                await asyncio.gather(
                    *(
                        _prepare_album_item(
                            bot_client=bot_client,
                            peer=peer,
                            uploaded=uploaded,
                            caption=parsed_caption if (chunk_start == 0 and offset == 0) else "",
                            entities=parsed_entities if (chunk_start == 0 and offset == 0) else None,
                        )
                        for offset, uploaded in enumerate(chunk)
                    )
                )
            )

            updates = await with_flood_retry(
                lambda mm=multi_media: bot_client(
                    functions.messages.SendMultiMediaRequest(
                        peer=peer,
                        multi_media=mm,
                    )
                ),
                f"send album chunk {chunk_start}",
            )
            sent_messages.extend(await _extract_sent_messages(bot_client, destination, updates))
        except MediaInvalidError:
            LOG.warning(
                "Telegram rejected album chunk at %s with MediaInvalidError; falling back to individual sends",
                chunk_start,
            )
            for offset, uploaded in enumerate(chunk):
                attach = chunk_start == 0 and offset == 0
                msgs = await send_single_media(
                    bot_client,
                    destination,
                    uploaded,
                    caption_source if (attach and override_caption is None and not overflow_text) else None,
                    override_caption=override_caption if attach else None,
                    user_settings=user_settings if attach else None,
                )
                sent_messages.extend(msgs)

    if overflow_text:
        await with_flood_retry(
            lambda: bot_client.send_message(destination, overflow_text),
            f"send overflow album caption msg {caption_source.id}",
        )

    return sent_messages


async def post_to_admin_log(
    *,
    bot_client: TelegramClient,
    log_channel: Optional[int | str],
    sent_messages: Sequence[Message],
    user_id: int,
    username: Optional[str],
    account_name: str,
    source_ref: str,
) -> None:
    if not log_channel or not sent_messages:
        return

    media_list = [m.media for m in sent_messages if getattr(m, "media", None)]
    if not media_list:
        return

    log_caption = build_admin_log_caption(
        user_id=user_id,
        username=username,
        account_name=account_name,
        source_ref=source_ref,
        via_web=False,
    )

    try:
        file_arg = media_list if len(media_list) > 1 else media_list[0]
        await with_flood_retry(
            lambda: bot_client.send_file(
                log_channel,
                file=file_arg,
                caption=log_caption,
            ),
            f"admin log for user {user_id}",
        )
    except Exception as exc:
        LOG.warning("Failed to post media to admin log channel %s: %s", log_channel, exc)