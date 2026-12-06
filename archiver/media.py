from __future__ import annotations

import asyncio
import logging
import mimetypes
import random
import re
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Optional, Sequence

import aiofiles.os as aio_os
from telethon import TelegramClient, functions, types, utils
from telethon.tl.custom.message import Message

from archiver.config import Settings
from archiver.fast_transfer import with_flood_retry

LOG = logging.getLogger(__name__)

TELEGRAM_CAPTION_LIMIT = 1024

# Supports public, private (t.me/c/...), and forum topic links (t.me/c/chat/topic/msg)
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


@dataclass
class UploadedMedia:
    index: int
    message: Message
    local_path: Path
    uploaded_file: types.TypeInputFile
    uploaded_thumb: Optional[types.TypeInputFile] = None


def parse_message_link(text: str) -> Optional[ParsedLink]:
    match = LINK_RE.search(text or "")
    if not match:
        return None
    if match.group("private_chat_id"):
        private_id = int(match.group("private_chat_id"))
        return ParsedLink(
            original=match.group(0),
            entity_ref=int(f"-100{private_id}"),
            message_id=int(match.group("private_message_id")),
            kind="private",
            private_link_chat_id=private_id,
        )
    return ParsedLink(
        original=match.group(0),
        entity_ref=match.group("username"),
        message_id=int(match.group("public_message_id")),
        kind="public",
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
    """Return True only for actual media files (photos/documents), skipping web previews/polls."""
    return bool(message.photo or message.document)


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
    await asyncio.gather(*(safe_remove(item.local_path) for item in items), return_exceptions=True)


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
    """Download document/video thumbnail into RAM and upload it to bot_client."""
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
                # Ensure inline streaming is enabled for transferred videos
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


async def send_text_only(
    bot_client: TelegramClient,
    destination: object,
    message: Message,
) -> None:
    text = message.raw_text or "[Empty message]"
    await with_flood_retry(
        lambda: bot_client.send_message(
            destination,
            text,
            formatting_entities=message.entities or None,
        ),
        f"send text msg {message.id}",
    )


async def send_single_media(
    bot_client: TelegramClient,
    destination: object,
    uploaded: UploadedMedia,
    caption_source: Message,
) -> None:
    peer = await bot_client.get_input_entity(destination)
    raw_caption = caption_source.raw_text or ""
    overflow = len(raw_caption) > TELEGRAM_CAPTION_LIMIT

    caption = "" if overflow else raw_caption
    entities = None if overflow else (caption_source.entities or None)

    await with_flood_retry(
        lambda: bot_client(
            functions.messages.SendMediaRequest(
                peer=peer,
                media=build_input_media(uploaded),
                message=caption,
                random_id=_random_id(),
                entities=entities,
            )
        ),
        f"send media msg {uploaded.message.id}",
    )

    if overflow:
        await send_text_only(bot_client, destination, caption_source)


async def send_album_media(
    bot_client: TelegramClient,
    destination: object,
    uploaded_items: Sequence[UploadedMedia],
    caption_source: Message,
) -> None:
    peer = await bot_client.get_input_entity(destination)
    ordered = sorted(uploaded_items, key=lambda item: item.index)

    raw_caption = caption_source.raw_text or ""
    overflow = len(raw_caption) > TELEGRAM_CAPTION_LIMIT

    for chunk_start in range(0, len(ordered), 10):
        chunk = ordered[chunk_start : chunk_start + 10]
        multi_media: list[types.InputSingleMedia] = []

        for offset, uploaded in enumerate(chunk):
            attach_caption = (chunk_start == 0 and offset == 0) and not overflow
            multi_media.append(
                types.InputSingleMedia(
                    media=build_input_media(uploaded),
                    message=raw_caption if attach_caption else "",
                    random_id=_random_id(),
                    entities=(caption_source.entities or None) if attach_caption else None,
                )
            )

        await with_flood_retry(
            lambda: bot_client(
                functions.messages.SendMultiMediaRequest(
                    peer=peer,
                    multi_media=multi_media,
                )
            ),
            f"send album chunk {chunk_start}",
        )

    if overflow:
        await send_text_only(bot_client, destination, caption_source)
