from __future__ import annotations

import asyncio
import copy
import hashlib
import logging
import math
import random
from pathlib import Path
from typing import Awaitable, Callable, Optional, TypeVar

import aiofiles.os as aio_os
from telethon import TelegramClient, helpers, types, utils
from telethon.errors import FloodWaitError
from telethon.network import MTProtoSender
from telethon.tl.alltlobjects import LAYER
from telethon.tl.custom.message import Message
from telethon.tl.functions import InvokeWithLayerRequest
from telethon.tl.functions.auth import (
    ExportAuthorizationRequest,
    ImportAuthorizationRequest,
)
from telethon.tl.functions.upload import (
    GetFileRequest,
    SaveBigFilePartRequest,
    SaveFilePartRequest,
)
from telethon.tl.types import InputFile, InputFileBig, TypeInputFile

from archiver.native_io import NativeFileHandle

LOG = logging.getLogger(__name__)

T = TypeVar("T")
ProgressCallback = Callable[[int, int], Awaitable[None]]

PART_SIZE = 512 * 1024
BIG_FILE_THRESHOLD = 10 * 1024 * 1024


async def with_flood_retry(
    operation: Callable[[], Awaitable[T]],
    label: str,
    *,
    max_attempts: int = 6,
) -> T:
    """Execute a coroutine factory with FloodWait-aware backoff and jitter."""
    attempt = 0
    while True:
        try:
            return await operation()
        except FloodWaitError as exc:
            attempt += 1
            if attempt >= max_attempts:
                raise
            wait_for = exc.seconds + 1.0 + random.uniform(0.2, 1.2)
            LOG.warning(
                "FloodWait during %s: sleeping %.1fs (attempt %s/%s)",
                label,
                wait_for,
                attempt,
                max_attempts,
            )
            await asyncio.sleep(wait_for)


class _SenderPool:
    """Manages N parallel MTProtoSender connections to a target Telegram DC."""

    def __init__(
        self,
        client: TelegramClient,
        dc_id: Optional[int] = None,
        *,
        workers: int = 10,
    ) -> None:
        self.client = client
        self.dc_id = dc_id or client.session.dc_id
        self.workers = max(1, workers)
        self.auth_key = (
            client.session.auth_key
            if self.dc_id == client.session.dc_id
            else None
        )
        self.senders: list[MTProtoSender] = []

    async def _create_sender(self) -> MTProtoSender:
        dc = await self.client._get_dc(self.dc_id)
        sender = MTProtoSender(
            self.auth_key,
            loggers=self.client._log,
            auto_reconnect=False,
        )
        try:
            await sender.connect(
                self.client._connection(
                    dc.ip_address,
                    dc.port,
                    dc.id,
                    loggers=self.client._log,
                    proxy=self.client._proxy,
                )
            )
            if self.auth_key is None:
                auth = await self.client(ExportAuthorizationRequest(self.dc_id))
                init_req = copy.copy(self.client._init_request)
                init_req.query = ImportAuthorizationRequest(id=auth.id, bytes=auth.bytes)
                await sender.send(InvokeWithLayerRequest(LAYER, init_req))
                self.auth_key = sender.auth_key
            return sender
        except BaseException:
            await sender.disconnect()
            raise

    async def open(self, count: int) -> list[MTProtoSender]:
        target = max(1, min(self.workers, count))
        try:
            first = await self._create_sender()
            self.senders.append(first)
            if target > 1:
                rest = await asyncio.gather(
                    *(self._create_sender() for _ in range(target - 1)),
                    return_exceptions=True,
                )
                for item in rest:
                    if isinstance(item, MTProtoSender):
                        self.senders.append(item)
                    else:
                        LOG.debug("Dropped failed extra MTProto worker: %s", item)
            return self.senders
        except BaseException:
            await self.close()
            raise

    async def close(self) -> None:
        if self.senders:
            senders = self.senders
            self.senders = []
            await asyncio.gather(
                *(s.disconnect() for s in senders),
                return_exceptions=True,
            )

    async def __aenter__(self) -> _SenderPool:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()


async def _fetch_exact_part(
    client: TelegramClient,
    sender: MTProtoSender,
    location: types.TypeInputFileLocation,
    part_idx: int,
    file_size: int,
) -> bytes:
    """Fetch one exact 512 KB (or final tail) part, looping if Telegram returns smaller sub-chunks."""
    offset = part_idx * PART_SIZE
    expected_len = min(PART_SIZE, file_size - offset)
    buf = bytearray()

    while len(buf) < expected_len:
        cur_offset = offset + len(buf)
        remaining = expected_len - len(buf)
        req = GetFileRequest(location=location, offset=cur_offset, limit=PART_SIZE)
        res = await with_flood_retry(
            lambda r=req: client._call(sender, r),
            f"dl part {part_idx}@{cur_offset}",
        )
        if isinstance(res, types.upload.FileCdnRedirect):
            raise RuntimeError("CDN redirect encountered; falling back to standard download")
        chunk = res.bytes
        if not chunk:
            break
        buf.extend(chunk[:remaining])
        if len(buf) < expected_len and (len(buf) % 4096 != 0):
            raise RuntimeError(f"Unaligned partial chunk ({len(buf)}B) at part {part_idx}")

    if len(buf) != expected_len:
        raise RuntimeError(f"Short read at part {part_idx}: got {len(buf)}/{expected_len} bytes")
    return bytes(buf)


async def fast_relay_transfer(
    user_client: TelegramClient,
    bot_client: TelegramClient,
    message: Message,
    file_name: str,
    *,
    workers: int = 10,
    buffer_maxsize: int = 10,
    dl_progress_cb: Optional[ProgressCallback] = None,
    ul_progress_cb: Optional[ProgressCallback] = None,
) -> TypeInputFile:
    """
    Zero-Disk Simultaneous RAM Relay for large documents (> 10 MB) with strict
    backpressure (buffer_maxsize=10 -> max ~5 MB RAM buffered per active stream).
    """
    doc = message.document
    if not doc or not doc.size or doc.size <= BIG_FILE_THRESHOLD:
        raise ValueError("RAM relay requires a document strictly larger than 10 MB")

    file_size = doc.size
    dc_id, location = utils.get_input_location(doc)
    part_count = math.ceil(file_size / PART_SIZE)
    file_id = helpers.generate_random_long()

    buffer_queue: asyncio.Queue[Optional[tuple[int, bytes]]] = asyncio.Queue(
        maxsize=max(2, buffer_maxsize)
    )
    next_part = 0
    dl_bytes = 0
    ul_bytes = 0

    async with (
        _SenderPool(user_client, dc_id=dc_id, workers=workers) as dl_pool,
        _SenderPool(bot_client, dc_id=bot_client.session.dc_id, workers=workers) as ul_pool,
    ):
        dl_senders, ul_senders = await asyncio.gather(
            dl_pool.open(part_count),
            ul_pool.open(part_count),
        )

        async def dl_worker(sender: MTProtoSender) -> None:
            nonlocal next_part, dl_bytes
            while True:
                if next_part >= part_count:
                    return
                part_idx = next_part
                next_part += 1

                data = await _fetch_exact_part(user_client, sender, location, part_idx, file_size)
                dl_bytes += len(data)
                if dl_progress_cb:
                    await dl_progress_cb(min(dl_bytes, file_size), file_size)
                await buffer_queue.put((part_idx, data))

        async def dl_supervisor() -> None:
            dl_tasks = [
                asyncio.create_task(dl_worker(s), name=f"relay-dl-{i}")
                for i, s in enumerate(dl_senders)
            ]
            try:
                await asyncio.gather(*dl_tasks)
            except BaseException:
                for t in dl_tasks:
                    if not t.done():
                        t.cancel()
                await asyncio.gather(*dl_tasks, return_exceptions=True)
                raise
            for _ in range(len(ul_senders)):
                await buffer_queue.put(None)

        async def ul_worker(sender: MTProtoSender) -> None:
            nonlocal ul_bytes
            while True:
                item = await buffer_queue.get()
                try:
                    if item is None:
                        return
                    part_idx, data = item
                    req = SaveBigFilePartRequest(file_id, part_idx, part_count, data)
                    ok = await with_flood_retry(
                        lambda r=req: bot_client._call(sender, r),
                        f"relay-ul part {part_idx}/{part_count}",
                    )
                    if not ok:
                        raise RuntimeError(f"Telegram rejected big file part {part_idx}")
                    ul_bytes += len(data)
                    if ul_progress_cb:
                        await ul_progress_cb(min(ul_bytes, file_size), file_size)
                finally:
                    buffer_queue.task_done()

        tasks = [
            asyncio.create_task(dl_supervisor(), name="relay-dl-supervisor"),
            *(
                asyncio.create_task(ul_worker(s), name=f"relay-ul-{i}")
                for i, s in enumerate(ul_senders)
            ),
        ]
        try:
            await asyncio.gather(*tasks)
        except BaseException:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise

    return InputFileBig(id=file_id, parts=part_count, name=file_name)


async def fast_download(
    client: TelegramClient,
    message: Message,
    dest: Path,
    *,
    workers: int = 10,
    min_parallel_bytes: int = 5 * 1024 * 1024,
    progress_cb: Optional[ProgressCallback] = None,
) -> Path:
    """Sliding-window parallel MTProto downloader writing directly via C++ libfastio.so."""
    doc = message.document
    use_parallel = workers > 1 and doc is not None and (doc.size or 0) >= min_parallel_bytes

    if use_parallel and doc is not None:
        file_size = doc.size
        dc_id, location = utils.get_input_location(doc)
        part_count = math.ceil(file_size / PART_SIZE)
        next_part = 0
        downloaded = 0

        try:
            async with (
                _SenderPool(client, dc_id=dc_id, workers=workers) as pool,
                await NativeFileHandle.open_write(dest, file_size) as fh,
            ):
                senders = await pool.open(part_count)

                async def worker(sender: MTProtoSender) -> None:
                    nonlocal next_part, downloaded
                    while True:
                        if next_part >= part_count:
                            return
                        part_idx = next_part
                        next_part += 1

                        data = await _fetch_exact_part(client, sender, location, part_idx, file_size)
                        await fh.pwrite(data, part_idx * PART_SIZE)
                        downloaded += len(data)
                        if progress_cb:
                            await progress_cb(min(downloaded, file_size), file_size)

                tasks = [
                    asyncio.create_task(worker(s), name=f"pdl-{i}")
                    for i, s in enumerate(senders)
                ]
                try:
                    await asyncio.gather(*tasks)
                except BaseException:
                    for t in tasks:
                        if not t.done():
                            t.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
                    raise
            return dest
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning(
                "Parallel C++ download failed for msg %s (%s); falling back to standard download",
                message.id,
                exc,
            )
            try:
                await aio_os.remove(dest)
            except OSError:
                pass

    downloaded_path = await with_flood_retry(
        lambda: client.download_media(message, file=str(dest), progress_callback=progress_cb),
        f"standard-dl msg {message.id}",
    )
    if not downloaded_path:
        raise RuntimeError(f"Message {message.id} did not produce a downloadable file")
    return Path(downloaded_path)


async def fast_upload(
    client: TelegramClient,
    path: Path,
    file_name: str,
    *,
    workers: int = 10,
    buffer_maxsize: int = 10,
    min_parallel_bytes: int = 5 * 1024 * 1024,
    progress_cb: Optional[ProgressCallback] = None,
) -> TypeInputFile:
    """Parallel MTProto uploader reading chunks via C++ libfastio.so with bounded queue."""
    file_size = (await aio_os.stat(path)).st_size
    if file_size <= 0:
        raise ValueError(f"Cannot upload empty file: {path}")

    if workers > 1 and file_size >= min_parallel_bytes:
        is_large = file_size > BIG_FILE_THRESHOLD
        part_count = math.ceil(file_size / PART_SIZE)
        file_id = helpers.generate_random_long()
        hash_md5 = hashlib.md5() if not is_large else None
        uploaded_bytes = 0

        try:
            async with (
                _SenderPool(client, dc_id=client.session.dc_id, workers=workers) as pool,
                await NativeFileHandle.open_read(path) as fh,
            ):
                senders = await pool.open(part_count)
                queue: asyncio.Queue[Optional[tuple[int, bytes]]] = asyncio.Queue(
                    maxsize=max(2, buffer_maxsize)
                )

                async def producer() -> None:
                    for part_idx in range(part_count):
                        chunk = await fh.pread(PART_SIZE, part_idx * PART_SIZE)
                        if not chunk:
                            break
                        if hash_md5 is not None:
                            hash_md5.update(chunk)
                        await queue.put((part_idx, chunk))
                    for _ in range(len(senders)):
                        await queue.put(None)

                async def worker(sender: MTProtoSender) -> None:
                    nonlocal uploaded_bytes
                    while True:
                        item = await queue.get()
                        try:
                            if item is None:
                                return
                            part_idx, chunk = item
                            req = (
                                SaveBigFilePartRequest(file_id, part_idx, part_count, chunk)
                                if is_large
                                else SaveFilePartRequest(file_id, part_idx, chunk)
                            )
                            ok = await with_flood_retry(
                                lambda r=req: client._call(sender, r),
                                f"pul part {part_idx}/{part_count}",
                            )
                            if not ok:
                                raise RuntimeError(f"Telegram rejected file part {part_idx}")
                            uploaded_bytes += len(chunk)
                            if progress_cb:
                                await progress_cb(min(uploaded_bytes, file_size), file_size)
                        finally:
                            queue.task_done()

                tasks = [
                    asyncio.create_task(producer(), name="pul-producer"),
                    *(
                        asyncio.create_task(worker(s), name=f"pul-worker-{i}")
                        for i, s in enumerate(senders)
                    ),
                ]
                try:
                    await asyncio.gather(*tasks)
                except BaseException:
                    for t in tasks:
                        if not t.done():
                            t.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
                    raise

            if is_large:
                return InputFileBig(id=file_id, parts=part_count, name=file_name)
            assert hash_md5 is not None
            return InputFile(
                id=file_id,
                parts=part_count,
                name=file_name,
                md5_checksum=hash_md5.hexdigest(),
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning(
                "Parallel C++ upload failed for %s (%s); falling back to standard upload",
                file_name,
                exc,
            )

    return await with_flood_retry(
        lambda: client.upload_file(
            str(path),
            part_size_kb=512,
            file_name=file_name,
            progress_callback=progress_cb,
        ),
        f"standard-ul {file_name}",
    )