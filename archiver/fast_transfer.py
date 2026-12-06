from __future__ import annotations

import asyncio
import copy
import hashlib
import logging
import math
import random
from pathlib import Path
from typing import Awaitable, Callable, Optional, TypeVar

import aiofiles
import aiofiles.os as aio_os
from telethon import TelegramClient, helpers, utils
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

LOG = logging.getLogger(__name__)

T = TypeVar("T")
ProgressCallback = Callable[[int, int], Awaitable[None]]

# 512 KB is the maximum chunk size allowed by Telegram MTProto for maximum throughput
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


class ParallelTransferrer:
    """
    Multi-connection MTProto file transfer engine.

    Opens N concurrent MTProtoSender connections to the target Telegram DC so
    large files can saturate VPS gigabit links instead of stalling on a single
    TCP stream.
    """

    def __init__(
        self,
        client: TelegramClient,
        dc_id: Optional[int] = None,
        *,
        workers: int = 8,
    ) -> None:
        self.client = client
        self.dc_id = dc_id or client.session.dc_id
        self.workers = max(1, workers)
        self.auth_key = (
            client.session.auth_key
            if self.dc_id == client.session.dc_id
            else None
        )

    async def _create_sender(self) -> MTProtoSender:
        dc = await self.client._get_dc(self.dc_id)
        sender = MTProtoSender(self.auth_key, loggers=self.client._log)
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

    async def _open_pool(self, count: int) -> list[MTProtoSender]:
        senders: list[MTProtoSender] = []
        try:
            # First sender establishes/exports cross-DC auth key if needed
            first = await self._create_sender()
            senders.append(first)
            if count > 1:
                rest = await asyncio.gather(
                    *(self._create_sender() for _ in range(count - 1)),
                    return_exceptions=True,
                )
                errors = []
                for item in rest:
                    if isinstance(item, MTProtoSender):
                        senders.append(item)
                    else:
                        errors.append(item)
                if errors:
                    raise errors[0]
            return senders
        except BaseException:
            await self._close_pool(senders)
            raise

    @staticmethod
    async def _close_pool(senders: list[MTProtoSender]) -> None:
        if senders:
            await asyncio.gather(
                *(sender.disconnect() for sender in senders),
                return_exceptions=True,
            )

    async def download_document(
        self,
        message: Message,
        dest: Path,
        progress_cb: Optional[ProgressCallback] = None,
    ) -> Path:
        doc = message.document
        if not doc:
            raise ValueError("Parallel download requires a document message")

        file_size = doc.size
        dc_id, location = utils.get_input_location(doc)
        self.dc_id = dc_id
        self.auth_key = (
            self.client.session.auth_key
            if self.dc_id == self.client.session.dc_id
            else None
        )

        part_count = math.ceil(file_size / PART_SIZE)
        conn_count = min(self.workers, max(1, part_count))
        senders = await self._open_pool(conn_count)

        async def fetch_chunk(sender: MTProtoSender, part_idx: int) -> bytes:
            offset = part_idx * PART_SIZE
            if offset >= file_size:
                return b""
            req = GetFileRequest(location=location, offset=offset, limit=PART_SIZE)
            result = await with_flood_retry(
                lambda: self.client._call(sender, req),
                f"parallel-dl part {part_idx}",
            )
            return result.bytes

        downloaded = 0
        try:
            async with aiofiles.open(dest, "wb") as out:
                for base_part in range(0, part_count, conn_count):
                    batch_indices = [
                        base_part + i
                        for i in range(conn_count)
                        if base_part + i < part_count
                    ]
                    chunks = await asyncio.gather(
                        *(
                            fetch_chunk(senders[i], part_idx)
                            for i, part_idx in enumerate(batch_indices)
                        )
                    )
                    for chunk in chunks:
                        if not chunk:
                            continue
                        await out.write(chunk)
                        downloaded += len(chunk)
                    if progress_cb:
                        await progress_cb(min(downloaded, file_size), file_size)
            return dest
        finally:
            await self._close_pool(senders)

    async def upload_file(
        self,
        path: Path,
        file_name: str,
        progress_cb: Optional[ProgressCallback] = None,
    ) -> TypeInputFile:
        file_size = (await aio_os.stat(path)).st_size
        if file_size <= 0:
            raise ValueError(f"Cannot upload empty file: {path}")

        is_large = file_size > BIG_FILE_THRESHOLD
        part_count = math.ceil(file_size / PART_SIZE)
        file_id = helpers.generate_random_long()
        conn_count = min(self.workers, max(1, part_count))

        senders = await self._open_pool(conn_count)
        queue: asyncio.Queue[Optional[tuple[int, bytes]]] = asyncio.Queue(maxsize=conn_count * 2)
        hash_md5 = hashlib.md5() if not is_large else None
        uploaded_bytes = 0

        async def producer() -> None:
            part_index = 0
            async with aiofiles.open(path, "rb") as src:
                while True:
                    chunk = await src.read(PART_SIZE)
                    if not chunk:
                        break
                    if hash_md5 is not None:
                        hash_md5.update(chunk)
                    await queue.put((part_index, chunk))
                    part_index += 1
            for _ in range(conn_count):
                await queue.put(None)

        async def worker(sender: MTProtoSender) -> None:
            nonlocal uploaded_bytes
            while True:
                item = await queue.get()
                try:
                    if item is None:
                        return
                    part_index, chunk = item
                    if is_large:
                        req = SaveBigFilePartRequest(file_id, part_index, part_count, chunk)
                    else:
                        req = SaveFilePartRequest(file_id, part_index, chunk)

                    ok = await with_flood_retry(
                        lambda: self.client._call(sender, req),
                        f"parallel-ul part {part_index}/{part_count}",
                    )
                    if not ok:
                        raise RuntimeError(f"Telegram rejected file part {part_index}")

                    uploaded_bytes += len(chunk)
                    if progress_cb:
                        await progress_cb(min(uploaded_bytes, file_size), file_size)
                finally:
                    queue.task_done()

        tasks = [
            asyncio.create_task(producer(), name="ul-producer"),
            *(asyncio.create_task(worker(s), name=f"ul-worker-{i}") for i, s in enumerate(senders)),
        ]
        try:
            await asyncio.gather(*tasks)
        except BaseException:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
        finally:
            await self._close_pool(senders)

        if is_large:
            return InputFileBig(id=file_id, parts=part_count, name=file_name)
        assert hash_md5 is not None
        return InputFile(
            id=file_id,
            parts=part_count,
            name=file_name,
            md5_checksum=hash_md5.hexdigest(),
        )


async def fast_download(
    client: TelegramClient,
    message: Message,
    dest: Path,
    *,
    workers: int = 8,
    min_parallel_bytes: int = 5 * 1024 * 1024,
    progress_cb: Optional[ProgressCallback] = None,
) -> Path:
    """Download media via parallel MTProto workers for large files, with safe fallback."""
    use_parallel = (
        workers > 1
        and message.document is not None
        and (message.document.size or 0) >= min_parallel_bytes
    )
    if use_parallel:
        try:
            transferrer = ParallelTransferrer(client, workers=workers)
            return await transferrer.download_document(message, dest, progress_cb=progress_cb)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning(
                "Parallel download failed for msg %s (%s); falling back to standard download",
                message.id,
                exc,
            )
            try:
                await aio_os.remove(dest)
            except OSError:
                pass

    downloaded = await with_flood_retry(
        lambda: client.download_media(message, file=str(dest), progress_callback=progress_cb),
        f"standard-dl msg {message.id}",
    )
    if not downloaded:
        raise RuntimeError(f"Message {message.id} did not produce a downloadable file")
    return Path(downloaded)


async def fast_upload(
    client: TelegramClient,
    path: Path,
    file_name: str,
    *,
    workers: int = 8,
    min_parallel_bytes: int = 5 * 1024 * 1024,
    progress_cb: Optional[ProgressCallback] = None,
) -> TypeInputFile:
    """Upload a local file via parallel MTProto workers for large files, with safe fallback."""
    file_size = (await aio_os.stat(path)).st_size
    if workers > 1 and file_size >= min_parallel_bytes:
        try:
            transferrer = ParallelTransferrer(client, workers=workers)
            return await transferrer.upload_file(path, file_name, progress_cb=progress_cb)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOG.warning(
                "Parallel upload failed for %s (%s); falling back to standard upload",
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
