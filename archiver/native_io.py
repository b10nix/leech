from __future__ import annotations

import asyncio
import ctypes
import logging
import os
from pathlib import Path
from typing import Optional

LOG = logging.getLogger(__name__)

_LIB_PATH = Path(__file__).resolve().parent.parent / "native" / "libfastio.so"
_LIB: Optional[ctypes.CDLL] = None


def _load_native_lib() -> Optional[ctypes.CDLL]:
    global _LIB
    if _LIB is not None:
        return _LIB
    if not _LIB_PATH.exists():
        return None
    try:
        lib = ctypes.CDLL(str(_LIB_PATH))

        lib.fast_open_write.argtypes = [ctypes.c_char_p, ctypes.c_int64]
        lib.fast_open_write.restype = ctypes.c_int

        lib.fast_open_read.argtypes = [ctypes.c_char_p]
        lib.fast_open_read.restype = ctypes.c_int

        lib.fast_pwrite_all.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_size_t, ctypes.c_int64]
        lib.fast_pwrite_all.restype = ctypes.c_int64

        lib.fast_pread_all.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_size_t, ctypes.c_int64]
        lib.fast_pread_all.restype = ctypes.c_int64

        lib.fast_close.argtypes = [ctypes.c_int, ctypes.c_int]
        lib.fast_close.restype = ctypes.c_int

        _LIB = lib
        LOG.info("Loaded C++ native I/O engine: %s", _LIB_PATH)
        return _LIB
    except OSError as exc:
        LOG.warning("Could not load %s (%s); using Python POSIX I/O fallback", _LIB_PATH, exc)
        return None


def is_native_io_available() -> bool:
    return _load_native_lib() is not None


class NativeFileHandle:
    """Async GIL-free random-access file handle backed by native/libfastio.so."""

    def __init__(self, fd: int, lib: Optional[ctypes.CDLL], *, drop_cache: bool = True) -> None:
        self._fd = fd
        self._lib = lib
        self._drop_cache = drop_cache
        self._closed = False

    @classmethod
    async def open_write(cls, path: Path, size: int) -> NativeFileHandle:
        lib = _load_native_lib()
        path_bytes = os.fsencode(path)

        def _open() -> int:
            if lib is not None:
                fd = lib.fast_open_write(path_bytes, size)
                if fd < 0:
                    raise OSError(f"fast_open_write failed for {path}")
                return fd
            fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_TRUNC, 0o644)
            if size > 0:
                os.ftruncate(fd, size)
            return fd

        fd = await asyncio.to_thread(_open)
        return cls(fd, lib, drop_cache=True)

    @classmethod
    async def open_read(cls, path: Path) -> NativeFileHandle:
        lib = _load_native_lib()
        path_bytes = os.fsencode(path)

        def _open() -> int:
            if lib is not None:
                fd = lib.fast_open_read(path_bytes)
                if fd < 0:
                    raise OSError(f"fast_open_read failed for {path}")
                return fd
            return os.open(path, os.O_RDONLY)

        fd = await asyncio.to_thread(_open)
        return cls(fd, lib, drop_cache=True)

    async def pwrite(self, data: bytes, offset: int) -> None:
        lib = self._lib
        fd = self._fd

        def _write() -> None:
            if lib is not None:
                written = lib.fast_pwrite_all(fd, data, len(data), offset)
                if written != len(data):
                    raise OSError(f"fast_pwrite_all failed at offset {offset}")
                return
            view = memoryview(data)
            pos = 0
            while pos < len(view):
                n = os.pwrite(fd, view[pos:], offset + pos)
                if n <= 0:
                    raise OSError(f"os.pwrite failed at offset {offset + pos}")
                pos += n

        await asyncio.to_thread(_write)

    async def pread(self, length: int, offset: int) -> bytes:
        lib = self._lib
        fd = self._fd

        def _read() -> bytes:
            if lib is not None:
                buf = ctypes.create_string_buffer(length)
                n = lib.fast_pread_all(fd, buf, length, offset)
                if n < 0:
                    raise OSError(f"fast_pread_all failed at offset {offset}")
                return buf.raw[:n]
            return os.pread(fd, length, offset)

        return await asyncio.to_thread(_read)

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        lib = self._lib
        fd = self._fd
        drop = 1 if self._drop_cache else 0

        def _close() -> None:
            if lib is not None:
                lib.fast_close(fd, drop)
            else:
                os.close(fd)

        await asyncio.to_thread(_close)

    async def __aenter__(self) -> NativeFileHandle:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()