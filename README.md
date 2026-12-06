# TG Media Archiver (v3.0)

High-throughput, multi-user Telegram media archival and delivery bot built with **Telethon** and **asyncio**. Designed to saturate VPS gigabit links using parallel MTProto connections, C-level encryption (`cryptg`), and `uvloop`.

> **Disclaimer:** Use this tool only for chats, channels, and content you own or have explicit permission to archive. Respect Telegram's Terms of Service and copyright laws.

---

## Features

- **Parallel MTProto Transfer Engine:** Downloads and uploads large files (≥ 5 MB) over multiple concurrent MTProto connections (`512 KB` chunks) with automatic fallback to standard Telethon transfers on error.
- **C-Level Performance:** Auto-enables `cryptg` for C-accelerated AES encryption and `uvloop` on Linux/macOS VPS environments.
- **In-Bot Multi-User Login:** No terminal prompts required. Authorized users sign in directly inside Telegram via `/login` (supports 2FA cloud passwords), with sessions stored per user in SQLite.
- **Admin Access Control:** Owners can grant or revoke user access dynamically with `/auth`, `/unauth`, and `/users`.
- **Batch Archiving (`/batch`):** Download message ranges by start/end link or message count, with automatic album deduplication and boundary expansion.
- **Full Album & Metadata Preservation:** Properly registers album media via `UploadMediaRequest` before `SendMultiMediaRequest`, preserves video streaming flags, dimensions, duration, spoilers, and thumbnails, and automatically splits captions over 1024 characters.
- **Live Progress Tracking:** Rate-limited visual progress bars with EMA-smoothed speed (`MB/s`) and `ETA` for single files, albums, and batch jobs.
- **Production Lifecycle:** Supports `/cancel`, `/status`, stale temp-file cleanup on boot, and graceful `SIGINT`/`SIGTERM` shutdown.

---

## Project Structure

```text
tg-media-archiver/
├── main.py                  # Entry point (logging, uvloop, startup)
├── requirements.txt         # Python dependencies
├── .env.example             # Environment variable template
├── .gitignore               # Excludes secrets, sessions, DB, temp files
└── archiver/
    ├── __init__.py          # Package version
    ├── config.py            # Environment loading & validation
    ├── storage.py           # Thread-safe SQLite user/session store
    ├── auth.py              # In-bot /login flow & SessionManager
    ├── fast_transfer.py     # Parallel MTProto download/upload engine
    ├── progress.py          # Unified rate-limited progress tracker
    ├── media.py             # Link parser, album/batch collectors, senders
    └── bot.py               # Command handlers & task orchestration