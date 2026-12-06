```markdown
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

```

---

## Prerequisites

* **Python 3.11+** (Linux VPS recommended for `uvloop`)
* Telegram **API_ID** and **API_HASH** from [my.telegram.org](https://my.telegram.org)
* A Telegram **BOT_TOKEN** from [@BotFather](https://t.me/BotFather)

---

## Quick Start

### 1. Clone & Install Dependencies

```bash
git clone [https://github.com/](https://github.com/)<your-username>/tg-media-archiver.git
cd tg-media-archiver

python3 -m venv venv
source venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt

```

### 2. Configure Environment

```bash
cp .env.example .env
nano .env

```

Set at minimum `API_ID`, `API_HASH`, `BOT_TOKEN`, and `OWNER_IDS`.

### 3. Run the Bot

```bash
python3 main.py

```

The bot starts immediately without prompting for a phone number in the terminal. Open your bot in Telegram and run `/login` to connect your account.

---

## Environment Variables

| Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `API_ID` | Yes | — | Telegram API ID from my.telegram.org |
| `API_HASH` | Yes | — | Telegram API Hash from my.telegram.org |
| `BOT_TOKEN` | Yes | — | Bot token from @BotFather |
| `OWNER_IDS` | Recommended | *(empty)* | Comma-separated admin Telegram user IDs |
| `ALLOWED_CHAT_IDS` | No | *(empty)* | Comma-separated allowlist (`-100...`, `@channel`, or bare ID) |
| `ALLOW_ANY_CHAT` | No | `false` | Set `true` to allow archiving from any chat the user can access |
| `BOT_SESSION_FILE` | No | `sessions/bot` | Path prefix for the bot's Telethon session |
| `DB_PATH` | No | `data/archiver.db` | SQLite database path for users and sessions |
| `TMP_DOWNLOAD_DIR` | No | `tmp_media` | Temporary directory for in-flight transfers |
| `CONCURRENT_IO` | No | `4` | Max concurrent album items processed simultaneously (1–8) |
| `TRANSFER_WORKERS` | No | `8` | Parallel MTProto connections per large file (1–16) |
| `MIN_PARALLEL_SIZE_MB` | No | `5` | File size threshold (MB) to trigger parallel transfer |
| `MAX_BATCH_SIZE` | No | `100` | Maximum message span allowed per `/batch` command (1–500) |
| `BATCH_DELAY_SECONDS` | No | `1.5` | Delay between posts in a batch to reduce FloodWait risk |
| `LOG_LEVEL` | No | `INFO` | Logging verbosity (`DEBUG`, `INFO`, `WARNING`, `ERROR`) |

---

## Bot Commands

### User Commands

| Command | Description |
| --- | --- |
| `/start`, `/help` | Show usage guide and available commands |
| `/login` | Sign in with your Telegram account inside DM (enter OTP **with spaces**, e.g. `1 2 3 4 5`) |
| `/cancel_login` | Abort an in-progress login flow |
| `/logout` | Disconnect and delete your saved session from the database |
| `<message_link>` | Archive a single message or full album (public, private `t.me/c/...`, or forum topic) |
| `/batch <start> <end>` | Archive all messages between two links in the same chat |
| `/batch <start> <count>` | Archive `count` consecutive messages starting from `<start>` |
| `/status` | Check login state, active jobs, and `cryptg`/`uvloop` status |
| `/cancel` | Cancel all active transfers in the current chat |

### Admin Commands (`OWNER_IDS` only)

| Command | Description |
| --- | --- |
| `/auth <user_id>` | Authorize a Telegram user to use the bot and `/login` |
| `/unauth <user_id>` | Revoke user access and delete their stored session |
| `/users` | List all authorized users and their login status |

---

## Performance Tuning

* Run `/status` after startup to verify `cryptg: ON` and `uvloop: ON`.
* On 1 Gbps+ VPS nodes, `TRANSFER_WORKERS=8` to `12` with `CONCURRENT_IO=4` gives strong throughput without aggressive Telegram `FloodWait` penalties.
* Keep `TRANSFER_WORKERS` at or below `16` to avoid DC connection throttling.

---

## Security Notes

* Never commit `.env`, `sessions/`, `data/`, or `tmp_media/` to version control (already excluded in `.gitignore`).
* Always set `OWNER_IDS` before deploying publicly so unauthorized users cannot access the bot.
* Restrict file permissions on `data/archiver.db` (`chmod 600 data/archiver.db`) since it stores user `StringSession` tokens.

---

## License

MIT License — see `LICENSE` for details.
