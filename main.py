from __future__ import annotations

import asyncio
import logging
import sys

from archiver.bot import ArchiverBot
from archiver.config import Settings


def _enable_uvloop() -> None:
    if sys.platform != "win32":
        try:
            import uvloop

            uvloop.install()
        except ImportError:
            pass


def main() -> None:
    settings = Settings.from_env()
    logging.basicConfig(
        level=settings.log_level,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    # Reduce noisy Telethon info logs while keeping warnings/errors visible
    logging.getLogger("telethon").setLevel(logging.WARNING)

    _enable_uvloop()
    bot = ArchiverBot(settings)
    asyncio.run(bot.run())


if __name__ == "__main__":
    main()
