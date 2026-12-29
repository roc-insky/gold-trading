"""Run the trading engine as a standalone process."""

from __future__ import annotations

import asyncio
import signal
from contextlib import suppress

from gridbot.config import get_settings
from gridbot.engine.app import Engine
from gridbot.logging_config import configure_logging


async def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    engine = Engine(settings)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with suppress(NotImplementedError):
            loop.add_signal_handler(sig, lambda: asyncio.create_task(engine.shutdown()))
    await engine.run()


if __name__ == "__main__":
    asyncio.run(main())
