import asyncio
import logging
import time
from typing import Awaitable, Callable

log = logging.getLogger("cas-guard.scheduler")


async def run_periodic(name: str, interval_sec: int, coro: Callable[[], Awaitable[None]]):
    while True:
        start = time.time()
        try:
            await coro()
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("Periodic task %s failed", name)
        elapsed = time.time() - start
        await asyncio.sleep(max(1.0, interval_sec - elapsed))
