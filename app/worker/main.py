import asyncio
import logging
import signal

from app.core.config import get_settings
from app.db.migrations import run_migrations
from app.db.redis import close_redis
from app.db.session import close_db
from app.worker.dispatcher import DispatchWorker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)


async def run_standalone_worker() -> None:
    """Run the dispatch worker as a standalone process."""
    settings = get_settings()
    if settings.auto_run_migrations:
        await run_migrations()

    worker = DispatchWorker()
    await worker.start()

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    await stop_event.wait()
    await worker.stop()
    await close_redis()
    await close_db()


if __name__ == "__main__":
    asyncio.run(run_standalone_worker())
