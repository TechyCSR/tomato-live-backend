import asyncio
import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from app.db.redis import get_redis

logger = logging.getLogger("tomato.pubsub")


class OrderPubSubHub:
    """
    Single shared Redis Pub/Sub listener (`PSUBSCRIBE order:events:*`)
    fanning out messages to in-memory per-order asyncio.Queues.
    Keeps Redis connection usage flat regardless of concurrent SSE clients.
    """

    def __init__(self) -> None:
        self._subscribers: dict[str, set[asyncio.Queue[str]]] = {}
        self._task: asyncio.Task | None = None
        self._lock = asyncio.Lock()
        self._ready = asyncio.Event()
        self._stopping = False

    async def _ensure_started(self) -> None:
        async with self._lock:
            if self._task is not None and not self._task.done():
                return
            self._stopping = False
            self._ready = asyncio.Event()
            self._task = asyncio.create_task(self._listener_loop(), name="order-pubsub-hub")
        await asyncio.wait_for(self._ready.wait(), timeout=5.0)

    async def _listener_loop(self) -> None:
        while not self._stopping:
            pubsub = None
            try:
                redis = get_redis()
                pubsub = redis.pubsub()
                await pubsub.psubscribe("order:events:*")
                self._ready.set()

                while not self._stopping:
                    msg = await pubsub.get_message(
                        ignore_subscribe_messages=True, timeout=0.25
                    )
                    if msg is None:
                        await asyncio.sleep(0.02)
                        continue
                    if msg.get("type") not in ("pmessage", "message"):
                        continue

                    channel = str(msg.get("channel", ""))
                    if not channel.startswith("order:events:"):
                        continue
                    order_id = channel[len("order:events:") :]
                    data = str(msg.get("data", ""))

                    queues = list(self._subscribers.get(order_id, ()))
                    for q in queues:
                        if q.full():
                            try:
                                q.get_nowait()
                            except asyncio.QueueEmpty:
                                pass
                        try:
                            q.put_nowait(data)
                        except asyncio.QueueFull:
                            pass
            except asyncio.CancelledError:
                break
            except Exception:
                logger.warning("PubSub hub listener reconnecting", exc_info=True)
                self._ready.set()
                await asyncio.sleep(0.5)
            finally:
                if pubsub is not None:
                    try:
                        await pubsub.punsubscribe("order:events:*")
                        await pubsub.aclose()
                    except Exception:
                        pass

    @asynccontextmanager
    async def subscribe(self, order_id: str) -> AsyncGenerator[asyncio.Queue[str], None]:
        """Register an in-memory queue for an order_id using the single shared PSUBSCRIBE."""
        await self._ensure_started()
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=200)
        self._subscribers.setdefault(order_id, set()).add(queue)
        try:
            yield queue
        finally:
            subs = self._subscribers.get(order_id)
            if subs is not None:
                subs.discard(queue)
                if not subs:
                    self._subscribers.pop(order_id, None)

    async def stop(self) -> None:
        self._stopping = True
        if self._task is not None and not self._task.done():
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        self._task = None
        self._subscribers.clear()


_hub: OrderPubSubHub | None = None


def get_pubsub_hub() -> OrderPubSubHub:
    global _hub
    if _hub is None:
        _hub = OrderPubSubHub()
    return _hub


async def close_pubsub_hub() -> None:
    global _hub
    if _hub is not None:
        await _hub.stop()
        _hub = None
