import asyncio
import logging
import time
from uuid import UUID, uuid4

from redis.exceptions import ResponseError
from sqlalchemy import and_, exists, select

from app.db.redis import (
    DISPATCH_GROUP_NAME,
    DISPATCH_STREAM_KEY,
    RETRY_BACKOFF_ZSET_KEY,
    get_redis,
)
from app.db.session import get_session_factory
from app.models.domain import DispatchOffer, OfferStatus, Order, OrderStatus
from app.services.dispatch_service import (
    dispatch_order,
    enqueue_order_for_dispatch,
    expire_due_offers,
)
from app.services.location_service import reap_offline_riders

logger = logging.getLogger("tomato.worker")


class DispatchWorker:
    """Async worker driving order dispatch, 30s offer expiry, backoff retries, and 60s offline reaping."""

    def __init__(self, concurrency: int = 10) -> None:
        self.consumer_name = f"worker-{uuid4().hex[:8]}"
        self._stop_event = asyncio.Event()
        self._tasks: list[asyncio.Task] = []
        self._sem = asyncio.Semaphore(concurrency)

    async def start(self) -> None:
        await self._ensure_consumer_group()
        self._stop_event.clear()
        self._tasks = [
            asyncio.create_task(self._stream_loop(), name="dispatch-stream"),
            asyncio.create_task(self._expiry_loop(), name="dispatch-expiry"),
            asyncio.create_task(self._retry_loop(), name="dispatch-retry"),
            asyncio.create_task(self._maintenance_loop(), name="dispatch-maintenance"),
        ]
        logger.info("DispatchWorker started (consumer=%s)", self.consumer_name)

    async def stop(self) -> None:
        self._stop_event.set()
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        logger.info("DispatchWorker stopped")

    async def _ensure_consumer_group(self) -> None:
        redis = get_redis()
        try:
            await redis.xgroup_create(
                name=DISPATCH_STREAM_KEY,
                groupname=DISPATCH_GROUP_NAME,
                id="0",
                mkstream=True,
            )
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def _handle_stream_message(self, msg_id: str, fields: dict[str, str]) -> None:
        redis = get_redis()
        raw_order_id = fields.get("order_id")
        if not raw_order_id:
            await redis.xack(DISPATCH_STREAM_KEY, DISPATCH_GROUP_NAME, msg_id)
            return

        async with self._sem:
            try:
                order_id = UUID(raw_order_id)
                factory = get_session_factory()
                async with factory() as db:
                    await dispatch_order(db, order_id)
            except Exception:
                logger.exception("Error dispatching order %s", raw_order_id)
            finally:
                try:
                    await redis.xack(DISPATCH_STREAM_KEY, DISPATCH_GROUP_NAME, msg_id)
                except Exception:
                    logger.exception("Failed to XACK message %s", msg_id)

    async def _stream_loop(self) -> None:
        redis = get_redis()
        while not self._stop_event.is_set():
            try:
                entries = await redis.xreadgroup(
                    groupname=DISPATCH_GROUP_NAME,
                    consumername=self.consumer_name,
                    streams={DISPATCH_STREAM_KEY: ">"},
                    count=25,
                    block=500,
                )
                if not entries:
                    continue

                tasks = []
                for _, messages in entries:
                    for msg_id, fields in messages:
                        tasks.append(
                            asyncio.create_task(self._handle_stream_message(msg_id, fields))
                        )
                if tasks:
                    await asyncio.gather(*tasks, return_exceptions=True)
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Error in dispatch stream loop")
                await asyncio.sleep(1.0)

    async def _expiry_loop(self) -> None:
        factory = get_session_factory()
        while not self._stop_event.is_set():
            try:
                async with factory() as db:
                    await expire_due_offers(db)
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Error in offer expiry loop")
            await asyncio.sleep(0.5)

    async def _retry_loop(self) -> None:
        redis = get_redis()
        while not self._stop_event.is_set():
            try:
                now_ts = time.time()
                due_orders = await redis.zrangebyscore(
                    RETRY_BACKOFF_ZSET_KEY, "-inf", now_ts, start=0, num=50
                )
                if due_orders:
                    await redis.zrem(RETRY_BACKOFF_ZSET_KEY, *due_orders)
                    for raw_oid in due_orders:
                        try:
                            await enqueue_order_for_dispatch(UUID(raw_oid))
                        except ValueError:
                            continue
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Error in retry backoff loop")
            await asyncio.sleep(0.5)

    async def _maintenance_loop(self) -> None:
        factory = get_session_factory()
        redis = get_redis()
        tick = 0
        while not self._stop_event.is_set():
            try:
                async with factory() as db:
                    await reap_offline_riders(db)

                    if tick % 5 == 0:
                        await expire_due_offers(db, include_db_fallback=True)
                        # Reclaim unacknowledged stream messages older than 15s
                        try:
                            claimed = await redis.xautoclaim(
                                name=DISPATCH_STREAM_KEY,
                                groupname=DISPATCH_GROUP_NAME,
                                consumername=self.consumer_name,
                                min_idle_time=15000,
                                start_id="0-0",
                                count=25,
                            )
                            if claimed and len(claimed) >= 2 and claimed[1]:
                                for msg_id, fields in claimed[1]:
                                    await self._handle_stream_message(msg_id, fields)
                        except Exception:
                            logger.debug("XAUTOCLAIM skipped", exc_info=True)

                        # DB reconciliation: ensure no READY unassigned order without pending offer is stranded
                        pending_subq = exists().where(
                            and_(
                                DispatchOffer.order_id == Order.id,
                                DispatchOffer.status == OfferStatus.PENDING.value,
                            )
                        )
                        stranded = (
                            await db.execute(
                                select(Order.id)
                                .where(
                                    Order.status == OrderStatus.READY.value,
                                    Order.assigned_rider_id.is_(None),
                                    ~pending_subq,
                                )
                                .limit(100)
                            )
                        ).scalars().all()
                        for oid in stranded:
                            in_backoff = await redis.zscore(RETRY_BACKOFF_ZSET_KEY, str(oid))
                            if in_backoff is None:
                                await enqueue_order_for_dispatch(oid)
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Error in maintenance loop")
            tick += 1
            await asyncio.sleep(2.0)
