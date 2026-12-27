from contextlib import asynccontextmanager
import logging
from typing import Any

from fastapi import FastAPI
from sqlalchemy import text

from app.api.routers import eval as eval_router
from app.api.routers import orders, payments, riders, support, tracking
from app.core.config import get_settings
from app.core.errors import register_exception_handlers
from app.core.rate_limit import RequestContextAndRateLimitMiddleware
from app.db.migrations import run_migrations
from app.db.pubsub import close_pubsub_hub
from app.db.redis import close_redis, get_redis
from app.db.session import close_db, get_engine
from app.worker.dispatcher import DispatchWorker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("tomato.app")


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    if settings.auto_run_migrations:
        logger.info("Running Alembic migrations on startup...")
        await run_migrations()

    worker: DispatchWorker | None = None
    if settings.run_worker_in_process:
        worker = DispatchWorker()
        await worker.start()

    app.state.worker = worker
    try:
        yield
    finally:
        if worker is not None:
            await worker.stop()
        await close_pubsub_hub()
        await close_redis()
        await close_db()


def create_app() -> FastAPI:
    settings = get_settings()
    app = FastAPI(
        title=settings.app_name,
        version=settings.app_version,
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
        lifespan=lifespan,
    )

    app.add_middleware(RequestContextAndRateLimitMiddleware)
    register_exception_handlers(app)

    app.include_router(orders.router)
    app.include_router(riders.router)
    app.include_router(tracking.router)
    app.include_router(payments.router)
    app.include_router(support.router)
    app.include_router(eval_router.router)

    @app.get("/", tags=["Health"])
    async def root() -> dict[str, str]:
        return {
            "service": settings.app_name,
            "version": settings.app_version,
            "status": "ok",
            "docs": "/docs",
            "health": "/health",
        }

    @app.get("/health", tags=["Health"])
    async def healthcheck() -> dict[str, Any]:
        db_ok = False
        redis_ok = False
        try:
            async with get_engine().connect() as conn:
                await conn.execute(text("SELECT 1"))
            db_ok = True
        except Exception:
            pass
        try:
            redis = get_redis()
            redis_ok = bool(await redis.ping())
        except Exception:
            pass

        return {
            "status": "ok" if (db_ok and redis_ok) else "degraded",
            "database": db_ok,
            "redis": redis_ok,
            "worker_in_process": settings.run_worker_in_process,
        }

    return app


app = create_app()
