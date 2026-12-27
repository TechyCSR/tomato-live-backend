import time
from uuid import uuid4

from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.core.config import get_settings
from app.core.errors import error_payload
from app.core.security import decode_access_token
from app.db.redis import get_redis


# Generous per-actor ceilings so 100-rider / 300-order simulations never falsely hit 429.
RATE_LIMIT_RULES: dict[str, tuple[int, int]] = {
    "location": (120, 60),    # 120 req/min per rider (5s ping = 12 req/min)
    "orders": (2000, 60),     # 2000 req/min per actor (safe for 300-order bursts from 1 restaurant)
    "offers": (1000, 60),     # 1000 req/min per actor
    "support": (60, 60),      # 60 req/min per actor
    "default": (1000, 60),
}


def _classify_route(path: str) -> str | None:
    if (
        path.startswith("/api/eval")
        or path.startswith("/api/payments/webhook")
        or path in ("/health", "/docs", "/openapi.json")
    ):
        return None
    if "/location" in path:
        return "location"
    if "/offers" in path:
        return "offers"
    if path.startswith("/api/support"):
        return "support"
    if path.startswith("/api/orders"):
        return "orders"
    return "default"


def _get_header(scope: Scope, name: bytes) -> str | None:
    for k, v in scope.get("headers", []):
        if k.lower() == name:
            return v.decode("latin-1")
    return None


class RequestContextAndRateLimitMiddleware:
    """Pure ASGI middleware attaching X-Request-ID and actor-keyed sliding-window rate limits."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        request_id = _get_header(scope, b"x-request-id") or str(uuid4())
        scope.setdefault("state", {})["request_id"] = request_id

        settings = get_settings()
        if settings.rate_limit_enabled:
            path = scope.get("path", "")
            bucket = _classify_route(path)
            if bucket is not None:
                actor_key = self._resolve_actor_key(scope)
                limit, window_sec = RATE_LIMIT_RULES[bucket]
                allowed, retry_after = await self._check_limit(
                    f"rl:{bucket}:{actor_key}", limit, window_sec
                )
                if not allowed:
                    resp = JSONResponse(
                        status_code=429,
                        content=error_payload(
                            code="RATE_LIMIT_EXCEEDED",
                            message="Too many requests; please retry shortly",
                            details={"bucket": bucket, "retry_after_seconds": retry_after},
                            request_id=request_id,
                        ),
                    )
                    resp.headers["Retry-After"] = str(retry_after)
                    resp.headers["X-Request-ID"] = request_id
                    await resp(scope, receive, send)
                    return

        async def send_with_request_id(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = list(message.get("headers", []))
                headers.append((b"x-request-id", request_id.encode("latin-1")))
                message["headers"] = headers
            await send(message)

        await self.app(scope, receive, send_with_request_id)

    @staticmethod
    def _resolve_actor_key(scope: Scope) -> str:
        auth = _get_header(scope, b"authorization") or ""
        if auth.lower().startswith("bearer "):
            token = auth.split(" ", 1)[1].strip()
            try:
                actor = decode_access_token(token)
                return str(actor.actor_id)
            except Exception:
                pass
        client = scope.get("client")
        client_host = client[0] if client else "unknown"
        return f"ip:{client_host}"

    @staticmethod
    async def _check_limit(key: str, limit: int, window_sec: int) -> tuple[bool, int]:
        try:
            redis = get_redis()
            now_ms = int(time.time() * 1000)
            window_start = now_ms - (window_sec * 1000)
            member = f"{now_ms}:{uuid4().hex[:8]}"
            pipe = redis.pipeline()
            pipe.zremrangebyscore(key, 0, window_start)
            pipe.zcard(key)
            results = await pipe.execute()
            current_count = int(results[1])
            if current_count >= limit:
                return False, window_sec
            add_pipe = redis.pipeline()
            add_pipe.zadd(key, {member: now_ms})
            add_pipe.expire(key, window_sec + 5)
            await add_pipe.execute()
            return True, 0
        except Exception:
            return True, 0
