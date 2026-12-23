import hashlib
import hmac
import time
from dataclasses import dataclass
from enum import Enum
from typing import Callable
from uuid import UUID

import jwt
from fastapi import Depends, Query, Request

from app.core.config import get_settings
from app.core.errors import AppError


class Role(str, Enum):
    """Supported authorization roles."""

    CUSTOMER = "customer"
    RESTAURANT = "restaurant"
    RIDER = "rider"
    ADMIN = "admin"


@dataclass(frozen=True, slots=True)
class ActorContext:
    """Authenticated caller identity extracted from JWT."""

    actor_id: UUID
    role: Role


def create_access_token(
    actor_id: UUID,
    role: Role,
    expires_seconds: int | None = None,
) -> str:
    """Issue a signed HS256 JWT token for an actor."""
    settings = get_settings()
    now = int(time.time())
    ttl = expires_seconds if expires_seconds is not None else settings.jwt_expire_seconds
    payload = {
        "sub": str(actor_id),
        "role": role.value,
        "iat": now,
        "exp": now + ttl,
    }
    return jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)


def decode_access_token(token: str) -> ActorContext:
    """Validate and decode a JWT access token into ActorContext."""
    settings = get_settings()
    try:
        payload = jwt.decode(
            token,
            settings.jwt_secret,
            algorithms=[settings.jwt_algorithm],
            options={"require": ["sub", "role", "exp"]},
        )
        actor_id = UUID(str(payload["sub"]))
        role = Role(str(payload["role"]))
        return ActorContext(actor_id=actor_id, role=role)
    except jwt.ExpiredSignatureError as exc:
        raise AppError(401, "TOKEN_EXPIRED", "Authentication token has expired") from exc
    except (jwt.InvalidTokenError, ValueError, KeyError) as exc:
        raise AppError(401, "INVALID_TOKEN", "Invalid authentication token") from exc


def _extract_bearer_token(request: Request) -> str | None:
    auth_header = request.headers.get("Authorization")
    if not auth_header:
        return None
    parts = auth_header.split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
        raise AppError(
            401,
            "INVALID_AUTH_HEADER",
            "Authorization header must use Bearer <token> format",
        )
    return parts[1].strip()


async def get_current_actor(request: Request) -> ActorContext:
    """Authenticate request via Authorization Bearer JWT."""
    token = _extract_bearer_token(request)
    if not token:
        raise AppError(401, "MISSING_TOKEN", "Authentication token is required")
    actor = decode_access_token(token)
    request.state.actor = actor
    return actor


async def get_sse_actor(
    request: Request,
    token: str | None = Query(default=None, description="Optional JWT for EventSource clients"),
) -> ActorContext:
    """Authenticate SSE request via Bearer header or ?token= query param."""
    bearer = _extract_bearer_token(request)
    raw_token = bearer or token
    if not raw_token:
        raise AppError(401, "MISSING_TOKEN", "Authentication token is required")
    actor = decode_access_token(raw_token)
    request.state.actor = actor
    return actor


def require_roles(*allowed_roles: Role) -> Callable[..., ActorContext]:
    """Dependency enforcing that the authenticated actor holds one of allowed_roles."""

    async def _dependency(actor: ActorContext = Depends(get_current_actor)) -> ActorContext:
        if actor.role not in allowed_roles:
            raise AppError(
                403,
                "FORBIDDEN",
                f"Role '{actor.role.value}' is not permitted for this operation",
            )
        return actor

    return _dependency


def verify_webhook_signature(
    secret: str,
    signature_header: str | None,
    raw_body: bytes,
    tolerance_seconds: int = 300,
) -> int:
    """
    Verify X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>.
    Returns parsed unix timestamp on success; raises AppError(401) otherwise.
    """
    if not signature_header:
        raise AppError(401, "MISSING_SIGNATURE", "Missing X-Signature header")

    timestamp_str: str | None = None
    signatures: list[str] = []

    for segment in signature_header.split(","):
        segment = segment.strip()
        if "=" not in segment:
            continue
        key, val = segment.split("=", 1)
        key = key.strip()
        val = val.strip()
        if key == "t":
            timestamp_str = val
        elif key == "v1" and val:
            signatures.append(val.lower())

    if not timestamp_str or not signatures:
        raise AppError(
            401,
            "INVALID_SIGNATURE_FORMAT",
            "X-Signature must include t=<timestamp> and v1=<hex>",
        )

    try:
        timestamp = int(timestamp_str)
    except ValueError as exc:
        raise AppError(
            401, "INVALID_SIGNATURE_TIMESTAMP", "Signature timestamp must be integer unix seconds"
        ) from exc

    now = int(time.time())
    if abs(now - timestamp) > tolerance_seconds:
        raise AppError(
            401,
            "WEBHOOK_TIMESTAMP_EXPIRED",
            "Webhook timestamp is outside the allowed replay tolerance window",
        )

    signed_payload = f"{timestamp}.".encode("utf-8") + raw_body
    expected_sig = hmac.new(
        secret.encode("utf-8"),
        signed_payload,
        hashlib.sha256,
    ).hexdigest()

    if not any(hmac.compare_digest(sig, expected_sig) for sig in signatures):
        raise AppError(401, "INVALID_WEBHOOK_SIGNATURE", "Webhook signature verification failed")

    return timestamp
