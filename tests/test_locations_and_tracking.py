import asyncio
import json
import socket
import time
from uuid import UUID

import httpx
import pytest
import uvicorn

from app.core.config import get_settings
from app.db.redis import RIDERS_LAST_SEEN_KEY, get_redis
from app.main import create_app
from app.services.dispatch_service import dispatch_order
from app.services.location_service import get_rider_live_state, reap_offline_riders
from tests.conftest import create_paid_order, seed_actors


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@pytest.mark.asyncio
async def test_rider_goes_offline_after_60s_silence(client: httpx.AsyncClient, db_session):
    actors = await seed_actors(client, riders=1, restaurants=1, customers=1)
    rider = actors["riders"][0]

    ping = await client.post(
        f"/api/riders/{rider['id']}/location",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"lat": 12.9716, "lng": 77.5946},
    )
    assert ping.status_code == 200
    assert ping.json()["is_online"] is True

    live_now = await get_rider_live_state(UUID(rider["id"]))
    assert live_now["is_online"] is True

    # Simulate 65 seconds of silence in Redis heartbeat ZSET
    redis = get_redis()
    await redis.zadd(RIDERS_LAST_SEEN_KEY, {rider["id"]: time.time() - 65.0})

    # Immediate read check detects offline even before reaper runs
    live_stale = await get_rider_live_state(UUID(rider["id"]))
    assert live_stale["is_online"] is False

    # Reaper cleans up Redis GEO & Postgres is_online flag
    reaped = await reap_offline_riders(db_session)
    assert reaped >= 1


@pytest.mark.asyncio
async def test_sse_live_tracking_and_eta_updates(client: httpx.AsyncClient, db_session):
    actors = await seed_actors(client, riders=1, restaurants=1, customers=1)
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    # Rider goes online near restaurant
    await client.post(
        f"/api/riders/{rider['id']}/location",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"lat": rest["lat"], "lng": rest["lng"]},
    )

    order = await create_paid_order(client, cust["token"], rest["id"])
    await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "ACCEPTED"},
    )
    await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )

    await dispatch_order(db_session, UUID(order["id"]))
    offers = (
        await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
    ).json()["offers"]
    assert len(offers) == 1

    acc = await client.post(
        f"/api/riders/{rider['id']}/offers/{offers[0]['offer_id']}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert acc.status_code == 200
    assert acc.json()["order"]["eta_seconds"] > 0

    received_events: list[dict] = []
    port = _free_port()
    settings = get_settings()
    orig_worker, orig_mig = settings.run_worker_in_process, settings.auto_run_migrations
    settings.run_worker_in_process = False
    settings.auto_run_migrations = False
    app = create_app()
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(config)
    server_task = asyncio.create_task(server.serve())

    try:
        while not server.started:
            await asyncio.sleep(0.05)

        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=10.0) as live_client:
            async def read_sse():
                async with live_client.stream(
                    "GET",
                    f"/api/orders/{order['id']}/track",
                    headers={"Authorization": f"Bearer {cust['token']}"},
                ) as resp:
                    assert resp.status_code == 200
                    async for line in resp.aiter_lines():
                        if line.startswith("data: "):
                            received_events.append(json.loads(line[6:]))
                            if len(received_events) >= 3:
                                break

            sse_task = asyncio.create_task(read_sse())
            await asyncio.sleep(0.2)

            # Rider moves closer & picks up -> publishes status_update + location_update
            await live_client.post(
                f"/api/orders/{order['id']}/status",
                headers={"Authorization": f"Bearer {rider['token']}"},
                json={"status": "PICKED_UP"},
            )
            await live_client.post(
                f"/api/riders/{rider['id']}/location",
                headers={"Authorization": f"Bearer {rider['token']}"},
                json={"lat": 12.976, "lng": 77.599, "speed_mps": 10.0},
            )

            await asyncio.wait_for(sse_task, timeout=5.0)
    finally:
        server.should_exit = True
        await server_task
        settings.run_worker_in_process = orig_worker
        settings.auto_run_migrations = orig_mig

    assert received_events[0]["type"] == "snapshot"
    types = {ev["type"] for ev in received_events}
    assert "status_update" in types
    assert "location_update" in types
    loc_events = [e for e in received_events if e["type"] == "location_update"]
    assert loc_events[-1]["eta_seconds"] > 0
