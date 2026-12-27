from uuid import UUID

import httpx
import pytest

from app.core.rate_limit import RATE_LIMIT_RULES
from app.services.dispatch_service import dispatch_order
from tests.conftest import create_paid_order, seed_actors


@pytest.mark.asyncio
async def test_order_audit_timeline_and_rider_stats(client: httpx.AsyncClient, db_session):
    actors = await seed_actors(client, riders=1, restaurants=1, customers=1, rider_capacity=2)
    cust, rest, rider = actors["customers"][0], actors["restaurants"][0], actors["riders"][0]

    # Check initial rider stats (offline, 0 active)
    s0 = await client.get(
        f"/api/riders/{rider['id']}/stats",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert s0.status_code == 200
    assert s0.json()["active_orders_count"] == 0
    assert s0.json()["is_online"] is False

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
    await client.post(
        f"/api/riders/{rider['id']}/offers/{offers[0]['offer_id']}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )

    # Rider stats now reflect 1 active order
    s1 = (
        await client.get(
            f"/api/riders/{rider['id']}/stats",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
    ).json()
    assert s1["active_orders_count"] == 1
    assert s1["is_online"] is True

    await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"status": "PICKED_UP"},
    )
    await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"status": "DELIVERED"},
    )

    timeline = await client.get(
        f"/api/orders/{order['id']}/events",
        headers={"Authorization": f"Bearer {cust['token']}"},
    )
    assert timeline.status_code == 200
    event_types = [e["event_type"] for e in timeline.json()["events"]]
    assert event_types == [
        "ORDER_PLACED",
        "STATUS_CHANGED",
        "STATUS_CHANGED",
        "RIDER_ASSIGNED",
        "STATUS_CHANGED",
        "STATUS_CHANGED",
    ]


@pytest.mark.asyncio
async def test_route_batching_and_surge_multiplier(client: httpx.AsyncClient, db_session):
    actors = await seed_actors(
        client, riders=1, restaurants=1, customers=1, lat=12.9716, lng=77.5946, rider_capacity=2
    )
    cust, rest, rider = actors["customers"][0], actors["restaurants"][0], actors["riders"][0]

    await client.post(
        f"/api/riders/{rider['id']}/location",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"lat": rest["lat"], "lng": rest["lng"]},
    )

    # Order 1: aligned south->north route
    o1 = await create_paid_order(client, cust["token"], rest["id"])
    await client.post(
        f"/api/orders/{o1['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "ACCEPTED"},
    )
    await client.post(
        f"/api/orders/{o1['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )
    await dispatch_order(db_session, UUID(o1["id"]))
    offs1 = (
        await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
    ).json()["offers"]
    await client.post(
        f"/api/riders/{rider['id']}/offers/{offs1[0]['offer_id']}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )

    # Order 2: same direction -> batched onto same rider; also surge > 1.0 since rider busy & READY queue builds
    o2 = await create_paid_order(client, cust["token"], rest["id"])
    await client.post(
        f"/api/orders/{o2['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "ACCEPTED"},
    )
    await client.post(
        f"/api/orders/{o2['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )
    await dispatch_order(db_session, UUID(o2["id"]))
    offs2 = (
        await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
    ).json()["offers"]
    assert len(offs2) == 1
    assert offs2[0]["order_id"] == o2["id"]

    # While 1 order is READY unassigned and 1 free slot left (ratio=1.0), next order sees surge >= 1.0
    o3 = await create_paid_order(client, cust["token"], rest["id"])
    assert o3["surge_multiplier"] >= 1.0


@pytest.mark.asyncio
async def test_rate_limiter_enforces_bucket_limit(client: httpx.AsyncClient):
    actors = await seed_actors(client, riders=0, restaurants=1, customers=1)
    cust, rest = actors["customers"][0], actors["restaurants"][0]
    order = await create_paid_order(client, cust["token"], rest["id"])

    orig_limit = RATE_LIMIT_RULES["support"]
    RATE_LIMIT_RULES["support"] = (2, 60)
    try:
        r1 = await client.post(
            "/api/support/ask",
            headers={"Authorization": f"Bearer {cust['token']}"},
            json={"order_id": order["id"], "question": "Status?"},
        )
        r2 = await client.post(
            "/api/support/ask",
            headers={"Authorization": f"Bearer {cust['token']}"},
            json={"order_id": order["id"], "question": "ETA?"},
        )
        r3 = await client.post(
            "/api/support/ask",
            headers={"Authorization": f"Bearer {cust['token']}"},
            json={"order_id": order["id"], "question": "Update?"},
        )
        assert r1.status_code == 200
        assert r2.status_code == 200
        assert r3.status_code == 429
        assert r3.json()["error"]["code"] == "RATE_LIMIT_EXCEEDED"
    finally:
        RATE_LIMIT_RULES["support"] = orig_limit
