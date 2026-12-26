from uuid import UUID

import httpx
import pytest

from app.services.dispatch_service import dispatch_order
from tests.conftest import create_paid_order, seed_actors


@pytest.mark.asyncio
async def test_ai_support_grounded_answers_and_delay_classification(client: httpx.AsyncClient, db_session):
    actors = await seed_actors(client, riders=1, restaurants=1, customers=2)
    cust1, cust2 = actors["customers"][0], actors["customers"][1]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    # 1. Unpaid order -> PAYMENT_PENDING
    unpaid_resp = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust1['token']}"},
        json={
            "restaurant_id": rest["id"],
            "items": [{"name": "Pasta", "quantity": 1, "unit_price": 14.0}],
            "delivery_location": {"lat": 12.98, "lng": 77.60},
        },
    )
    unpaid_id = unpaid_resp.json()["id"]

    ask1 = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {cust1['token']}"},
        json={"order_id": unpaid_id, "question": "Why is my order not moving?"},
    )
    assert ask1.status_code == 200
    d1 = ask1.json()
    assert d1["status"] == "PLACED"
    assert d1["delay_classification"]["reason_code"] == "PAYMENT_PENDING"
    assert "get_order_snapshot" in d1["tool_calls_executed"]
    assert "classify_delay" in d1["tool_calls_executed"]

    # Unauthorized customer cannot query another customer's order
    forbidden = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {cust2['token']}"},
        json={"order_id": unpaid_id, "question": "Where is this order?"},
    )
    assert forbidden.status_code == 403

    # 2. Paid & READY with rider assigned & online -> ON_TIME + real ETA
    await client.post(
        f"/api/riders/{rider['id']}/location",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"lat": rest["lat"], "lng": rest["lng"]},
    )
    paid = await create_paid_order(client, cust1["token"], rest["id"])
    await client.post(
        f"/api/orders/{paid['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "ACCEPTED"},
    )
    await client.post(
        f"/api/orders/{paid['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )
    await dispatch_order(db_session, UUID(paid["id"]))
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

    ask2 = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {cust1['token']}"},
        json={"order_id": paid["id"], "question": "Where is my order?"},
    )
    assert ask2.status_code == 200
    d2 = ask2.json()
    assert d2["status"] == "READY"
    assert d2["eta_seconds"] is not None and d2["eta_seconds"] > 0
    assert d2["delay_classification"]["reason_code"] == "ON_TIME"
    assert "READY" in d2["answer"]
