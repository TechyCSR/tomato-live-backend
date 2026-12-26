import uuid

import httpx
import pytest

from tests.conftest import create_paid_order, seed_actors


@pytest.mark.asyncio
async def test_auth_and_error_envelope(client: httpx.AsyncClient):
    # Missing auth -> unified error format
    resp = await client.post("/api/orders", json={})
    assert resp.status_code == 401
    body = resp.json()
    assert "error" in body
    assert body["error"]["code"] == "MISSING_TOKEN"
    assert "request_id" in body["error"]

    # Validation error -> unified error format (422)
    actors = await seed_actors(client, riders=1, restaurants=1, customers=1)
    cust_token = actors["customers"][0]["token"]
    bad_resp = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust_token}"},
        json={"restaurant_id": "not-a-uuid"},
    )
    assert bad_resp.status_code == 422
    assert bad_resp.json()["error"]["code"] == "VALIDATION_ERROR"

    # Cross-customer access -> 403
    actors2 = await seed_actors(client, riders=0, restaurants=0, customers=1)
    order = await create_paid_order(client, cust_token, actors["restaurants"][0]["id"])
    other_token = actors2["customers"][0]["token"]
    forbidden = await client.get(
        f"/api/orders/{order['id']}",
        headers={"Authorization": f"Bearer {other_token}"},
    )
    assert forbidden.status_code == 403
    assert forbidden.json()["error"]["code"] == "FORBIDDEN"


@pytest.mark.asyncio
async def test_order_state_machine_and_flexible_payloads(client: httpx.AsyncClient):
    actors = await seed_actors(client, riders=1, restaurants=1, customers=1)
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    # Test flat delivery_lat/delivery_lng + minimal total-only body
    resp = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={
            "restaurant_id": rest["id"],
            "total": 42.5,
            "delivery_lat": 12.99,
            "delivery_lng": 77.61,
        },
    )
    assert resp.status_code == 201
    order = resp.json()
    assert order["id"]
    assert order["status"] == "PLACED"
    assert order["total"] == 42.5

    # Illegal jump PLACED -> READY
    bad = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )
    assert bad.status_code == 409
    assert bad.json()["error"]["code"] == "INVALID_STATE_TRANSITION"

    # Customer cannot accept order
    bad_role = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"status": "ACCEPTED"},
    )
    assert bad_role.status_code == 403

    # Customer CAN cancel while PLACED
    cancel_resp = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"status": "CANCELLED"},
    )
    assert cancel_resp.status_code == 200
    assert cancel_resp.json()["status"] == "CANCELLED"

    # Terminal state rejects further transitions
    post_cancel = await client.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "ACCEPTED"},
    )
    assert post_cancel.status_code == 409

    # Rider cannot PICKED_UP an unassigned order
    paid = await create_paid_order(client, cust["token"], rest["id"])
    r1 = await client.post(
        f"/api/orders/{paid['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "ACCEPTED"},
    )
    assert r1.status_code == 200
    r2 = await client.post(
        f"/api/orders/{paid['id']}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )
    assert r2.status_code == 200

    bad_pickup = await client.post(
        f"/api/orders/{paid['id']}/status",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"status": "PICKED_UP"},
    )
    assert bad_pickup.status_code == 403  # rider is not assigned_rider_id


@pytest.mark.asyncio
async def test_idempotent_order_creation(client: httpx.AsyncClient):
    actors = await seed_actors(client, riders=0, restaurants=1, customers=1)
    cust_token = actors["customers"][0]["token"]
    rest_id = actors["restaurants"][0]["id"]
    idem_key = f"idem-{uuid.uuid4()}"

    payload = {
        "restaurant_id": rest_id,
        "items": [{"name": "Biryani", "quantity": 2, "unit_price": 15.0}],
        "delivery_location": {"lat": 12.98, "lng": 77.60},
    }

    r1 = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust_token}", "Idempotency-Key": idem_key},
        json=payload,
    )
    r2 = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust_token}", "Idempotency-Key": idem_key},
        json=payload,
    )
    assert r1.status_code == 201
    assert r2.status_code == 201
    assert r1.json()["id"] == r2.json()["id"]
    assert r1.json()["total"] == 30.0

    # Reusing same Idempotency-Key with different payload -> 422
    r3 = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust_token}", "Idempotency-Key": idem_key},
        json={**payload, "items": [{"name": "Biryani", "quantity": 3, "unit_price": 15.0}]},
    )
    assert r3.status_code == 422
    assert r3.json()["error"]["code"] == "IDEMPOTENCY_PAYLOAD_MISMATCH"
