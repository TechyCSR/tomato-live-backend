import time

import httpx
import pytest

from tests.conftest import seed_actors, sign_webhook


@pytest.mark.asyncio
async def test_payment_webhook_verification_and_acceptance_guard(client: httpx.AsyncClient):
    actors = await seed_actors(client, riders=0, restaurants=1, customers=1)
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]

    order_resp = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={
            "restaurant_id": rest["id"],
            "items": [{"name": "Paneer Wrap", "quantity": 1, "unit_price": 20.0}],
            "delivery_location": {"lat": 12.97, "lng": 77.59},
        },
    )
    assert order_resp.status_code == 201
    order_id = order_resp.json()["id"]

    # Must reject ACCEPTED before payment succeeds
    pre_accept = await client.post(
        f"/api/orders/{order_id}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "ACCEPTED"},
    )
    assert pre_accept.status_code == 409
    assert pre_accept.json()["error"]["code"] == "PAYMENT_REQUIRED"

    body = {
        "id": f"evt_pay_{order_id}",
        "type": "payment.succeeded",
        "data": {"order_id": order_id, "amount": 20.0},
    }

    # Reject forged signature
    raw, _ = sign_webhook(body, secret="wrong_secret")
    bad_sig = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"X-Signature": f"t={int(time.time())},v1=deadbeef"},
    )
    assert bad_sig.status_code == 401
    assert bad_sig.json()["error"]["code"] == "INVALID_WEBHOOK_SIGNATURE"

    # Reject replayed timestamp (>300s old)
    old_ts = int(time.time()) - 600
    old_raw, old_sig = sign_webhook(body, timestamp=old_ts)
    replay = await client.post(
        "/api/payments/webhook",
        content=old_raw,
        headers={"X-Signature": old_sig},
    )
    assert replay.status_code == 401
    assert replay.json()["error"]["code"] == "WEBHOOK_TIMESTAMP_EXPIRED"

    # Valid webhook succeeds
    valid_raw, valid_sig = sign_webhook(body)
    ok = await client.post(
        "/api/payments/webhook",
        content=valid_raw,
        headers={"X-Signature": valid_sig},
    )
    assert ok.status_code == 200
    assert ok.json()["duplicate"] is False

    # Duplicate webhook is idempotent
    dup = await client.post(
        "/api/payments/webhook",
        content=valid_raw,
        headers={"X-Signature": valid_sig},
    )
    assert dup.status_code == 200
    assert dup.json()["duplicate"] is True

    # Now ACCEPTED succeeds
    accept_resp = await client.post(
        f"/api/orders/{order_id}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "ACCEPTED"},
    )
    assert accept_resp.status_code == 200
    assert accept_resp.json()["status"] == "ACCEPTED"
