import asyncio
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

import httpx
import pytest
from sqlalchemy import func, select, update

from app.db.session import get_session_factory
from app.models.domain import DispatchOffer, OfferStatus, Order, OrderStatus, Rider
from app.services.dispatch_service import accept_offer, dispatch_order, expire_due_offers
from tests.conftest import create_paid_order, seed_actors


@pytest.mark.asyncio
async def test_g1_concurrent_accept_zero_double_assignment(client: httpx.AsyncClient, db_session):
    """
    G1 Race 1: 1 order vs 10 concurrent offer-accept attempts ->
    strictly 1 succeeds and order is assigned to exactly 1 rider.
    """
    actors = await seed_actors(client, riders=5, restaurants=1, customers=1)
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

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
    offer_id = offers[0]["offer_id"]

    # Fire 10 parallel HTTP accept calls for the same offer
    responses = await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
            for _ in range(10)
        ]
    )
    codes = [r.status_code for r in responses]
    assert codes.count(200) == 1
    assert codes.count(409) == 9


@pytest.mark.asyncio
async def test_g1_rider_capacity_never_exceeded_under_parallel_accepts(client: httpx.AsyncClient, db_session):
    """
    G1 Race 2: 1 rider with capacity=2 vs 5 concurrent offers ->
    at most 2 succeed, active_orders_count never exceeds 2.
    """
    actors = await seed_actors(client, riders=1, restaurants=1, customers=1, rider_capacity=2)
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    await client.post(
        f"/api/riders/{rider['id']}/location",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"lat": rest["lat"], "lng": rest["lng"]},
    )

    offer_ids: list[str] = []
    for _ in range(5):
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
        # Create PENDING offers directly via dispatch_order
        factory = get_session_factory()
        async with factory() as s:
            await dispatch_order(s, UUID(order["id"]))

    offers_resp = (
        await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
    ).json()["offers"]
    # Soft-slot guard only allowed 2 concurrent pending offers; create 3 more offers manually
    # to aggressively race accept_offer against capacity=2!
    offer_ids = [o["offer_id"] for o in offers_resp]
    assert len(offer_ids) == 2

    extra_orders = []
    for _ in range(3):
        o = await create_paid_order(client, cust["token"], rest["id"])
        await client.post(
            f"/api/orders/{o['id']}/status",
            headers={"Authorization": f"Bearer {rest['token']}"},
            json={"status": "ACCEPTED"},
        )
        await client.post(
            f"/api/orders/{o['id']}/status",
            headers={"Authorization": f"Bearer {rest['token']}"},
            json={"status": "READY"},
        )
        extra_orders.append(o["id"])

    factory = get_session_factory()
    async with factory() as s:
        now = datetime.now(timezone.utc)
        for oid in extra_orders:
            off = DispatchOffer(
                order_id=UUID(oid),
                rider_id=UUID(rider["id"]),
                status=OfferStatus.PENDING.value,
                created_at=now,
                expires_at=now + timedelta(seconds=30),
            )
            s.add(off)
            await s.flush()
            offer_ids.append(str(off.id))
        await s.commit()

    # Race all 5 offer accepts concurrently
    results = await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{rider['id']}/offers/{oid}/accept",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
            for oid in offer_ids
        ]
    )
    status_codes = [r.status_code for r in results]
    assert status_codes.count(200) == 2
    assert status_codes.count(409) == 3

    rider_row = (
        await db_session.execute(select(Rider).where(Rider.id == UUID(rider["id"])))
    ).scalar_one()
    assert rider_row.active_orders_count == 2
    assert rider_row.active_orders_count <= rider_row.capacity


@pytest.mark.asyncio
async def test_g1_offer_expiry_vs_accept_race_and_failover(client: httpx.AsyncClient, db_session):
    """
    G1 Race 3: Offer expiry racing with concurrent accept is mutually exclusive,
    and expired offers move cleanly to the next nearest online rider.
    """
    actors = await seed_actors(client, riders=2, restaurants=1, customers=1)
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    r1, r2 = actors["riders"][0], actors["riders"][1]

    # r1 is right at restaurant, r2 is 500m away
    await client.post(
        f"/api/riders/{r1['id']}/location",
        headers={"Authorization": f"Bearer {r1['token']}"},
        json={"lat": rest["lat"], "lng": rest["lng"]},
    )
    await client.post(
        f"/api/riders/{r2['id']}/location",
        headers={"Authorization": f"Bearer {r2['token']}"},
        json={"lat": rest["lat"] + 0.004, "lng": rest["lng"]},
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
    r1_offers = (
        await client.get(
            f"/api/riders/{r1['id']}/offers",
            headers={"Authorization": f"Bearer {r1['token']}"},
        )
    ).json()["offers"]
    assert len(r1_offers) == 1
    offer1_id = UUID(r1_offers[0]["offer_id"])

    # Force offer1 past expiry and race expire_due_offers vs accept_offer
    factory = get_session_factory()
    async with factory() as s:
        await s.execute(
            update(DispatchOffer)
            .where(DispatchOffer.id == offer1_id)
            .values(expires_at=datetime.now(timezone.utc) - timedelta(seconds=1))
        )
        await s.commit()

    async def try_expire():
        async with factory() as s:
            return await expire_due_offers(s)

    async def try_accept():
        async with factory() as s:
            try:
                await accept_offer(s, UUID(r1["id"]), offer1_id)
                return "accepted"
            except Exception:
                return "rejected"

    exp_res, acc_res = await asyncio.gather(try_expire(), try_accept())
    assert acc_res == "rejected"

    # Now re-dispatch -> must move to r2 (not r1 again)
    async with factory() as s:
        await dispatch_order(s, UUID(order["id"]))

    r2_offers = (
        await client.get(
            f"/api/riders/{r2['id']}/offers",
            headers={"Authorization": f"Bearer {r2['token']}"},
        )
    ).json()["offers"]
    assert len(r2_offers) == 1
    assert r2_offers[0]["order_id"] == order["id"]


@pytest.mark.asyncio
async def test_g1_parallel_idempotency_race(client: httpx.AsyncClient):
    """G1 Race 4: 10 parallel POST /api/orders with identical Idempotency-Key create 1 order."""
    actors = await seed_actors(client, riders=0, restaurants=1, customers=1)
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    idem_key = f"race-{uuid4()}"

    async def send_order():
        return await client.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": idem_key},
            json={
                "restaurant_id": rest["id"],
                "items": [{"name": "Thali", "quantity": 1, "unit_price": 18.0}],
                "delivery_location": {"lat": 12.98, "lng": 77.60},
            },
        )

    responses = await asyncio.gather(*[send_order() for _ in range(10)])
    created_ids = {r.json()["id"] for r in responses if r.status_code == 201}
    assert len(created_ids) == 1
    for r in responses:
        assert r.status_code in (201, 409)


@pytest.mark.asyncio
async def test_g1_high_concurrency_100_riders_300_orders(client: httpx.AsyncClient, db_session):
    """
    G1 Race 5: 100 online riders (capacity=2) + 300 parallel orders dispatched & accepted
    across multiple waves -> zero double-assignments, zero capacity violations.
    """
    actors = await seed_actors(
        client, riders=100, restaurants=5, customers=20, rider_capacity=2
    )
    riders = actors["riders"]
    restaurants = actors["restaurants"]
    customers = actors["customers"]

    # Bring all 100 riders online near restaurants
    await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{r['id']}/location",
                headers={"Authorization": f"Bearer {r['token']}"},
                json={
                    "lat": restaurants[i % len(restaurants)]["lat"] + (i % 5) * 0.001,
                    "lng": restaurants[i % len(restaurants)]["lng"] + (i % 5) * 0.001,
                },
            )
            for i, r in enumerate(riders)
        ]
    )

    # Create & pay 300 orders concurrently (batched to respect pool nicely)
    sem = asyncio.Semaphore(25)

    async def prepare_ready_order(idx: int) -> str:
        async with sem:
            cust = customers[idx % len(customers)]
            rest = restaurants[idx % len(restaurants)]
            order = await create_paid_order(client, cust["token"], rest["id"], total=20.0)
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
            return order["id"]

    order_ids = await asyncio.gather(*[prepare_ready_order(i) for i in range(300)])
    assert len(order_ids) == 300

    # Wave 1: dispatch 300 orders concurrently in parallel tasks (100 riders x cap 2 = 200 slots)
    factory = get_session_factory()
    dispatch_sem = asyncio.Semaphore(20)

    async def run_dispatch(oid: str):
        async with dispatch_sem:
            async with factory() as s:
                await dispatch_order(s, UUID(oid))

    await asyncio.gather(*[run_dispatch(oid) for oid in order_ids])

    # Every rider checks offers & accepts concurrently
    async def rider_accept_all(r: dict):
        offers = (
            await client.get(
                f"/api/riders/{r['id']}/offers",
                headers={"Authorization": f"Bearer {r['token']}"},
            )
        ).json()["offers"]
        for off in offers:
            resp = await client.post(
                f"/api/riders/{r['id']}/offers/{off['offer_id']}/accept",
                headers={"Authorization": f"Bearer {r['token']}"},
            )
            assert resp.status_code in (200, 409)

    await asyncio.gather(*[rider_accept_all(r) for r in riders])

    # Assert strict invariants across all 300 orders & 100 riders
    order_uuids = [UUID(oid) for oid in order_ids]
    rider_uuids = [UUID(r["id"]) for r in riders]

    # 1. Zero capacity violations
    bad_riders = (
        await db_session.execute(
            select(Rider).where(
                Rider.id.in_(rider_uuids),
                Rider.active_orders_count > Rider.capacity,
            )
        )
    ).scalars().all()
    assert len(bad_riders) == 0

    # 2. Assigned orders count matches sum of rider active_orders_count
    assigned_count = (
        await db_session.execute(
            select(func.count())
            .select_from(Order)
            .where(Order.id.in_(order_uuids), Order.assigned_rider_id.is_not(None))
        )
    ).scalar_one()
    sum_active = (
        await db_session.execute(
            select(func.coalesce(func.sum(Rider.active_orders_count), 0)).where(
                Rider.id.in_(rider_uuids)
            )
        )
    ).scalar_one()
    assert assigned_count == sum_active
    assert assigned_count <= 200
    assert assigned_count >= 150  # Most/all 200 capacity slots filled on first wave

    # 3. Zero duplicate accepted offers per order
    dup_accepted = (
        await db_session.execute(
            select(DispatchOffer.order_id, func.count(DispatchOffer.id))
            .where(
                DispatchOffer.order_id.in_(order_uuids),
                DispatchOffer.status == OfferStatus.ACCEPTED.value,
            )
            .group_by(DispatchOffer.order_id)
            .having(func.count(DispatchOffer.id) > 1)
        )
    ).all()
    assert len(dup_accepted) == 0

    # Wave 2: Deliver all assigned orders -> dispatch remaining 100 orders -> verify all 300 finish
    assigned_orders = (
        await db_session.execute(
            select(Order).where(
                Order.id.in_(order_uuids), Order.assigned_rider_id.is_not(None)
            )
        )
    ).scalars().all()
    rider_tokens = {r["id"]: r["token"] for r in riders}

    async def deliver_one(o: Order):
        tok = rider_tokens[str(o.assigned_rider_id)]
        await client.post(
            f"/api/orders/{o.id}/status",
            headers={"Authorization": f"Bearer {tok}"},
            json={"status": "PICKED_UP"},
        )
        await client.post(
            f"/api/orders/{o.id}/status",
            headers={"Authorization": f"Bearer {tok}"},
            json={"status": "DELIVERED"},
        )

    await asyncio.gather(*[deliver_one(o) for o in assigned_orders])

    # Dispatch remaining unassigned orders
    remaining_ids = [str(o.id) for o in (
        await db_session.execute(
            select(Order).where(
                Order.id.in_(order_uuids), Order.status == OrderStatus.READY.value
            )
        )
    ).scalars().all()]
    await asyncio.gather(*[run_dispatch(oid) for oid in remaining_ids])
    await asyncio.gather(*[rider_accept_all(r) for r in riders])

    # Deliver remaining newly assigned orders
    wave2_assigned = (
        await db_session.execute(
            select(Order).where(
                Order.id.in_(order_uuids),
                Order.status == OrderStatus.READY.value,
                Order.assigned_rider_id.is_not(None),
            )
        )
    ).scalars().all()
    await asyncio.gather(*[deliver_one(o) for o in wave2_assigned])

    delivered_total = (
        await db_session.execute(
            select(func.count())
            .select_from(Order)
            .where(Order.id.in_(order_uuids), Order.status == OrderStatus.DELIVERED.value)
        )
    ).scalar_one()
    assert delivered_total == 300
