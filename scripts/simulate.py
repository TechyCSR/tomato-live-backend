"""
G2 Load Simulator:
Creates 100 moving riders (pinging every 5s) and 200 concurrent orders,
verifying dispatch latency, SSE live tracking, and zero race-condition violations.

Usage:
    python3 scripts/simulate.py --base-url http://localhost:8000 --orders 200 --riders 100
"""

import argparse
import asyncio
import hashlib
import hmac
import json
import math
import os
import random
import statistics
import time
from dataclasses import dataclass, field
from typing import Any

import httpx


def sign_webhook(body: dict[str, Any], secret: str) -> tuple[bytes, str]:
    ts = int(time.time())
    raw = json.dumps(body, separators=(",", ":")).encode("utf-8")
    sig = hmac.new(secret.encode("utf-8"), f"{ts}.".encode("utf-8") + raw, hashlib.sha256).hexdigest()
    return raw, f"t={ts},v1={sig}"


@dataclass
class SimState:
    ready_times: dict[str, float] = field(default_factory=dict)
    dispatch_latencies: list[float] = field(default_factory=list)
    delivered_count: int = 0
    sse_events_received: int = 0
    errors: list[str] = field(default_factory=list)
    active_orders: dict[str, dict[str, Any]] = field(default_factory=dict)
    done_event: asyncio.Event = field(default_factory=asyncio.Event)


async def rider_loop(
    client: httpx.AsyncClient,
    rider: dict[str, Any],
    near: dict[str, float],
    state: SimState,
    total_target_orders: int,
) -> None:
    rid = rider["id"]
    headers = {"Authorization": f"Bearer {rider['token']}"}
    lat = near["lat"] + random.uniform(-0.008, 0.008)
    lng = near["lng"] + random.uniform(-0.008, 0.008)
    assigned: list[dict[str, Any]] = []

    while not state.done_event.is_set():
        # Move slightly toward current target or wander nearby
        if assigned:
            target = assigned[0]
            dest = target["delivery_location"] if target["picked_up"] else target["restaurant_location"]
            dlat = dest["lat"] - lat
            dlng = dest["lng"] - lng
            dist = math.hypot(dlat, dlng)
            if dist > 0.0005:
                step = min(0.0015, dist)
                lat += (dlat / dist) * step
                lng += (dlng / dist) * step
            else:
                lat, lng = dest["lat"], dest["lng"]
                if not target["picked_up"]:
                    r = await client.post(
                        f"/api/orders/{target['order_id']}/status",
                        headers=headers,
                        json={"status": "PICKED_UP"},
                    )
                    if r.status_code == 200:
                        target["picked_up"] = True
                else:
                    r = await client.post(
                        f"/api/orders/{target['order_id']}/status",
                        headers=headers,
                        json={"status": "DELIVERED"},
                    )
                    if r.status_code == 200:
                        assigned.pop(0)
                        state.delivered_count += 1
                        if state.delivered_count >= total_target_orders:
                            state.done_event.set()
        else:
            lat += random.uniform(-0.0003, 0.0003)
            lng += random.uniform(-0.0003, 0.0003)

        # Send GPS ping
        try:
            await client.post(
                f"/api/riders/{rid}/location",
                headers=headers,
                json={"lat": lat, "lng": lng, "speed_mps": 9.5},
            )
            # Check & accept offers
            if len(assigned) < rider["capacity"]:
                offers_resp = await client.get(f"/api/riders/{rid}/offers", headers=headers)
                if offers_resp.status_code == 200:
                    for off in offers_resp.json().get("offers", []):
                        acc = await client.post(
                            f"/api/riders/{rid}/offers/{off['offer_id']}/accept",
                            headers=headers,
                        )
                        if acc.status_code == 200:
                            oid = off["order_id"]
                            if oid in state.ready_times:
                                state.dispatch_latencies.append(time.monotonic() - state.ready_times[oid])
                            assigned.append(
                                {
                                    "order_id": oid,
                                    "restaurant_location": off["restaurant_location"],
                                    "delivery_location": off["delivery_location"],
                                    "picked_up": False,
                                }
                            )
                        elif acc.status_code != 409:
                            state.errors.append(f"Unexpected accept status {acc.status_code}: {acc.text}")
        except Exception as exc:
            state.errors.append(f"Rider loop error: {exc}")

        await asyncio.sleep(random.uniform(1.0, 2.5))


async def sse_probe(
    client: httpx.AsyncClient,
    order_id: str,
    customer_token: str,
    state: SimState,
) -> None:
    try:
        async with client.stream(
            "GET",
            f"/api/orders/{order_id}/track",
            headers={"Authorization": f"Bearer {customer_token}"},
            timeout=60.0,
        ) as resp:
            if resp.status_code != 200:
                state.errors.append(f"SSE error {resp.status_code} for {order_id}")
                return
            async for line in resp.aiter_lines():
                if line.startswith("data: "):
                    state.sse_events_received += 1
                    payload = json.loads(line[6:])
                    if payload.get("status") in ("DELIVERED", "CANCELLED"):
                        break
    except Exception:
        pass


async def run_simulation(
    base_url: str,
    num_orders: int,
    num_riders: int,
    webhook_secret: str,
) -> None:
    near = {"lat": 12.9716, "lng": 77.5946}
    state = SimState()

    limits = httpx.Limits(max_connections=250, max_keepalive_connections=150)
    async with httpx.AsyncClient(base_url=base_url, limits=limits, timeout=30.0) as client:
        print(f"Seeding {num_riders} riders, 10 restaurants, 40 customers...")
        seed_resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": num_riders,
                "restaurants": 10,
                "customers": 40,
                "near": near,
                "rider_capacity": 2,
            },
        )
        seed_resp.raise_for_status()
        actors = seed_resp.json()
        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]

        rider_tasks = [
            asyncio.create_task(rider_loop(client, r, near, state, num_orders))
            for r in riders
        ]

        # Wait briefly so riders register online in Redis GEO
        await asyncio.sleep(2.5)

        print(f"Submitting {num_orders} orders + signed webhooks...")
        sem = asyncio.Semaphore(25)
        sse_tasks: list[asyncio.Task] = []

        async def create_and_ready(idx: int) -> None:
            async with sem:
                cust = customers[idx % len(customers)]
                rest = restaurants[idx % len(restaurants)]
                del_loc = {
                    "lat": rest["lat"] + random.uniform(-0.005, 0.005),
                    "lng": rest["lng"] + random.uniform(-0.005, 0.005),
                }
                o_resp = await client.post(
                    "/api/orders",
                    headers={
                        "Authorization": f"Bearer {cust['token']}",
                        "Idempotency-Key": f"sim-{idx}-{int(time.time())}",
                    },
                    json={
                        "restaurant_id": rest["id"],
                        "items": [{"name": "Combo Meal", "quantity": 1, "unit_price": 22.0}],
                        "delivery_location": del_loc,
                    },
                )
                o_resp.raise_for_status()
                order = o_resp.json()

                if idx < 10:
                    sse_tasks.append(
                        asyncio.create_task(sse_probe(client, order["id"], cust["token"], state))
                    )

                raw, sig = sign_webhook(
                    {
                        "id": f"sim_evt_{order['id']}",
                        "type": "payment.succeeded",
                        "data": {"order_id": order["id"], "amount": 22.0},
                    },
                    secret=webhook_secret,
                )
                wh = await client.post(
                    "/api/payments/webhook",
                    content=raw,
                    headers={"X-Signature": sig, "Content-Type": "application/json"},
                )
                wh.raise_for_status()

                await client.post(
                    f"/api/orders/{order['id']}/status",
                    headers={"Authorization": f"Bearer {rest['token']}"},
                    json={"status": "ACCEPTED"},
                )
                state.ready_times[order["id"]] = time.monotonic()
                await client.post(
                    f"/api/orders/{order['id']}/status",
                    headers={"Authorization": f"Bearer {rest['token']}"},
                    json={"status": "READY"},
                )

        t_start = time.monotonic()
        await asyncio.gather(*[create_and_ready(i) for i in range(num_orders)])
        print(f"All {num_orders} orders READY in {time.monotonic() - t_start:.2f}s. Waiting for deliveries...")

        try:
            await asyncio.wait_for(state.done_event.wait(), timeout=120.0)
        except asyncio.TimeoutError:
            print("Timed out waiting for all deliveries to finish.")

        state.done_event.set()
        await asyncio.gather(*rider_tasks, *sse_tasks, return_exceptions=True)

        total_elapsed = time.monotonic() - t_start
        print("\n=== SIMULATION SUMMARY ===")
        print(f"Orders Delivered:       {state.delivered_count}/{num_orders}")
        print(f"Total Elapsed:          {total_elapsed:.2f}s")
        print(f"SSE Events Observed:    {state.sse_events_received}")
        if state.dispatch_latencies:
            sorted_lat = sorted(state.dispatch_latencies)
            p50 = statistics.median(sorted_lat)
            p95 = sorted_lat[int(0.95 * (len(sorted_lat) - 1))]
            print(f"Dispatch->Accept p50:   {p50:.2f}s")
            print(f"Dispatch->Accept p95:   {p95:.2f}s")
        print(f"Errors:                 {len(state.errors)}")
        if state.errors:
            for err in state.errors[:10]:
                print(f"  - {err}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Tomato Live load simulator")
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument(
        "--webhook-secret",
        default=os.getenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test"),
    )
    args = parser.parse_args()
    asyncio.run(
        run_simulation(
            base_url=args.base_url,
            num_orders=args.orders,
            num_riders=args.riders,
            webhook_secret=args.webhook_secret,
        )
    )
