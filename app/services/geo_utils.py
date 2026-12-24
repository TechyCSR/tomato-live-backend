import math

EARTH_RADIUS_METERS = 6_371_000.0
ROAD_FACTOR = 1.30


def haversine_meters(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Calculate great-circle distance in meters between two WGS84 coordinates."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lng2 - lng1)

    a = (
        math.sin(d_phi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2.0) ** 2
    )
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))
    return EARTH_RADIUS_METERS * c


def compute_eta_seconds(
    rider_lat: float,
    rider_lng: float,
    restaurant_lat: float,
    restaurant_lng: float,
    delivery_lat: float,
    delivery_lng: float,
    order_status: str,
    speed_mps: float = 8.33,
    pickup_dwell_seconds: int = 120,
    extra_leg_seconds: int = 0,
) -> int:
    """Compute realistic ETA in seconds based on order lifecycle stage."""
    effective_speed = max(2.5, min(speed_mps, 20.0))

    if order_status == "DELIVERED":
        return 0

    if order_status == "PICKED_UP":
        dist_m = haversine_meters(rider_lat, rider_lng, delivery_lat, delivery_lng)
        eta = (dist_m * ROAD_FACTOR) / effective_speed + extra_leg_seconds
        return max(30, int(round(eta)))

    # Ready/accepted with rider assigned: rider -> restaurant + pickup dwell + restaurant -> customer
    to_rest_m = haversine_meters(rider_lat, rider_lng, restaurant_lat, restaurant_lng)
    to_cust_m = haversine_meters(restaurant_lat, restaurant_lng, delivery_lat, delivery_lng)
    eta = (
        ((to_rest_m + to_cust_m) * ROAD_FACTOR) / effective_speed
        + pickup_dwell_seconds
        + extra_leg_seconds
    )
    return max(60, int(round(eta)))


def compute_batch_detour_meters(
    rider_lat: float,
    rider_lng: float,
    existing_dest_lat: float,
    existing_dest_lng: float,
    new_rest_lat: float,
    new_rest_lng: float,
    new_dest_lat: float,
    new_dest_lng: float,
) -> float:
    """
    Estimate added route detour in meters if a rider with one active order
    takes a second order on the same trip.
    """
    direct_existing = haversine_meters(
        rider_lat, rider_lng, existing_dest_lat, existing_dest_lng
    )
    batched_path = (
        haversine_meters(rider_lat, rider_lng, new_rest_lat, new_rest_lng)
        + haversine_meters(new_rest_lat, new_rest_lng, existing_dest_lat, existing_dest_lng)
        + haversine_meters(existing_dest_lat, existing_dest_lng, new_dest_lat, new_dest_lng)
    )
    direct_new = haversine_meters(new_rest_lat, new_rest_lng, new_dest_lat, new_dest_lng)
    return max(0.0, batched_path - (direct_existing + direct_new))
