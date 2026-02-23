"""Async Nominatim reverse geocoder with proximity cache and non-blocking rate limiting.

Design goals:
- Never stall the worker: if Nominatim returns 429 or is unavailable, return None
  immediately so the caller can move on to the next file.
- Self-throttle to ≤ 1 request/second (OSM policy) by skipping rather than sleeping.
- Avoid redundant requests: cache results and skip geocoding for any point within
  CACHE_RADIUS_KM of a previously geocoded point.
"""

from __future__ import annotations

import math
import time
from typing import Optional

try:
    import httpx

    _HTTPX_AVAILABLE = True
except ImportError:  # pragma: no cover
    _HTTPX_AVAILABLE = False

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
NOMINATIM_URL = "https://nominatim.openstreetmap.org/reverse"
NOMINATIM_USER_AGENT = "thumbnailer/1.0"
CACHE_RADIUS_KM = 5.0       # don't re-geocode a point within this distance from a cached one
MIN_REQUEST_INTERVAL = 1.1  # seconds between Nominatim requests (OSM policy: max 1 req/s)

# ---------------------------------------------------------------------------
# Module-level state
# ---------------------------------------------------------------------------
_cache: list[tuple[float, float, dict]] = []   # (lat, lon, result)
_last_request_time: float = 0.0


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in kilometres between two WGS-84 points."""
    R = 6371.0
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = (
        math.sin(dlat / 2) ** 2
        + math.cos(math.radians(lat1))
        * math.cos(math.radians(lat2))
        * math.sin(dlon / 2) ** 2
    )
    return R * 2 * math.asin(math.sqrt(a))


def _lookup_cache(lat: float, lon: float) -> Optional[dict]:
    """Return a cached result if one exists within CACHE_RADIUS_KM, else None."""
    for clat, clon, result in _cache:
        if _haversine_km(lat, lon, clat, clon) <= CACHE_RADIUS_KM:
            return result
    return None


def _store_cache(query_lat: float, query_lon: float, result: dict) -> None:
    _cache.append((query_lat, query_lon, result))


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

async def reverse_geocode_city(lat: float, lon: float) -> Optional[dict]:
    """Reverse-geocode (*lat*, *lon*) to city-level coordinates via Nominatim.

    Returns a dict with keys ``latitude``, ``longitude``, ``city`` on success,
    or ``None`` when:
    - httpx is not installed
    - a cached hit is not available AND the self-throttle interval has not passed
      (caller should move on to the next file rather than wait)
    - Nominatim returns 429 or any HTTP/network error
    """
    global _last_request_time

    if not _HTTPX_AVAILABLE:
        return None

    # 1. Proximity cache hit
    cached = _lookup_cache(lat, lon)
    if cached is not None:
        return cached

    # 2. Self-throttle: if the last request was too recent, skip rather than block
    elapsed = time.monotonic() - _last_request_time
    if elapsed < MIN_REQUEST_INTERVAL:
        return None

    # 3. Make the Nominatim request
    params = {
        "lat": lat,
        "lon": lon,
        "format": "json",
        "zoom": 10,          # city level
        "addressdetails": 1,
    }
    headers = {"User-Agent": NOMINATIM_USER_AGENT}

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            _last_request_time = time.monotonic()
            resp = await client.get(NOMINATIM_URL, params=params, headers=headers)

        if resp.status_code == 429:
            print("Nominatim: rate limited (429) — skipping city geocode for this file")
            return None

        resp.raise_for_status()
        data = resp.json()

    except Exception as exc:  # noqa: BLE001
        print(f"Nominatim: request failed ({exc}) — skipping city geocode for this file")
        return None

    city_lat = float(data.get("lat", lat))
    city_lon = float(data.get("lon", lon))
    addr = data.get("address", {})
    city = (
        addr.get("city")
        or addr.get("town")
        or addr.get("village")
        or addr.get("municipality")
        or addr.get("county")
        or ""
    )

    result = {
        "latitude": city_lat,
        "longitude": city_lon,
        "city": city,
    }
    _store_cache(lat, lon, result)
    return result
