"""Query the external Reitti database for phone-location points."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from typing import Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine
from sqlalchemy.orm import sessionmaker

from app.config import get_reitti_db_url, get_reitti_user_id

MAX_TIME_DELTA = timedelta(minutes=5)

_reitti_engine: Optional[AsyncEngine] = None
_reitti_session_factory: Optional[sessionmaker] = None


def _get_engine() -> Optional[AsyncEngine]:
    global _reitti_engine
    if _reitti_engine is None:
        url = get_reitti_db_url()
        if not url:
            return None
        _reitti_engine = create_async_engine(url, future=True)
    return _reitti_engine


def _get_session_factory() -> Optional[sessionmaker]:
    global _reitti_session_factory
    if _reitti_session_factory is None:
        engine = _get_engine()
        if engine is None:
            return None
        _reitti_session_factory = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    return _reitti_session_factory


async def find_location_for_timestamp(
    ts: datetime,
) -> Optional[dict]:
    """Return ``{"latitude": …, "longitude": …}`` from Reitti if a point exists
    within *MAX_TIME_DELTA* of *ts*, or ``None``."""

    factory = _get_session_factory()
    if factory is None:
        return None

    user_id = get_reitti_user_id()
    ts_utc = ts.astimezone(timezone.utc) if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
    lower = ts_utc - MAX_TIME_DELTA
    upper = ts_utc + MAX_TIME_DELTA

    # Use raw SQL so we can call PostGIS ST_Y / ST_X without needing
    # the GeoAlchemy2 extension in our own dependencies.
    query = text(
        """
        SELECT
            ST_Y(geom) AS latitude,
            ST_X(geom) AS longitude,
            "timestamp",
            accuracy_meters
        FROM public.raw_location_points
        WHERE user_id = :user_id
          AND "timestamp" BETWEEN :lower AND :upper
          AND geom IS NOT NULL
          AND ignored IS NOT TRUE
          AND invalid IS NOT TRUE
        ORDER BY ABS(EXTRACT(EPOCH FROM ("timestamp" - :ts)))
        LIMIT 1
        """
    )

    async with factory() as session:
        result = await session.execute(
            query,
            {"user_id": user_id, "lower": lower, "upper": upper, "ts": ts_utc},
        )
        row = result.mappings().first()
        if row is None:
            return None
        return {
            "latitude": float(row["latitude"]),
            "longitude": float(row["longitude"]),
            "accuracy_meters": float(row["accuracy_meters"]),
            "reitti_timestamp": row["timestamp"].isoformat(),
        }


async def find_day_centroid(ts: datetime) -> dict | None:
    """Return the average lat/lon of all valid location points on the same UTC day as *ts*.

    Useful as a fallback when no point is close enough in time.
    """
    factory = _get_session_factory()
    if factory is None:
        return None

    user_id = get_reitti_user_id()
    ts_utc = ts.astimezone(timezone.utc) if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
    day_start = ts_utc.replace(hour=0, minute=0, second=0, microsecond=0)
    day_end = day_start + timedelta(days=1)

    query = text(
        """
        SELECT
            AVG(ST_Y(geom)) AS latitude,
            AVG(ST_X(geom)) AS longitude,
            COUNT(*)        AS point_count
        FROM public.raw_location_points
        WHERE user_id = :user_id
          AND "timestamp" BETWEEN :day_start AND :day_end
          AND geom IS NOT NULL
          AND ignored IS NOT TRUE
          AND invalid IS NOT TRUE
        """
    )

    async with factory() as session:
        result = await session.execute(
            query,
            {"user_id": user_id, "day_start": day_start, "day_end": day_end},
        )
        row = result.mappings().first()
        return {
            "latitude": float(row["latitude"]),
            "longitude": float(row["longitude"]),
            "point_count": int(row["point_count"]),
        }


async def infer_timezone_for_date(naive_dt: datetime) -> ZoneInfo | None:
    """Infer the IANA timezone for a naive local datetime using Reitti GPS data.

    Strategy:
    - Treat *naive_dt* as UTC just to query the right calendar day (worst-case
      a few hours off, but the day centroid will still contain points).
    - Use the centroid coordinates with timezonefinder to resolve the IANA name.
    - Returns None when Reitti has no data or timezonefinder is not installed.
    """
    try:
        from timezonefinder import TimezoneFinder  # lazy import — optional dependency
    except ImportError:
        return None

    # Query day centroid using naive time as if it were UTC (good enough for
    # picking the right calendar day within a ±UTC-14..+UTC+14 window)
    pseudo_utc = naive_dt.replace(tzinfo=timezone.utc)
    centroid = await find_day_centroid(pseudo_utc)
    if centroid is None:
        return None

    tf = TimezoneFinder()
    tz_name = tf.timezone_at(lat=centroid["latitude"], lng=centroid["longitude"])
    if not tz_name:
        return None

    try:
        return ZoneInfo(tz_name)
    except ZoneInfoNotFoundError:
        return None
