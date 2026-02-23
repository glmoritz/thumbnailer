from __future__ import annotations

import argparse
import asyncio
import json
import time
from datetime import datetime, timezone
from pathlib import Path

import aiofiles

from app.config import get_photo_timezone
from app.db import ensure_schema, get_image_record, mark_metadata
from app.geocode import reverse_geocode_city
from app.queue import METADATA_QUEUE, dequeue_blocking
from app.reitti import find_day_centroid, find_location_for_timestamp, infer_timezone_for_date
from app.utils import async_exists, ensure_parent

_MINIMAL_XMP = (
    "<?xpacket begin='' id='W5M0MpCehiHzreSzNTczkc9d'?>\n"
    "<x:xmpmeta xmlns:x='adobe:ns:meta/'>\n"
    "</x:xmpmeta>\n"
    "<?xpacket end='w'?>\n"
)

# Shared stats across all worker coroutines (asyncio is single-threaded).
_stats = {"processed": 0, "success": 0, "already_done": 0, "errors": 0,
          "gps_exact": 0, "gps_city": 0, "gps_none": 0, "gps_embedded": 0}
_start_time: float = 0.0

# How often to refresh the stats line (seconds).
_STATS_INTERVAL = 5.0


def _format_stats_line() -> str:
    elapsed = time.monotonic() - _start_time
    rate = _stats["processed"] / (elapsed / 60.0) if elapsed > 0 else 0.0
    return (
        f"[Metadata] processed={_stats['processed']} "
        f"success={_stats['success']} "
        f"already_done={_stats['already_done']} "
        f"errors={_stats['errors']} "
        f"gps_embedded={_stats['gps_embedded']} "
        f"gps_exact={_stats['gps_exact']} "
        f"gps_city={_stats['gps_city']} "
        f"gps_none={_stats['gps_none']} "
        f"rate={rate:.1f}/min"
    )


async def stats_printer_loop() -> None:
    """Periodically overwrite a single stats line on stdout."""
    while True:
        await asyncio.sleep(_STATS_INTERVAL)
        print(f"\r\033[K{_format_stats_line()}", end="", flush=True)


async def _exiftool_json(source_path: str) -> dict:
    """Run exiftool -json on *source_path* and return the first result dict."""
    proc = await asyncio.create_subprocess_exec(
        "exiftool", "-json",
        "-gps:all",
        "-DateTimeOriginal", "-OffsetTimeOriginal",
        "-CreateDate",       "-OffsetTime",
        source_path,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, _ = await proc.communicate()
    if proc.returncode != 0 or not stdout:
        return {}
    try:
        data = json.loads(stdout)
        return data[0] if data else {}
    except (json.JSONDecodeError, IndexError):
        return {}


def _has_gps(exif: dict) -> bool:
    return bool(exif.get("GPSLatitude") or exif.get("GPSLongitude"))


async def _parse_photo_datetime(exif: dict) -> datetime | None:
    """Extract the best available capture timestamp from exif data.

    Priority for timezone resolution when the camera embeds no offset:
    1. DateTimeOriginal/CreateDate + OffsetTimeOriginal/OffsetTime (camera-embedded)
    2. Inferred from Reitti day-centroid GPS via timezonefinder
    3. PHOTO_TIMEZONE env var
    4. UTC (last resort)
    """
    fallback_tz = get_photo_timezone()
    pairs = (
        ("DateTimeOriginal", exif.get("OffsetTimeOriginal")),
        ("CreateDate",       exif.get("OffsetTime")),
    )
    for tag, offset_raw in pairs:
        raw = exif.get(tag)
        if not raw or raw == "0000:00:00 00:00:00":
            continue
        # 1. Camera-embedded offset — most accurate
        if offset_raw:
            try:
                dt = datetime.strptime(f"{raw}{offset_raw}", "%Y:%m:%d %H:%M:%S%z")
                return dt.astimezone(timezone.utc)
            except ValueError:
                pass
        # Parse the naive datetime so we can use it for Reitti TZ inference
        naive_dt: datetime | None = None
        for fmt in ("%Y:%m:%d %H:%M:%S%z", "%Y:%m:%d %H:%M:%S"):
            try:
                naive_dt = datetime.strptime(raw, fmt)
                break
            except ValueError:
                continue
        if naive_dt is None:
            continue
        if naive_dt.tzinfo is not None:
            # Already tz-aware from the format string
            return naive_dt.astimezone(timezone.utc)
        # 2. Infer from Reitti GPS → timezonefinder
        tz = await infer_timezone_for_date(naive_dt)
        if tz is not None:
            return naive_dt.replace(tzinfo=tz).astimezone(timezone.utc)
        # 3. PHOTO_TIMEZONE env var / 4. UTC
        return naive_dt.replace(tzinfo=fallback_tz).astimezone(timezone.utc)
    return None


async def _write_gps_to_xmp(xmp_path: Path, lat: float, lon: float) -> bool:
    """Inject GPS coordinates into an existing XMP sidecar file.

    Returns True on success, False otherwise.
    XMP stores GPS as signed decimal degrees, so we pass the values directly
    without separating into magnitude + Ref (which is an EXIF-only convention).
    """
    cmd = [
        "exiftool",
        "-overwrite_original",
        f"-GPSLatitude={lat}",
        f"-GPSLongitude={lon}",
        str(xmp_path),
    ]
    proc = await asyncio.create_subprocess_exec(*cmd)
    await proc.wait()
    return proc.returncode == 0


async def write_xmp_sidecar(source_path: str, dest_path: str) -> str:
    """Write the XMP sidecar and return a short enrichment details string."""
    dest = Path(dest_path)
    ensure_parent(dest)
    xmp_path = dest.with_suffix(".xmp")
    command = [
        "exiftool",
        "-overwrite_original",
        "-tagsfromfile",
        source_path,
        "-gps:all",
        "-xmp:all",
        "-o",
        str(xmp_path),
        source_path,
    ]
    process = await asyncio.create_subprocess_exec(*command)
    await process.wait()
    # A non-zero exit is non-fatal; we continue with Reitti enrichment.

    details = "xmp written"

    # --- Reitti location enrichment ---
    exif = await _exiftool_json(source_path)
    if not _has_gps(exif):
        photo_dt = await _parse_photo_datetime(exif)
        if photo_dt:
            # Tier 1: exact match within MAX_TIME_DELTA
            loc = await find_location_for_timestamp(photo_dt)
            if loc:
                if not xmp_path.exists():
                    xmp_path.write_text(_MINIMAL_XMP)
                ok = await _write_gps_to_xmp(xmp_path, loc["latitude"], loc["longitude"])
                if ok:
                    _stats["gps_exact"] += 1
                    details = (
                        f"gps_exact lat={loc['latitude']:.6f} "
                        f"lon={loc['longitude']:.6f} "
                        f"acc={loc['accuracy_meters']:.0f}m"
                    )
                else:
                    _stats["gps_none"] += 1
                    details = "xmp written; gps write failed (reitti)"
            else:
                # Tier 2: day centroid → Nominatim city coordinates
                centroid = await find_day_centroid(photo_dt)
                if centroid:
                    city_loc = await reverse_geocode_city(
                        centroid["latitude"], centroid["longitude"]
                    )
                    if city_loc:
                        if not xmp_path.exists():
                            xmp_path.write_text(_MINIMAL_XMP)
                        ok = await _write_gps_to_xmp(xmp_path, city_loc["latitude"], city_loc["longitude"])
                        if ok:
                            _stats["gps_city"] += 1
                            details = (
                                f"gps_city '{city_loc['city']}' "
                                f"lat={city_loc['latitude']:.6f} "
                                f"lon={city_loc['longitude']:.6f}"
                            )
                        else:
                            _stats["gps_none"] += 1
                            details = "xmp written; gps write failed (city)"
                    else:
                        _stats["gps_none"] += 1
                else:
                    _stats["gps_none"] += 1
        else:
            _stats["gps_none"] += 1
    else:
        _stats["gps_embedded"] += 1

    return details


async def worker_loop(log_file: str | None = None) -> None:
    await ensure_schema()

    log_fh = None
    if log_file:
        log_fh = await aiofiles.open(log_file, "a", encoding="utf-8")

    async def log(source_path: str, status: str, details: str = "") -> None:
        if log_fh:
            await log_fh.write(f"{source_path}\t{status}\t{details}\n")
            await log_fh.flush()

    try:
        while True:
            payload = await dequeue_blocking(METADATA_QUEUE, timeout=5)
            if not payload:
                await asyncio.sleep(1)
                continue
            source_path = payload["source_path"]
            dest_path = payload["dest_path"]
            try:
                record = await get_image_record(source_path)
                xmp_path = Path(dest_path).with_suffix(".xmp")
                if await async_exists(xmp_path) and record and record.get("metadata_at") is None:
                    await mark_metadata(source_path)
                    _stats["already_done"] += 1
                    _stats["processed"] += 1
                    await log(source_path, "already_done", str(xmp_path))
                    continue

                details = await write_xmp_sidecar(source_path, dest_path)
                await mark_metadata(source_path)
                _stats["success"] += 1
                _stats["processed"] += 1
                await log(source_path, "success", details)
            except Exception as exc:  # noqa: BLE001
                _stats["errors"] += 1
                _stats["processed"] += 1
                await log(source_path, "error", str(exc))
                await asyncio.sleep(1)
    finally:
        if log_fh:
            await log_fh.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Metadata worker")
    parser.add_argument("--source", required=True)
    parser.add_argument("--dest", required=True)
    parser.add_argument("--workers", type=int, default=1, help="Number of worker coroutines")
    parser.add_argument(
        "--log-file",
        default="metadata_status.log",
        help="Path to the per-file status log (TSV). Default: metadata_status.log",
    )
    return parser.parse_args()


def main() -> None:
    global _start_time
    args = parse_args()
    _start_time = time.monotonic()

    # Write header to log file (truncate on start).
    if args.log_file:
        with open(args.log_file, "w", encoding="utf-8") as fh:
            fh.write("source_path\tstatus\tdetails\n")

    async def runner() -> None:
        tasks = [asyncio.create_task(worker_loop(args.log_file)) for _ in range(args.workers)]
        tasks.append(asyncio.create_task(stats_printer_loop()))
        await asyncio.gather(*tasks)

    try:
        asyncio.run(runner())
    except KeyboardInterrupt:
        # Print final stats on exit.
        print(f"\r\033[K{_format_stats_line()}")
        if args.log_file:
            print(f"Log written to: {args.log_file}")


if __name__ == "__main__":
    main()
