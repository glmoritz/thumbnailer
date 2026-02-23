from __future__ import annotations

import argparse
import asyncio
import os
import time
from pathlib import Path

import aiofiles

from app.db import ensure_schema, get_image_record, mark_metadata, mark_resized, upsert_images
from app.queue import METADATA_QUEUE, RESIZE_QUEUE, enqueue
from app.utils import async_exists, async_stat_signature, build_dest_path, iter_images, relative_path


BATCH_SIZE = 200
# Print a stats update to the screen after every N images scanned.
_STATS_PRINT_INTERVAL = 25


def build_payload(source_path: str, dest_path: str) -> dict:
    return {
        "source_path": source_path,
        "dest_path": dest_path,
    }


def _format_stats_line(stats: dict, elapsed: float) -> str:
    rate = stats["scanned"] / (elapsed / 60.0) if elapsed > 0 else 0.0
    return (
        f"[Producer] scanned={stats['scanned']} "
        f"new={stats['new']} "
        f"skipped={stats['skipped']} "
        f"re-enqueued={stats['re_enqueued']} "
        f"errors={stats['errors']} "
        f"rate={rate:.1f}/min"
    )


async def produce(source_root: str, dest_root: str, log_file: str | None = None) -> dict:
    await ensure_schema()
    new_records: list[dict] = []
    stats = {"scanned": 0, "new": 0, "skipped": 0, "re_enqueued": 0, "errors": 0}
    start_time = time.monotonic()

    log_fh = None
    if log_file:
        log_fh = await aiofiles.open(log_file, "w", encoding="utf-8")
        await log_fh.write("source_path\tstatus\tdetails\n")

    async def log(source_path: str, status: str, details: str = "") -> None:
        if log_fh:
            await log_fh.write(f"{source_path}\t{status}\t{details}\n")

    try:
        for image_path in iter_images(source_root):
            rel = relative_path(source_root, image_path)
            dest_path = build_dest_path(dest_root, rel)
            try:
                mtime, size = await async_stat_signature(image_path)
                record = await get_image_record(str(image_path))
                needs_update = (
                    record is None
                    or record["mtime"] != mtime
                    or record["size"] != size
                    or record["dest_path"] != str(dest_path)
                )

                if needs_update:
                    new_records.append(
                        {
                            "source_path": str(image_path),
                            "dest_path": str(dest_path),
                            "mtime": mtime,
                            "size": size,
                        }
                    )
                    await enqueue(RESIZE_QUEUE, build_payload(str(image_path), str(dest_path)))
                    await enqueue(METADATA_QUEUE, build_payload(str(image_path), str(dest_path)))
                    stats["new"] += 1
                    await log(str(image_path), "new")
                else:
                    # Re-enqueue stalled tasks: record exists but worker never completed,
                    # OR the output file was deleted after the worker marked it done.
                    resize_missing = not await async_exists(dest_path)
                    xmp_missing = not await async_exists(Path(str(dest_path)).with_suffix(".xmp"))
                    re_enqueued_any = False

                    if record.get("resized_at") is None or resize_missing:
                        if resize_missing and record.get("resized_at") is not None:
                            await mark_resized(str(image_path), reset=True)
                        await enqueue(RESIZE_QUEUE, build_payload(str(image_path), str(dest_path)))
                        re_enqueued_any = True

                    if record.get("metadata_at") is None or xmp_missing:
                        if xmp_missing and record.get("metadata_at") is not None:
                            await mark_metadata(str(image_path), reset=True)
                        await enqueue(METADATA_QUEUE, build_payload(str(image_path), str(dest_path)))
                        re_enqueued_any = True

                    if re_enqueued_any:
                        stats["re_enqueued"] += 1
                        await log(str(image_path), "re_enqueued", "stalled task re-queued")
                    else:
                        stats["skipped"] += 1
                        await log(str(image_path), "already_exists")

            except Exception as exc:  # noqa: BLE001
                stats["errors"] += 1
                await log(str(image_path), "error", str(exc))

            stats["scanned"] += 1
            if stats["scanned"] % _STATS_PRINT_INTERVAL == 0:
                elapsed = time.monotonic() - start_time
                print(f"\r\033[K{_format_stats_line(stats, elapsed)}", end="", flush=True)

        if new_records:
            await upsert_images(new_records)

    finally:
        if log_fh:
            await log_fh.close()

    # Final stats on a fresh line
    elapsed = time.monotonic() - start_time
    print(f"\r\033[K{_format_stats_line(stats, elapsed)}")
    if log_file:
        print(f"Log written to: {log_file}")

    return stats


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Scan source folder and enqueue resize/metadata tasks")
    parser.add_argument(
        "--source",
        default=os.environ.get("SOURCE_DIR"),
        required=not os.environ.get("SOURCE_DIR"),
        help="Source photo album root (fallback: SOURCE_DIR env var)",
    )
    parser.add_argument(
        "--dest",
        default=os.environ.get("DEST_DIR"),
        required=not os.environ.get("DEST_DIR"),
        help="Destination root (fallback: DEST_DIR env var)",
    )
    parser.add_argument(
        "--log-file",
        default="producer_status.log",
        help="Path to the per-file status log (TSV). Default: producer_status.log",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    source = str(Path(args.source).resolve())
    dest = str(Path(args.dest).resolve())
    asyncio.run(produce(source, dest, log_file=args.log_file))


if __name__ == "__main__":
    main()
