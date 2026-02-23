from __future__ import annotations

import argparse
import asyncio
import time
from pathlib import Path

import aiofiles

from app.config import get_resize_max
from app.db import ensure_schema, get_image_record, mark_resized, upsert_as_resized
from app.queue import RESIZE_QUEUE, dequeue_blocking
from app.utils import async_exists, async_stat_signature, ensure_parent

# Shared stats across all worker coroutines (asyncio is single-threaded).
_stats = {"processed": 0, "success": 0, "already_done": 0, "errors": 0}
_start_time: float = 0.0

# How often to refresh the stats line (seconds).
_STATS_INTERVAL = 5.0


def _format_stats_line() -> str:
    elapsed = time.monotonic() - _start_time
    rate = _stats["processed"] / (elapsed / 60.0) if elapsed > 0 else 0.0
    return (
        f"[Resize] processed={_stats['processed']} "
        f"success={_stats['success']} "
        f"already_done={_stats['already_done']} "
        f"errors={_stats['errors']} "
        f"rate={rate:.1f}/min"
    )


async def stats_printer_loop() -> None:
    """Periodically overwrite a single stats line on stdout."""
    while True:
        await asyncio.sleep(_STATS_INTERVAL)
        print(f"\r\033[K{_format_stats_line()}", end="", flush=True)


async def resize_image(source_path: str, dest_path: str, max_size: int) -> None:
    dest = Path(dest_path)
    ensure_parent(dest)
    command = [
        "convert",
        source_path,
        "-auto-orient",
        "-resize",
        f"{max_size}x{max_size}>",
        "-sampling-factor", "4:2:0",
        "-quality", "85%",
        str(dest),
    ]
    process = await asyncio.create_subprocess_exec(*command)
    await process.wait()
    if process.returncode != 0:
        raise RuntimeError(f"convert exited with {process.returncode}")


async def worker_loop(source_root: str, dest_root: str, max_size: int, log_file: str | None = None) -> None:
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
            payload = await dequeue_blocking(RESIZE_QUEUE, timeout=5)
            if not payload:
                await asyncio.sleep(1)
                continue
            source_path = payload["source_path"]
            dest_path = payload["dest_path"]
            try:
                dest_exists = await async_exists(Path(dest_path))
                if dest_exists:
                    record = await get_image_record(source_path)
                    if not record or record.get("resized_at") is None:
                        mtime, size = await async_stat_signature(Path(source_path))
                        await upsert_as_resized(source_path, dest_path, mtime, size)
                    _stats["already_done"] += 1
                    _stats["processed"] += 1
                    await log(source_path, "already_done", dest_path)
                    continue

                await resize_image(source_path, dest_path, max_size)
                await mark_resized(source_path)
                _stats["success"] += 1
                _stats["processed"] += 1
                await log(source_path, "success", dest_path)
            except Exception as exc:  # noqa: BLE001
                _stats["errors"] += 1
                _stats["processed"] += 1
                await log(source_path, "error", str(exc))
                await asyncio.sleep(1)
    finally:
        if log_fh:
            await log_fh.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Resize worker")
    parser.add_argument("--source", required=True)
    parser.add_argument("--dest", required=True)
    parser.add_argument("--workers", type=int, default=1, help="Number of worker coroutines")
    parser.add_argument(
        "--log-file",
        default="resize_status.log",
        help="Path to the per-file status log (TSV). Default: resize_status.log",
    )
    return parser.parse_args()


def main() -> None:
    global _start_time
    args = parse_args()
    max_size = get_resize_max()
    _start_time = time.monotonic()

    # Write header to log file (truncate on start).
    if args.log_file:
        with open(args.log_file, "w", encoding="utf-8") as fh:
            fh.write("source_path\tstatus\tdetails\n")

    async def runner() -> None:
        tasks = [
            asyncio.create_task(worker_loop(args.source, args.dest, max_size, args.log_file))
            for _ in range(args.workers)
        ]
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
