from __future__ import annotations

from pathlib import Path
from typing import Iterable, Iterator

import aiofiles.os

IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png", ".tif", ".tiff"}


def iter_images(source_root: str) -> Iterator[Path]:
    root = Path(source_root)
    for path in root.rglob("*"):
        if path.is_file() and path.suffix.lower() in IMAGE_EXTENSIONS:
            yield path


def relative_path(source_root: str, file_path: Path) -> Path:
    return file_path.relative_to(Path(source_root))


def ensure_parent(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)


def build_dest_path(dest_root: str, relative: Path) -> Path:
    return Path(dest_root) / relative


def stat_signature(path: Path) -> tuple[int, int]:
    stat = path.stat()
    return int(stat.st_mtime), int(stat.st_size)


async def async_stat_signature(path: Path) -> tuple[int, int]:
    stat = await aiofiles.os.stat(path)
    return int(stat.st_mtime), int(stat.st_size)


async def async_exists(path: Path) -> bool:
    return await aiofiles.os.path.exists(path)


def chunked(iterable: Iterable, size: int) -> Iterator[list]:
    batch = []
    for item in iterable:
        batch.append(item)
        if len(batch) >= size:
            yield batch
            batch = []
    if batch:
        yield batch
