from __future__ import annotations

from datetime import datetime, timezone
from typing import Iterable, Optional

from sqlalchemy import BigInteger, Column, MetaData, String, Table, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine
from sqlalchemy.orm import sessionmaker

from app.config import get_db_url


metadata = MetaData()

images = Table(
    "images",
    metadata,
    Column("source_path", String, primary_key=True),
    Column("dest_path", String, nullable=False),
    Column("mtime", BigInteger, nullable=False),
    Column("size", BigInteger, nullable=False),
    Column("resized_at", String, nullable=True),
    Column("metadata_at", String, nullable=True),
    Column("updated_at", String, nullable=False),
)


_engine: Optional[AsyncEngine] = None
_session_factory: Optional[sessionmaker] = None


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def get_engine() -> AsyncEngine:
    global _engine
    if _engine is None:
        _engine = create_async_engine(get_db_url(), future=True)
    return _engine


def get_session_factory() -> sessionmaker:
    global _session_factory
    if _session_factory is None:
        _session_factory = sessionmaker(get_engine(), class_=AsyncSession, expire_on_commit=False)
    return _session_factory


async def ensure_schema() -> None:
    engine = get_engine()
    async with engine.begin() as conn:
        await conn.run_sync(metadata.create_all)


async def get_image_record(source_path: str) -> Optional[dict]:
    async_session = get_session_factory()
    async with async_session() as session:
        result = await session.execute(select(images).where(images.c.source_path == source_path))
        row = result.mappings().first()
        return dict(row) if row else None


async def upsert_images(records: Iterable[dict]) -> None:
    values = []
    now = utc_now_iso()
    for r in records:
        values.append(
            {
                "source_path": r["source_path"],
                "dest_path": r["dest_path"],
                "mtime": r["mtime"],
                "size": r["size"],
                "resized_at": None,
                "metadata_at": None,
                "updated_at": now,
            }
        )
    if not values:
        return

    stmt = insert(images).values(values)
    stmt = stmt.on_conflict_do_update(
        index_elements=[images.c.source_path],
        set_={
            "dest_path": stmt.excluded.dest_path,
            "mtime": stmt.excluded.mtime,
            "size": stmt.excluded.size,
            "resized_at": None,
            "metadata_at": None,
            "updated_at": stmt.excluded.updated_at,
        },
    )

    async_session = get_session_factory()
    async with async_session() as session:
        await session.execute(stmt)
        await session.commit()


async def upsert_as_resized(source_path: str, dest_path: str, mtime: int, size: int) -> None:
    """Upsert a record and mark it as already resized (for images that exist on disk but not in DB)."""
    now = utc_now_iso()
    stmt = insert(images).values(
        source_path=source_path,
        dest_path=dest_path,
        mtime=mtime,
        size=size,
        resized_at=now,
        metadata_at=None,
        updated_at=now,
    )
    stmt = stmt.on_conflict_do_update(
        index_elements=[images.c.source_path],
        set_={
            "dest_path": stmt.excluded.dest_path,
            "mtime": stmt.excluded.mtime,
            "size": stmt.excluded.size,
            "resized_at": now,
            "updated_at": now,
        },
    )
    async_session = get_session_factory()
    async with async_session() as session:
        await session.execute(stmt)
        await session.commit()


async def mark_resized(source_path: str, reset: bool = False) -> None:
    now = utc_now_iso()
    stmt = (
        update(images)
        .where(images.c.source_path == source_path)
        .values(resized_at=None if reset else now, updated_at=now)
    )
    async_session = get_session_factory()
    async with async_session() as session:
        await session.execute(stmt)
        await session.commit()


async def mark_metadata(source_path: str, reset: bool = False) -> None:
    now = utc_now_iso()
    stmt = (
        update(images)
        .where(images.c.source_path == source_path)
        .values(metadata_at=None if reset else now, updated_at=now)
    )
    async_session = get_session_factory()
    async with async_session() as session:
        await session.execute(stmt)
        await session.commit()
