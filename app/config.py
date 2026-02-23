import os
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


def getenv_int(name: str, default: int) -> int:
    value = os.getenv(name)
    if value is None:
        return default
    try:
        return int(value)
    except ValueError:
        return default


def get_db_config() -> dict:
    return {
        "host": os.getenv("DB_HOST", "postgres"),
        "port": int(os.getenv("DB_PORT", "5432")),
        "user": os.getenv("DB_USER", "thumbnailer"),
        "password": os.getenv("DB_PASSWORD", "thumbnailer"),
        "dbname": os.getenv("DB_NAME", os.getenv("POSTGRES_DB", "thumbnailer")),
    }


def get_db_url() -> str:
    cfg = get_db_config()
    return (
        f"postgresql+asyncpg://{cfg['user']}:{cfg['password']}@{cfg['host']}:{cfg['port']}/{cfg['dbname']}"
    )


def get_redis_url() -> str:
    return os.getenv("REDIS_URL", "redis://redis:6379/0")


def get_resize_max() -> int:
    return getenv_int("RESIZE_MAX", 1024)


def get_reitti_db_url() -> str:
    """Connection URL for the external Reitti location-tracking database."""
    host = os.getenv("REITTI_DB_HOST", "")
    port = os.getenv("REITTI_DB_PORT", "5432")
    user = os.getenv("REITTI_DB_USER", "")
    password = os.getenv("REITTI_DB_PASSWORD", "")
    dbname = os.getenv("REITTI_DB_NAME", "reitti")
    if not host:
        return ""  # feature disabled when host is not set
    return f"postgresql+asyncpg://{user}:{password}@{host}:{port}/{dbname}"


def get_reitti_user_id() -> int:
    """Reitti user_id used when querying raw_location_points."""
    return getenv_int("REITTI_USER_ID", 1)


def get_photo_timezone() -> ZoneInfo:
    """Timezone used to interpret naive EXIF timestamps (no OffsetTimeOriginal tag).

    Set PHOTO_TIMEZONE to an IANA timezone name, e.g. 'America/Sao_Paulo'.
    Defaults to UTC when unset or invalid.
    """
    name = os.getenv("PHOTO_TIMEZONE", "").strip()
    if name:
        try:
            return ZoneInfo(name)
        except ZoneInfoNotFoundError:
            pass
    return ZoneInfo("UTC")
