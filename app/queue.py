import asyncio
import json
from typing import Any, Dict

import redis.asyncio as redis

from app.config import get_redis_url


RESIZE_QUEUE = "queue:resize"
METADATA_QUEUE = "queue:metadata"

# Maximum number of items allowed in any single queue at once.
# The producer will block (poll) until space is available.
QUEUE_MAX_SIZE = 100
_QUEUE_POLL_INTERVAL = 0.3  # seconds between polls when the queue is full


def get_client() -> redis.Redis:
    return redis.Redis.from_url(get_redis_url(), decode_responses=True)


async def enqueue(queue: str, payload: Dict[str, Any]) -> None:
    """Push *payload* onto *queue*, blocking until the queue has room."""
    client = get_client()
    while True:
        length = await client.llen(queue)
        if length < QUEUE_MAX_SIZE:
            break
        await asyncio.sleep(_QUEUE_POLL_INTERVAL)
    await client.rpush(queue, json.dumps(payload))


async def queue_length(queue: str) -> int:
    client = get_client()
    return await client.llen(queue)


async def dequeue_blocking(queue: str, timeout: int = 5) -> Dict[str, Any] | None:
    client = get_client()
    result = await client.blpop(queue, timeout=timeout)
    if not result:
        return None
    _, raw = result
    return json.loads(raw)
