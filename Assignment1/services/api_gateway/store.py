"""Job records of the API gateway, written through the shared aic_common.redis_state helper.

The gateway writes only two things to Redis: a new job (status queued) and,
if publishing fails, the deletion of that job again.
"""

from __future__ import annotations

import redis

from aic_common import redis_state

from api_gateway.config import Settings


class JobStoreError(Exception):
    """Raised when a job cannot be written to or deleted from Redis."""


class JobStore:
    """The gateway's job writes, on an injected Redis client."""

    def __init__(self, client: redis.Redis) -> None:
        self.client = client

    def create_job(self, job_id: str, measurement_id: str) -> None:
        try:
            redis_state.create_job(self.client, job_id, measurement_id)
        except (redis_state.RedisStateError, ValueError) as exc:
            raise JobStoreError(f"Could not create job {job_id}") from exc

    def delete_job(self, job_id: str) -> None:
        try:
            redis_state.delete_job(self.client, job_id)
        except (redis_state.RedisStateError, ValueError) as exc:
            raise JobStoreError(f"Could not delete job {job_id}") from exc


def create_redis_client(settings: Settings) -> redis.Redis:
    """Create a Redis client with bounded connection and socket timeouts."""
    return redis.Redis(
        host=settings.redis_host,
        port=settings.redis_port,
        decode_responses=True,
        socket_connect_timeout=2,
        socket_timeout=2,
    )
