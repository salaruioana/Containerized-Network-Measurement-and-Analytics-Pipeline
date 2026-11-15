
"""Shared Redis state operations for all services."""

from __future__ import annotations

import os
from typing import Any, Mapping

import redis

from aic_common.contract import (
    JOB_PREFIX,
    JOB_KEY_PREFIX,
    MEASUREMENT_PREFIX,
    MEASUREMENT_KEY_PREFIX,
    JobStatus,
)


ALLOWED_TRANSITIONS = {
    JobStatus.STORED: {
        JobStatus.QUEUED,
    },
    JobStatus.ANALYZED: {
        JobStatus.QUEUED,   # Workflow C
        JobStatus.STORED,   # Workflow B
    },
    JobStatus.COMPLETED: {
        JobStatus.QUEUED,   # Workflow A
        JobStatus.STORED,
        JobStatus.ANALYZED, # Workflows B and C
        JobStatus.FAILED_REPORT_STORAGE,  # Retry succeeded
    },
    JobStatus.FAILED_MEASUREMENT_STORAGE: {
        JobStatus.QUEUED,
    },
    JobStatus.FAILED_ANALYSIS: {
        JobStatus.QUEUED,
        JobStatus.STORED,
    },
    JobStatus.FAILED_REPORT_STORAGE: {
        JobStatus.ANALYZED,
    },
}


_TRANSITION_SCRIPT = """
local current = redis.call("HGET", KEYS[1], "status")

if not current then
    return -1
end

if current == ARGV[1] then
    return 0
end

for i = 2, #ARGV do
    if current == ARGV[i] then
        redis.call("HSET", KEYS[1], "status", ARGV[1])
        return 1
    end
end

return -2
"""


_SET_FIELDS_SCRIPT = """
if redis.call("EXISTS", KEYS[1]) == 0 then
    return -1
end

redis.call("HSET", KEYS[1], unpack(ARGV))
return 1
"""


_COMPLETE_REPORT_SCRIPT = """
local current = redis.call("HGET", KEYS[1], "status")

if not current then
    return -1
end

if current == ARGV[2] then
    redis.call("HSET", KEYS[1],
        "report_id", ARGV[1],
        "status", ARGV[2])
    return 0
end

if current == ARGV[3] or current == ARGV[4] then
    redis.call("HSET", KEYS[1],
        "report_id", ARGV[1],
        "status", ARGV[2])
    return 1
end

return -2
"""


class RedisStateError(Exception):
    """Raised when a Redis state operation fails."""


class JobNotFound(RedisStateError):
    """The job does not exist."""


class InvalidJobTransition(RedisStateError):
    """The requested job status transition is not allowed."""


def get_redis_client() -> redis.Redis:
    """Create a Redis client using environment configuration."""
    return redis.Redis(
        host=os.getenv("REDIS_HOST", "redis"),
        port=int(os.getenv("REDIS_PORT", "6379")),
        decode_responses=True,
        socket_connect_timeout=2,
        socket_timeout=2,
    )


def _job_key(job_id: str) -> str:
    """Build and validate a job Redis key."""
    if (
        not isinstance(job_id, str)
        or not job_id.startswith(JOB_PREFIX)
        or job_id == JOB_PREFIX
    ):
        raise ValueError("Invalid job_id")

    return f"{JOB_KEY_PREFIX}{job_id}"


def _measurement_key(measurement_id: str) -> str:
    """Build and validate a measurement Redis key."""
    if (
        not isinstance(measurement_id, str)
        or not measurement_id.startswith(MEASUREMENT_PREFIX)
        or measurement_id == MEASUREMENT_PREFIX
    ):
        raise ValueError("Invalid measurement_id")

    return f"{MEASUREMENT_KEY_PREFIX}{measurement_id}"


def create_job(
    client: redis.Redis,
    job_id: str,
    measurement_id: str,
) -> None:
    """Create a job with its initial measurement reference and status."""
    key = _job_key(job_id)
    _measurement_key(measurement_id)

    try:
        client.hset(
            key,
            mapping={
                "measurement_id": measurement_id,
                "status": JobStatus.QUEUED.value,
            },
        )
    except redis.RedisError as exc:
        raise RedisStateError(f"Could not create job {job_id}") from exc


def set_job_status(
    client: redis.Redis,
    job_id: str,
    new_status: JobStatus,
) -> bool:
    """Transition a job to a new status if the transition is allowed."""
    if not isinstance(new_status, JobStatus):
        raise ValueError("new_status must be a JobStatus value")

    key = _job_key(job_id)
    allowed_previous = ALLOWED_TRANSITIONS[new_status]

    try:
        result = client.eval(
            _TRANSITION_SCRIPT,
            1,
            key,
            new_status.value,
            *[status.value for status in allowed_previous],
        )
    except redis.RedisError as exc:
        raise RedisStateError(
            f"Could not update status for job {job_id}"
        ) from exc

    if result == -1:
        raise JobNotFound(f"Job {job_id} does not exist or has no status")

    if result == -2:
        raise InvalidJobTransition(
            f"Cannot transition job {job_id} to {new_status.value}"
        )

    return result == 1


def set_job_fields(
    client: redis.Redis,
    job_id: str,
    fields: Mapping[str, Any],
) -> None:
    """Update job fields without creating a missing job."""
    key = _job_key(job_id)

    if not fields:
        raise ValueError("At least one job field must be provided")

    if "status" in fields:
        raise ValueError("Use set_job_status() to update job status")

    args = []
    for field, value in fields.items():
        args.extend((field, str(value)))

    try:
        result = client.eval(_SET_FIELDS_SCRIPT, 1, key, *args)
    except redis.RedisError as exc:
        raise RedisStateError(f"Could not update job {job_id}") from exc

    if result == -1:
        raise JobNotFound(f"Job {job_id} does not exist")


def complete_job_with_report(
    client: redis.Redis,
    job_id: str,
    report_id: str,
) -> bool:
    """Atomically attach a report and mark its job completed.

    Returns True if the status changed, False if already completed.
    """
    if (
        not isinstance(report_id, str)
        or not report_id.startswith("r-")
        or report_id == "r-"
    ):
        raise ValueError("Invalid report_id")

    key = _job_key(job_id)

    try:
        result = client.eval(
            _COMPLETE_REPORT_SCRIPT,
            1,
            key,
            report_id,
            JobStatus.COMPLETED.value,
            JobStatus.ANALYZED.value,
            JobStatus.FAILED_REPORT_STORAGE.value,
        )
    except redis.RedisError as exc:
        raise RedisStateError(
            f"Could not complete job {job_id}"
        ) from exc

    if result == -1:
        raise JobNotFound(f"Job {job_id} does not exist")

    if result == -2:
        raise InvalidJobTransition(
            f"Cannot complete job {job_id} from its current status"
        )

    return result == 1


def get_job(
    client: redis.Redis,
    job_id: str,
) -> dict[str, str]:
    """Return all fields of a job. Empty dict if it does not exist."""
    try:
        return client.hgetall(_job_key(job_id))
    except redis.RedisError as exc:
        raise RedisStateError(f"Could not retrieve job {job_id}") from exc


def delete_job(client: redis.Redis, job_id: str) -> None:
    """Delete a job."""
    try:
        client.delete(_job_key(job_id))
    except redis.RedisError as exc:
        raise RedisStateError(f"Could not delete job {job_id}") from exc


def set_measurement_meta(
    client: redis.Redis,
    measurement_id: str,
    metadata: Mapping[str, Any],
) -> None:
    """Create or update measurement metadata fields."""
    key = _measurement_key(measurement_id)

    if not metadata:
        raise ValueError("Measurement metadata cannot be empty")

    try:
        client.hset(key, mapping=dict(metadata))
    except redis.RedisError as exc:
        raise RedisStateError(
            f"Could not update metadata for {measurement_id}"
        ) from exc


def get_measurement_meta(
    client: redis.Redis,
    measurement_id: str,
) -> dict[str, str]:
    """Return measurement metadata. Empty dict if absent."""
    try:
        return client.hgetall(_measurement_key(measurement_id))
    except redis.RedisError as exc:
        raise RedisStateError(
            f"Could not retrieve metadata for {measurement_id}"
        ) from exc


def measurement_exists(
    client: redis.Redis,
    measurement_id: str,
) -> bool:
    """Check whether measurement metadata exists."""
    try:
        return bool(client.exists(_measurement_key(measurement_id)))
    except redis.RedisError as exc:
        raise RedisStateError(
            f"Could not check measurement {measurement_id}"
        ) from exc
