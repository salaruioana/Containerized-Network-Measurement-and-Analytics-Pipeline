"""Job creation and the first event, shared by the three POST workflows.

The order is fixed by the contract: write the job as `queued`, then emit. A
consumer can therefore never receive an event for a job that does not exist,
and a client can read its job as soon as it has the 202. If the broker does not
accept the event, the job is deleted again, so no job stays `queued` forever.

The API writes only `job:{job_id}`. It never writes measurement metadata, raw
objects or reports.
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Callable
from typing import Any

from pydantic import BaseModel

from aic_common import state
from aic_common.contract import JOB_PREFIX, MEASUREMENT_PREFIX, EventSources, JobStatus

from measurement_api.models import SubmitResponse

logger = logging.getLogger("measurement-api")


def new_id(prefix: str) -> str:
    """`m-…` or `job-…` with 32 hex characters: unique without a shared counter."""
    return f"{prefix}{uuid.uuid4().hex}"


def new_measurement_id() -> str:
    return new_id(MEASUREMENT_PREFIX)


def has_prefix(identifier: str, prefix: str) -> bool:
    """An id without its prefix, or with nothing after it, cannot exist."""
    return identifier.startswith(prefix) and identifier != prefix


def create_job_and_emit(
    redis_client: Any,
    emit: Callable[..., str],
    *,
    measurement_id: str,
    event_type: str,
    build_data: Callable[[str], BaseModel],
) -> SubmitResponse:
    """Write a queued job, emit its first event, and return the 202 body.

    :param build_data: builds the event data for the new job_id. It runs before
        anything is written, so an error there leaves no job behind.
    :raises state.RedisStateError: the job could not be written (nothing emitted).
    :raises events.EmitError: the broker did not accept the event (job deleted).
    """
    job_id = new_id(JOB_PREFIX)
    data = build_data(job_id)

    state.create_job(redis_client, job_id, measurement_id)

    try:
        event_id = emit(event_type, EventSources.MEASUREMENT_API, data)
    except Exception:
        rollback_job(redis_client, job_id)
        raise

    logger.info(
        "Accepted job_id=%s measurement_id=%s event_type=%s event_id=%s",
        job_id,
        measurement_id,
        event_type,
        event_id,
    )
    return SubmitResponse(
        job_id=job_id,
        measurement_id=measurement_id,
        status=JobStatus.QUEUED.value,
    )


def rollback_job(redis_client: Any, job_id: str) -> None:
    """Delete the job this request created. A Redis error here is logged, not
    raised: the client must still see the original failure."""
    try:
        state.delete_job(redis_client, job_id)
    except state.RedisStateError:
        logger.exception("Could not roll back job_id=%s; it stays queued", job_id)
        return
    logger.warning("Rolled back job_id=%s after a failed emit", job_id)
