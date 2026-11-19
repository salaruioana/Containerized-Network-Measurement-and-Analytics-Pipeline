"""Storage Function. See §2.3.2.

A private Knative Service. One trigger delivers `measurement.created` events to
it, as an HTTP POST in binary CloudEvent mode: the attributes are `ce-*` headers
and the data is the body.

What it must do: store the normalized raw measurement in the `measurements`
bucket under a deterministic key, save the measurement metadata in Redis, and
then either mark the job `COMPLETED` (`analyze_after: false`) or mark it `STORED`
and emit `measurement.analysis.requested` (`analyze_after: true`).

It is the only writer of measurement metadata.

Return 2xx only after the write succeeded and any outgoing event was accepted by
the broker. Any other status makes the broker redeliver, so return an error only
when a retry can help. A redelivered event must not create a second object.

On failure: `FAILED_MEASUREMENT_STORAGE`, and optionally a `measurement.failed`
event.
"""

from __future__ import annotations

from datetime import datetime, timezone
from functools import lru_cache
from typing import Any

from fastapi import FastAPI, Request, Response
from starlette.concurrency import run_in_threadpool

from aic_common import events, storage
from aic_common.contract import Buckets, EventSources, EventTypes, JobStatus
from aic_common.state import (
    InvalidJobTransition,
    JobNotFound,
    RedisStateError,
    get_job,
    get_redis_client,
    measurement_exists,
    set_job_status,
    set_measurement_meta,
)

SERVICE_NAME = "storage-function"
STAGE = "storage"

logger = events.configure_logging(SERVICE_NAME)

app = FastAPI(title="Storage Function")


@lru_cache(maxsize=1)
def get_redis() -> Any:
    """Create and reuse the Redis client."""
    return get_redis_client()


@lru_cache(maxsize=1)
def get_s3() -> Any:
    """Create and reuse the S3 client."""
    return storage.get_s3_client()


def build_raw_measurement(data: events.MeasurementCreated) -> storage.RawMeasurement:
    """Build the normalized raw measurement document from ``measurement.created``."""
    payload = data.payload
    return storage.RawMeasurement(
        measurement_id=data.measurement_id,
        source_host=payload.source_host,
        target_host=payload.target_host,
        metric=payload.metric,
        values=payload.values,
        timestamp=data.timestamp,
        unit=payload.unit,
        packets_sent=payload.packets_sent,
        packets_received=payload.packets_received,
    )


def _persist_raw_and_metadata(
    data: events.MeasurementCreated,
    redis_client: Any,
    s3_client: Any,
) -> str:
    """Write the immutable raw measurement and Redis metadata; return ``object_key``."""
    payload = data.payload
    object_key = storage.measurement_key(
        payload.source_host,
        payload.target_host,
        data.measurement_id,
    )
    object_path = storage.object_path_for(Buckets.MEASUREMENTS, object_key)
    raw = build_raw_measurement(data)

    if not storage.exists(Buckets.MEASUREMENTS, object_key, client=s3_client):
        storage.put_json(
            bucket=Buckets.MEASUREMENTS,
            key=object_key,
            data=raw,
            client=s3_client,
        )
        logger.info(
            "Stored raw measurement %s at %s for job_id=%s",
            data.measurement_id,
            object_path,
            data.job_id,
        )
    else:
        logger.info(
            "Raw measurement %s already exists at %s for job_id=%s",
            data.measurement_id,
            object_path,
            data.job_id,
        )

    if not measurement_exists(redis_client, data.measurement_id):
        set_measurement_meta(
            redis_client,
            data.measurement_id,
            {
                "source_host": payload.source_host,
                "target_host": payload.target_host,
                "metric": payload.metric,
                "timestamp": data.timestamp,
                "object_key": object_key,
                "object_path": object_path,
                "status": JobStatus.STORED.value,
            },
        )

    return object_key


def process_event(
    event: Any,
    data: events.MeasurementCreated,
    redis_client: Any,
    s3_client: Any,
) -> str | None:
    """Store measurement + metadata, advance job status, and emit follow-up event if needed."""
    job = get_job(redis_client, data.job_id)
    if not job:
        raise JobNotFound(f"Job {data.job_id} does not exist")

    current_status = job.get("status")
    allowed_current = (
        {JobStatus.QUEUED.value, JobStatus.COMPLETED.value}
        if not data.analyze_after
        else {JobStatus.QUEUED.value, JobStatus.STORED.value}
    )
    if current_status not in allowed_current:
        raise InvalidJobTransition(
            f"Job {data.job_id} is already in status {current_status!r}"
        )

    object_key = _persist_raw_and_metadata(data, redis_client, s3_client)

    if not data.analyze_after:
        set_job_status(redis_client, data.job_id, JobStatus.COMPLETED)
        logger.info(
            "Job %s completed (store-only) for measurement %s",
            data.job_id,
            data.measurement_id,
        )
        return None

    # Set STORED before emitting so a broker failure stays in STORED and
    # redelivery re-emits without overwriting the raw object or regressing state.
    set_job_status(redis_client, data.job_id, JobStatus.STORED)

    analysis_request = events.AnalysisRequested(
        job_id=data.job_id,
        measurement_id=data.measurement_id,
        timestamp=data.timestamp,
        object_key=object_key,
        analysis=data.analysis,
        threshold_ms=data.threshold_ms,
    )
    emitted_id = events.emit(
        EventTypes.ANALYSIS_REQUESTED,
        EventSources.STORAGE_FUNCTION,
        analysis_request,
        incoming_id=event["id"],
    )
    logger.info(
        "Job %s stored and emitted %s (%s) for measurement %s",
        data.job_id,
        EventTypes.ANALYSIS_REQUESTED,
        emitted_id,
        data.measurement_id,
    )
    return emitted_id


def mark_failed(
    redis_client: Any,
    data: events.MeasurementCreated,
    reason: str,
) -> None:
    """Record failed_measurement_storage, log job_id, and optionally emit measurement.failed."""
    logger.error(
        "Storage failure job_id=%s measurement_id=%s stage=%s error=%s",
        data.job_id,
        data.measurement_id,
        STAGE,
        reason,
    )
    try:
        set_job_status(redis_client, data.job_id, JobStatus.FAILED_MEASUREMENT_STORAGE)
    except (InvalidJobTransition, JobNotFound):
        logger.warning(
            "Job %s cannot be set to %s, left unchanged",
            data.job_id,
            JobStatus.FAILED_MEASUREMENT_STORAGE.value,
        )
    except RedisStateError:
        logger.exception(
            "Could not record %s for job %s",
            JobStatus.FAILED_MEASUREMENT_STORAGE.value,
            data.job_id,
        )

    events.emit_failure(
        EventSources.STORAGE_FUNCTION,
        STAGE,
        data.job_id,
        data.measurement_id,
        reason,
        datetime.now(timezone.utc).isoformat(),
    )


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "UP", "service": SERVICE_NAME}


@app.post("/")
async def handle(request: Request) -> Response:
    """Receive and process one ``measurement.created`` CloudEvent."""
    headers, body = request.headers, await request.body()

    try:
        event, data = events.parse(
            headers=headers,
            body=body,
            expected_type=EventTypes.MEASUREMENT_CREATED,
            model=events.MeasurementCreated,
        )
    except events.MalformedEvent as exc:
        logger.error(
            "Permanent failure job_id=%s ce_id=%s ce_type=%s ce_source=%s stage=%s error=malformed event: %s",
            events.get_job_id(headers, body),
            headers.get("ce-id"),
            headers.get("ce-type"),
            headers.get("ce-source"),
            STAGE,
            exc,
        )
        return Response(status_code=204)

    redis_client, s3_client = get_redis(), get_s3()

    try:
        await run_in_threadpool(process_event, event, data, redis_client, s3_client)

    except InvalidJobTransition as exc:
        logger.info(
            "Skipping event id=%s job_id=%s: %s",
            event["id"],
            data.job_id,
            exc,
        )
        return Response(status_code=204)

    except JobNotFound as exc:
        logger.error(
            "Permanent failure job_id=%s stage=%s error=%s",
            data.job_id,
            STAGE,
            exc,
        )
        return Response(status_code=204)

    except ValueError as exc:
        await run_in_threadpool(mark_failed, redis_client, data, str(exc))
        return Response(status_code=204)

    except storage.StorageError as exc:
        await run_in_threadpool(mark_failed, redis_client, data, str(exc))
        return Response(status_code=503)

    except (RedisStateError, events.EmitError) as exc:
        logger.warning(
            "Transient failure job_id=%s error=%s -> 503 for retry",
            data.job_id,
            exc,
        )
        return Response(status_code=503)

    return Response(status_code=204)
