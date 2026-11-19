"""Analytics Function. See §2.3.3.

A private Knative Service. One trigger delivers
`measurement.analysis.requested` events, which the storage function emits for
Workflow B and the measurement API for Workflow C.

What it must do: read the raw measurement from the `measurements` bucket at
`object_key`, run the functions in `qos.py`, mark the job `ANALYZED` and emit
`analysis.completed` carrying the whole result.

It persists nothing. The result becomes durable inside its report and nowhere
else, so a lost `analysis.completed` event means a lost analysis.

On failure: `FAILED_ANALYSIS`, and optionally a `measurement.failed` event.
"""

from __future__ import annotations

from datetime import datetime, timezone
from functools import lru_cache
from typing import Any

from fastapi import FastAPI, Request, Response
from starlette.concurrency import run_in_threadpool

from aic_common import events, storage
from aic_common.contract import AnalyticsResult, Buckets, EventSources, EventTypes, JobStatus
from aic_common.state import (
    InvalidJobTransition,
    JobNotFound,
    RedisStateError,
    get_redis_client,
    set_job_status,
)
from analytics_function import qos

SERVICE_NAME = "analytics-function"
STAGE = "analytics"

logger = events.configure_logging(SERVICE_NAME)

app = FastAPI(title="Analytics Function")


@lru_cache(maxsize=1)
def get_redis() -> Any:
    """Create and reuse the Redis client."""
    return get_redis_client()


@lru_cache(maxsize=1)
def get_s3() -> Any:
    """Create and reuse the S3 client."""
    return storage.get_s3_client()


#Delivery rules: status update before emit, 204 on success and on permanen failures, 
#503 on transient failures so the broker retries.

# Step 1: read the raw measurement and analyse it

def load_measurement(object_key: str, s3_client: Any) -> storage.RawMeasurement:
    """Read the raw measurement from Garage and validate it."""
    raw = storage.get_json(Buckets.MEASUREMENTS, object_key, client=s3_client)
    return storage.RawMeasurement.model_validate(raw)


def run_analysis(data: events.AnalysisRequested, raw: storage.RawMeasurement) -> AnalyticsResult:
    """Run qos.analyze with the stored samples and the requested settings."""
    if raw.measurement_id != data.measurement_id:
        raise ValueError(
            f"object {data.object_key} holds {raw.measurement_id}, not {data.measurement_id}"
        )
    return qos.analyze(
        measurement_id=data.measurement_id,
        analysis=data.analysis,
        metric=raw.metric,
        values=raw.values,
        unit=raw.unit,
        packets_sent=raw.packets_sent,
        packets_received=raw.packets_received,
        threshold_ms=data.threshold_ms,
    )


# Step 2: status first, then emit

def process_event(event: Any, data: events.AnalysisRequested, redis_client: Any, s3_client: Any) -> str:
    """Analyse one request and return the id of the emitted analysis.completed event."""
    raw = load_measurement(data.object_key, s3_client)
    result = run_analysis(data, raw)

    set_job_status(redis_client, data.job_id, JobStatus.ANALYZED)

    completed = events.AnalysisCompleted(
        job_id=data.job_id,
        measurement_id=data.measurement_id,
        timestamp=data.timestamp,
        result=result,
    )
    emitted_id = events.emit(
        EventTypes.ANALYSIS_COMPLETED,
        EventSources.ANALYTICS_FUNCTION,
        completed,
        incoming_id=event["id"],
    )
    logger.info("Job %s analyzed (%s, %s)", data.job_id, result.metric, result.quality)
    return emitted_id


def mark_failed(redis_client: Any, data: events.AnalysisRequested, reason: str) -> None:
    """Record a permanent failure: failed_analysis plus an optional measurement.failed."""
    logger.error("Permanent failure job_id=%s stage=%s error=%s", data.job_id, STAGE, reason)
    try:
        set_job_status(redis_client, data.job_id, JobStatus.FAILED_ANALYSIS)
    except (InvalidJobTransition, JobNotFound):
        logger.warning("Job %s cannot be set to failed_analysis, left as it is", data.job_id)
    except RedisStateError:
        logger.exception("Could not record failed_analysis for job %s", data.job_id)

    events.emit_failure(
        EventSources.ANALYTICS_FUNCTION,
        STAGE,
        data.job_id,
        data.measurement_id,
        reason,
        datetime.now(timezone.utc).isoformat(),
    )


# Step 3: HTTP status = acknowledgement

@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "UP", "service": SERVICE_NAME}


@app.post("/")
async def handle(request: Request) -> Response:
    """Receive one measurement.analysis.requested CloudEvent."""
    headers, body = request.headers, await request.body()

    try:
        # Logs the receive line: id, type, source, job_id.
        event, data = events.parse(
            headers=headers,
            body=body,
            expected_type=EventTypes.ANALYSIS_REQUESTED,
            model=events.AnalysisRequested,
        )
    except events.MalformedEvent as exc:
        # Redelivery cannot fix a broken event
        logger.error(
            "Permanent failure job_id=%s stage=%s error=malformed event: %s",
            events.get_job_id(headers, body), STAGE, exc,
        )
        return Response(status_code=204)

    redis_client, s3_client = get_redis(), get_s3()

    try:
        await run_in_threadpool(process_event, event, data, redis_client, s3_client)

    except InvalidJobTransition as exc:
        # The job is already past analysis.
        logger.info("Skipping event id=%s job_id=%s: %s", event["id"], data.job_id, exc)
        return Response(status_code=204)

    except JobNotFound as exc:
        # No job to update, a retry gives the same answer.
        logger.error("Permanent failure job_id=%s stage=%s error=%s", data.job_id, STAGE, exc)
        return Response(status_code=204)

    except (storage.StorageObjectNotFound, ValueError) as exc:
        # Raw object missing, invalid raw data, unknown metric, no samples,
        # a threshold the result cannot hold. A retry fails the same way.
        await run_in_threadpool(mark_failed, redis_client, data, str(exc))
        return Response(status_code=204)

    except (storage.StorageError, RedisStateError, events.EmitError) as exc:
        # Garage, Redis or the broker unreachable. Leave the status alone so a
        # successful retry can still set 'analyzed'.
        logger.warning("Transient failure job_id=%s error=%s -> 503 for retry", data.job_id, exc)
        return Response(status_code=503)

    return Response(status_code=204)
