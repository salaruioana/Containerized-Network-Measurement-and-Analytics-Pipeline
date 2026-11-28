"""Report Function. See §2.3.4.

A private Knative Service. One trigger delivers `analysis.completed` events.

What it must do: derive the report id from the measurement id, write one JSON
report with the result embedded to the `reports` bucket, record `job_id`,
`measurement_id`, `measurement_timestamp` and `generated_at`, then write
`report_id` to the Redis job and mark the job `COMPLETED`.

The derived id is what makes redelivery and re-analysis idempotent: both rewrite
the same object instead of adding a second one. It stores reports and serves
none; the measurement API answers `GET /reports/{report_id}`.

On failure: `FAILED_REPORT_STORAGE`, and optionally a `measurement.failed` event.
"""

from __future__ import annotations

from datetime import datetime, timezone
from functools import lru_cache
from typing import Any

from fastapi import FastAPI, HTTPException, Request, Response
from starlette.concurrency import run_in_threadpool

from aic_common import events, storage
from aic_common.contract import (
    Buckets,
    EventTypes,
    JOB_PREFIX,
    MEASUREMENT_PREFIX,
    REPORT_PREFIX,
    JobStatus,
)
from aic_common.state import (
    InvalidJobTransition,
    JobNotFound,
    complete_job_with_report,
    get_job,
    get_redis_client,
    set_job_status,
)

SERVICE_NAME = "report-function"

logger = events.configure_logging(SERVICE_NAME)

app = FastAPI(title="Report Function")


class ReportStorageError(Exception):
    """Raised when a report cannot be stored in Garage."""


@lru_cache(maxsize=1)
def get_redis() -> Any:
    """Create and reuse the Redis client."""
    return get_redis_client()


@lru_cache(maxsize=1)
def get_s3() -> Any:
    """Create and reuse the S3 client."""
    return storage.get_s3_client()


def report_id_for(measurement_id: str) -> str:
    if (
        not measurement_id
        or not measurement_id.startswith("m-")
        or not measurement_id[2:]
        or any(char.isspace() for char in measurement_id)
        or "/" in measurement_id
        or "\\" in measurement_id
    ):
        raise ValueError(f"Invalid measurement ID: {measurement_id}")

    return f"r-{measurement_id[2:]}"

def build_report(data: events.AnalysisCompleted) -> dict[str, Any]:
    """Build a report document from an analysis.completed event."""

    if not data.job_id.startswith(JOB_PREFIX) or data.job_id == JOB_PREFIX:
        raise ValueError("Invalid job_id")

    report_id = report_id_for(data.measurement_id)

    if data.result.measurement_id != data.measurement_id:
        raise ValueError("Inconsistent measurement_id between event and analysis result")

    return {
        "report_id": report_id,
        "job_id": data.job_id,
        "measurement_id": data.measurement_id,
        "measurement_timestamp": data.timestamp,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "result": data.result.model_dump(
            mode="json",
            exclude_none=True,
        ),
    }


def process_event(event: Any, data: events.AnalysisCompleted, redis_client: Any, s3_client: Any) -> str:
    """Store one report and atomically complete its job."""

    report = build_report(data)
    job_id = data.job_id
    report_id = report["report_id"]

    # Do not create a report for an event referring to an unknown job.
    job = get_job(redis_client, job_id)

    if not job:
        raise JobNotFound(f"Job {job_id} does not exist")

    if job.get("measurement_id") != data.measurement_id:
        raise ValueError(f"Measurement ID mismatch for job {job_id}")
    # The deterministic key makes redelivery and re-analysis idempotent:
    # the same measurement always overwrites the same report object.
    try:
        storage.put_json(bucket=Buckets.REPORTS, key=storage.report_key(report_id), data=report, client=s3_client)
        logger.info("Stored report %s for job %s", report_id, job_id)

    except Exception as exc:
        logger.exception("Could not store report %s for job %s", report_id, job_id)

        # Record the failure if the current job state allows it.
        # The original error must still reach the caller so Knative
        # can retry delivery.
        try:
            set_job_status(redis_client, job_id, JobStatus.FAILED_REPORT_STORAGE)
        except Exception:
            logger.exception("Could not record FAILED_REPORT_STORAGE for job %s", job_id)

        raise ReportStorageError(f"Could not store report {report_id}") from exc

    # Update report_id and COMPLETED atomically.
    # If Redis fails after the S3 write, the event can be retried:
    # the report will be overwritten and this update attempted again.
    complete_job_with_report(redis_client, job_id, report_id)

    logger.info("Job %s completed with report %s (event id=%s)", job_id, report_id, event["id"])

    return report_id


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "UP", "service": SERVICE_NAME}


@app.post("/")
async def handle(request: Request) -> Response:
    """Receive and process one analysis.completed CloudEvent."""

    # Parse the incoming HTTP request as a binary-mode CloudEvent.
    try:
        event, data = events.parse(
            headers=request.headers,
            body=await request.body(),
            expected_type=EventTypes.ANALYSIS_COMPLETED,
            model=events.AnalysisCompleted,
        )

    except events.MalformedEvent as exc:
        # Invalid events cannot be fixed by redelivery.
        # Return 2xx so the Broker does not retry them.
        logger.warning("Discarding malformed event: %s", exc)
        return Response(status_code=204)

    try:
        report_id = await run_in_threadpool(process_event, event, data, get_redis(), get_s3())

    except (ValueError, JobNotFound, InvalidJobTransition) as exc:
        # Invalid identifiers, unknown jobs and invalid state transitions
        # are not expected to become valid through redelivery.
        logger.error("Discarding analysis.completed event id=%s: %s", event["id"], exc)
        return Response(status_code=204)

    except ReportStorageError as exc:
        # A storage failure may be temporary. Return non-2xx to ask
        # the Knative Broker to redeliver the event.
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    except (ValueError, JobNotFound, InvalidJobTransition) as exc:
        # Invalid identifiers, unknown jobs and invalid state transitions
        # are not expected to become valid through redelivery.
        logger.error("Discarding analysis.completed event id=%s: %s", event["id"], exc)
        return Response(status_code=204)
    except Exception as exc:
        logger.exception(
            "Unexpected error processing event id=%s",
            event["id"],
        )
        raise HTTPException(
            status_code=500,
            detail="Report processing failed",
        ) from exc
    logger.info("Successfully processed event id=%s, report_id=%s", event["id"], report_id)

    return Response(status_code=204)
