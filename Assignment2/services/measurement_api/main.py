"""Measurement API Service. See §2.3.1.

The only service that speaks HTTP to a client, and the only one behind a public
Knative Service. It validates a request, mints the ids, writes the Redis job
record and emits a CloudEvent to the broker. It never stores a measurement,
computes an analysis or writes a report, and it never waits for one: every POST
answers 202 as soon as the broker accepted the event.

Endpoints of the contract:

    POST /measurements
    POST /measurements/analyze
    POST /measurements/{measurement_id}/analyze
    GET  /jobs/{job_id}
    GET  /measurements/{measurement_id}
    GET  /reports/{report_id}

Requests arrive through Kourier, which routes by the Host header, so a request
to the node IP without that header answers 404 even when the service is healthy.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any

from fastapi import Depends, FastAPI, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from starlette.exceptions import HTTPException as StarletteHTTPException

from aic_common import events, state, storage
from aic_common.contract import (
    JOB_PREFIX,
    MEASUREMENT_PREFIX,
    REPORT_PREFIX,
    Buckets,
    EventTypes,
)
from aic_common.events import AnalysisRequested, EmitError, MeasurementCreated
from aic_common.state import RedisStateError, get_redis_client

from measurement_api.models import (
    AnalyzeStoredIn,
    MeasurementIn,
    SubmitAnalyzeIn,
    SubmitResponse,
)
from measurement_api.report_csv import render_csv
from measurement_api.service import create_job_and_emit, has_prefix, new_measurement_id

SERVICE_NAME = "measurement-api"

logger = events.configure_logging(SERVICE_NAME)

app = FastAPI(title="Measurement API")


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "UP", "service": SERVICE_NAME}


# errors


def error_response(
    status_code: int, message: str, headers: dict[str, str] | None = None
) -> JSONResponse:
    """The only place an error body is built: always exactly {"error": ...}."""
    return JSONResponse(status_code=status_code, content={"error": message}, headers=headers)


def validation_message(exc: RequestValidationError) -> str:
    """Name the first invalid field without echoing the client's input."""
    errors = exc.errors()
    if not errors:
        return "invalid request"
    first = errors[0]
    if first.get("type") == "json_invalid":
        return "invalid JSON"
    location = first.get("loc") or ()
    field = str(location[-1]) if location else "request"
    if first.get("type") == "missing":
        return f"{field}: Field required"
    return f"{field}: invalid value"


@app.exception_handler(RequestValidationError)
async def request_validation_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    return error_response(400, validation_message(exc))


@app.exception_handler(StarletteHTTPException)
async def http_exception_handler(
    request: Request, exc: StarletteHTTPException
) -> JSONResponse:
    return error_response(exc.status_code, str(exc.detail), getattr(exc, "headers", None))


@app.exception_handler(RedisStateError)
async def redis_error_handler(request: Request, exc: RedisStateError) -> JSONResponse:
    logger.exception("Job store unavailable")
    return error_response(503, "job store unavailable")


@app.exception_handler(storage.StorageError)
async def storage_error_handler(request: Request, exc: storage.StorageError) -> JSONResponse:
    logger.exception("Object store unavailable")
    return error_response(503, "object store unavailable")


@app.exception_handler(EmitError)
async def emit_error_handler(request: Request, exc: EmitError) -> JSONResponse:
    logger.exception("Event broker did not accept the event")
    return error_response(503, "event broker unavailable")


class IncompleteMeasurement(Exception):
    """meas:{id} exists but lacks a field the request needs."""


@app.exception_handler(IncompleteMeasurement)
async def incomplete_measurement_handler(
    request: Request, exc: IncompleteMeasurement
) -> JSONResponse:
    logger.error("Incomplete measurement metadata: %s", exc)
    return error_response(500, "measurement metadata incomplete")


def not_found(what: str) -> StarletteHTTPException:
    return StarletteHTTPException(status_code=404, detail=f"{what} not found")


def bad_request(message: str) -> StarletteHTTPException:
    return StarletteHTTPException(status_code=400, detail=message)


@app.exception_handler(Exception)
async def unexpected_error_handler(request: Request, exc: Exception) -> JSONResponse:
    logger.exception("Unhandled error on %s %s", request.method, request.url.path)
    return error_response(500, "internal server error")

def get_redis(request: Request) -> Any:
    if not hasattr(request.app.state, "redis"):
        request.app.state.redis = get_redis_client()
    return request.app.state.redis


def get_s3(request: Request) -> Any:
    if not hasattr(request.app.state, "s3"):
        request.app.state.s3 = storage.get_s3_client()
    return request.app.state.s3


def get_emitter() -> Callable[..., str]:
    """aic_common.events.emit; raises EmitError when the broker rejects an event."""
    return events.emit


# POST-requests


@app.post("/measurements", status_code=202, response_model=SubmitResponse)
def submit_measurement(
    body: MeasurementIn,
    redis_client: Any = Depends(get_redis),
    emit: Callable[..., str] = Depends(get_emitter),
) -> SubmitResponse:
    """Workflow A: store only. analysis and threshold_ms are not sent on."""
    measurement_id = new_measurement_id()
    return create_job_and_emit(
        redis_client,
        emit,
        measurement_id=measurement_id,
        event_type=EventTypes.MEASUREMENT_CREATED,
        build_data=lambda job_id: MeasurementCreated(
            job_id=job_id,
            measurement_id=measurement_id,
            timestamp=body.timestamp,
            payload=body.to_payload(),
            analyze_after=False,
        ),
    )

@app.post("/measurements/analyze", status_code=202, response_model=SubmitResponse)
def submit_and_analyze(
    body: SubmitAnalyzeIn,
    redis_client: Any = Depends(get_redis),
    emit: Callable[..., str] = Depends(get_emitter),
) -> SubmitResponse:
    """Workflow B: store, then the storage function requests the analysis."""
    measurement_id = new_measurement_id()
    return create_job_and_emit(
        redis_client,
        emit,
        measurement_id=measurement_id,
        event_type=EventTypes.MEASUREMENT_CREATED,
        build_data=lambda job_id: MeasurementCreated(
            job_id=job_id,
            measurement_id=measurement_id,
            timestamp=body.timestamp,
            payload=body.to_payload(),
            analyze_after=True,
            analysis=body.analysis,
            threshold_ms=body.threshold_ms,
        ),
    )

@app.post(
    "/measurements/{measurement_id}/analyze",
    status_code=202,
    response_model=SubmitResponse,
)
def analyze_stored_measurement(
    measurement_id: str,
    body: AnalyzeStoredIn,
    redis_client: Any = Depends(get_redis),
    emit: Callable[..., str] = Depends(get_emitter),
) -> SubmitResponse:
    """Workflow C: analyze a stored measurement. Unknown ids are 404 before any job exists."""
    if not has_prefix(measurement_id, MEASUREMENT_PREFIX):
        raise not_found("measurement")

    meta = state.get_measurement_meta(redis_client, measurement_id)
    if not meta:
        raise not_found("measurement")
    object_key = meta.get("object_key")
    timestamp = meta.get("timestamp")
    if not object_key or not timestamp:
        raise IncompleteMeasurement(
            f"meas:{measurement_id} has no object_key or timestamp"
        )

    return create_job_and_emit(
        redis_client,
        emit,
        measurement_id=measurement_id,
        event_type=EventTypes.ANALYSIS_REQUESTED,
        build_data=lambda job_id: AnalysisRequested(
            job_id=job_id,
            measurement_id=measurement_id,
            timestamp=timestamp,
            object_key=object_key,
            analysis=body.analysis,
            threshold_ms=body.threshold_ms,
        ),
    )


# GET-requests

JOB_FIELDS = ("measurement_id", "status", "error")
MEASUREMENT_FIELDS = (
    "source_host",
    "target_host",
    "metric",
    "timestamp",
    "object_path",
    "status",
)
REPORT_ID_PATTERN = re.compile(rf"^{re.escape(REPORT_PREFIX)}[A-Za-z0-9_-]+$")
CSV_FORMAT = "csv"


def present_fields(record: dict[str, Any], fields: tuple[str, ...]) -> dict[str, Any]:
    """The listed fields that are set and non-empty, in the listed order."""
    return {field: record[field] for field in fields if record.get(field)}


def is_report_id(report_id: str) -> bool:
    return bool(REPORT_ID_PATTERN.fullmatch(report_id))


def read_report(s3_client: Any, report_id: str) -> dict[str, Any] | None:
    """The stored report, or None if there is none.

    :raises storage.StorageError: Garage could not be read (-> 503). A missing
        object is not this error.
    """
    if not is_report_id(report_id):
        return None
    try:
        report = storage.get_json(Buckets.REPORTS, storage.report_key(report_id), client=s3_client)
    except storage.StorageObjectNotFound:
        return None
    if not isinstance(report, dict):
        raise storage.StorageError(f"Report {report_id} is not a JSON object")
    return report


@app.get("/jobs/{job_id}")
def get_job(
    job_id: str,
    redis_client: Any = Depends(get_redis),
    s3_client: Any = Depends(get_s3),
) -> dict[str, Any]:
    """The job, and once its report exists, report_id and the report's result.

    CONTRACT.md: "report_id and result appear when the report exists". Both are
    added only after the report was read from Garage. The result lives only in
    the report and is never copied into Redis.
    """
    if not has_prefix(job_id, JOB_PREFIX):
        raise not_found("job")
    job = state.get_job(redis_client, job_id)
    if not job:
        raise not_found("job")

    response: dict[str, Any] = {"job_id": job_id, **present_fields(job, JOB_FIELDS)}

    report_id = job.get("report_id")
    if report_id:
        report = read_report(s3_client, report_id)
        if report is None:
            logger.warning("Job %s references report %s, which was not found", job_id, report_id)
            return response
        response["report_id"] = report_id
        if isinstance(report.get("result"), dict) and report["result"]:
            response["result"] = report["result"]
    return response


@app.get("/measurements/{measurement_id}")
def get_measurement(
    measurement_id: str,
    redis_client: Any = Depends(get_redis),
) -> dict[str, str]:
    """The stored metadata: the 7 contract fields, never object_key or samples."""
    if not has_prefix(measurement_id, MEASUREMENT_PREFIX):
        raise not_found("measurement")
    meta = state.get_measurement_meta(redis_client, measurement_id)
    if not meta:
        raise not_found("measurement")

    missing = [field for field in MEASUREMENT_FIELDS if not meta.get(field)]
    if missing:
        raise IncompleteMeasurement(f"meas:{measurement_id} has no {', '.join(missing)}")
    return {"measurement_id": measurement_id, **{field: meta[field] for field in MEASUREMENT_FIELDS}}


@app.get("/reports/{report_id}")
def get_report(
    report_id: str,
    fmt: str | None = Query(default=None, alias="format"),
    s3_client: Any = Depends(get_s3),
) -> Response:
    """The stored report as JSON, or with ?format=csv as CSV (rendered, never stored)."""
    if fmt is not None and fmt != CSV_FORMAT:
        raise bad_request("format: invalid value")

    report = read_report(s3_client, report_id)
    if report is None:
        raise not_found("report")

    if fmt == CSV_FORMAT:
        return Response(content=render_csv(report), media_type="text/csv")
    return JSONResponse(content=report)
