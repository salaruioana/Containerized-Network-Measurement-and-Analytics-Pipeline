"""Measurement API Gateway. See §1.3.1.

The only service that speaks HTTP. It validates a request, mints the ids,
records the job in Redis and publishes to RabbitMQ. It never writes a
measurement, an analysis or a report, and it never waits for one: every POST
answers as soon as its message is on a queue.

Sections of this file, top to bottom:

    App              app and GET /health
    Errors           every error is {"error": "..."}: 400, 404, 503
    Clients          Redis, RabbitMQ and S3 clients, created once per process
    Submit (POST)    Workflows A, B and C
    Read (GET)       jobs, measurements and reports

Run it with `uvicorn api_gateway.main:app --host 0.0.0.0 --port 8080`.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Callable
from typing import Any

from botocore.exceptions import BotoCoreError, ClientError
from fastapi import Depends, FastAPI, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from starlette.exceptions import HTTPException as StarletteHTTPException

from aic_common import redis_state
from aic_common.contract import JOB_PREFIX, MEASUREMENT_PREFIX, REPORT_PREFIX, Buckets, Queues
from aic_common.s3 import S3ObjectNotFoundError, get_json, get_s3_client, report_key

from api_gateway.config import Settings, load_settings
from api_gateway.models import AnalyzeStoredIn, MeasurementIn, SubmitAnalyzeIn
from api_gateway.publisher import PublishError, Publisher
from api_gateway.report_csv import render_csv
from api_gateway.service import SubmitResponse, create_job_and_publish
from api_gateway.store import JobStore, JobStoreError, create_redis_client


# app

SERVICE_NAME = "api-gateway"

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger(SERVICE_NAME)

app = FastAPI(title="Measurement API Gateway")


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "UP", "service": SERVICE_NAME}


# errors


class ObjectStoreError(Exception):
    """The object store could not be read. A missing object is not this error."""


def not_found(what: str) -> StarletteHTTPException:
    return StarletteHTTPException(status_code=404, detail=f"{what} not found")


def bad_request(message: str) -> StarletteHTTPException:
    return StarletteHTTPException(status_code=400, detail=message)


def error_response(status_code: int, message: str) -> JSONResponse:
    return JSONResponse(status_code=status_code, content={"error": message})


def validation_message(exc: RequestValidationError) -> str:
    """Name the first invalid field without echoing the input value."""
    first_error = exc.errors()[0]
    location = first_error.get("loc", ())
    field = str(location[-1]) if location else "request"
    if first_error.get("type") == "json_invalid":
        return "invalid JSON"
    if first_error.get("type") == "missing":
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
    return error_response(exc.status_code, exc.detail)


@app.exception_handler(PublishError)
async def publish_error_handler(request: Request, exc: PublishError) -> JSONResponse:
    logger.exception("Message broker unavailable", exc_info=exc)
    return error_response(503, "message broker unavailable")


@app.exception_handler(JobStoreError)
async def job_store_error_handler(request: Request, exc: JobStoreError) -> JSONResponse:
    logger.exception("Job store unavailable", exc_info=exc)
    return error_response(503, "job store unavailable")


@app.exception_handler(ObjectStoreError)
async def object_store_error_handler(
    request: Request, exc: ObjectStoreError
) -> JSONResponse:
    logger.exception("Object store unavailable", exc_info=exc)
    return error_response(503, "object store unavailable")


# clients


def get_settings(request: Request) -> Settings:
    if not hasattr(request.app.state, "settings"):
        request.app.state.settings = load_settings()
    return request.app.state.settings


def get_job_store(request: Request) -> JobStore:
    if not hasattr(request.app.state, "job_store"):
        request.app.state.job_store = JobStore(create_redis_client(get_settings(request)))
    return request.app.state.job_store


def get_publisher(request: Request) -> Publisher:
    if not hasattr(request.app.state, "publisher"):
        request.app.state.publisher = Publisher(get_settings(request))
    return request.app.state.publisher


def get_object_store(request: Request) -> Any:
    """S3 client for the reports bucket, configured from the S3_* variables."""
    if not hasattr(request.app.state, "s3_client"):
        request.app.state.s3_client = get_s3_client()
    return request.app.state.s3_client


def has_prefix(identifier: str, prefix: str) -> bool:
    """Ids without their prefix are answered with 404 without asking a backend."""
    return identifier.startswith(prefix) and identifier != prefix


# POST-requests


ANALYSIS_FIELDS = ("analysis", "threshold_ms")


def message_with_ids(payload: dict[str, Any]) -> Callable[[str, str], dict[str, Any]]:
    """Build the message once the job and measurement ids are minted."""

    def build(job_id: str, measurement_id: str) -> dict[str, Any]:
        return {"job_id": job_id, "measurement_id": measurement_id, **payload}

    return build


def measurement_exists(redis_client: Any, measurement_id: str) -> bool:
    if not has_prefix(measurement_id, MEASUREMENT_PREFIX):
        return False
    try:
        return redis_state.measurement_exists(redis_client, measurement_id)
    except redis_state.RedisStateError as exc:
        raise JobStoreError(f"Could not check measurement {measurement_id}") from exc


@app.post("/measurements", status_code=202, response_model=SubmitResponse)
def submit_measurement(
    body: MeasurementIn,
    store: JobStore = Depends(get_job_store),
    publisher: Publisher = Depends(get_publisher),
) -> SubmitResponse:
    """Workflow A: store only. Analysis fields sent by the client are dropped."""
    measurement = body.queue_dict()
    for field in ANALYSIS_FIELDS:
        measurement.pop(field, None)

    return create_job_and_publish(
        store,
        publisher,
        Queues.MEASUREMENT_CREATED,
        message_with_ids({**measurement, "analyze": False}),
    )


@app.post("/measurements/analyze", status_code=202, response_model=SubmitResponse)
def submit_and_analyze(
    body: SubmitAnalyzeIn,
    store: JobStore = Depends(get_job_store),
    publisher: Publisher = Depends(get_publisher),
) -> SubmitResponse:
    """Workflow B: store, then the storage service requests the analysis."""
    return create_job_and_publish(
        store,
        publisher,
        Queues.MEASUREMENT_CREATED,
        message_with_ids({**body.queue_dict(), "analyze": True}),
    )


@app.post(
    "/measurements/{measurement_id}/analyze",
    status_code=202,
    response_model=SubmitResponse,
)
def analyze_stored_measurement(
    measurement_id: str,
    body: AnalyzeStoredIn,
    store: JobStore = Depends(get_job_store),
    publisher: Publisher = Depends(get_publisher),
) -> SubmitResponse:
    """Workflow C: analyze a stored measurement. Unknown ids are 404 before any job exists."""
    if not measurement_exists(store.client, measurement_id):
        raise not_found("measurement")

    return create_job_and_publish(
        store,
        publisher,
        Queues.ANALYSIS_REQUESTED,
        message_with_ids(body.model_dump(exclude_none=True)),
        measurement_id=measurement_id,
    )


# GET-requests


JOB_FIELDS = ("measurement_id", "status", "report_id")
MEASUREMENT_FIELDS = (
    "measurement_id",
    "source_host",
    "target_host",
    "metric",
    "timestamp",
    "object_path",
    "status",
)


def present_fields(record: dict[str, Any], fields: tuple[str, ...]) -> dict[str, Any]:
    """The listed fields that are set, in the listed order."""
    return {field: record[field] for field in fields if record.get(field)}


def read_job(redis_client: Any, job_id: str) -> dict[str, str]:
    if not has_prefix(job_id, JOB_PREFIX):
        return {}
    try:
        return redis_state.get_job(redis_client, job_id)
    except redis_state.RedisStateError as exc:
        raise JobStoreError(f"Could not read job {job_id}") from exc


def read_measurement(redis_client: Any, measurement_id: str) -> dict[str, str]:
    if not has_prefix(measurement_id, MEASUREMENT_PREFIX):
        return {}
    try:
        return redis_state.get_measurement_meta(redis_client, measurement_id)
    except redis_state.RedisStateError as exc:
        raise JobStoreError(f"Could not read measurement {measurement_id}") from exc


def read_report(s3_client: Any, report_id: str) -> dict[str, Any] | None:
    """The report document, or None if there is no such report."""
    if not has_prefix(report_id, REPORT_PREFIX):
        return None
    try:
        return get_json(Buckets.REPORTS, report_key(report_id), client=s3_client)
    except S3ObjectNotFoundError:
        return None
    except (BotoCoreError, ClientError) as exc:
        raise ObjectStoreError(f"Could not read report {report_id}") from exc


@app.get("/jobs/{job_id}")
def get_job(
    job_id: str,
    store: JobStore = Depends(get_job_store),
    s3_client: Any = Depends(get_object_store),
) -> dict[str, Any]:
    """The job holds only references; the result is read from its report."""
    job = read_job(store.client, job_id)
    if not job:
        raise not_found("job")

    response = {"job_id": job_id, **present_fields(job, JOB_FIELDS)}

    report_id = response.get("report_id")
    if report_id:
        report = read_report(s3_client, report_id)
        if report is None:
            logger.warning("Job %s references report %s, which was not found", job_id, report_id)
        elif report.get("result"):
            response["result"] = report["result"]
    return response


@app.get("/measurements/{measurement_id}")
def get_measurement(
    measurement_id: str,
    store: JobStore = Depends(get_job_store),
) -> dict[str, str]:
    meta = read_measurement(store.client, measurement_id)
    if not meta:
        raise not_found("measurement")
    return present_fields(meta, MEASUREMENT_FIELDS)


@app.get("/reports/{report_id}")
def get_report(
    report_id: str,
    fmt: str | None = Query(default=None, alias="format"),
    s3_client: Any = Depends(get_object_store),
) -> Response:
    """The stored report as JSON, or with ?format=csv rendered as CSV (never stored)."""
    if fmt not in (None, "csv"):
        raise bad_request("format: invalid value")

    report = read_report(s3_client, report_id)
    if report is None:
        raise not_found("report")

    if fmt == "csv":
        return Response(content=render_csv(report), media_type="text/csv")
    return JSONResponse(content=report)
