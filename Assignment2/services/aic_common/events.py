"""Shared CloudEvent helper for publishing and consuming events.

Provides the data models of the event types, parsing of incoming binary-mode
CloudEvents and emitting events to the Knative broker.
"""

from __future__ import annotations

import logging
import os
import uuid
from typing import Any, Mapping

import httpx
from cloudevents.conversion import to_binary
from cloudevents.exceptions import GenericException
from cloudevents.http import CloudEvent, from_http
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from aic_common.contract import AnalyticsResult, EventSources, EventTypes

logger = logging.getLogger("aic-events")

# The broker on InMemoryChannel answers only after the subscriber has answered,
# including its own emit, so one emit can wait for every cold start down the chain.
DEFAULT_TIMEOUT = 30.0

ALL_EVENT_TYPES: frozenset[str] = frozenset(
    {
        EventTypes.MEASUREMENT_CREATED,
        EventTypes.ANALYSIS_REQUESTED,
        EventTypes.ANALYSIS_COMPLETED,
        EventTypes.MEASUREMENT_FAILED,
    }
)

ALL_EVENT_SOURCES: frozenset[str] = frozenset(
    {
        EventSources.MEASUREMENT_API,
        EventSources.STORAGE_FUNCTION,
        EventSources.ANALYTICS_FUNCTION,
        EventSources.REPORT_FUNCTION,
    }
)


class EventError(Exception):
    """Base exception for event helper operations."""


class MalformedEvent(EventError):
    """Raised when an incoming event is invalid and must not be retried."""


class EmitError(EventError):
    """Raised when an event cannot be delivered to the broker."""


class EventData(BaseModel):
    """Fields shared by all event types."""

    model_config = ConfigDict(extra="ignore")

    job_id: str
    measurement_id: str
    timestamp: str


class MeasurementPayload(BaseModel):
    """The measurement as submitted to the API."""

    model_config = ConfigDict(extra="ignore")

    source_host: str
    target_host: str
    metric: str
    values: list[float] = Field(min_length=1)
    unit: str | None = None
    packets_sent: int | None = None
    packets_received: int | None = None


class MeasurementCreated(EventData):
    """Data of measurement.created (API -> storage function)."""

    payload: MeasurementPayload
    analyze_after: bool = False
    analysis: str | None = None
    threshold_ms: float | None = None


class AnalysisRequested(EventData):
    """Data of measurement.analysis.requested (storage function or API -> analytics)."""

    object_key: str
    analysis: str | None = None
    threshold_ms: float | None = None


class AnalysisCompleted(EventData):
    """Data of analysis.completed (analytics -> report function)."""

    result: AnalyticsResult


class MeasurementFailed(EventData):
    """Data of measurement.failed."""

    stage: str
    error: str


def configure_logging(service_name: str) -> logging.Logger:
    """Configure logging with the level from LOG_LEVEL."""
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    return logging.getLogger(service_name)


def parse(
    headers: Mapping[str, str],
    body: bytes,
    expected_type: str,
    model: type[BaseModel],
) -> tuple[CloudEvent, Any]:
    """Parse an incoming CloudEvent and validate its data against the model.

    Logs one line with the event id, type, source and job_id.
    Raises MalformedEvent if the event or its data is invalid.
    """
    try:
        event = from_http(dict(headers), body)
    except GenericException as exc:
        raise MalformedEvent("Invalid CloudEvent") from exc

    data = event.get_data()
    job_id = data.get("job_id") if isinstance(data, dict) else None
    logger.info(
        "Received event id=%s type=%s source=%s job_id=%s",
        event["id"],
        event["type"],
        event["source"],
        job_id,
    )

    if event["type"] != expected_type:
        raise MalformedEvent(
            f"Expected event type {expected_type}, got {event['type']}"
        )

    if not isinstance(data, dict):
        raise MalformedEvent("Event data must be a JSON object")

    try:
        return event, model.model_validate(data)
    except ValidationError as exc:
        raise MalformedEvent(f"Invalid data for {expected_type}") from exc


def get_job_id(headers: Mapping[str, str], body: bytes) -> str | None:
    """Return the job_id of an event, or None if it cannot be read."""
    try:
        data = from_http(dict(headers), body).get_data()
    except Exception:
        return None

    if not isinstance(data, dict):
        return None

    job_id = data.get("job_id")
    return job_id if isinstance(job_id, str) else None


def get_broker_url() -> str:
    """Return the broker URL from BROKER_URL."""
    url = os.getenv("BROKER_URL")
    if not url:
        raise EmitError("BROKER_URL is not set")

    return url


def build_event(
    event_type: str,
    source: str,
    data: BaseModel,
) -> CloudEvent:
    """Build a CloudEvent with a new id and the data as JSON."""
    if event_type not in ALL_EVENT_TYPES:
        raise ValueError(f"Unknown event type {event_type}")

    if source not in ALL_EVENT_SOURCES:
        raise ValueError(f"Unknown event source {source}")

    attributes = {
        "id": str(uuid.uuid4()),
        "type": event_type,
        "source": source,
        "datacontenttype": "application/json",
    }
    return CloudEvent(attributes, data.model_dump(mode="json", exclude_none=True))


def _log_emitted(
    response: httpx.Response,
    event: CloudEvent,
    incoming_id: str | None,
) -> str:
    """Check the broker response and log the emitted event."""
    if not response.is_success:
        raise EmitError(
            f"Broker returned {response.status_code} for event {event['id']}"
        )

    logger.info(
        "Emitted event id=%s type=%s source=%s job_id=%s incoming_id=%s",
        event["id"],
        event["type"],
        event["source"],
        event.get_data().get("job_id"),
        incoming_id,
    )
    return event["id"]


def emit(
    event_type: str,
    source: str,
    data: BaseModel,
    broker_url: str | None = None,
    client: httpx.Client | None = None,
    timeout: float = DEFAULT_TIMEOUT,
    incoming_id: str | None = None,
) -> str:
    """Send an event to the broker and return its id.

    Pass incoming_id when emitting from a handler, so the log links both events.
    Raises EmitError if the broker is unreachable or does not accept the event.
    """
    event = build_event(event_type, source, data)
    headers, body = to_binary(event)
    url = broker_url or get_broker_url()

    try:
        if client is None:
            with httpx.Client(timeout=timeout) as own_client:
                response = own_client.post(url, headers=headers, content=body)
        else:
            response = client.post(url, headers=headers, content=body, timeout=timeout)
    except httpx.HTTPError as exc:
        raise EmitError(f"Could not reach broker for {event_type}") from exc

    return _log_emitted(response, event, incoming_id)


async def emit_async(
    event_type: str,
    source: str,
    data: BaseModel,
    broker_url: str | None = None,
    client: httpx.AsyncClient | None = None,
    timeout: float = DEFAULT_TIMEOUT,
    incoming_id: str | None = None,
) -> str:
    """Async version of emit() for async handlers."""
    event = build_event(event_type, source, data)
    headers, body = to_binary(event)
    url = broker_url or get_broker_url()

    try:
        if client is None:
            async with httpx.AsyncClient(timeout=timeout) as own_client:
                response = await own_client.post(url, headers=headers, content=body)
        else:
            response = await client.post(
                url, headers=headers, content=body, timeout=timeout
            )
    except httpx.HTTPError as exc:
        raise EmitError(f"Could not reach broker for {event_type}") from exc

    return _log_emitted(response, event, incoming_id)


def emit_failure(
    source: str,
    stage: str,
    job_id: str,
    measurement_id: str,
    error: str,
    timestamp: str,
    **emit_kwargs: Any,
) -> bool:
    """Emit measurement.failed without raising. Returns True if it was accepted."""
    data = MeasurementFailed(
        job_id=job_id,
        measurement_id=measurement_id,
        timestamp=timestamp,
        stage=stage,
        error=error,
    )

    try:
        emit(EventTypes.MEASUREMENT_FAILED, source, data, **emit_kwargs)
    except EventError as exc:
        logger.warning("Could not emit measurement.failed for job %s: %s", job_id, exc)
        return False

    return True
