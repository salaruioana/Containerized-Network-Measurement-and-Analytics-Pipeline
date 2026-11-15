import asyncio
import json

import httpx
import pytest
from cloudevents.conversion import to_binary

from aic_common.contract import AnalyticsResult, EventSources, EventTypes
from aic_common.events import (
    AnalysisCompleted,
    AnalysisRequested,
    MeasurementCreated,
    EmitError,
    MalformedEvent,
    build_event,
    emit,
    emit_async,
    emit_failure,
    get_job_id,
    parse,
)


BROKER_URL = "http://broker.test/default/default"

REQUEST = AnalysisRequested(
    job_id="job-001",
    measurement_id="m-001",
    timestamp="2026-01-01T12:00:00Z",
    object_key="h1-h2/m-001.json",
    analysis="latency_summary",
    threshold_ms=30,
)

CREATED = {
    "job_id": "job-001",
    "measurement_id": "m-001",
    "timestamp": "2026-01-01T12:00:00Z",
    "payload": {
        "source_host": "h1",
        "target_host": "h2",
        "metric": "latency",
        "values": [10, 11],
        "packets_sent": 10,
        "packets_received": 9,
    },
}


def make_event(event_type=EventTypes.ANALYSIS_REQUESTED, data=REQUEST):
    event = build_event(event_type, EventSources.STORAGE_FUNCTION, data)
    return to_binary(event)


def make_raw_event(event_type, data):
    headers, _ = make_event()
    headers = {**headers, "ce-type": event_type}
    return headers, json.dumps(data).encode()


@pytest.fixture
def sent():
    return []


@pytest.fixture
def client(sent):
    def handler(request):
        sent.append(request)
        return httpx.Response(202)

    return httpx.Client(transport=httpx.MockTransport(handler))


@pytest.fixture
def failing_client():
    return httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(503)))


# ---------------------------------------------------------
# Parsing incoming events
# ---------------------------------------------------------

def test_parse_returns_event_and_data():
    headers, body = make_event()

    event, data = parse(headers, body, EventTypes.ANALYSIS_REQUESTED, AnalysisRequested)

    assert event["type"] == "measurement.analysis.requested"
    assert event["source"] == "/storage-function"
    assert data == REQUEST


def test_event_is_sent_in_binary_mode():
    headers, body = make_event()

    assert headers["ce-type"] == "measurement.analysis.requested"
    assert headers["content-type"] == "application/json"
    assert json.loads(body)["object_key"] == "h1-h2/m-001.json"


def test_wrong_event_type_is_malformed():
    headers, body = make_event()

    with pytest.raises(MalformedEvent):
        parse(headers, body, EventTypes.ANALYSIS_COMPLETED, AnalysisCompleted)


def test_request_without_cloudevent_headers_is_malformed():
    headers = {"content-type": "application/json"}
    body = b'{"job_id": "job-001"}'

    with pytest.raises(MalformedEvent):
        parse(headers, body, EventTypes.ANALYSIS_REQUESTED, AnalysisRequested)


def test_invalid_data_is_malformed_but_job_id_is_found():
    headers, _ = make_event()
    body = json.dumps({"job_id": "job-001"}).encode()

    with pytest.raises(MalformedEvent):
        parse(headers, body, EventTypes.ANALYSIS_REQUESTED, AnalysisRequested)

    assert get_job_id(headers, body) == "job-001"


def test_data_that_is_not_an_object_is_malformed():
    headers, body = make_raw_event(EventTypes.ANALYSIS_REQUESTED, [1, 2, 3])

    with pytest.raises(MalformedEvent):
        parse(headers, body, EventTypes.ANALYSIS_REQUESTED, AnalysisRequested)


def test_receive_log_line(caplog):
    headers, body = make_event()

    with caplog.at_level("INFO", logger="aic-events"):
        parse(headers, body, EventTypes.ANALYSIS_REQUESTED, AnalysisRequested)

    line = caplog.records[-1].getMessage()
    assert f"id={headers['ce-id']}" in line
    assert "type=measurement.analysis.requested" in line
    assert "source=/storage-function" in line
    assert "job_id=job-001" in line


# ---------------------------------------------------------
# Event data models
# ---------------------------------------------------------

def test_measurement_created_keeps_packet_counts():
    headers, body = make_raw_event(EventTypes.MEASUREMENT_CREATED, CREATED)

    _, data = parse(headers, body, EventTypes.MEASUREMENT_CREATED, MeasurementCreated)

    assert data.payload.packets_sent == 10
    assert data.payload.packets_received == 9
    assert data.analyze_after is False
    assert data.analysis is None


def test_unknown_fields_are_ignored():
    headers, body = make_raw_event(
        EventTypes.MEASUREMENT_CREATED, {**CREATED, "new_field": 1}
    )

    _, data = parse(headers, body, EventTypes.MEASUREMENT_CREATED, MeasurementCreated)

    assert data.job_id == "job-001"


def test_measurement_without_values_is_malformed():
    broken = {**CREATED, "payload": {**CREATED["payload"], "values": []}}
    headers, body = make_raw_event(EventTypes.MEASUREMENT_CREATED, broken)

    with pytest.raises(MalformedEvent):
        parse(headers, body, EventTypes.MEASUREMENT_CREATED, MeasurementCreated)


def test_analysis_result_is_sent_without_empty_fields():
    result = AnalyticsResult(
        measurement_id="m-001",
        metric="latency",
        sample_count=5,
        average_latency_ms=17.4,
    )
    completed = AnalysisCompleted(
        job_id="job-001",
        measurement_id="m-001",
        timestamp="2026-01-01T12:00:00Z",
        result=result,
    )
    headers, body = make_event(EventTypes.ANALYSIS_COMPLETED, completed)

    assert "jitter_ms" not in json.loads(body)["result"]

    _, data = parse(headers, body, EventTypes.ANALYSIS_COMPLETED, AnalysisCompleted)
    assert data.result.average_latency_ms == 17.4


# ---------------------------------------------------------
# Emitting events
# ---------------------------------------------------------

def test_emit_posts_event_to_broker(client, sent):
    event_id = emit(
        EventTypes.ANALYSIS_REQUESTED,
        EventSources.STORAGE_FUNCTION,
        REQUEST,
        broker_url=BROKER_URL,
        client=client,
    )

    assert len(sent) == 1
    assert str(sent[0].url) == BROKER_URL
    assert sent[0].headers["ce-id"] == event_id
    assert sent[0].headers["ce-source"] == "/storage-function"


def test_emit_raises_when_broker_rejects(failing_client):
    with pytest.raises(EmitError):
        emit(
            EventTypes.ANALYSIS_REQUESTED,
            EventSources.STORAGE_FUNCTION,
            REQUEST,
            broker_url=BROKER_URL,
            client=failing_client,
        )


def test_emit_raises_when_broker_unreachable():
    def refuse(request):
        raise httpx.ConnectError("Connection refused")

    client = httpx.Client(transport=httpx.MockTransport(refuse))

    with pytest.raises(EmitError):
        emit(
            EventTypes.ANALYSIS_REQUESTED,
            EventSources.STORAGE_FUNCTION,
            REQUEST,
            broker_url=BROKER_URL,
            client=client,
        )


def test_emit_raises_without_broker_url(monkeypatch):
    monkeypatch.delenv("BROKER_URL", raising=False)

    with pytest.raises(EmitError):
        emit(EventTypes.ANALYSIS_REQUESTED, EventSources.STORAGE_FUNCTION, REQUEST)


def test_emit_async_posts_event(sent):
    def handler(request):
        sent.append(request)
        return httpx.Response(202)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))

    asyncio.run(
        emit_async(
            EventTypes.ANALYSIS_REQUESTED,
            EventSources.STORAGE_FUNCTION,
            REQUEST,
            broker_url=BROKER_URL,
            client=client,
        )
    )

    assert len(sent) == 1


def test_emit_failure_does_not_raise(failing_client):
    accepted = emit_failure(
        EventSources.ANALYTICS_FUNCTION,
        "analysis",
        "job-001",
        "m-001",
        "S3 object not found",
        "2026-01-01T12:00:05Z",
        broker_url=BROKER_URL,
        client=failing_client,
    )

    assert accepted is False


def test_unknown_event_type_or_source_is_rejected():
    with pytest.raises(ValueError):
        build_event("measurement.creatd", EventSources.MEASUREMENT_API, REQUEST)

    with pytest.raises(ValueError):
        build_event(EventTypes.ANALYSIS_REQUESTED, "/storage", REQUEST)


def test_emit_log_line(client, caplog):
    with caplog.at_level("INFO", logger="aic-events"):
        event_id = emit(
            EventTypes.ANALYSIS_REQUESTED,
            EventSources.STORAGE_FUNCTION,
            REQUEST,
            broker_url=BROKER_URL,
            client=client,
            incoming_id="in-123",
        )

    line = caplog.records[-1].getMessage()
    assert f"id={event_id}" in line
    assert "incoming_id=in-123" in line
    assert "job_id=job-001" in line
