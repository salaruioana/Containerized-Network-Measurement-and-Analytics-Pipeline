from __future__ import annotations

import logging

import boto3
import fakeredis
import pytest
from cloudevents.conversion import to_binary
from cloudevents.http import CloudEvent
from fastapi.testclient import TestClient
from moto import mock_aws

from aic_common import events, storage
from aic_common.contract import Buckets, EventSources, EventTypes, JobStatus
from storage_function import main as storage_main

JOB_ID = "job-001"
MEASUREMENT_ID = "m-001"
TIMESTAMP = "2026-06-22T10:00:00Z"


@pytest.fixture(autouse=True)
def clean_aws_env(monkeypatch):
    monkeypatch.delenv("HTTP_PROXY", raising=False)
    monkeypatch.delenv("HTTPS_PROXY", raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SECURITY_TOKEN", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")


@pytest.fixture
def redis_client() -> fakeredis.FakeRedis:
    client = fakeredis.FakeRedis(decode_responses=True)
    client.hset(
        f"job:{JOB_ID}",
        mapping={
            "measurement_id": MEASUREMENT_ID,
            "status": JobStatus.QUEUED.value,
        },
    )
    return client


@pytest.fixture
def s3_client():
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=Buckets.MEASUREMENTS)
        yield client


@pytest.fixture
def client(monkeypatch, redis_client, s3_client) -> TestClient:
    monkeypatch.setattr(storage_main, "get_redis", lambda: redis_client)
    monkeypatch.setattr(storage_main, "get_s3", lambda: s3_client)
    return TestClient(storage_main.app)


def make_measurement_created_request(
    *,
    event_id: str = "evt-in-001",
    job_id: str = JOB_ID,
    measurement_id: str = MEASUREMENT_ID,
    source_host: str = "h1",
    target_host: str = "h2",
    analyze_after: bool = False,
    analysis: str | None = None,
    threshold_ms: float | None = None,
    packets_sent: int | None = None,
    packets_received: int | None = None,
) -> tuple[dict[str, str], bytes]:
    data: dict[str, object] = {
        "job_id": job_id,
        "measurement_id": measurement_id,
        "timestamp": TIMESTAMP,
        "payload": {
            "source_host": source_host,
            "target_host": target_host,
            "metric": "latency",
            "values": [10, 11, 13, 12, 15],
            "unit": "ms",
        },
        "analyze_after": analyze_after,
    }
    if packets_sent is not None:
        data["payload"]["packets_sent"] = packets_sent  # type: ignore[index]
    if packets_received is not None:
        data["payload"]["packets_received"] = packets_received  # type: ignore[index]
    if analysis is not None:
        data["analysis"] = analysis
    if threshold_ms is not None:
        data["threshold_ms"] = threshold_ms

    event = CloudEvent(
        {
            "id": event_id,
            "type": EventTypes.MEASUREMENT_CREATED,
            "source": EventSources.MEASUREMENT_API,
            "datacontenttype": "application/json",
        },
        data,
    )
    return to_binary(event)


def test_health(client):
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "UP", "service": "storage-function"}


def test_workflow_a_stores_raw_measurement_metadata_and_completes_job(
    monkeypatch,
    client,
    redis_client,
    s3_client,
):
    emitted: list[tuple[tuple[object, ...], dict[str, object]]] = []
    monkeypatch.setattr(
        storage_main.events,
        "emit",
        lambda *args, **kwargs: emitted.append((args, kwargs)) or "evt-out",
    )

    headers, body = make_measurement_created_request(
        analyze_after=False,
        packets_sent=100,
        packets_received=99,
    )
    response = client.post("/", headers=headers, content=body)

    assert response.status_code == 204
    assert emitted == []

    expected_key = "h1-h2/m-001.json"
    stored = storage.get_json(Buckets.MEASUREMENTS, expected_key, client=s3_client)
    assert stored == {
        "measurement_id": MEASUREMENT_ID,
        "source_host": "h1",
        "target_host": "h2",
        "metric": "latency",
        "values": [10.0, 11.0, 13.0, 12.0, 15.0],
        "unit": "ms",
        "timestamp": TIMESTAMP,
        "packets_sent": 100,
        "packets_received": 99,
    }

    assert redis_client.hgetall(f"meas:{MEASUREMENT_ID}") == {
        "source_host": "h1",
        "target_host": "h2",
        "metric": "latency",
        "timestamp": TIMESTAMP,
        "object_key": expected_key,
        "object_path": f"measurements/{expected_key}",
        "status": JobStatus.STORED.value,
    }

    assert redis_client.hgetall(f"job:{JOB_ID}") == {
        "measurement_id": MEASUREMENT_ID,
        "status": JobStatus.COMPLETED.value,
    }


def test_workflow_b_marks_stored_and_emits_analysis_requested(
    monkeypatch,
    client,
    redis_client,
    s3_client,
):
    captured: list[dict[str, object]] = []

    def fake_emit(event_type, source, data, **kwargs):
        captured.append(
            {
                "event_type": event_type,
                "source": source,
                "data": data,
                "kwargs": kwargs,
            }
        )
        return "evt-out-001"

    monkeypatch.setattr(storage_main.events, "emit", fake_emit)

    headers, body = make_measurement_created_request(
        event_id="evt-in-b",
        source_host="h1",
        target_host="h3",
        analyze_after=True,
        analysis="latency_summary",
        threshold_ms=30,
    )
    response = client.post("/", headers=headers, content=body)

    assert response.status_code == 204
    assert redis_client.hgetall(f"job:{JOB_ID}")["status"] == JobStatus.STORED.value
    assert storage.exists(Buckets.MEASUREMENTS, "h1-h3/m-001.json", client=s3_client)

    assert len(captured) == 1
    out = captured[0]
    assert out["event_type"] == EventTypes.ANALYSIS_REQUESTED
    assert out["source"] == EventSources.STORAGE_FUNCTION
    assert out["kwargs"]["incoming_id"] == "evt-in-b"

    req: events.AnalysisRequested = out["data"]  # type: ignore[assignment]
    assert req.job_id == JOB_ID
    assert req.measurement_id == MEASUREMENT_ID
    assert req.timestamp == TIMESTAMP
    assert req.object_key == "h1-h3/m-001.json"
    assert req.analysis == "latency_summary"
    assert req.threshold_ms == 30


def test_duplicate_workflow_a_event_does_not_overwrite_raw_object(
    monkeypatch,
    client,
    redis_client,
    s3_client,
):
    put_calls = 0
    real_put = storage.put_json

    def counting_put(*args, **kwargs):
        nonlocal put_calls
        put_calls += 1
        return real_put(*args, **kwargs)

    monkeypatch.setattr(storage_main.storage, "put_json", counting_put)

    headers, body = make_measurement_created_request(analyze_after=False)
    assert client.post("/", headers=headers, content=body).status_code == 204
    assert client.post("/", headers=headers, content=body).status_code == 204

    assert put_calls == 1
    objects = s3_client.list_objects_v2(Bucket=Buckets.MEASUREMENTS)["Contents"]
    assert [obj["Key"] for obj in objects] == ["h1-h2/m-001.json"]
    assert redis_client.hgetall(f"job:{JOB_ID}")["status"] == JobStatus.COMPLETED.value


def test_workflow_b_redelivery_reemits_when_first_emit_failed(
    monkeypatch,
    client,
    redis_client,
    s3_client,
):
    attempts = 0
    put_calls = 0
    real_put = storage.put_json

    def counting_put(*args, **kwargs):
        nonlocal put_calls
        put_calls += 1
        return real_put(*args, **kwargs)

    def flaky_emit(event_type, source, data, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise events.EmitError("broker temporarily unreachable")
        return "evt-out-retry"

    monkeypatch.setattr(storage_main.storage, "put_json", counting_put)
    monkeypatch.setattr(storage_main.events, "emit", flaky_emit)

    headers, body = make_measurement_created_request(
        analyze_after=True,
        analysis="latency_summary",
        threshold_ms=30,
    )

    first = client.post("/", headers=headers, content=body)
    assert first.status_code == 503
    assert redis_client.hgetall(f"job:{JOB_ID}")["status"] == JobStatus.STORED.value

    second = client.post("/", headers=headers, content=body)
    assert second.status_code == 204
    assert attempts == 2
    assert put_calls == 1


def test_redelivery_after_job_advanced_does_not_regress_or_reemit(
    monkeypatch,
    client,
    redis_client,
    s3_client,
):
    emitted: list[object] = []
    monkeypatch.setattr(
        storage_main.events,
        "emit",
        lambda *args, **kwargs: emitted.append(args) or "evt-out",
    )

    # Simulate job already analyzed downstream.
    redis_client.hset(f"job:{JOB_ID}", "status", JobStatus.ANALYZED.value)

    headers, body = make_measurement_created_request(
        analyze_after=True,
        analysis="latency_summary",
    )
    response = client.post("/", headers=headers, content=body)

    assert response.status_code == 204
    assert emitted == []
    assert redis_client.hgetall(f"job:{JOB_ID}")["status"] == JobStatus.ANALYZED.value


def test_transient_storage_error_leaves_queued_returns_503_and_recovers_on_retry(
    monkeypatch,
    client,
    redis_client,
    s3_client,
    caplog,
):
    attempts = 0
    real_put = storage.put_json
    emitted: list[object] = []

    def flaky_put(*args, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise storage.StorageError("Garage unreachable")
        return real_put(*args, **kwargs)

    monkeypatch.setattr(storage_main.storage, "put_json", flaky_put)
    monkeypatch.setattr(
        storage_main.events,
        "emit",
        lambda *args, **kwargs: emitted.append(args) or "evt-out-retry",
    )

    headers, body = make_measurement_created_request(
        analyze_after=True,
        analysis="latency_summary",
        threshold_ms=30,
    )
    with caplog.at_level(logging.WARNING):
        first = client.post("/", headers=headers, content=body)

    assert first.status_code == 503
    assert redis_client.hgetall(f"job:{JOB_ID}")["status"] == JobStatus.QUEUED.value
    assert JOB_ID in caplog.text
    assert not redis_client.exists(f"meas:{MEASUREMENT_ID}")

    second = client.post("/", headers=headers, content=body)
    assert second.status_code == 204
    assert attempts == 2
    assert redis_client.hgetall(f"job:{JOB_ID}")["status"] == JobStatus.STORED.value
    assert storage.exists(Buckets.MEASUREMENTS, "h1-h2/m-001.json", client=s3_client)
    assert len(emitted) == 1


def test_permanent_value_error_sets_failed_status_logs_job_id_and_returns_204(
    monkeypatch,
    client,
    redis_client,
    caplog,
):
    failure_events: list[tuple[object, ...]] = []
    monkeypatch.setattr(
        storage_main.events,
        "emit_failure",
        lambda *args, **kwargs: failure_events.append(args) or True,
    )

    headers, body = make_measurement_created_request(
        source_host="bad/host",
        analyze_after=True,
    )
    with caplog.at_level(logging.ERROR):
        response = client.post("/", headers=headers, content=body)

    assert response.status_code == 204
    assert (
        redis_client.hgetall(f"job:{JOB_ID}")["status"]
        == JobStatus.FAILED_MEASUREMENT_STORAGE.value
    )
    assert JOB_ID in caplog.text
    assert len(failure_events) == 1
    assert not redis_client.exists(f"meas:{MEASUREMENT_ID}")


def test_unknown_job_is_dropped_without_writing_storage_or_metadata(
    client,
    redis_client,
    s3_client,
):
    headers, body = make_measurement_created_request(job_id="job-unknown")
    response = client.post("/", headers=headers, content=body)

    assert response.status_code == 204
    assert not storage.exists(Buckets.MEASUREMENTS, "h1-h2/m-001.json", client=s3_client)
    assert not redis_client.exists(f"meas:{MEASUREMENT_ID}")
    assert not redis_client.exists("job:job-unknown")


def test_malformed_event_is_logged_and_acknowledged_with_204(
    client,
    redis_client,
    s3_client,
    caplog,
):
    # Case 1: CloudEvent metadata present, invalid data payload.
    headers = {
        "ce-specversion": "1.0",
        "ce-id": "evt-bad-001",
        "ce-type": EventTypes.MEASUREMENT_CREATED,
        "ce-source": EventSources.MEASUREMENT_API,
        "content-type": "application/json",
    }
    body = b'{"job_id": "job-001"}'

    with caplog.at_level(logging.INFO):
        response = client.post("/", headers=headers, content=body)

    assert response.status_code == 204
    assert JOB_ID in caplog.text
    assert "evt-bad-001" in caplog.text
    assert EventTypes.MEASUREMENT_CREATED in caplog.text
    assert EventSources.MEASUREMENT_API in caplog.text
    assert not storage.exists(Buckets.MEASUREMENTS, "h1-h2/m-001.json", client=s3_client)
    assert not redis_client.exists(f"meas:{MEASUREMENT_ID}")
    assert redis_client.hgetall(f"job:{JOB_ID}")["status"] == JobStatus.QUEUED.value

    # Case 2: Missing CloudEvent headers altogether.
    caplog.clear()
    with caplog.at_level(logging.ERROR):
        missing_headers_resp = client.post(
            "/",
            headers={"content-type": "application/json"},
            content=body,
        )

    assert missing_headers_resp.status_code == 204
    assert "malformed event" in caplog.text


def test_redis_error_returns_503_for_retry(
    monkeypatch,
    client,
):
    from aic_common.state import RedisStateError

    def failing_get_job(*args, **kwargs):
        raise RedisStateError("Redis unreachable")

    monkeypatch.setattr(storage_main, "get_job", failing_get_job)

    headers, body = make_measurement_created_request(analyze_after=False)
    response = client.post("/", headers=headers, content=body)

    assert response.status_code == 503

