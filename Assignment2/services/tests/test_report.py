from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock

import fakeredis
import pytest
from fastapi.testclient import TestClient

from aic_common import events, storage
from aic_common.contract import Buckets, JobStatus
from aic_common.state import InvalidJobTransition, JobNotFound
from report_function import main as report_main
from report_function.main import report_id_for


JOB_KEY = "job:job-123"


# Fixtures


@pytest.fixture
def redis_client() -> fakeredis.FakeRedis:
    """A job in the state expected after analytics has completed."""
    client = fakeredis.FakeRedis(decode_responses=True)
    client.hset(JOB_KEY, mapping={
            "measurement_id": "m-a1b2",
            "status": JobStatus.ANALYZED.value,
        },
    )
    return client


@pytest.fixture
def s3_client() -> Any:
    return MagicMock()


@pytest.fixture
def valid_data() -> events.AnalysisCompleted:
    """A valid analysis.completed event payload."""
    return events.AnalysisCompleted.model_validate(
        {
            "job_id": "job-123",
            "measurement_id": "m-a1b2",
            "timestamp": "2026-11-16T09:30:00Z",
            "result": {
                "measurement_id": "m-a1b2",
                "metric": "latency",
                "sample_count": 2,
                "average_latency_ms": 15.0,
            },
        }
    )


@pytest.fixture
def valid_event() -> dict[str, str]:
    return {"id": "event-123"}


@pytest.fixture
def client() -> TestClient:
    return TestClient(report_main.app)


# Report ID and report construction


def test_report_id_for():
    assert report_id_for("m-a1b2") == "r-a1b2"


@pytest.mark.parametrize("measurement_id", ["x-a1b2", "m-"])
def test_report_id_for_invalid_measurement_id(measurement_id):
    with pytest.raises(ValueError):
        report_id_for(measurement_id)


def test_build_report(valid_data):
    report = report_main.build_report(valid_data)

    assert report["report_id"] == "r-a1b2"
    assert report["job_id"] == "job-123"
    assert report["measurement_id"] == "m-a1b2"
    assert report["measurement_timestamp"] == "2026-11-16T09:30:00Z"

    assert report["result"]["measurement_id"] == "m-a1b2"
    assert report["result"]["metric"] == "latency"
    assert report["result"]["sample_count"] == 2
    assert report["result"]["average_latency_ms"] == 15.0
    assert report["result"]["anomaly_detected"] is False
    assert report["result"]["quality"] == "nominal"

    # generated_at must be a valid timezone-aware timestamp.
    from datetime import datetime

    generated_at = datetime.fromisoformat(report["generated_at"])
    assert generated_at.tzinfo is not None


def test_build_report_rejects_invalid_job_id(valid_data):
    invalid_data = valid_data.model_copy(update={"job_id": "invalid-123"})

    with pytest.raises(ValueError, match="Invalid job_id"):
        report_main.build_report(invalid_data)


def test_build_report_rejects_inconsistent_measurement_id(valid_data):
    invalid_result = valid_data.result.model_copy(
        update={"measurement_id": "m-different"}
    )
    invalid_data = valid_data.model_copy(update={"result": invalid_result})

    with pytest.raises(ValueError, match="Inconsistent measurement_id"):
        report_main.build_report(invalid_data)


# Successful processing


def test_process_event_stores_report_and_completes_job(
    monkeypatch,
    redis_client,
    s3_client,
    valid_data,
    valid_event,
):
    stored_reports = []

    def fake_put_json(bucket, key, data, client):
        stored_reports.append(
            {
                "bucket": bucket,
                "key": key,
                "data": data,
                "client": client,
            }
        )

    monkeypatch.setattr(report_main.storage, "put_json", fake_put_json)

    report_id = report_main.process_event(
        valid_event,
        valid_data,
        redis_client,
        s3_client,
    )

    assert report_id == "r-a1b2"
    assert len(stored_reports) == 1

    stored = stored_reports[0]

    assert stored["bucket"] == Buckets.REPORTS
    assert stored["key"] == storage.report_key("r-a1b2")
    assert stored["client"] is s3_client

    assert stored["data"]["report_id"] == "r-a1b2"
    assert stored["data"]["job_id"] == "job-123"
    assert stored["data"]["measurement_id"] == "m-a1b2"
    assert stored["data"]["result"]["average_latency_ms"] == 15.0

    # Redis stores the report reference and final status, not the result.
    assert redis_client.hgetall(JOB_KEY) == {
        "measurement_id": "m-a1b2",
        "report_id": "r-a1b2",
        "status": JobStatus.COMPLETED.value,
    }


# Invalid events and jobs


def test_process_event_rejects_invalid_job_id(
    monkeypatch,
    redis_client,
    s3_client,
    valid_data,
    valid_event,
):
    invalid_data = valid_data.model_copy(
        update={"job_id": "invalid-123"}
    )

    def unexpected_put_json(**kwargs):
        pytest.fail("put_json must not be called for an invalid job_id")

    monkeypatch.setattr(report_main.storage, "put_json", unexpected_put_json)

    with pytest.raises(ValueError, match="Invalid job_id"):
        report_main.process_event(
            valid_event,
            invalid_data,
            redis_client,
            s3_client,
        )

    # The existing job must remain unchanged.
    job = redis_client.hgetall(JOB_KEY)
    assert job["status"] == JobStatus.ANALYZED.value
    assert "report_id" not in job


def test_process_event_drops_unknown_job(
    monkeypatch,
    redis_client,
    s3_client,
    valid_data,
    valid_event,
):
    unknown_job_data = valid_data.model_copy(
        update={"job_id": "job-unknown"}
    )

    def unexpected_put_json(**kwargs):
        pytest.fail("No report should be stored for an unknown job")

    monkeypatch.setattr(report_main.storage, "put_json", unexpected_put_json)

    with pytest.raises(JobNotFound):
        report_main.process_event(
            valid_event,
            unknown_job_data,
            redis_client,
            s3_client,
        )

    assert not redis_client.exists("job:job-unknown")


# Garage storage failure


def test_process_event_handles_storage_failure(
    monkeypatch,
    redis_client,
    s3_client,
    valid_data,
    valid_event,
):
    def failing_put_json(**kwargs):
        raise RuntimeError("Garage is unavailable")

    monkeypatch.setattr(report_main.storage, "put_json", failing_put_json)

    with pytest.raises(report_main.ReportStorageError):
        report_main.process_event(
            valid_event,
            valid_data,
            redis_client,
            s3_client,
        )

    # The failure is recorded, but no report reference is written.
    job = redis_client.hgetall(JOB_KEY)
    assert job["status"] == JobStatus.FAILED_REPORT_STORAGE.value
    assert "report_id" not in job


# Redis failure after successful Garage write


def test_process_event_propagates_redis_failure_after_storage(
    monkeypatch,
    redis_client,
    s3_client,
    valid_data,
    valid_event,
):
    stored_reports = []

    def fake_put_json(bucket, key, data, client):
        stored_reports.append(data)

    def failing_complete_job(*args, **kwargs):
        raise RuntimeError("Redis is unavailable")

    monkeypatch.setattr(report_main.storage, "put_json", fake_put_json)
    monkeypatch.setattr(
        report_main,
        "complete_job_with_report",
        failing_complete_job,
    )

    with pytest.raises(RuntimeError, match="Redis is unavailable"):
        report_main.process_event(
            valid_event,
            valid_data,
            redis_client,
            s3_client,
        )

    # Garage succeeded, but the Redis update did not.
    # A redelivery can overwrite the same object and retry the update.
    assert len(stored_reports) == 1
    assert stored_reports[0]["report_id"] == "r-a1b2"

    job = redis_client.hgetall(JOB_KEY)
    assert job["status"] == JobStatus.ANALYZED.value
    assert "report_id" not in job


# Duplicate event / idempotency


def test_process_event_is_idempotent_for_duplicate_delivery(
    monkeypatch,
    redis_client,
    s3_client,
    valid_data,
    valid_event,
):
    stored_reports = []

    def fake_put_json(bucket, key, data, client):
        stored_reports.append(
            {
                "bucket": bucket,
                "key": key,
                "data": data,
            }
        )

    monkeypatch.setattr(report_main.storage, "put_json", fake_put_json)

    # Simulate the Broker delivering the same event twice.
    report_main.process_event(
        valid_event, valid_data, redis_client, s3_client
    )
    report_main.process_event(
        valid_event, valid_data, redis_client, s3_client
    )

    assert len(stored_reports) == 2

    # Both deliveries overwrite the same Garage object.
    assert stored_reports[0]["bucket"] == stored_reports[1]["bucket"]
    assert stored_reports[0]["key"] == stored_reports[1]["key"]
    assert stored_reports[0]["key"] == storage.report_key("r-a1b2")

    # The report identity and analysis result remain the same.
    assert stored_reports[0]["data"]["report_id"] == "r-a1b2"
    assert stored_reports[1]["data"]["report_id"] == "r-a1b2"
    assert stored_reports[0]["data"]["result"] == stored_reports[1]["data"]["result"]

    # generated_at may differ because the report is rebuilt on redelivery.
    assert redis_client.hgetall(JOB_KEY) == {
        "measurement_id": "m-a1b2",
        "report_id": "r-a1b2",
        "status": JobStatus.COMPLETED.value,
    }


def test_new_analysis_of_same_measurement_overwrites_report(
    monkeypatch,
    redis_client,
    s3_client,
    valid_data,
    valid_event,
):
    stored_reports = {}

    def fake_put_json(bucket, key, data, client):
        stored_reports[(bucket, key)] = data

    monkeypatch.setattr(report_main.storage, "put_json", fake_put_json)

    # A second job analyzes the same measurement.
    redis_client.hset(
        "job:job-456",
        mapping={
            "measurement_id": "m-a1b2",
            "status": JobStatus.ANALYZED.value,
        },
    )

    second_data = valid_data.model_copy(
        update={
            "job_id": "job-456",
            "result": valid_data.result.model_copy(
                update={"average_latency_ms": 25.0}
            ),
        }
    )

    report_main.process_event(
        valid_event, valid_data, redis_client, s3_client
    )
    report_main.process_event(
        {"id": "event-456"}, second_data, redis_client, s3_client
    )

    # There is still only one object for this measurement.
    report_key = (Buckets.REPORTS, storage.report_key("r-a1b2"))
    assert list(stored_reports) == [report_key]

    # The latest analysis overwrote the previous report.
    assert stored_reports[report_key]["job_id"] == "job-456"
    assert stored_reports[report_key]["result"]["average_latency_ms"] == 25.0

    assert redis_client.hgetall("job:job-456")["report_id"] == "r-a1b2"
    assert redis_client.hgetall("job:job-456")["status"] == JobStatus.COMPLETED.value


# HTTP endpoint


def test_handle_returns_204_on_success(
    monkeypatch,
    client,
    redis_client,
    s3_client,
    valid_data,
    valid_event,
):
    monkeypatch.setattr(
        report_main.events,
        "parse",
        lambda **kwargs: (valid_event, valid_data),
    )
    monkeypatch.setattr(report_main, "get_redis", lambda: redis_client)
    monkeypatch.setattr(report_main, "get_s3", lambda: s3_client)
    monkeypatch.setattr(report_main.storage, "put_json", lambda **kwargs: None)

    response = client.post("/", content=b"event body")

    assert response.status_code == 204
    assert redis_client.hgetall(JOB_KEY)["status"] == JobStatus.COMPLETED.value


def test_handle_returns_204_for_malformed_event(
    monkeypatch,
    client,
):
    def raise_malformed_event(**kwargs):
        raise events.MalformedEvent("Invalid CloudEvent")

    monkeypatch.setattr(
        report_main.events,
        "parse",
        raise_malformed_event,
    )

    response = client.post("/", content=b"invalid event")

    assert response.status_code == 204


def test_handle_returns_204_for_unknown_job(
    monkeypatch,
    client,
    redis_client,
    s3_client,
    valid_data,
    valid_event,
):
    unknown_job_data = valid_data.model_copy(
        update={"job_id": "job-unknown"}
    )

    monkeypatch.setattr(
        report_main.events,
        "parse",
        lambda **kwargs: (valid_event, unknown_job_data),
    )
    monkeypatch.setattr(report_main, "get_redis", lambda: redis_client)
    monkeypatch.setattr(report_main, "get_s3", lambda: s3_client)

    response = client.post("/", content=b"event body")

    assert response.status_code == 204
    assert not redis_client.exists("job:job-unknown")


def test_handle_returns_500_on_garage_failure(
    monkeypatch,
    client,
    redis_client,
    s3_client,
    valid_data,
    valid_event,
):
    monkeypatch.setattr(
        report_main.events,
        "parse",
        lambda **kwargs: (valid_event, valid_data),
    )
    monkeypatch.setattr(report_main, "get_redis", lambda: redis_client)
    monkeypatch.setattr(report_main, "get_s3", lambda: s3_client)

    def failing_put_json(**kwargs):
        raise RuntimeError("Garage is unavailable")

    monkeypatch.setattr(report_main.storage, "put_json", failing_put_json)

    response = client.post("/", content=b"event body")

    assert response.status_code == 500
    assert redis_client.hgetall(JOB_KEY)["status"] == JobStatus.FAILED_REPORT_STORAGE.value


def test_handle_returns_500_on_redis_failure(
    monkeypatch,
    client,
    redis_client,
    s3_client,
    valid_data,
    valid_event,
):
    monkeypatch.setattr(
        report_main.events,
        "parse",
        lambda **kwargs: (valid_event, valid_data),
    )
    monkeypatch.setattr(report_main, "get_redis", lambda: redis_client)
    monkeypatch.setattr(report_main, "get_s3", lambda: s3_client)
    monkeypatch.setattr(report_main.storage, "put_json", lambda **kwargs: None)

    def failing_complete_job(*args, **kwargs):
        raise RuntimeError("Redis is unavailable")

    monkeypatch.setattr(
        report_main,
        "complete_job_with_report",
        failing_complete_job,
    )

    response = client.post("/", content=b"event body")

    assert response.status_code == 500


def test_handle_returns_204_on_invalid_job_transition(
    monkeypatch,
    client,
    redis_client,
    s3_client,
    valid_data,
    valid_event,
):
    # STORED is not a valid source state for completing a report.
    redis_client.hset(
        JOB_KEY,
        "status",
        JobStatus.STORED.value,
    )

    monkeypatch.setattr(
        report_main.events,
        "parse",
        lambda **kwargs: (valid_event, valid_data),
    )
    monkeypatch.setattr(report_main, "get_redis", lambda: redis_client)
    monkeypatch.setattr(report_main, "get_s3", lambda: s3_client)
    monkeypatch.setattr(report_main.storage, "put_json", lambda **kwargs: None)

    response = client.post("/", content=b"event body")

    assert response.status_code == 204
    assert redis_client.hgetall(JOB_KEY)["status"] == JobStatus.STORED.value

def test_process_event_rejects_measurement_mismatch(
    monkeypatch,
    redis_client,
    s3_client,
    valid_data,
    valid_event,
):
    mismatched_result = valid_data.result.model_copy(
        update={"measurement_id": "m-other"}
    )

    mismatched_data = valid_data.model_copy(
        update={
            "measurement_id": "m-other",
            "result": mismatched_result,
        }
    )

    def unexpected_put_json(**kwargs):
        pytest.fail("Report must not be stored for mismatched measurement")

    monkeypatch.setattr(
        report_main.storage,
        "put_json",
        unexpected_put_json,
    )

    with pytest.raises(ValueError, match="Measurement ID mismatch"):
        report_main.process_event(
            valid_event,
            mismatched_data,
            redis_client,
            s3_client,
        )

    job = redis_client.hgetall(JOB_KEY)
    assert job["measurement_id"] == "m-a1b2"
    assert job["status"] == JobStatus.ANALYZED.value
    assert "report_id" not in job
    
def test_process_event_retries_after_report_storage_failure(
    monkeypatch,
    redis_client,
    s3_client,
    valid_data,
    valid_event,
):
    attempts = 0

    def flaky_put_json(bucket, key, data, client):
        nonlocal attempts
        attempts += 1

        if attempts == 1:
            raise RuntimeError("Garage temporarily unavailable")

    monkeypatch.setattr(
        report_main.storage,
        "put_json",
        flaky_put_json,
    )

    # First delivery fails.
    with pytest.raises(report_main.ReportStorageError):
        report_main.process_event(
            valid_event,
            valid_data,
            redis_client,
            s3_client,
        )

    assert redis_client.hgetall(JOB_KEY)["status"] == (
        JobStatus.FAILED_REPORT_STORAGE.value
    )

    # Second delivery succeeds.
    report_main.process_event(
        valid_event,
        valid_data,
        redis_client,
        s3_client,
    )

    assert attempts == 2

    job = redis_client.hgetall(JOB_KEY)
    assert job["status"] == JobStatus.COMPLETED.value
    assert job["report_id"] == "r-a1b2"