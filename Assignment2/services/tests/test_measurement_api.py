"""Unit tests for the measurement API (#141-#147).

The app runs in-process with FastAPI's TestClient. Redis is fakeredis, Garage is
an in-memory fake that only allows reads, and emit() is replaced by a recorder.
"""

from __future__ import annotations

import csv
import io
import json

import fakeredis
import pytest
from botocore.exceptions import ClientError, EndpointConnectionError
from cloudevents.conversion import to_binary
from fastapi.testclient import TestClient

from aic_common.events import EmitError, build_event
from measurement_api import models
from measurement_api.main import app, get_emitter, get_redis, get_s3

MEASUREMENT = {"source_host": "h1", "target_host": "h2", "metric": "latency",
               "values_ms": [10, 11, 9, 45, 12], "unit": "ms", "timestamp": "2026-01-01T12:00:00Z"}
ANALYSIS = {"analysis": "latency_summary", "threshold_ms": 30}

STORED_ID, OLD_JOB_ID, REPORT_ID = "m-5afe", "job-old", "r-5afe"
STORED_PATH = f"/measurements/{STORED_ID}/analyze"
META = {"source_host": "h1", "target_host": "h2", "metric": "latency", "timestamp": "2026-01-01T09:30:00Z",
        "object_key": f"h1-h2/{STORED_ID}.json", "object_path": f"measurements/h1-h2/{STORED_ID}.json",
        "status": "stored"}
RESULT = {"measurement_id": STORED_ID, "metric": "latency", "sample_count": 5, "average_latency_ms": 17.4,
          "max_latency_ms": 45, "packet_loss_percent": 2.0, "anomaly_detected": True, "quality": "critical"}
REPORT = {"report_id": REPORT_ID, "job_id": OLD_JOB_ID, "measurement_id": STORED_ID,
          "measurement_timestamp": "2026-01-01T09:30:00Z", "generated_at": "2026-01-01T09:30:03Z",
          "result": RESULT}


class EmitRecorder:
    """Replaces emit(): serializes like the real one and records the job as it
    was in Redis at the moment of the call."""

    def __init__(self, redis_client, error=None):
        self.redis, self.error, self.calls = redis_client, error, []

    def __call__(self, event_type, source, data, **kwargs):
        headers, body = to_binary(build_event(event_type, source, data))
        self.calls.append({"type": headers["ce-type"], "source": headers["ce-source"], "data": json.loads(body),
                           "job_at_emit": self.redis.hgetall(f"job:{data.job_id}")})
        if self.error:
            raise self.error
        return headers["ce-id"]


class FakeS3:
    """Garage with get_object only; any other call (a write) fails the test."""

    def __init__(self):
        self.objects, self.calls, self.error = {}, [], None

    def get_object(self, Bucket, Key):
        self.calls.append((Bucket, Key))
        if self.error:
            raise self.error
        if (Bucket, Key) not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": io.BytesIO(json.dumps(self.objects[(Bucket, Key)]).encode())}

    def __getattr__(self, name):
        raise AssertionError(f"unexpected S3 call: {name}")


@pytest.fixture
def redis_client():
    return fakeredis.FakeRedis(decode_responses=True)


@pytest.fixture
def emitter(redis_client):
    return EmitRecorder(redis_client)


@pytest.fixture
def s3():
    return FakeS3()


@pytest.fixture
def client(redis_client, emitter, s3):
    app.dependency_overrides.update({get_redis: lambda: redis_client, get_emitter: lambda: emitter,
                                     get_s3: lambda: s3})
    yield TestClient(app)
    app.dependency_overrides.clear()


def add_job(redis_client, job_id=OLD_JOB_ID, **fields):
    redis_client.hset(f"job:{job_id}", mapping={"measurement_id": STORED_ID, "status": "completed", **fields})


def snapshot(redis_client):
    return {key: redis_client.hgetall(key) for key in redis_client.keys()}


def assert_error(response, status, message=None):
    assert response.status_code == status, response.text
    assert set(response.json()) == {"error"}
    if message:
        assert response.json()["error"] == message


def assert_rejected(response, redis_client, emitter, status=400):
    assert_error(response, status)
    assert redis_client.keys("job:*") == []
    assert emitter.calls == []


def assert_queued_then_emitted(response, emitter):
    """202, and the job was already queued in Redis when emit() ran."""
    assert response.status_code == 202, response.text
    ack = response.json()
    assert ack["status"] == "queued"
    (call,) = emitter.calls
    assert call["job_at_emit"] == {"measurement_id": ack["measurement_id"], "status": "queued"}
    assert call["source"] == "/measurement-api"
    return ack, call


def test_health(client):
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "UP", "service": "measurement-api"}


# Validation (#141)


@pytest.mark.parametrize("body, message", [
    ({}, "source_host: Field required"),
    ({k: v for k, v in MEASUREMENT.items() if k != "target_host"}, "target_host: Field required"),
    ({**MEASUREMENT, "values_ms": []}, "values_ms: invalid value"),
], ids=["empty", "missing-field", "no-samples"])
def test_invalid_body_is_400_without_a_job(client, redis_client, emitter, body, message):
    response = client.post("/measurements", json=body)
    assert_rejected(response, redis_client, emitter)
    assert response.json() == {"error": message}  # no job_id


@pytest.mark.parametrize("path, body", [("/measurements/analyze", MEASUREMENT), (STORED_PATH, {})])
def test_analysis_is_required_for_b_and_c(client, redis_client, emitter, path, body):
    response = client.post(path, json=body)
    assert_rejected(response, redis_client, emitter)
    assert response.json()["error"] == "analysis: Field required"


@pytest.mark.parametrize("threshold", [25.5, 0, True])
def test_invalid_threshold_is_400(client, redis_client, emitter, threshold):
    body = {**MEASUREMENT, "analysis": "latency_summary", "threshold_ms": threshold}
    assert_rejected(client.post("/measurements/analyze", json=body), redis_client, emitter)


def test_malformed_json_is_400(client, redis_client, emitter):
    response = client.post("/measurements", content=b"{x", headers={"Content-Type": "application/json"})
    assert_rejected(response, redis_client, emitter)
    assert response.json()["error"] == "invalid JSON"


def test_values_alias_arrival_time_and_default_threshold(client, emitter, monkeypatch):
    monkeypatch.setattr(models, "utc_now", lambda: "2026-11-19T18:00:00Z")
    body = {"source_host": "h1", "target_host": "h2", "metric": "latency", "values": [10, 11],
            "analysis": "latency_summary"}

    client.post("/measurements/analyze", json=body)

    data = emitter.calls[0]["data"]
    assert data["payload"]["values"] == [10, 11]
    assert data["timestamp"] == "2026-11-19T18:00:00Z"
    assert data["threshold_ms"] == 30


# Write workflows A, B (#142), C (#143)


def test_workflow_a_emits_measurement_created(client, emitter):
    ack, call = assert_queued_then_emitted(client.post("/measurements", json={**MEASUREMENT, **ANALYSIS}), emitter)

    assert call["type"] == "measurement.created"
    assert call["data"] == {
        "job_id": ack["job_id"],
        "measurement_id": ack["measurement_id"],
        "timestamp": "2026-01-01T12:00:00Z",
        "payload": {"source_host": "h1", "target_host": "h2", "metric": "latency",
                    "values": [10, 11, 9, 45, 12], "unit": "ms"},
        "analyze_after": False,  # analysis and threshold_ms sent by the client are dropped
    }


def test_workflow_b_requests_the_analysis_and_keeps_packet_counts(client, emitter):
    body = {**MEASUREMENT, **ANALYSIS, "packets_sent": 10, "packets_received": 0}

    _, call = assert_queued_then_emitted(client.post("/measurements/analyze", json=body), emitter)

    data = call["data"]
    assert call["type"] == "measurement.created"
    assert (data["analyze_after"], data["analysis"], data["threshold_ms"]) == (True, "latency_summary", 30)
    assert (data["payload"]["packets_sent"], data["payload"]["packets_received"]) == (10, 0)


def test_workflow_c_sends_object_key_for_a_new_job(client, redis_client, emitter):
    redis_client.hset(f"meas:{STORED_ID}", mapping=META)
    add_job(redis_client)

    response = client.post(STORED_PATH, json={"analysis": "latency_summary", "threshold_ms": 25})

    ack, call = assert_queued_then_emitted(response, emitter)
    assert call["type"] == "measurement.analysis.requested"
    assert call["data"] == {"job_id": ack["job_id"], "measurement_id": STORED_ID, "timestamp": META["timestamp"],
                            "object_key": META["object_key"], "analysis": "latency_summary", "threshold_ms": 25}
    assert ack["job_id"] != OLD_JOB_ID
    assert redis_client.hgetall(f"meas:{STORED_ID}") == META


def test_workflow_c_unknown_measurement_is_404_before_a_job(client, redis_client, emitter):
    response = client.post("/measurements/m-unknown/analyze", json={"analysis": "latency_summary"})
    assert_rejected(response, redis_client, emitter, status=404)


@pytest.mark.parametrize("path, body", [
    ("/measurements", MEASUREMENT),
    ("/measurements/analyze", {**MEASUREMENT, **ANALYSIS}),
    (STORED_PATH, ANALYSIS),
], ids=["A", "B", "C"])
def test_rejected_event_is_503_and_rolls_back_the_job(client, redis_client, path, body):
    redis_client.hset(f"meas:{STORED_ID}", mapping=META)
    add_job(redis_client)
    before = snapshot(redis_client)
    failing = EmitRecorder(redis_client, error=EmitError("broker said 500"))
    app.dependency_overrides[get_emitter] = lambda: failing

    assert_error(client.post(path, json=body), 503, "event broker unavailable")
    assert failing.calls[0]["job_at_emit"]["status"] == "queued"
    assert snapshot(redis_client) == before


# Reads (#144, #145, #146)


@pytest.mark.parametrize("path", ["/jobs/job-unknown", "/measurements/m-unknown", "/reports/r-unknown"])
def test_unknown_id_is_404(client, path):
    assert_error(client.get(path), 404)


def test_report_lookup_by_measurement_id_is_404(client, s3):
    # storage.report_key() would map m-5afe to r-5afe.json; the API must not.
    s3.objects[("reports", f"{REPORT_ID}.json")] = REPORT
    assert_error(client.get(f"/reports/{STORED_ID}"), 404, "report not found")
    assert s3.calls == []


@pytest.mark.parametrize("fields", [{}, {"report_id": REPORT_ID}], ids=["workflow-a", "report-missing"])
def test_job_without_a_readable_report_has_no_report_id_or_result(client, redis_client, fields):
    # Workflow A never gets a report; a report_id whose object is gone is left out too.
    add_job(redis_client, **fields)
    assert client.get(f"/jobs/{OLD_JOB_ID}").json() == {
        "job_id": OLD_JOB_ID, "measurement_id": STORED_ID, "status": "completed"}


def test_completed_job_joins_the_result_from_its_report(client, redis_client, s3):
    add_job(redis_client, report_id=REPORT_ID)
    s3.objects[("reports", f"{REPORT_ID}.json")] = REPORT

    assert client.get(f"/jobs/{OLD_JOB_ID}").json() == {
        "job_id": OLD_JOB_ID, "measurement_id": STORED_ID, "status": "completed",
        "report_id": REPORT_ID, "result": RESULT}
    assert "result" not in redis_client.hgetall(f"job:{OLD_JOB_ID}")


def test_object_store_outage_is_503_not_404(client, redis_client, s3):
    add_job(redis_client, report_id=REPORT_ID)
    s3.error = EndpointConnectionError(endpoint_url="http://garage:3900")

    assert_error(client.get(f"/jobs/{OLD_JOB_ID}"), 503, "object store unavailable")
    assert_error(client.get(f"/reports/{REPORT_ID}"), 503, "object store unavailable")


def test_redis_outage_is_503(client):
    server = fakeredis.FakeServer()
    server.connected = False  # every command raises ConnectionError
    app.dependency_overrides[get_redis] = lambda: fakeredis.FakeRedis(server=server)

    assert_error(client.get(f"/jobs/{OLD_JOB_ID}"), 503, "job store unavailable")
    assert_error(client.post("/measurements", json=MEASUREMENT), 503, "job store unavailable")


def test_measurement_returns_the_seven_contract_fields(client, redis_client):
    redis_client.hset(f"meas:{STORED_ID}", mapping={**META, "values": "[10, 11]"})

    body = client.get(f"/measurements/{STORED_ID}").json()

    # Exactly these keys: object_key and the stored samples are never returned.
    assert set(body) == {"measurement_id", "source_host", "target_host", "metric", "timestamp", "object_path",
                         "status"}
    assert body["object_path"] == f"measurements/{META['object_key']}"
    assert STORED_ID in body["object_path"]


def test_report_as_json_and_as_csv(client, s3):
    s3.objects[("reports", f"{REPORT_ID}.json")] = REPORT

    assert client.get(f"/reports/{REPORT_ID}").json() == REPORT

    response = client.get(f"/reports/{REPORT_ID}?format=csv")
    assert response.headers["content-type"].startswith("text/csv")
    assert len(response.text.splitlines()) == 2
    (row,) = csv.DictReader(io.StringIO(response.text))
    assert row == {key: str(value).lower() if isinstance(value, bool) else str(value) for key, value in RESULT.items()}
    assert s3.calls == [("reports", f"{REPORT_ID}.json")] * 2  # reads only, the CSV is never stored


def test_unsupported_format_is_400(client, s3):
    assert_error(client.get(f"/reports/{REPORT_ID}?format=xml"), 400, "format: invalid value")
    assert s3.calls == []
