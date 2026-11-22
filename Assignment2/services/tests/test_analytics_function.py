"""Tests for the analytics consumer"""

import json
from functools import partial
from unittest.mock import MagicMock

import boto3
import fakeredis
import httpx
import pytest
import redis
from cloudevents.conversion import to_binary
from fastapi.testclient import TestClient
from moto import mock_aws

from aic_common import events, storage
from aic_common.contract import Buckets, EventSources, EventTypes
from analytics_function import main as analytics_main


BROKER_URL = "http://broker.test/default/default"

RAW = {
    "measurement_id": "m-001",
    "source_host": "h1",
    "target_host": "h2",
    "metric": "latency",
    "values": [10, 11, 9, 45, 12],
    "unit": "ms",
    "timestamp": "2026-01-01T12:00:00Z",
    "packets_sent": 5,
    "packets_received": 5,
}

REQUEST = events.AnalysisRequested(
    job_id="job-001",
    measurement_id="m-001",
    timestamp="2026-01-01T12:00:00Z",
    object_key="h1-h2/m-001.json",
    analysis="latency_summary",
    threshold_ms=30,
)


def make_event(data=REQUEST, source=EventSources.STORAGE_FUNCTION):
    event = events.build_event(EventTypes.ANALYSIS_REQUESTED, source, data)
    return to_binary(event)


def post(client, event):
    headers, body = event
    return client.post("/", headers=headers, content=body)


@pytest.fixture
def redis_client():
    client = fakeredis.FakeRedis(decode_responses=True)
    client.hset("job:job-001", mapping={"measurement_id": "m-001", "status": "stored"})
    return client


@pytest.fixture
def s3_client(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=Buckets.MEASUREMENTS)
        yield client


@pytest.fixture
def stored(s3_client):
    """A measurement as the storage function leaves it."""
    storage.put_json(Buckets.MEASUREMENTS, REQUEST.object_key, RAW, client=s3_client)


@pytest.fixture
def sent(monkeypatch, redis_client):
    """The events the broker received, each with the job status at that moment."""
    received = []

    def handler(request):
        received.append((request, redis_client.hget("job:job-001", "status")))
        return httpx.Response(202)

    broker = httpx.Client(transport=httpx.MockTransport(handler))
    monkeypatch.setattr(events, "emit", partial(events.emit, broker_url=BROKER_URL, client=broker))
    return received


@pytest.fixture
def client(monkeypatch, redis_client, s3_client, sent):
    monkeypatch.setattr(analytics_main, "get_redis", lambda: redis_client)
    monkeypatch.setattr(analytics_main, "get_s3", lambda: s3_client)
    return TestClient(analytics_main.app)


# ---------------------------------------------------------
# Successful analysis
# ---------------------------------------------------------

def test_workflow_b_emits_analysis_completed(client, redis_client, sent, stored, caplog):
    caplog.set_level("INFO", logger="aic-events")
    headers, body = make_event()

    assert post(client, (headers, body)).status_code == 204

    [(request, status)] = sent
    assert status == "analyzed"  # status first, then emit
    assert request.headers["ce-type"] == "analysis.completed"
    assert request.headers["ce-source"] == "/analytics-function"
    assert json.loads(request.content) == {
        "job_id": "job-001",
        "measurement_id": "m-001",
        "timestamp": "2026-01-01T12:00:00Z",
        "result": {
            "measurement_id": "m-001",
            "metric": "latency",
            "unit": "ms",
            "sample_count": 5,
            "average_latency_ms": 17.4,
            "min_latency_ms": 9,
            "max_latency_ms": 45,
            "jitter_ms": 18.0,
            "packet_loss_percent": 0.0,
            "threshold_ms": 30,
            "anomaly_detected": True,
            "quality": "critical",
        },
    }
    assert redis_client.hgetall("job:job-001") == {"measurement_id": "m-001", "status": "analyzed"}
    assert f"incoming_id={headers['ce-id']}" in caplog.text


def test_workflow_c_goes_from_queued_to_analyzed(client, redis_client, sent, stored):
    redis_client.hset("job:job-001", "status", "queued")
    data = REQUEST.model_copy(update={"threshold_ms": 50})

    assert post(client, make_event(data, EventSources.MEASUREMENT_API)).status_code == 204

    [(request, status)] = sent
    assert status == "analyzed"
    assert json.loads(request.content)["result"]["threshold_ms"] == 50


# ---------------------------------------------------------
# Permanent failures: 204, no retry
# ---------------------------------------------------------

def test_missing_object_sets_failed_analysis(client, redis_client, sent):
    assert post(client, make_event()).status_code == 204

    assert redis_client.hget("job:job-001", "status") == "failed_analysis"
    [(request, _)] = sent
    assert request.headers["ce-type"] == "measurement.failed"
    assert json.loads(request.content)["stage"] == "analytics"


def test_unknown_job_is_dropped(client, redis_client, sent, stored):
    data = REQUEST.model_copy(update={"job_id": "job-404"})

    assert post(client, make_event(data)).status_code == 204
    assert not redis_client.exists("job:job-404")
    assert sent == []


def test_malformed_event_is_acknowledged(client, redis_client, sent):
    headers, _ = make_event()

    assert post(client, (headers, b'{"job_id": "job-001"}')).status_code == 204
    assert redis_client.hget("job:job-001", "status") == "stored"
    assert sent == []


# ---------------------------------------------------------
# Transient failures: 503, the broker retries
# ---------------------------------------------------------

def test_garage_outage_asks_for_retry(client, redis_client, monkeypatch):
    monkeypatch.setattr(storage, "get_json", MagicMock(side_effect=storage.StorageError("down")))

    assert post(client, make_event()).status_code == 503
    assert redis_client.hget("job:job-001", "status") == "stored"


def test_redis_outage_asks_for_retry(client, monkeypatch, sent, stored):
    broken = MagicMock()
    broken.eval.side_effect = redis.ConnectionError("down")
    monkeypatch.setattr(analytics_main, "get_redis", lambda: broken)

    assert post(client, make_event()).status_code == 503
    assert sent == []


def test_broker_outage_asks_for_retry(client, monkeypatch, stored):
    monkeypatch.setattr(events, "emit", MagicMock(side_effect=events.EmitError("down")))

    assert post(client, make_event()).status_code == 503


# ---------------------------------------------------------
# Redelivery
# ---------------------------------------------------------

def test_redelivery_while_analyzed_emits_the_same_result_again(client, sent, stored):
    event = make_event()
    post(client, event)
    post(client, event)

    [(first, _), (second, _)] = sent
    assert first.content == second.content


def test_redelivery_after_completed_is_skipped(client, redis_client, sent, stored):
    redis_client.hset("job:job-001", "status", "completed")

    assert post(client, make_event()).status_code == 204
    assert redis_client.hget("job:job-001", "status") == "completed"
    assert sent == []
