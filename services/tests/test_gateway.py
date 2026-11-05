from __future__ import annotations

import csv
import io
import json
import logging
import re
from types import SimpleNamespace

from botocore.exceptions import ClientError, EndpointConnectionError
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from aic_common.contract import (
    JOB_PREFIX,
    MEASUREMENT_PREFIX,
    REPORT_PREFIX,
    Buckets,
    JobStatus,
    Queues,
)
from aic_common.s3 import report_key
from api_gateway.main import app, get_job_store, get_object_store, get_publisher
from api_gateway.models import MeasurementIn
from api_gateway.report_csv import render_csv
from test_gateway_jobs import FakeJobStore, FakePublisher


client = TestClient(app)


@pytest.fixture
def fakes():
    """Replace Redis and RabbitMQ with the in-memory fakes for one test."""
    store = FakeJobStore()
    publisher = FakePublisher(store)
    app.dependency_overrides[get_job_store] = lambda: store
    app.dependency_overrides[get_publisher] = lambda: publisher
    yield store, publisher
    app.dependency_overrides.clear()


class FakeS3:
    """Read-only object store. Every call except get_object fails the request.

    put_object, upload_fileobj, delete_object, ... are recorded in `calls` and
    raise AssertionError. Missing objects answer like S3 (NoSuchKey); `error`
    simulates Garage being unreachable.
    """

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.calls: list[tuple[str, str, str]] = []
        self.error: Exception | None = None

    def add_report(self, report: dict) -> None:
        key = (Buckets.REPORTS, report_key(report["report_id"]))
        self.objects[key] = json.dumps(report).encode()

    def get_object(self, Bucket: str, Key: str) -> dict:
        self.calls.append(("get_object", Bucket, Key))
        if self.error is not None:
            raise self.error
        if (Bucket, Key) not in self.objects:
            raise ClientError(
                {"Error": {"Code": "NoSuchKey"}, "ResponseMetadata": {"HTTPStatusCode": 404}},
                "GetObject",
            )
        return {"Body": io.BytesIO(self.objects[(Bucket, Key)])}

    def __getattr__(self, name: str):
        # Only reached for methods FakeS3 does not define, i.e. everything but reads.
        if name.startswith("_"):
            raise AttributeError(name)

        def write(*args, **kwargs) -> None:
            self.calls.append((name, kwargs.get("Bucket"), kwargs.get("Key")))
            raise AssertionError(f"the gateway must never call S3 {name}")

        return write


@pytest.fixture
def s3(fakes):
    """A FakeS3 injected as the gateway's object store (needs the fakes)."""
    fake = FakeS3()
    app.dependency_overrides[get_object_store] = lambda: fake
    return fake


def assert_read_only(store: FakeJobStore, s3: FakeS3 | None = None) -> None:
    assert {command for command, _ in store.client.calls} <= {"exists", "hgetall"}
    if s3 is not None:
        assert {call[0] for call in s3.calls} <= {"get_object"}


# The result example of CONTRACT.md §2.3, as the report service stores it.
CONTRACT_RESULT = {
    "measurement_id": "m-001",
    "metric": "latency",
    "unit": "ms",
    "sample_count": 5,
    "average_latency_ms": 17.4,
    "min_latency_ms": 9,
    "max_latency_ms": 45,
    "jitter_ms": 18.0,
    "threshold_ms": 30,
    "anomaly_detected": True,
    "quality": "critical",
}
REPORT = {
    "report_id": f"{REPORT_PREFIX}001",
    "job_id": f"{JOB_PREFIX}001",
    "measurement_id": f"{MEASUREMENT_PREFIX}001",
    "result": CONTRACT_RESULT,
}


VALID_MEASUREMENT = {
    "source_host": "h1",
    "target_host": "h2",
    "metric": "latency",
    "values_ms": [10, 11],
}


def assert_bad_request(response) -> None:
    assert response.status_code == 400
    assert set(response.json()) == {"error"}


def test_health() -> None:
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "UP", "service": "api-gateway"}


def assert_accepted(response) -> dict:
    assert response.status_code == 202
    body = response.json()
    assert set(body) == {"job_id", "measurement_id", "status"}
    assert body["job_id"].startswith(JOB_PREFIX)
    assert body["measurement_id"].startswith(MEASUREMENT_PREFIX)
    assert body["status"] == "queued"
    return body


# Workflow A: POST /measurements


def test_workflow_a_is_accepted_with_queued_job(fakes) -> None:
    store, publisher = fakes

    body = assert_accepted(client.post("/measurements", json=VALID_MEASUREMENT))

    assert store.jobs == {
        f"job:{body['job_id']}": {
            "measurement_id": body["measurement_id"],
            "status": "queued",
        }
    }
    assert len(publisher.published) == 1


def test_workflow_a_publishes_the_full_measurement(fakes) -> None:
    _, publisher = fakes
    full = {
        **VALID_MEASUREMENT,
        "unit": "ms",
        "timestamp": "2026-01-01T12:00:00Z",
        "packets_sent": 5,
        "packets_received": 4,
    }

    body = assert_accepted(client.post("/measurements", json=full))

    queue, message = publisher.published[0]
    assert queue == Queues.MEASUREMENT_CREATED
    assert message == {
        "job_id": body["job_id"],
        "measurement_id": body["measurement_id"],
        "source_host": "h1",
        "target_host": "h2",
        "metric": "latency",
        "values_ms": [10, 11],
        "unit": "ms",
        "timestamp": "2026-01-01T12:00:00Z",
        "packets_sent": 5,
        "packets_received": 4,
        "analyze": False,
    }


def test_workflow_a_drops_analysis_fields_sent_by_the_client(fakes) -> None:
    _, publisher = fakes
    body = {**VALID_MEASUREMENT, "analysis": "latency_summary", "threshold_ms": 30}

    assert_accepted(client.post("/measurements", json=body))

    message = publisher.published[0][1]
    assert message["analyze"] is False
    assert "analysis" not in message
    assert "threshold_ms" not in message


def test_workflow_a_accepts_the_values_alias(fakes) -> None:
    _, publisher = fakes
    body = {key: value for key, value in VALID_MEASUREMENT.items() if key != "values_ms"}
    body["values"] = [10, 11]

    assert_accepted(client.post("/measurements", json=body))

    message = publisher.published[0][1]
    assert message["values_ms"] == [10, 11]
    assert "values" not in message


def test_workflow_a_invalid_body_creates_no_job_and_no_message(fakes) -> None:
    store, publisher = fakes
    body = {key: value for key, value in VALID_MEASUREMENT.items() if key != "target_host"}

    response = client.post("/measurements", json=body)

    assert_bad_request(response)
    assert store.jobs == {}
    assert publisher.published == []


def test_workflow_a_publish_failure_is_503_without_job(fakes) -> None:
    store, publisher = fakes
    publisher.fail = True

    response = client.post("/measurements", json=VALID_MEASUREMENT)

    assert response.status_code == 503
    assert response.json() == {"error": "message broker unavailable"}
    assert not any(key.startswith("job:") for key in store.jobs)
    assert publisher.published == []


# Workflow B: POST /measurements/analyze

VALID_ANALYZE = {**VALID_MEASUREMENT, "analysis": "latency_summary"}


def test_workflow_b_is_accepted_and_requests_analysis(fakes) -> None:
    store, publisher = fakes
    body = {**VALID_ANALYZE, "threshold_ms": 30}

    accepted = assert_accepted(client.post("/measurements/analyze", json=body))

    assert store.jobs == {
        f"job:{accepted['job_id']}": {
            "measurement_id": accepted["measurement_id"],
            "status": "queued",
        }
    }
    queue, message = publisher.published[0]
    assert queue == Queues.MEASUREMENT_CREATED
    assert message["job_id"] == accepted["job_id"]
    assert message["measurement_id"] == accepted["measurement_id"]
    assert message["analyze"] is True
    assert message["analysis"] == "latency_summary"
    assert message["threshold_ms"] == 30
    assert message["values_ms"] == [10, 11]


def test_workflow_b_omits_threshold_when_not_set(fakes) -> None:
    _, publisher = fakes

    assert_accepted(client.post("/measurements/analyze", json=VALID_ANALYZE))

    message = publisher.published[0][1]
    assert message["analyze"] is True
    assert message["analysis"] == "latency_summary"
    assert "threshold_ms" not in message


def test_workflow_b_missing_analysis_is_400_without_job(fakes) -> None:
    store, publisher = fakes

    response = client.post("/measurements/analyze", json=VALID_MEASUREMENT)

    assert_bad_request(response)
    assert store.jobs == {}
    assert publisher.published == []


def test_workflow_b_publish_failure_is_503_without_job(fakes) -> None:
    store, publisher = fakes
    publisher.fail = True

    response = client.post("/measurements/analyze", json=VALID_ANALYZE)

    assert response.status_code == 503
    assert response.json() == {"error": "message broker unavailable"}
    assert store.jobs == {}
    assert publisher.published == []


# Workflow C: POST /measurements/{measurement_id}/analyze

STORED_ID = f"{MEASUREMENT_PREFIX}stored"
ANALYZE_STORED = {"analysis": "latency_summary", "threshold_ms": 25}


@pytest.fixture
def stored(fakes):
    """The fakes, with STORED_ID present as measurement metadata."""
    store, publisher = fakes
    store.client.hashes[f"meas:{STORED_ID}"] = {"measurement_id": STORED_ID}
    return store, publisher


def assert_not_found(response) -> None:
    assert response.status_code == 404
    assert set(response.json()) == {"error"}


@pytest.mark.parametrize("bad_id", ["abc", "x-stored", MEASUREMENT_PREFIX])
def test_workflow_c_id_without_prefix_is_404_without_redis(stored, bad_id) -> None:
    store, publisher = stored

    response = client.post(f"/measurements/{bad_id}/analyze", json=ANALYZE_STORED)

    assert_not_found(response)
    assert store.client.calls == []
    assert store.jobs == {}
    assert publisher.published == []


def test_workflow_c_unknown_measurement_is_404_before_a_job(stored) -> None:
    store, publisher = stored

    response = client.post(
        f"/measurements/{MEASUREMENT_PREFIX}unknown/analyze", json=ANALYZE_STORED
    )

    assert_not_found(response)
    assert store.client.calls == [("exists", f"meas:{MEASUREMENT_PREFIX}unknown")]
    assert store.jobs == {}
    assert publisher.published == []


def test_workflow_c_known_measurement_is_accepted(stored) -> None:
    store, publisher = stored

    accepted = assert_accepted(
        client.post(f"/measurements/{STORED_ID}/analyze", json=ANALYZE_STORED)
    )

    assert accepted["measurement_id"] == STORED_ID
    assert store.jobs == {
        f"job:{accepted['job_id']}": {"measurement_id": STORED_ID, "status": "queued"}
    }
    assert publisher.published == [
        (
            Queues.ANALYSIS_REQUESTED,
            {
                "job_id": accepted["job_id"],
                "measurement_id": STORED_ID,
                "analysis": "latency_summary",
                "threshold_ms": 25,
            },
        )
    ]


def test_workflow_c_omits_threshold_when_not_set(stored) -> None:
    _, publisher = stored

    assert_accepted(
        client.post(
            f"/measurements/{STORED_ID}/analyze", json={"analysis": "latency_summary"}
        )
    )

    message = publisher.published[0][1]
    assert set(message) == {"job_id", "measurement_id", "analysis"}


def test_workflow_c_extra_body_fields_do_not_reach_the_message(stored) -> None:
    _, publisher = stored
    body = {**ANALYZE_STORED, "packets_sent": 5, "values_ms": [1, 2], "source_host": "h1"}

    assert_accepted(client.post(f"/measurements/{STORED_ID}/analyze", json=body))

    message = publisher.published[0][1]
    assert set(message) == {"job_id", "measurement_id", "analysis", "threshold_ms"}


def test_workflow_c_publish_failure_is_503_without_job(stored) -> None:
    store, publisher = stored
    publisher.fail = True

    response = client.post(f"/measurements/{STORED_ID}/analyze", json=ANALYZE_STORED)

    assert response.status_code == 503
    assert response.json() == {"error": "message broker unavailable"}
    assert store.jobs == {}
    assert publisher.published == []


def test_workflow_c_redis_error_on_lookup_is_503_without_job(stored) -> None:
    store, publisher = stored
    store.client.fail = True

    response = client.post(f"/measurements/{STORED_ID}/analyze", json=ANALYZE_STORED)

    assert response.status_code == 503
    assert response.json() == {"error": "job store unavailable"}
    assert store.jobs == {}
    assert publisher.published == []


@pytest.mark.parametrize(
    "body",
    [{}, {"analysis": ""}, {"analysis": "latency_summary", "threshold_ms": 0}],
)
def test_workflow_c_invalid_body_is_400_without_job(stored, body) -> None:
    store, publisher = stored

    response = client.post(f"/measurements/{STORED_ID}/analyze", json=body)

    assert_bad_request(response)
    assert store.jobs == {}
    assert publisher.published == []


# GET /measurements/{measurement_id}

STORED_META = {
    "measurement_id": STORED_ID,
    "source_host": "h1",
    "target_host": "h2",
    "metric": "latency",
    "timestamp": "2026-01-01T12:00:00Z",
    # Deliberately not the layout the gateway could compute: it must pass it through.
    "object_path": f"measurements/somewhere-else/{STORED_ID}.json",
    "status": "stored",
}


def test_get_measurement_returns_the_stored_metadata(fakes) -> None:
    store, _ = fakes
    store.client.hashes[f"meas:{STORED_ID}"] = {**STORED_META, "internal": "x"}

    response = client.get(f"/measurements/{STORED_ID}")

    assert response.status_code == 200
    assert response.json() == STORED_META
    assert_read_only(store)


def test_get_measurement_unknown_is_404(fakes) -> None:
    store, _ = fakes

    assert_not_found(client.get(f"/measurements/{MEASUREMENT_PREFIX}unknown"))
    assert store.client.calls == [("hgetall", f"meas:{MEASUREMENT_PREFIX}unknown")]


@pytest.mark.parametrize("bad_id", ["abc", "x-1", MEASUREMENT_PREFIX])
def test_get_measurement_invalid_id_is_404_without_redis(fakes, bad_id) -> None:
    store, _ = fakes

    assert_not_found(client.get(f"/measurements/{bad_id}"))
    assert store.client.calls == []


def test_get_measurement_redis_error_is_503(fakes) -> None:
    store, _ = fakes
    store.client.fail = True

    response = client.get(f"/measurements/{STORED_ID}")

    assert response.status_code == 503
    assert response.json() == {"error": "job store unavailable"}


# GET /jobs/{job_id}

JOB_ID = f"{JOB_PREFIX}001"


def add_job(store: FakeJobStore, **fields: str) -> None:
    store.client.hashes[f"job:{JOB_ID}"] = {"measurement_id": REPORT["measurement_id"], **fields}


def test_get_job_without_report_has_only_the_job_fields(fakes, s3) -> None:
    store, _ = fakes
    add_job(store, status="completed")

    response = client.get(f"/jobs/{JOB_ID}")

    assert response.status_code == 200
    assert response.json() == {
        "job_id": JOB_ID,
        "measurement_id": REPORT["measurement_id"],
        "status": "completed",
    }
    assert s3.calls == []
    assert_read_only(store, s3)


def test_get_job_with_report_joins_the_result(fakes, s3) -> None:
    store, _ = fakes
    add_job(store, status="completed", report_id=REPORT["report_id"])
    s3.add_report(REPORT)

    response = client.get(f"/jobs/{JOB_ID}")

    assert response.status_code == 200
    assert response.json() == {
        "job_id": JOB_ID,
        "measurement_id": REPORT["measurement_id"],
        "status": "completed",
        "report_id": REPORT["report_id"],
        "result": CONTRACT_RESULT,
    }
    assert s3.calls == [("get_object", Buckets.REPORTS, report_key(REPORT["report_id"]))]
    assert_read_only(store, s3)


@pytest.mark.parametrize("status", [status.value for status in JobStatus])
def test_get_job_passes_every_status_through(fakes, s3, status) -> None:
    store, _ = fakes
    add_job(store, status=status)

    response = client.get(f"/jobs/{JOB_ID}")

    assert response.status_code == 200
    assert response.json()["status"] == status


def test_get_job_omits_empty_fields(fakes, s3) -> None:
    store, _ = fakes
    add_job(store, status="queued", report_id="")

    body = client.get(f"/jobs/{JOB_ID}").json()

    assert body == {"job_id": JOB_ID, "measurement_id": REPORT["measurement_id"], "status": "queued"}
    assert None not in body.values()
    assert s3.calls == []


def test_get_job_unknown_is_404(s3) -> None:
    assert_not_found(client.get(f"/jobs/{JOB_PREFIX}unknown"))


@pytest.mark.parametrize("bad_id", ["foo", "j-1", JOB_PREFIX])
def test_get_job_invalid_id_is_404_without_redis(fakes, s3, bad_id) -> None:
    store, _ = fakes

    assert_not_found(client.get(f"/jobs/{bad_id}"))
    assert store.client.calls == []


def test_get_job_with_missing_report_object_is_200_without_result(fakes, s3, caplog) -> None:
    store, _ = fakes
    add_job(store, status="completed", report_id=REPORT["report_id"])

    with caplog.at_level(logging.WARNING, logger="api-gateway"):
        response = client.get(f"/jobs/{JOB_ID}")

    assert response.status_code == 200
    assert response.json() == {
        "job_id": JOB_ID,
        "measurement_id": REPORT["measurement_id"],
        "status": "completed",
        "report_id": REPORT["report_id"],
    }
    assert REPORT["report_id"] in caplog.text


def test_get_job_object_store_error_is_503(fakes, s3) -> None:
    store, _ = fakes
    add_job(store, status="completed", report_id=REPORT["report_id"])
    s3.error = EndpointConnectionError(endpoint_url="http://garage:3900")

    response = client.get(f"/jobs/{JOB_ID}")

    assert response.status_code == 503
    assert response.json() == {"error": "object store unavailable"}


def test_get_job_redis_error_is_503(fakes, s3) -> None:
    store, _ = fakes
    store.client.fail = True

    response = client.get(f"/jobs/{JOB_ID}")

    assert response.status_code == 503
    assert response.json() == {"error": "job store unavailable"}


# render_csv


def test_render_csv_matches_the_assignment_example() -> None:
    result = {k: v for k, v in CONTRACT_RESULT.items() if k not in ("jitter_ms", "threshold_ms")}

    text = render_csv({**REPORT, "result": result})

    assert text.splitlines() == [
        "measurement_id,metric,unit,sample_count,average_latency_ms,"
        "min_latency_ms,max_latency_ms,anomaly_detected,quality",
        "m-001,latency,ms,5,17.4,9,45,true,critical",
    ]


def test_render_csv_has_exactly_two_lines_and_no_ids_around_the_result() -> None:
    lines = render_csv(REPORT).splitlines()

    assert len(lines) == 2
    assert lines[0].split(",") == list(CONTRACT_RESULT)
    assert "report_id" not in lines[0] and "job_id" not in lines[0]


def test_render_csv_has_no_columns_for_missing_fields() -> None:
    result = {"measurement_id": "m-1", "metric": "latency", "sample_count": 1}

    assert render_csv({"result": result}) == "measurement_id,metric,sample_count\nm-1,latency,1\n"


def test_render_csv_writes_lowercase_booleans() -> None:
    text = render_csv({"result": {"a": True, "b": False}})

    assert text.splitlines()[1] == "true,false"


def test_render_csv_escapes_commas_and_quotes() -> None:
    result = {"metric": 'lat,"ency"', "quality": "ok"}

    text = render_csv({"result": result})

    assert text.splitlines()[1] == '"lat,""ency""",ok'
    assert list(csv.reader(io.StringIO(text)))[1] == ['lat,"ency"', "ok"]


# GET /reports/{report_id}


def test_get_report_returns_the_stored_document(s3) -> None:
    s3.add_report(REPORT)

    response = client.get(f"/reports/{REPORT['report_id']}")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("application/json")
    assert response.json() == REPORT
    assert {call[0] for call in s3.calls} == {"get_object"}


def test_get_report_as_csv_matches_the_json(s3) -> None:
    s3.add_report(REPORT)

    response = client.get(f"/reports/{REPORT['report_id']}", params={"format": "csv"})

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/csv")
    header, row = list(csv.reader(io.StringIO(response.text)))
    assert header == list(CONTRACT_RESULT)
    expected = [
        ("true" if v else "false") if isinstance(v, bool) else str(v)
        for v in CONTRACT_RESULT.values()
    ]
    assert row == expected
    assert {call[0] for call in s3.calls} == {"get_object"}


def test_get_report_unknown_is_404(s3) -> None:
    assert_not_found(client.get(f"/reports/{REPORT_PREFIX}unknown"))


@pytest.mark.parametrize("bad_id", ["abc", "m-001", REPORT_PREFIX])
def test_get_report_invalid_id_is_404_without_s3(s3, bad_id) -> None:
    assert_not_found(client.get(f"/reports/{bad_id}"))
    assert s3.calls == []


@pytest.mark.parametrize("fmt", ["xml", "CSV", ""])
def test_get_report_unknown_format_is_400(s3, fmt) -> None:
    s3.add_report(REPORT)

    response = client.get(f"/reports/{REPORT['report_id']}", params={"format": fmt})

    assert_bad_request(response)


def test_get_report_object_store_error_is_503(s3) -> None:
    s3.error = ClientError(
        {"Error": {"Code": "InternalError"}, "ResponseMetadata": {"HTTPStatusCode": 500}},
        "GetObject",
    )

    response = client.get(f"/reports/{REPORT['report_id']}")

    assert response.status_code == 503
    assert response.json() == {"error": "object store unavailable"}


# Ticket #16: no writes to the object store, no state in the process


def test_fake_s3_reports_every_write_as_an_error() -> None:
    s3 = FakeS3()

    for write in ("put_object", "upload_fileobj", "copy_object", "delete_object"):
        with pytest.raises(AssertionError):
            getattr(s3, write)(Bucket=Buckets.REPORTS, Key="r-1.json")

    assert [call[0] for call in s3.calls] == [
        "put_object",
        "upload_fileobj",
        "copy_object",
        "delete_object",
    ]


def test_no_endpoint_writes_to_the_object_store_or_redis(stored, s3) -> None:
    store, _ = stored
    add_job(store, status="completed", report_id=REPORT["report_id"])
    s3.add_report(REPORT)

    responses = [
        client.post("/measurements", json=VALID_MEASUREMENT),
        client.post("/measurements/analyze", json=VALID_ANALYZE),
        client.post(f"/measurements/{STORED_ID}/analyze", json=ANALYZE_STORED),
        client.get(f"/measurements/{STORED_ID}"),
        client.get(f"/jobs/{JOB_ID}"),
        client.get(f"/reports/{REPORT['report_id']}"),
        client.get(f"/reports/{REPORT['report_id']}", params={"format": "csv"}),
    ]

    assert [response.status_code for response in responses] == [202, 202, 202, 200, 200, 200, 200]
    assert s3.calls and {call[0] for call in s3.calls} == {"get_object"}
    assert_read_only(store, s3)


def test_two_job_requests_share_no_state(fakes, s3) -> None:
    store, _ = fakes
    add_job(store, status="queued")
    first = client.get(f"/jobs/{JOB_ID}").json()

    add_job(store, status="completed", report_id=REPORT["report_id"])
    s3.add_report(REPORT)
    second = client.get(f"/jobs/{JOB_ID}").json()

    s3.add_report({**REPORT, "result": {**CONTRACT_RESULT, "quality": "nominal"}})
    third = client.get(f"/jobs/{JOB_ID}").json()

    assert first["status"] == "queued" and "result" not in first
    assert second["status"] == "completed" and second["result"]["quality"] == "critical"
    assert third["result"]["quality"] == "nominal"


def test_two_report_requests_share_no_state(s3) -> None:
    s3.add_report(REPORT)
    first = client.get(f"/reports/{REPORT['report_id']}").json()

    s3.add_report({**REPORT, "job_id": f"{JOB_PREFIX}002"})
    second = client.get(f"/reports/{REPORT['report_id']}").json()

    assert first["job_id"] == f"{JOB_PREFIX}001"
    assert second["job_id"] == f"{JOB_PREFIX}002"
    assert [call[0] for call in s3.calls] == ["get_object", "get_object"]


def test_app_state_holds_only_clients_and_config() -> None:
    fresh_app = FastAPI()
    request = SimpleNamespace(app=fresh_app)

    get_job_store(request)
    get_publisher(request)
    get_object_store(request)

    # Starlette's State has no public way to list its attributes, so this reads
    # the private `_state` dict. If a Starlette update renames it, adapt here.
    assert set(fresh_app.state._state) == {"settings", "job_store", "publisher", "s3_client"}


def test_empty_and_missing_bodies_are_400() -> None:
    assert_bad_request(client.post("/measurements", json={}))
    assert_bad_request(
        client.post(
            "/measurements",
            content=b"",
            headers={"Content-Type": "application/json"},
        )
    )


def test_missing_target_host_is_400() -> None:
    body = {key: value for key, value in VALID_MEASUREMENT.items() if key != "target_host"}

    assert_bad_request(client.post("/measurements", json=body))


def test_empty_samples_are_400() -> None:
    body = {**VALID_MEASUREMENT, "values_ms": []}

    assert_bad_request(client.post("/measurements", json=body))


@pytest.mark.parametrize("invalid_value", ["10", True, float("nan"), -1])
def test_invalid_samples_are_400(invalid_value) -> None:
    body = {**VALID_MEASUREMENT, "values_ms": [invalid_value]}
    if isinstance(invalid_value, float) and invalid_value != invalid_value:
        response = client.post(
            "/measurements",
            content=json.dumps(body, allow_nan=True).encode(),
            headers={"Content-Type": "application/json"},
        )
    else:
        response = client.post("/measurements", json=body)

    assert_bad_request(response)


def test_analysis_is_required_only_for_workflows_b_and_c(fakes) -> None:
    assert_accepted(client.post("/measurements", json=VALID_MEASUREMENT))
    assert_bad_request(client.post("/measurements/analyze", json=VALID_MEASUREMENT))
    assert_bad_request(client.post("/measurements/m-1/analyze", json={}))


@pytest.mark.parametrize("threshold", [0, -1, 25.5, 0.5, "30", True])
def test_invalid_thresholds_are_400(fakes, threshold) -> None:
    store, publisher = fakes
    body = {**VALID_ANALYZE, "threshold_ms": threshold}

    assert_bad_request(client.post("/measurements", json=body))
    assert_bad_request(client.post("/measurements/analyze", json=body))
    assert store.jobs == {}
    assert publisher.published == []


@pytest.mark.parametrize("threshold", [25.5, 0.5])
def test_workflow_c_fractional_threshold_is_400(stored, threshold) -> None:
    store, publisher = stored
    body = {"analysis": "latency_summary", "threshold_ms": threshold}

    assert_bad_request(client.post(f"/measurements/{STORED_ID}/analyze", json=body))
    assert store.jobs == {}
    assert publisher.published == []


def test_whole_number_float_threshold_is_sent_as_int(stored) -> None:
    _, publisher = stored
    body = {**VALID_ANALYZE, "threshold_ms": 30.0}

    assert_accepted(client.post("/measurements/analyze", json=body))
    assert_accepted(
        client.post(
            f"/measurements/{STORED_ID}/analyze",
            json={"analysis": "latency_summary", "threshold_ms": 25.0},
        )
    )

    thresholds = [message["threshold_ms"] for _, message in publisher.published]
    assert thresholds == [30, 25]
    assert all(type(value) is int for value in thresholds)


def test_invalid_packet_counts_are_400() -> None:
    for field, value in (("packets_sent", -1), ("packets_sent", True)):
        body = {**VALID_MEASUREMENT, field: value}
        assert_bad_request(client.post("/measurements", json=body))


def test_invalid_hosts_are_400() -> None:
    for host in ("h/1", "h 1"):
        body = {**VALID_MEASUREMENT, "source_host": host}
        assert_bad_request(client.post("/measurements", json=body))


def test_timestamp_defaults_to_utc_z() -> None:
    model = MeasurementIn.model_validate(VALID_MEASUREMENT)

    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", model.timestamp)


def test_timestamp_offset_is_normalized_to_utc() -> None:
    model = MeasurementIn.model_validate(
        {**VALID_MEASUREMENT, "timestamp": "2026-01-01T12:00:00+02:00"}
    )

    assert model.timestamp == "2026-01-01T10:00:00Z"


def test_invalid_timestamp_is_rejected() -> None:
    response = client.post(
        "/measurements",
        json={**VALID_MEASUREMENT, "timestamp": "not-a-timestamp"},
    )

    assert_bad_request(response)


def test_invalid_json_is_400() -> None:
    response = client.post(
        "/measurements",
        content=b"{invalid",
        headers={"Content-Type": "application/json"},
    )

    assert_bad_request(response)


def test_not_found_uses_error_format() -> None:
    response = client.get("/gibts-nicht")

    assert response.status_code == 404
    assert set(response.json()) == {"error"}


def test_analyze_route_is_reached_before_path_parameter_route(caplog) -> None:
    with caplog.at_level(logging.WARNING, logger="api-gateway"):
        response = client.post("/measurements/analyze", json=VALID_MEASUREMENT)

    assert_bad_request(response)
    assert "analysis: Field required" in response.json()["error"]
    assert "POST /measurements/{measurement_id}/analyze" not in caplog.text


def test_openapi_lists_all_paths() -> None:
    paths = app.openapi()["paths"]

    assert set(paths) >= {
        "/health",
        "/measurements",
        "/measurements/analyze",
        "/measurements/{measurement_id}/analyze",
        "/jobs/{job_id}",
        "/measurements/{measurement_id}",
        "/reports/{report_id}",
    }
