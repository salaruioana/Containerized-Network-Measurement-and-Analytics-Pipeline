"""End-to-end tests for Workflows B and C, reports, idempotency and errors.

Black box like the public suite: they talk to the gateway over HTTP only.

    cd tests
    API_BASE_URL=http://localhost:8080 pytest -v
"""

from __future__ import annotations

import csv
import io

import pytest
import requests

ANALYSIS = {"analysis": "latency_summary", "threshold_ms": 30}
STORED_BODY = {
    "source_host": "h1",
    "target_host": "h2",
    "metric": "latency",
    "values_ms": [10, 11, 13, 12, 15],
}


def post(api: str, path: str, body: dict) -> dict:
    response = requests.post(f"{api}{path}", json=body, timeout=10)
    assert response.status_code == 202, response.text
    ack = response.json()
    # Asynchronous: the answer comes before the work.
    assert ack["status"] == "queued"
    return ack


def report_id_for(measurement_id: str) -> str:
    return "r-" + measurement_id.removeprefix("m-")


@pytest.fixture
def stored(api, await_job) -> str:
    """A measurement stored through Workflow A; returns its measurement_id."""
    ack = post(api, "/measurements", STORED_BODY)
    await_job(ack["job_id"])
    return ack["measurement_id"]


@pytest.fixture
def analyzed(api, measurement, await_job) -> tuple[dict, dict]:
    """A finished Workflow B job: (ack, final job)."""
    ack = post(api, "/measurements/analyze", {**measurement, **ANALYSIS})
    return ack, await_job(ack["job_id"])


class TestWorkflowB:
    def test_store_and_analyze_reaches_completed_with_the_expected_result(self, analyzed):
        ack, job = analyzed

        assert job["measurement_id"] == ack["measurement_id"]
        assert job["report_id"] == report_id_for(ack["measurement_id"])
        result = job["result"]
        assert result["average_latency_ms"] == 17.4
        assert result["min_latency_ms"] == 9
        assert result["max_latency_ms"] == 45
        assert result["threshold_ms"] == 30
        assert result["anomaly_detected"] is True
        assert result["quality"] == "critical"

    def test_analysis_is_required(self, api, measurement):
        response = requests.post(f"{api}/measurements/analyze", json=measurement, timeout=10)

        assert response.status_code == 400
        assert "job_id" not in response.json()


class TestWorkflowC:
    def test_a_stored_measurement_is_analyzed_with_its_own_threshold(self, api, stored, await_job):
        ack = post(api, f"/measurements/{stored}/analyze", {"analysis": "latency_summary", "threshold_ms": 25})

        assert ack["measurement_id"] == stored
        job = await_job(ack["job_id"])
        assert job["report_id"] == report_id_for(stored)
        result = job["result"]
        assert (result["average_latency_ms"], result["min_latency_ms"], result["max_latency_ms"]) == (12.2, 10, 15)
        assert result["threshold_ms"] == 25
        assert result["anomaly_detected"] is False
        assert result["quality"] == "nominal"

    def test_an_unknown_measurement_is_a_404(self, api):
        response = requests.post(
            f"{api}/measurements/m-does-not-exist/analyze",
            json={"analysis": "latency_summary"},
            timeout=10,
        )

        assert response.status_code == 404
        assert "job_id" not in response.json()

    def test_analyzing_twice_keeps_one_report_written_by_the_latest_job(self, api, stored, await_job):
        body = {"analysis": "latency_summary", "threshold_ms": 25}
        first = await_job(post(api, f"/measurements/{stored}/analyze", body)["job_id"])
        second_ack = post(api, f"/measurements/{stored}/analyze", body)
        second = await_job(second_ack["job_id"])

        # The report id is derived from the measurement, so both jobs share it.
        assert first["report_id"] == second["report_id"] == report_id_for(stored)
        report = requests.get(f"{api}/reports/{second['report_id']}", timeout=10).json()
        assert report["job_id"] == second_ack["job_id"]


class TestWorkflowAStaysStoreOnly:
    def test_analysis_fields_on_a_store_request_produce_no_report(self, api, measurement, await_job):
        ack = post(api, "/measurements", {**measurement, **ANALYSIS})

        job = await_job(ack["job_id"])

        assert "report_id" not in job
        assert "result" not in job
        response = requests.get(f"{api}/reports/{report_id_for(ack['measurement_id'])}", timeout=10)
        assert response.status_code == 404


class TestReports:
    def test_the_report_embeds_the_analysis_of_its_job(self, api, analyzed):
        ack, job = analyzed

        report = requests.get(f"{api}/reports/{job['report_id']}", timeout=10).json()

        assert set(report) == {"report_id", "job_id", "measurement_id", "result"}
        assert report["job_id"] == ack["job_id"]
        assert report["measurement_id"] == ack["measurement_id"]
        assert report["result"] == job["result"]

    def test_csv_is_the_same_report_in_one_header_and_one_data_row(self, api, analyzed):
        _, job = analyzed

        response = requests.get(f"{api}/reports/{job['report_id']}", params={"format": "csv"}, timeout=10)

        assert response.status_code == 200
        assert response.headers["Content-Type"].startswith("text/csv")
        rows = list(csv.reader(io.StringIO(response.text)))
        assert len(rows) == 2
        header, values = rows
        assert header == list(job["result"])
        row = dict(zip(header, values))
        assert row["average_latency_ms"] == "17.4"
        assert row["anomaly_detected"] == "true"
        assert row["quality"] == "critical"

    def test_an_unknown_report_is_a_404(self, api):
        assert requests.get(f"{api}/reports/r-does-not-exist", timeout=10).status_code == 404


class TestErrors:
    @pytest.mark.parametrize(
        "change",
        [
            {"values_ms": []},
            {"source_host": None},
            {"values_ms": ["fast"]},
            {"threshold_ms": -5},
        ],
        ids=["no-samples", "missing-host", "non-numeric-sample", "negative-threshold"],
    )
    def test_an_invalid_body_is_a_400_without_a_job(self, api, measurement, change):
        body = {key: value for key, value in {**measurement, **change}.items() if value is not None}

        response = requests.post(f"{api}/measurements", json=body, timeout=10)

        assert response.status_code == 400
        assert set(response.json()) == {"error"}

    def test_an_unknown_measurement_is_a_404(self, api):
        assert requests.get(f"{api}/measurements/m-does-not-exist", timeout=10).status_code == 404
