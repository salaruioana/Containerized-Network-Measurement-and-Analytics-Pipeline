"""Black-box tests for Workflows B and C, reports and error cases.

Like the public suite, they only speak HTTP to the measurement API.

    cd tests
    API_BASE_URL=http://127.0.0.1:8090 \
    API_HOST_HEADER=measurement-api.default.example.com pytest
"""

from __future__ import annotations

import csv
import io

import pytest
import requests

from conftest import HEADERS

ANALYSIS = {"analysis": "latency_summary", "threshold_ms": 30}
# The assignment's Workflow A example: average 12.2 ms, no sample above 25 ms.
STORED_BODY = {
    "source_host": "h1",
    "target_host": "h2",
    "metric": "latency",
    "values_ms": [10, 11, 13, 12, 15],
}


def get(api: str, path: str, **kwargs) -> requests.Response:
    return requests.get(f"{api}{path}", headers=HEADERS, timeout=10, **kwargs)


def post(api: str, path: str, body: dict) -> requests.Response:
    return requests.post(f"{api}{path}", json=body, headers=HEADERS, timeout=10)


def submit(api: str, path: str, body: dict) -> dict:
    """POST a valid request and return its 202 acknowledgement."""
    response = post(api, path, body)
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
    ack = submit(api, "/measurements", STORED_BODY)
    await_job(ack["job_id"])
    return ack["measurement_id"]


@pytest.fixture
def analyzed(api, measurement, await_job) -> tuple[dict, dict]:
    """A finished Workflow B job: (ack, final job)."""
    ack = submit(api, "/measurements/analyze", {**measurement, **ANALYSIS})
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

    def test_the_threshold_defaults_to_30(self, api, measurement, await_job):
        ack = submit(api, "/measurements/analyze", {**measurement, "analysis": "latency_summary"})

        assert await_job(ack["job_id"])["result"]["threshold_ms"] == 30

    def test_values_is_an_alias_for_values_ms(self, api, measurement, await_job):
        body = {**measurement, **ANALYSIS}
        body["values"] = body.pop("values_ms")

        ack = submit(api, "/measurements/analyze", body)

        assert await_job(ack["job_id"])["result"]["average_latency_ms"] == 17.4


class TestWorkflowC:
    def test_a_stored_measurement_is_analyzed_with_its_own_threshold(self, api, stored, await_job):
        ack = submit(api, f"/measurements/{stored}/analyze", {"analysis": "latency_summary", "threshold_ms": 25})

        assert ack["measurement_id"] == stored
        job = await_job(ack["job_id"])
        assert job["report_id"] == report_id_for(stored)
        result = job["result"]
        assert (result["average_latency_ms"], result["min_latency_ms"], result["max_latency_ms"]) == (12.2, 10, 15)
        assert result["threshold_ms"] == 25
        assert result["anomaly_detected"] is False
        assert result["quality"] == "nominal"

    def test_analyzing_twice_keeps_one_report_written_by_the_latest_job(self, api, stored, await_job):
        body = {"analysis": "latency_summary", "threshold_ms": 25}
        first = await_job(submit(api, f"/measurements/{stored}/analyze", body)["job_id"])
        second_ack = submit(api, f"/measurements/{stored}/analyze", body)
        second = await_job(second_ack["job_id"])

        # The report id is derived from the measurement, so both jobs share it.
        assert first["report_id"] == second["report_id"] == report_id_for(stored)
        assert get(api, f"/reports/{second['report_id']}").json()["job_id"] == second_ack["job_id"]


class TestWorkflowAStaysStoreOnly:
    def test_analysis_fields_on_a_store_request_produce_no_report(self, api, measurement, await_job):
        ack = submit(api, "/measurements", {**measurement, **ANALYSIS})

        job = await_job(ack["job_id"])

        assert "report_id" not in job
        assert "result" not in job
        assert get(api, f"/reports/{report_id_for(ack['measurement_id'])}").status_code == 404

    def test_a_missing_timestamp_is_set_on_arrival(self, api, stored):
        assert get(api, f"/measurements/{stored}").json()["timestamp"]


class TestReports:
    def test_the_report_embeds_the_analysis_of_its_job(self, api, analyzed):
        ack, job = analyzed

        report = get(api, f"/reports/{job['report_id']}").json()

        assert set(report) == {
            "report_id", "job_id", "measurement_id", "measurement_timestamp", "generated_at", "result",
        }
        assert report["job_id"] == ack["job_id"]
        assert report["measurement_id"] == ack["measurement_id"]
        assert report["result"] == job["result"]

    def test_csv_is_the_same_report_in_one_header_and_one_data_row(self, api, analyzed):
        _, job = analyzed

        response = get(api, f"/reports/{job['report_id']}", params={"format": "csv"})

        assert response.status_code == 200
        assert response.headers["Content-Type"].startswith("text/csv")
        rows = list(csv.reader(io.StringIO(response.text)))
        assert len(rows) == 2
        header, values = rows
        # One column per result field; the contract does not fix their order.
        assert sorted(header) == sorted(job["result"])
        row = dict(zip(header, values))
        assert row["average_latency_ms"] == "17.4"
        assert row["anomaly_detected"].lower() == "true"
        assert row["quality"] == "critical"


class TestErrors:
    @pytest.mark.parametrize(
        "change",
        [
            {"values_ms": []},
            {"values_ms": None},
            {"source_host": None},
            {"metric": None},
            {"values_ms": ["fast"]},
        ],
        ids=["empty-samples", "no-samples", "missing-host", "missing-metric", "non-numeric-sample"],
    )
    @pytest.mark.parametrize("path", ["/measurements", "/measurements/analyze"])
    def test_an_invalid_body_is_a_400_without_a_job(self, api, measurement, path, change):
        body = {**measurement, **ANALYSIS, **change}
        body = {key: value for key, value in body.items() if value is not None}

        response = post(api, path, body)

        assert response.status_code == 400
        assert set(response.json()) == {"error"}

    def test_workflow_b_requires_analysis(self, api, measurement):
        response = post(api, "/measurements/analyze", measurement)

        assert response.status_code == 400
        assert set(response.json()) == {"error"}

    def test_workflow_c_on_an_unknown_measurement_is_a_404_without_a_job(self, api):
        response = post(api, "/measurements/m-does-not-exist/analyze", {"analysis": "latency_summary"})

        assert response.status_code == 404
        assert set(response.json()) == {"error"}

    @pytest.mark.parametrize(
        "path",
        ["/jobs/job-does-not-exist", "/measurements/m-does-not-exist", "/reports/r-does-not-exist"],
        ids=["job", "measurement", "report"],
    )
    def test_an_unknown_id_is_a_404(self, api, path):
        response = get(api, path)

        assert response.status_code == 404
        assert set(response.json()) == {"error"}
