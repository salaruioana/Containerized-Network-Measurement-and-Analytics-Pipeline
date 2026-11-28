"""Tests for the Error Logger Function."""

import json
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from error_logger_function import main
from aic_common import events
from aic_common.contract import EventTypes


client = TestClient(main.app)


@pytest.fixture
def valid_event():
    return {
        "id": "evt-123",
        "source": "storage-function",
        "type": EventTypes.MEASUREMENT_FAILED,
    }


@pytest.fixture
def valid_data():
    return SimpleNamespace(
        job_id="job-123",
        measurement_id="m-123",
        timestamp="2026-11-26T10:00:00+00:00",
        stage="storage",
        error="Failed to store measurement",
    )


def test_health():
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {
        "status": "UP",
        "service": "error-logger-function",
    }


def test_valid_measurement_failed_event(valid_event, valid_data):
    with patch.object(
        main.events,
        "parse",
        return_value=(valid_event, valid_data),
    ) as mock_parse, patch.object(main.logger, "error") as mock_error:

        response = client.post("/", content=b"test-event")

    assert response.status_code == 204

    mock_parse.assert_called_once()
    
    parse_kwargs = mock_parse.call_args.kwargs

    assert parse_kwargs["body"] == b"test-event"
    assert parse_kwargs["expected_type"] == EventTypes.MEASUREMENT_FAILED
    assert parse_kwargs["model"] is events.MeasurementFailed
    assert "headers" in parse_kwargs
    
    mock_error.assert_called_once()

    logged_record = json.loads(mock_error.call_args.args[1])

    assert logged_record == {
        "event_id": "evt-123",
        "event_source": "storage-function",
        "event_type": EventTypes.MEASUREMENT_FAILED,
        "job_id": "job-123",
        "measurement_id": "m-123",
        "timestamp": "2026-11-26T10:00:00+00:00",
        "stage": "storage",
        "error": "Failed to store measurement",
    }


def test_malformed_event_returns_204():
    with patch.object(
        main.events,
        "parse",
        side_effect=events.MalformedEvent("Invalid event"),
    ), patch.object(main.logger, "warning") as mock_warning, patch.object(
        main.logger, "error"
    ) as mock_error:

        response = client.post("/", content=b"invalid-event")

    assert response.status_code == 204
    mock_warning.assert_called_once()
    mock_error.assert_not_called()


def test_logging_failure_returns_500(valid_event, valid_data):
    with patch.object(
        main.events,
        "parse",
        return_value=(valid_event, valid_data),
    ), patch.object(
        main.logger,
        "error",
        side_effect=RuntimeError("Logging failed"),
    ), patch.object(main.logger, "exception") as mock_exception:

        response = client.post("/", content=b"test-event")

    assert response.status_code == 500
    mock_exception.assert_called_once()