"""Integration test for the Error Logger Function.

Publishes a measurement.failed CloudEvent through Knative Broker
and verifies that the Error Logger records it.
"""

from __future__ import annotations

import os
import subprocess
import time
import uuid
from datetime import datetime, timezone

import pytest
import requests


BROKER_INGRESS_URL = os.getenv("BROKER_INGRESS_URL")
NAMESPACE = "default"
SERVICE_LABEL = "serving.knative.dev/service=error-logger-function"

DELIVERY_TIMEOUT_SECONDS = 40
# The Broker answers once the subscriber has, so a cold Error Logger delays the 202.
REQUEST_TIMEOUT_SECONDS = 30
POLL_INTERVAL_SECONDS = 1


def test_measurement_failed_reaches_error_logger():
    """A measurement.failed event is delivered and logged by Error Logger."""

    if not BROKER_INGRESS_URL:
        pytest.skip("BROKER_INGRESS_URL is not configured")

    event_id = str(uuid.uuid4())

    headers = {
        "ce-specversion": "1.0",
        "ce-id": event_id,
        "ce-type": "measurement.failed",
        "ce-source": "storage-function",
        "Content-Type": "application/json",
    }

    body = {
        "job_id": "job-integration-test",
        "measurement_id": "m-integration-test",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "stage": "storage",
        "error": "Automated Error Logger integration test",
    }

    response = requests.post(
        BROKER_INGRESS_URL,
        headers=headers,
        json=body,
        timeout=REQUEST_TIMEOUT_SECONDS,
    )

    assert response.status_code == 202, response.text

    deadline = time.monotonic() + DELIVERY_TIMEOUT_SECONDS

    while time.monotonic() < deadline:
        result = subprocess.run(
            [
                "kubectl",
                "logs",
                "-n",
                NAMESPACE,
                "-l",
                SERVICE_LABEL,
                "-c",
                "user-container",
                "--since=2m",
                "--tail=200",
            ],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )

        if event_id in result.stdout:
            return

        time.sleep(POLL_INTERVAL_SECONDS)

    pytest.fail(
        f"Event {event_id} was accepted by the Broker "
        f"but was not found in Error Logger logs within "
        f"{DELIVERY_TIMEOUT_SECONDS} seconds."
    )
