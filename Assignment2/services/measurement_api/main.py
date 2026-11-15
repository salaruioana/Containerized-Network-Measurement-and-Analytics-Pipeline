"""Measurement API Service. See §2.3.1.

The only service that speaks HTTP to a client, and the only one behind a public
Knative Service. It validates a request, mints the ids, writes the Redis job
record and emits a CloudEvent to the broker. It never stores a measurement,
computes an analysis or writes a report, and it never waits for one: every POST
answers 202 as soon as the broker accepted the event.

Only `/health` is here. The 6 endpoints of the contract are yours to add:

    POST /measurements
    POST /measurements/analyze
    POST /measurements/{measurement_id}/analyze
    GET  /jobs/{job_id}
    GET  /measurements/{measurement_id}
    GET  /reports/{report_id}

Requests arrive through Kourier, which routes by the Host header, so a request
to the node IP without that header answers 404 even when the service is healthy.
"""

from __future__ import annotations

from fastapi import FastAPI

SERVICE_NAME = "measurement-api"

app = FastAPI(title="Measurement API")


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "UP", "service": SERVICE_NAME}
