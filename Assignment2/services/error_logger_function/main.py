"""Error Logger Function.

Consumes measurement.failed CloudEvents and records failures centrally.
"""

from __future__ import annotations

import json

from fastapi import FastAPI, Request, Response

from aic_common import events
from aic_common.contract import EventTypes

SERVICE_NAME = "error-logger-function"

logger = events.configure_logging(SERVICE_NAME)

app = FastAPI(title="Error Logger Function")


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "UP", "service": SERVICE_NAME}


@app.post("/")
async def handle(request: Request) -> Response:
    """Receive and log one measurement.failed CloudEvent."""

    try:
        event, data = events.parse(
            headers=request.headers,
            body=await request.body(),
            expected_type=EventTypes.MEASUREMENT_FAILED,
            model=events.MeasurementFailed,
        )

    except events.MalformedEvent as exc:
        # Invalid events cannot become valid through redelivery.
        logger.warning("Discarding malformed measurement.failed event: %s", exc)
        return Response(status_code=204)

    try:
        failure_record = {
            "event_id": event["id"],
            "event_source": event["source"],
            "event_type": event["type"],
            "job_id": data.job_id,
            "measurement_id": data.measurement_id,
            "timestamp": data.timestamp,
            "stage": data.stage,
            "error": data.error,
        }

        logger.error(
            "%s",
            json.dumps(failure_record, ensure_ascii=False, sort_keys=True),
        )

    except Exception:
        logger.exception(
            "Could not record measurement.failed event id=%s",
            event["id"],
        )
        return Response(status_code=500)

    return Response(status_code=204)
