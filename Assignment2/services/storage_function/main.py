"""Storage Function. See §2.3.2.

A private Knative Service. One trigger delivers `measurement.created` events to
it, as an HTTP POST in binary CloudEvent mode: the attributes are `ce-*` headers
and the data is the body.

What it must do: store the normalized raw measurement in the `measurements`
bucket under a deterministic key, save the measurement metadata in Redis, and
then either mark the job `COMPLETED` (`analyze_after: false`) or mark it `STORED`
and emit `measurement.analysis.requested` (`analyze_after: true`).

It is the only writer of measurement metadata.

Return 2xx only after the write succeeded and any outgoing event was accepted by
the broker. Any other status makes the broker redeliver, so return an error only
when a retry can help. A redelivered event must not create a second object.

On failure: `FAILED_MEASUREMENT_STORAGE`, and optionally a `measurement.failed`
event.
"""

from __future__ import annotations

from fastapi import FastAPI, Request

SERVICE_NAME = "storage-function"

app = FastAPI(title="Storage Function")


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "UP", "service": SERVICE_NAME}


@app.post("/")
async def handle(request: Request) -> dict[str, str]:
    """Receive one CloudEvent.

    :param request: the POST from the broker. Parse the event with
        `cloudevents.http.from_http(request.headers, await request.body())`, and
        log its id, type and source. You need that log line as evidence for the
        eventing test in §2.7.
    :return: an empty 2xx body, or raise to make the broker redeliver.
    """
    raise NotImplementedError("storage_function.handle")
