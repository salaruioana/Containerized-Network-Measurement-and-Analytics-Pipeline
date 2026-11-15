"""Analytics Function. See §2.3.3.

A private Knative Service. One trigger delivers
`measurement.analysis.requested` events, which the storage function emits for
Workflow B and the measurement API for Workflow C.

What it must do: read the raw measurement from the `measurements` bucket at
`object_key`, run the functions in `qos.py`, mark the job `ANALYZED` and emit
`analysis.completed` carrying the whole result.

It persists nothing. The result becomes durable inside its report and nowhere
else, so a lost `analysis.completed` event means a lost analysis.

On failure: `FAILED_ANALYSIS`, and optionally a `measurement.failed` event.
"""

from __future__ import annotations

from fastapi import FastAPI, Request

SERVICE_NAME = "analytics-function"

app = FastAPI(title="Analytics Function")


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "UP", "service": SERVICE_NAME}


@app.post("/")
async def handle(request: Request) -> dict[str, str]:
    """Receive one CloudEvent. See the storage function for the parsing hint."""
    raise NotImplementedError("analytics_function.handle")
