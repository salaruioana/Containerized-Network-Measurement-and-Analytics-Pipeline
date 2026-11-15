"""Report Function. See §2.3.4.

A private Knative Service. One trigger delivers `analysis.completed` events.

What it must do: derive the report id from the measurement id, write one JSON
report with the result embedded to the `reports` bucket, record `job_id`,
`measurement_id`, `measurement_timestamp` and `generated_at`, then write
`report_id` to the Redis job and mark the job `COMPLETED`.

The derived id is what makes redelivery and re-analysis idempotent: both rewrite
the same object instead of adding a second one. It stores reports and serves
none; the measurement API answers `GET /reports/{report_id}`.

On failure: `FAILED_REPORT_STORAGE`, and optionally a `measurement.failed` event.
"""

from __future__ import annotations

from fastapi import FastAPI, Request

SERVICE_NAME = "report-function"

app = FastAPI(title="Report Function")


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "UP", "service": SERVICE_NAME}


@app.post("/")
async def handle(request: Request) -> dict[str, str]:
    """Receive one CloudEvent. See the storage function for the parsing hint."""
    raise NotImplementedError("report_function.handle")
