# Measurement API Gateway

*Owner: Yaron. Code: `services/api_gateway/`, tests: `services/tests/test_gateway.py`, `services/tests/test_gateway_jobs.py`. Interface details: `documentation/INTERFACES.md`, section "Gateway API".*

## Role

The gateway is the single entry point of the pipeline and the only service that speaks HTTP. It accepts measurements from clients (ping script, Bruno, curl), turns each accepted request into a job, and hands the work to the queue consumers through RabbitMQ. For reads it combines what the other services wrote: the job state and the measurement metadata from Redis, and the report document from the `reports` bucket in Garage. It never writes a measurement, an analysis or a report; the only state it writes is the initial `queued` job record, and it deletes that record again if the job cannot be published.

## What happens on a POST

1. **Validate.** FastAPI parses the body into a strict Pydantic model. Any problem (missing field, no samples, a host with a slash, a threshold that is not a positive whole number, malformed JSON) is a `400 {"error": "<field>: <reason>"}`. Nothing has been written at this point.
2. **Check the target (Workflow C only).** The path id must have the `m-` prefix and something after it, and `meas:<id>` must exist in Redis. Otherwise the answer is `404`, still before any job exists.
3. **Create the job.** The gateway mints `job-<uuid>` (and `m-<uuid>` for A and B) and writes `job:<id>` with `measurement_id` and `status=queued`.
4. **Publish.** Workflows A and B publish the normalized measurement to `measurement.created`, with `analyze: false` or `true`; Workflow A drops `analysis` and `threshold_ms`. Workflow C publishes `{job_id, measurement_id, analysis, threshold_ms}` to `measurement.analysis.requested`. Messages are persistent, the queues durable, and the publisher waits for the broker's confirm.
5. **Answer `202`** with `{job_id, measurement_id, status: "queued"}`. The client then polls `GET /jobs/{job_id}`.

Saving the job before publishing means a consumer can never receive a message for a job that does not exist yet. The price is a possible orphaned job if publishing fails, which is why the gateway deletes the job in that case.

## Reads

`GET /jobs/{id}` returns the job's references (`measurement_id`, `status`, `report_id`). Once a `report_id` is set, the gateway reads the report and adds its `result`. The analysis therefore exists exactly once, inside the report, and the job never holds a copy. Because the report service writes the report object before it sets `report_id`, a job that names a report normally has one; if the object is missing anyway, the job is returned without `result` and a warning is logged. `GET /measurements/{id}` passes the metadata through, including `object_path` exactly as the storage service wrote it. `GET /reports/{id}` returns the stored document, or with `?format=csv` renders its `result` as one header and one data row. The CSV is produced per request and never stored.

## Error handling

All errors use `{"error": "..."}`. `400` is an invalid request, `404` an unknown or malformed id, and `503` a backend that is down: the broker (`message broker unavailable`, after the job was rolled back), Redis (`job store unavailable`) or the object store (`object store unavailable`). Ids are checked for their prefix before any backend is called, so a malformed id is answered with `404` without a Redis or S3 call. A missing report object is distinguished from an unreachable object store: the first is a `404` for `GET /reports`, the second a `503`.

## Statelessness

The process holds no jobs, measurements or reports. `app.state` contains only the settings and lazily created Redis, RabbitMQ and S3 clients, so every request reads the current state and no request depends on an earlier one having reached the same process.

## Tests

The gateway is covered by unit tests that run without Docker. FastAPI's dependency overrides inject in-memory fakes for Redis, the publisher and S3. The fake Redis client and the fake S3 client only implement read calls and fail on any write, which turns "the gateway never writes a measurement or report" into a checked property instead of a promise. The tests cover the `202` answers and message bodies of Workflows A, B and C; `400` for invalid bodies; `404` for unknown or malformed jobs, measurements and reports, and for Workflow C on an unknown measurement; `503` with the job rolled back when publishing fails, and `503` for Redis and object store failures; the job with its joined result, the measurement metadata and the report as JSON and CSV; the CSV rules (column order, booleans, escaping); and that two requests see current data rather than cached data.
