# Shared Interfaces

## Gateway: request validation

The gateway validates every request before creating a job. Invalid requests
return `400` with `{"error": "..."}` and create neither a job nor a message.

| Field | Rule | Reason |
| --- | --- | --- |
| `source_host`, `target_host` | Required, trimmed, 1 to 255 characters, only `[A-Za-z0-9._-]` | Hosts become part of object paths. |
| `metric` | Required, trimmed, 1 to 255 characters, no control characters | Metric names identify the measurement type without carrying control data. |
| `values_ms` (alias `values`) | Required, at least 1 sample; finite numbers `>= 0`; no strings, booleans, `NaN`, or `Infinity` | Samples are latencies in milliseconds; `values_ms` wins if both keys are sent. |
| `threshold_ms` | Optional, whole number of milliseconds `> 0` (`30.0` is accepted and sent as `30`, `25.5` is `400`); the gateway sets no default, analytics falls back to 30 | `AnalyticsResult.threshold_ms` is an `int`, and every example in `CONTRACT.md` uses whole numbers. The analytics service owns the default threshold. |
| `packets_sent`, `packets_received` | Optional, integers `>= 0` with no booleans; independent of each other; `received > sent` is allowed | Packet loss is computed only if both are present; analytics must handle `sent == 0`. |
| `unit`, `analysis` | Optional; if given, not empty after trimming | Optional descriptive values must not be blank. |
| `analysis` | Required for `POST /measurements/analyze` and `POST /measurements/{id}/analyze` | These workflows explicitly request analysis. |
| `timestamp` | Optional; missing means arrival time in UTC; given values are normalized to UTC with suffix `Z`; naive timestamps are treated as UTC; unparsable values are rejected | Queue messages use one normalized timestamp representation. |
| Unknown extra fields | Ignored | Clients such as the simulator may send additional fields. |

### Error format

- Invalid bodies, including malformed JSON, return `400`.
- The body is `{"error": "<field>: <reason>"}`; malformed JSON uses `{"error": "invalid JSON"}`.
- Error text does not contain input values.

## Gateway API

The gateway (`services/api_gateway/`, port 8080) is the only HTTP service. It
writes only its own job records (`job:<id>`, status `queued`) and never a
measurement, an analysis or a report. Reads go to Redis and the `reports` bucket.

### Endpoints

| Method and path | Success | Errors | Purpose |
| --- | --- | --- | --- |
| `POST /measurements` | `202` | `400`, `503` | Workflow A: store a measurement |
| `POST /measurements/analyze` | `202` | `400`, `503` | Workflow B: store and analyze |
| `POST /measurements/{measurement_id}/analyze` | `202` | `400`, `404`, `503` | Workflow C: analyze a stored measurement |
| `GET /jobs/{job_id}` | `200` | `404`, `503` | Job status; `report_id` and `result` once the report exists |
| `GET /measurements/{measurement_id}` | `200` | `404`, `503` | Measurement metadata from `meas:<id>` |
| `GET /reports/{report_id}` | `200` | `400`, `404`, `503` | Stored report as JSON, or as CSV with `?format=csv` |
| `GET /health` | `200` | | Liveness |

Every `POST` answers `{"job_id": "job-…", "measurement_id": "m-…", "status": "queued"}`.

### Errors

All errors use the body `{"error": "<message>"}`.

| Status | When | Message |
| --- | --- | --- |
| `400` | Invalid body or malformed JSON (see above) | `<field>: <reason>`, `invalid JSON` |
| `400` | `format` is anything other than `csv` | `format: invalid value` |
| `404` | Unknown or malformed id, unknown path | `job not found`, `measurement not found`, `report not found`, `Not Found` |
| `503` | Publish to RabbitMQ failed (the job is deleted again) | `message broker unavailable` |
| `503` | Redis unreachable | `job store unavailable` |
| `503` | Object store unreachable (not for a missing object) | `object store unavailable` |

### Behavior

- A `POST` answers as soon as the broker has confirmed the message. It never
  waits for storage, analysis or the report.
- The job is saved as `queued` before the message is published. If publishing
  fails, the job is deleted and the answer is `503`. If Redis fails while the
  job is saved, nothing is published (`503`).
- A rejected request (`400`, `404`) creates no job and publishes nothing.
- Ids are checked for their form before any backend is read: an id without its
  prefix (`m-`, `job-`, `r-` from `aic_common.contract`) or with nothing after
  it is `404`.
- Workflow C checks `meas:<measurement_id>` first; an unknown measurement is
  `404` before a job exists. The given `measurement_id` is reused, no new one
  is minted.
- `GET /jobs/{job_id}` returns `job_id`, `measurement_id`, `status` and, if set,
  `report_id`. The job record holds only these references; `result` is read
  from the report document on every request. If `report_id` is set but the
  report object is missing, the job is returned without `result` and a warning
  is logged.
- `GET /measurements/{measurement_id}` returns `measurement_id`, `source_host`,
  `target_host`, `metric`, `timestamp`, `object_path` and `status` as the
  storage service wrote them. `object_path` is passed through unchanged.
- `GET /reports/{report_id}` returns the stored document unchanged. With
  `?format=csv` it renders `result` as CSV (`Content-Type: text/csv`): 1 header
  row and 1 data row, 1 column per field of `result` in document order,
  booleans as `true`/`false`. The CSV is rendered on read and never stored.
- Missing, empty and null fields are omitted from responses.
- The gateway keeps no jobs, measurements or reports in memory; the process
  holds only its settings and the Redis, RabbitMQ and S3 clients.

### Messages published by the gateway

Messages are JSON in `snake_case`, published as persistent messages to durable
queues with publisher confirms. Fields in brackets are only present when set.

| Queue | Workflow | Body |
| --- | --- | --- |
| `measurement.created` | A | `job_id`, `measurement_id`, `source_host`, `target_host`, `metric`, `values_ms`, `timestamp`, [`unit`], [`packets_sent`], [`packets_received`], `analyze: false` |
| `measurement.created` | B | as A, plus `analysis`, [`threshold_ms`], with `analyze: true` |
| `measurement.analysis.requested` | C | `job_id`, `measurement_id`, `analysis`, [`threshold_ms`] |

For Workflow A, `analysis` and `threshold_ms` are dropped even if the client
sent them, so a store-only job never leads to a report. The storage service
chooses between A and B by the `analyze` flag. `timestamp` is always set: the
client's value normalized to UTC (`…Z`), or the time of arrival.

## Queues and messages

All four queues are durable and every message is persistent (`delivery_mode=2`),
so queued work survives a broker restart. Each consumer declares all queues
from `aic_common.contract.Queues` on startup; declaring is idempotent, so the
start order does not matter. Consumers use manual acks with `prefetch_count=1`
and acknowledge only after their writes (and their publish) succeeded.

| Queue | Producer | Consumer | Body |
| --- | --- | --- | --- |
| `measurement.created` | gateway | storage | see "Messages published by the gateway" above |
| `measurement.analysis.requested` | storage (B), gateway (C) | analytics | `job_id`, `measurement_id`, `analysis`, [`threshold_ms`]; same shape from both producers |
| `analysis.completed` | analytics | report | `job_id` plus the fields of `AnalyticsResult`, flat and without null fields (see example) |
| `measurement.failed` | storage (optional) | nobody | `job_id`, `measurement_id`, `status: failed_measurement_storage`, `error` |

Example `analysis.completed` body (Workflow B with the assignment's samples):

```json
{"job_id": "job-…", "measurement_id": "m-…", "metric": "latency", "unit": "ms",
 "sample_count": 5, "average_latency_ms": 17.4, "min_latency_ms": 9, "max_latency_ms": 45,
 "jitter_ms": 18.0, "threshold_ms": 30, "anomaly_detected": true, "quality": "critical"}
```

`packet_loss_percent` is present only when the raw measurement has both packet
counts. A consumer subscribes to one queue and publishes to at most one; only
the storage service additionally publishes failures to the error queue.

### Acknowledgement rules

| Outcome | Storage | Analytics | Report |
| --- | --- | --- | --- |
| Success | ack | ack | ack |
| Malformed message (bad JSON, missing or invalid ids) | nack, no requeue | nack, no requeue | nack, no requeue |
| Work failed and the `failed_*` status is recorded | ack | ack | ack |
| Job does not exist | recreates the job, continues | nack, no requeue | nack, no requeue |
| Redis or broker temporarily unavailable | nack, requeue | nack, requeue | nack, requeue |

A dropped message (nack without requeue) is discarded and logged; there is no
dead-letter queue. A failure that retrying cannot fix is never requeued, so a
broken message cannot loop forever.

## Redis

Redis runs with append-only persistence on a volume. Both record types are
hashes; services write single fields (`HSET`) and never read, modify and write
back a whole record.

### `job:<job_id>`

| Field | Written by | Values |
| --- | --- | --- |
| `measurement_id` | gateway (creates the hash) | `m-…` |
| `status` | gateway: `queued`; storage: `stored`, `completed` (A), `failed_measurement_storage`; analytics: `analyzed`, `failed_analysis`; report: `completed` (B, C), `failed_report_storage` | see `JobStatus` |
| `report_id` | report | `r-…`, set after the report object exists |

The job never holds a copy of the analysis; the gateway reads `result` from the
report on each `GET /jobs/{job_id}`.

**Status guard.** Status changes go through `aic_common.redis_state.set_job_status`,
which runs a Lua script: the check and the write happen atomically in Redis. A
transition is applied only from an allowed previous status; setting the current
status again is a no-op, so redelivered messages are harmless and a job never
moves backwards (e.g. `completed` back to `analyzed`).

| New status | Allowed from |
| --- | --- |
| `stored` | `queued` |
| `analyzed` | `queued` (C), `stored` (B) |
| `completed` | `queued` (A), `stored`, `analyzed` (B, C) |
| `failed_measurement_storage` | `queued` |
| `failed_analysis` | `queued`, `stored` |
| `failed_report_storage` | `analyzed` |

### `meas:<measurement_id>`

Written only by the storage service, after the raw object exists. Fields:
`measurement_id`, `source_host`, `target_host`, `metric`, `timestamp`,
`object_path` (e.g. `measurements/h1-h2/m-….json`) and `status` (`stored`).
Read by the gateway (`GET /measurements/{id}`, existence check for Workflow C)
and by analytics (`object_path`, to find the raw object).

## Object storage (Garage)

| Bucket | Key | Content | Writer | Readers |
| --- | --- | --- | --- | --- |
| `measurements` | `<source_host>-<target_host>/<measurement_id>.json` | raw measurement: `measurement_id`, `source_host`, `target_host`, `metric`, `values_ms`, `timestamp`, [`unit`], [`packets_sent`], [`packets_received`] | storage | analytics |
| `reports` | `r-<id>.json` | `{report_id, job_id, measurement_id, result}`, `result` as in `analysis.completed` without `job_id` | report | gateway |
| `errors` | none | created by `garage-init` (recommended by the assignment) but not used: failures are recorded as `failed_*` statuses, and most of them happen when Garage itself is down | | |

Both keys are derived from the ids, so a redelivered message overwrites the
same object instead of creating a second one. A measurement has exactly one
report; a new analysis overwrites it and the report's `job_id` names the job
that wrote it last. CSV is rendered by the gateway on read and never stored.

## Configuration and logging

Every service reads its configuration from the environment (table in the
README); nothing is hard-coded. Every log line about a message names its
`job_id`, so `docker compose logs | grep <job_id>` follows one job through all
four services.
