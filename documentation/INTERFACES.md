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
