# Contract

This contract is fixed. The Bruno collection, the public test suite and the grading tests depend on
it. The assignment page on the course website explains the reasons. Everything not in this document
is your design decision, for example the object keys and the internal structure of a function.

JSON is `snake_case` everywhere, in HTTP bodies and in event data. The names in this document are in
`aic_common/contract.py`.

## 1. Architecture

```
client -> measurement-api -> broker -- measurement.created ------------> storage-function
                                    -- measurement.analysis.requested -> analytics-function
                                    -- analysis.completed ------------->  report-function
```

- The measurement API is the only public Knative Service. The 3 functions are private and receive
  their events from the broker as HTTP POST requests.
- No function calls another function directly. Every handoff is an event.
- All state is in Redis or in Garage. A function keeps nothing between requests, so it can scale to
  zero and back.

## 2. Measurement API (public)

| Method and path | Success | Workflow |
|---|---|---|
| `POST /measurements` | 202 | A: store |
| `POST /measurements/analyze` | 202 | B: store and analyze |
| `POST /measurements/{measurement_id}/analyze` | 202 | C: analyze a stored measurement |
| `GET /jobs/{job_id}` | 200 | |
| `GET /measurements/{measurement_id}` | 200 | |
| `GET /reports/{report_id}` | 200 | |
| `GET /health` | 200 | |

Kourier routes by hostname. Every request needs the `Host` header of the service, for example
`measurement-api.default.example.com`, or the answer is 404 even when the service is healthy.

**Submit body** (A and B):

```json
{
  "source_host": "h1",
  "target_host": "h2",
  "metric": "latency",
  "values_ms": [10, 11, 9, 45, 12],
  "unit": "ms",
  "timestamp": "2026-01-01T12:00:00Z",
  "analysis": "latency_summary",
  "threshold_ms": 30
}
```

- Required: `source_host`, `target_host`, `metric`, and at least 1 sample. B also requires
  `analysis`.
- `values` is an alias for `values_ms`.
- If `timestamp` is missing, the API sets the time of arrival.

**Analyze-stored body** (C): `{ "analysis": "latency_summary", "threshold_ms": 25 }`

**Response to each `POST`**: `{ "job_id": "job-…", "measurement_id": "m-…", "status": "queued" }`

**`GET /health`**: `{ "status": "UP", "service": "measurement-api" }`

**`GET /jobs/{job_id}`**:

```json
{ "job_id": "job-…", "measurement_id": "m-…", "status": "completed", "report_id": "r-…", "result": { … } }
```

`report_id` and `result` appear when the report exists. The API joins the result in from the report.
Omit null fields.

**`GET /measurements/{measurement_id}`**:

```json
{
  "measurement_id": "m-…",
  "source_host": "h1",
  "target_host": "h2",
  "metric": "latency",
  "timestamp": "2026-01-01T12:00:00Z",
  "object_path": "measurements/h1-h2/m-….json",
  "status": "stored"
}
```

**`GET /reports/{report_id}`**:

```json
{
  "report_id": "r-…",
  "job_id": "job-…",
  "measurement_id": "m-…",
  "measurement_timestamp": "2026-01-01T12:00:00Z",
  "generated_at": "2026-01-01T12:00:03Z",
  "result": { … }
}
```

With `?format=csv` the API returns the same report as CSV (`Content-Type: text/csv`): 1 header row
and 1 data row, 1 column per field in `result`.

**Errors** (body `{"error": "…"}`):

| Status | When |
|---|---|
| 400 | Invalid request body |
| 404 | Unknown measurement, job or report |
| 503 | The broker did not accept the event |

**Rules**:

- Each `POST` answers as soon as the broker accepted the event. It does not wait for the result.
- The API writes the job as `queued` before it emits. If the emit fails, it deletes the job.
- A rejected request creates no job. For C, an unknown measurement returns 404 before a job exists.
- The API never stores a measurement, computes an analysis or writes a report.

## 3. Events

CloudEvents 1.0, binary HTTP mode. The attributes ride in `ce-*` headers, the data in the body,
with `datacontenttype: application/json`.

| Type | Producer | Consumer | Workflow |
|---|---|---|---|
| `measurement.created` | measurement API | storage function | A and B |
| `measurement.analysis.requested` | storage function, measurement API | analytics function | B and C |
| `analysis.completed` | analytics function | report function | B and C |
| `measurement.failed` | any function, optional | none | failures |

A trigger filter compares `type` byte for byte. A typo still answers 202 at the broker and routes the
event nowhere. `source` is `/measurement-api`, `/storage-function`, `/analytics-function` or
`/report-function`.

**`measurement.created`**:

```json
{
  "job_id": "job-001",
  "measurement_id": "m-001",
  "timestamp": "2026-01-01T12:00:00Z",
  "payload": {
    "source_host": "h1",
    "target_host": "h2",
    "metric": "latency",
    "values": [10, 11, 9, 45, 12],
    "unit": "ms"
  },
  "analyze_after": false
}
```

Workflow B sets `analyze_after: true` and adds `analysis` and the effective `threshold_ms`.

**`measurement.analysis.requested`**:

```json
{
  "job_id": "job-002",
  "measurement_id": "m-002",
  "timestamp": "2026-01-01T12:00:00Z",
  "object_key": "h1-h2/m-002.json",
  "analysis": "latency_summary",
  "threshold_ms": 30
}
```

`object_key` is the key inside the `measurements` bucket. The `object_path` in measurement metadata
is `measurements/{object_key}`.

**`analysis.completed`**: `job_id`, `measurement_id`, `timestamp` and the full `result`.

**`measurement.failed`**: `job_id`, `measurement_id`, `timestamp` of the failure, `stage`, `error`.

**Delivery**: a function returns 2xx only after its durable write succeeded and its outgoing event
was accepted. Any other status makes the broker redeliver, so return an error only when a retry can
help. InMemoryChannel does not persist events and does not keep order, so a function must survive a
redelivered event and must not produce a second artifact.

## 4. Analytics

The result, in `analysis.completed`, in the report and in `GET /jobs/{job_id}`:

```json
{
  "measurement_id": "m-001",
  "metric": "latency",
  "unit": "ms",
  "sample_count": 5,
  "average_latency_ms": 17.4,
  "min_latency_ms": 9,
  "max_latency_ms": 45,
  "jitter_ms": 18.0,
  "threshold_ms": 30,
  "anomaly_detected": true,
  "quality": "critical"
}
```

`measurement_id`, `metric` and `sample_count` are required. Implement at least 2 analytics
functions and omit the fields of the rest. What you implement must be correct.

For samples `v1 … vn`:

| Field | Rule |
|---|---|
| `average_latency_ms` | Mean, rounded to 1 decimal |
| `min_latency_ms`, `max_latency_ms` | Min and max, rounded to whole ms |
| `jitter_ms` | Mean of `abs(v[i] - v[i-1])`, 0 for 1 sample. If `metric` is `jitter`, the mean of the samples |
| `packet_loss_percent` | `(sent - min(received, sent)) / sent * 100`. Only if both counts are present |
| `threshold_ms` | The threshold used. Default 30 |
| `anomaly_detected` | `max(samples) > threshold_ms`, or packet loss > 5% |
| `quality` | `critical` if anomaly. Else `nominal` if average <= 0.6 × `threshold_ms` and measured packet loss is zero or unavailable. Else `degraded` |

Rounding is half away from zero. Python `round()` does not do this.

## 5. Object Storage

| Bucket | Content |
|---|---|
| `measurements` | Raw measurements. The JSON format is your decision |
| `reports` | Report documents, with the result embedded |

The report id is derived from the measurement id: `m-a1b2` gives `r-a1b2`. One measurement has
exactly one report, and a new analysis rewrites it. The `reports` bucket holds no CSV objects,
because the API renders CSV on read.

## 6. Redis

| Key | Fields |
|---|---|
| `job:{job_id}` | `measurement_id`, `status`, optional `report_id` and `error` |
| `meas:{measurement_id}` | `source_host`, `target_host`, `metric`, `timestamp`, `object_key`, `object_path`, `status` |

- Use hashes, so each function updates only the fields it owns.
- An update must not create a partial record for a job that does not exist.
- The job holds a reference to the report, never a copy of the result.
- Redis runs with append-only persistence on a volume, and so does Garage.

## 7. Job Lifecycle

| Status | Written by | Meaning |
|---|---|---|
| `queued` | measurement API | Job created and the first event emitted |
| `stored` | storage | Measurement written, analysis follows |
| `analyzed` | analytics | Result emitted to the report function |
| `completed` | storage (A), report (B, C) | Last stage finished |
| `failed_measurement_storage` | storage | Measurement write failed |
| `failed_analysis` | analytics | Analysis or its handoff failed |
| `failed_report_storage` | report | Report write failed |

| Workflow | Path |
|---|---|
| A | `queued → completed` |
| B | `queued → stored → analyzed → completed` |
| C | `queued → analyzed → completed` |

Ids: measurements `m-`, jobs `job-`, reports `r-`.

## 8. Deployment

- Knative Serving `v1.22.1`, Eventing `v1.22.2`, Kourier `v1.22.1`, Garage `v2.3.0`.
- A default `MTChannelBasedBroker` backed by `InMemoryChannel`, with retry and backoff set in its
  delivery spec.
- 4 Knative Services, 1 image each, and 1 trigger per consumer.
- Garage and Redis run as plain Deployments with persistent volumes.
- Images are built as `dev.local/<service>:<tag>` and loaded with `minikube image load`, with
  `imagePullPolicy: Never`.
- All endpoints, credentials and the broker URL come from the environment.
