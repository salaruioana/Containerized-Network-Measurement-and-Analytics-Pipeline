# Requests and IDs Convention

Shared convention "Requests and IDs" from [`division_of_work.md`](division_of_work.md) (issue
**#140**). It fixes how the measurement API validates HTTP input, which CloudEvent data it emits, and
which ids it mints. [`CONTRACT.md`](../CONTRACT.md) stays the fixed wire contract; this document only
settles what the contract leaves open. The raw object format in Garage is Sebastian's convention and
lives in [`raw-measurement-format.md`](raw-measurement-format.md); this document only links to it.

The names come from `services/aic_common/contract.py`, the event models from
`services/aic_common/events.py`.

## 1. Three layers, three sets of field names

| Layer | Written by | Read by | Defined by |
|---|---|---|---|
| HTTP request body | client | measurement API | this document, §2 |
| CloudEvent data | measurement API, storage, analytics | storage, analytics, report | `events.py` models, §3 |
| Garage JSON (`measurements` bucket) | storage only | analytics | [`raw-measurement-format.md`](raw-measurement-format.md) |

The main renaming happens between the first two layers: the client may send `values_ms` or
`values`, and the API always emits `payload.values`.

## 2. HTTP input (measurement API)

### 2.1 Submit body: Workflow A (`POST /measurements`) and B (`POST /measurements/analyze`)

| Field | Required | Rule |
|---|---|---|
| `source_host` | A, B | String, trimmed, non-empty, at most 255 characters, only `A-Z a-z 0-9 . _ -`. Hosts become part of the object key (`h1-h2/m-….json`), so `/` and spaces are rejected |
| `target_host` | A, B | Same as `source_host` |
| `metric` | A, B | String, trimmed, non-empty, at most 255 characters, no control characters. Any name is accepted; whether it can be analysed is decided by analytics (`qos.resolve_metric`) |
| `values_ms` | A, B | Non-empty JSON array. Each sample is a JSON number (not a string, not `true`/`false`), finite, `>= 0`. `values` is accepted as an alias; if both are sent, `values_ms` wins |
| `unit` | no | String, trimmed, non-empty if present. No default at the API: analytics falls back to the metric's unit (`ms`, `mbps`) |
| `timestamp` | no | ISO-8601 string. Normalised to UTC, second precision, `Z` suffix: `2026-01-01T12:00:00+02:00` becomes `2026-01-01T10:00:00Z`. A time without a zone is taken as UTC. If it is missing, the API sets the time of arrival in the same format |
| `packets_sent` | no | JSON integer `>= 0`. `5.0`, `"5"` and `true` are rejected |
| `packets_received` | no | JSON integer `>= 0`, same rule. Not checked against `packets_sent` (§2.3) |
| `analysis` | **B only** | String, trimmed, non-empty. The API does not check the name (for example `latency_summary`); analytics owns that list |
| `threshold_ms` | no | Positive whole number of milliseconds (§2.4) |

Workflow A drops `analysis` and `threshold_ms` if the client sends them: A means "store only", and
no report may appear for it. Unknown extra fields are ignored in every body.

### 2.2 Analyze-stored body: Workflow C (`POST /measurements/{measurement_id}/analyze`)

| Field | Required | Rule |
|---|---|---|
| `analysis` | yes | Same as in B |
| `threshold_ms` | no | Same as in B |

The body is validated first: an invalid body is `400` even when the id is unknown. Then the API reads
`meas:{measurement_id}`. If the measurement is unknown or the id has no `m-` prefix, the answer is
`404` and no job is created.

### 2.3 Packet counts

- Both counts are optional and independent. A count that was not sent is **missing**, not `0`.
- An explicit `0` is a real value and is kept on every layer: the API emits it, storage stores it
  and analytics sees it. Only `null` is dropped (`exclude_none=True`).
- `packets_received > packets_sent` is **accepted**. Assignment 1 had no such check, and analytics
  already treats it as `0.0` loss (`qos.packet_loss_percent`, tested in `test_qos.py`). Rejecting it
  at the API would hide a case that analytics handles.
- Loss is computed only when both counts are present and `packets_sent > 0`; otherwise the result
  has no `packet_loss_percent`.

### 2.4 Threshold

- `threshold_ms` must be a positive whole number: `30` and `30.0` are accepted (JSON has no integer
  type) and sent on as 30. `25.5`, `0`, `-1`, `"30"` and `true` are `400`.
- Reason: `AnalyticsResult.threshold_ms` is an `int`. The event models accept `25.5`, so a fraction
  would pass the API and the broker and only fail in analytics as `failed_analysis`. Rejecting it at
  the API gives the client an immediate `400`.
- If it is omitted in B or C, the API sends the effective default **30** in the event. Analytics
  also defaults to 30 (`qos.DEFAULT_THRESHOLD_MS`), so both paths give the same result.

### 2.5 Why the API is strict

The event models in `events.py` use Pydantic's lax mode. They turn `"10"` into `10.0` and `true`
into `1.0`, and they accept `-1` as a packet count. This was checked against the shared models.
The API is the only place that sees the client's raw JSON, so every type and range check above
happens there, before a job exists.

## 3. CloudEvent data emitted by the API

Built with the models from `events.py` and sent with `emit()`. Type and source come from
`EventTypes` and `EventSources.MEASUREMENT_API`; `null` fields are dropped.

### 3.1 `measurement.created` (A and B), model `MeasurementCreated`

```json
{
  "job_id": "job-…",
  "measurement_id": "m-…",
  "timestamp": "2026-01-01T12:00:00Z",
  "payload": {
    "source_host": "h1",
    "target_host": "h2",
    "metric": "latency",
    "values": [10.0, 11.0, 9.0, 45.0, 12.0],
    "unit": "ms",
    "packets_sent": 5,
    "packets_received": 5
  },
  "analyze_after": true,
  "analysis": "latency_summary",
  "threshold_ms": 30.0
}
```

- `timestamp` sits at the top level, not in `payload`. It is the authoritative measurement time
  from §2.1.
- `payload.values` is the HTTP `values_ms` (or `values`).
- A: `analyze_after: false`, no `analysis`, no `threshold_ms`.
- B: `analyze_after: true`, `analysis`, and the effective `threshold_ms`.
- Numbers are written as floats because the models type them as `float` (`values`, `threshold_ms`):
  `10` becomes `10.0` and `30` becomes `30.0`. The values are equal, and `AnalyticsResult` turns
  `30.0` back into `30`.

### 3.2 `measurement.analysis.requested` (C), model `AnalysisRequested`

```json
{
  "job_id": "job-…",
  "measurement_id": "m-…",
  "timestamp": "2026-01-01T12:00:00Z",
  "object_key": "h1-h2/m-….json",
  "analysis": "latency_summary",
  "threshold_ms": 25.0
}
```

`timestamp` and `object_key` are copied from `meas:{measurement_id}` as storage wrote them. The API
never builds an object key itself.

## 4. Stored Garage JSON

The API never writes Garage. Storage builds the raw object from the `measurement.created` data as
described in [`raw-measurement-format.md`](raw-measurement-format.md): `measurement_id` and
`timestamp` from the top level, the rest from `payload`. Samples are stored as `values`.
Assignment 1 used `values_ms`; `RawMeasurement` still reads both.

## 5. IDs

| Id | Format | Minted by |
|---|---|---|
| measurement | `MEASUREMENT_PREFIX` + `uuid4().hex`, for example `m-3f2a…` (32 hex characters) | API, for A and B. C reuses the id from the path |
| job | `JOB_PREFIX` + `uuid4().hex`, for example `job-9b7e…` | API, a new one for every accepted `POST` |
| report | `REPORT_PREFIX` + the measurement suffix: `m-a1b2` becomes `r-a1b2` | derived, never minted (`storage.report_id_for`) |

- Prefixes are always taken from `contract.py`, never retyped.
- UUID4 needs no shared counter, so ids stay unique across replicas and restarts.
- One measurement has exactly one report, and a re-analysis overwrites it.
- An id with the wrong prefix, or with only the prefix (`m-`), is answered with `404` without a
  backend call. `GET /reports/{report_id}` requires `r-` before it calls `storage.report_key()`,
  because that helper also accepts `m-…` ids.

## 6. HTTP responses and errors

- Every `POST` answers `202 {"job_id": "job-…", "measurement_id": "m-…", "status": "queued"}`.
- Every error answers `{"error": "…"}` with exactly one key, never FastAPI's default `{"detail": …}`
  or `422`.

| Status | When | Example body |
|---|---|---|
| 400 | Invalid body, invalid JSON, invalid `?format` | `{"error": "values_ms: invalid value"}` |
| 404 | Unknown or malformed job, measurement or report id | `{"error": "job not found"}` |
| 503 | Broker rejected the event (the job is deleted again), Redis or Garage unreachable | `{"error": "message broker unavailable"}` |

- The `400` message names the first invalid field (`<field>: Field required`, `<field>: invalid
  value`, `invalid JSON`). It never repeats the client's input.
- A missing report object is `404`. Only an unreachable or failing Garage is `503`.
- `GET /measurements/{measurement_id}` returns the 7 contract fields (`measurement_id`,
  `source_host`, `target_host`, `metric`, `timestamp`, `object_path`, `status`). It does not return
  `object_key`.

## 7. Status and review

| Owner | Checks | Status |
|---|---|---|
| Yaron (API) | whole document | proposed |
| Sebastian (Storage) | §2.3 packet counts and §3.1 → §4: `measurement.created` gives everything the raw object needs, explicit `0` survives, `values` as the stored name | **sign-off pending** |
| Attila (Analytics, Events) | §2.4 threshold (integer, effective 30 in B and C), §2.5 lax event models, §3 field names, `packets_received > packets_sent` accepted | **sign-off pending** |

Once agreed, any change to this convention goes through a pull request reviewed by every owner it
affects, as `division_of_work.md` requires for all shared conventions.
