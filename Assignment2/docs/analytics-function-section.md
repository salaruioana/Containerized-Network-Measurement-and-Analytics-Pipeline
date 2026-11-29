# Analytics Function

*Owner: Attila Léhárt. Code: `services/analytics_function/main.py`, `services/analytics_function/qos.py`, `services/aic_common/events.py`. Tests: `services/tests/test_qos.py`, `services/tests/test_analytics_function.py`, `services/tests/test_events.py`. Manifest: `knative/analytics-function.yaml`. Evidence: `evidence/eventing-trace.md`, `evidence/scale-to-zero.md`.*

## Role and Knative Deployment

The Analytics Function is a private, stateless Knative Service (`networking.knative.dev/visibility: cluster-local`) with `autoscaling.knative.dev/min-scale: "0"`. It runs image `dev.local/analytics-function:dev` and reads its configuration from `pipeline-config` and `pipeline-secrets`. The Trigger `analytics-function` delivers `measurement.analysis.requested`, which the Storage Function emits in Workflow B and the Measurement API in Workflow C.

For each event the function reads the raw object at `object_key` from the `measurements` bucket and checks that it holds the requested `measurement_id`. It computes the result with `qos.analyze`, sets the job to `analyzed` and emits `analysis.completed` with the whole result. Only the report stores the result. Apart from its Redis and S3 clients the function holds nothing in memory, so scaling to zero loses nothing.

## Metrics Shipped

The metric comes from `analysis` (`latency_summary` → `latency`). Without an `analysis` the function uses the measurement's `metric`, and without either it uses `latency`. Any other metric fails the analysis.

| Metric | Result fields | Judged against `threshold_ms` |
|---|---|---|
| `latency` | `average_latency_ms`, `min_latency_ms`, `max_latency_ms`, `jitter_ms` | yes |
| `jitter` | `jitter_ms`, the mean of the jitter samples | yes |
| `throughput` | `throughput_avg_mbps`, `throughput_min_mbps`, `throughput_max_mbps` | no |

Every result also has `metric`, `unit` (the client's, otherwise `ms` or `mbps`), `sample_count`, `anomaly_detected` and `quality`, plus `packet_loss_percent` when both packet counts are known. Fields that do not apply to the metric are left out of the event and the report.

## Calculations and Rounding

- Average: the arithmetic mean, rounded half up to one decimal with `Decimal` and `ROUND_HALF_UP`. Python's `round()` would turn 17.45 into 17.4.
- Minimum and maximum: whole milliseconds for latency and one decimal for throughput, both rounded half up.
- Jitter: the mean of |v[i] − v[i−1]| over consecutive samples, to one decimal, and 0.0 for a single sample. It measures how much the delay changes from one sample to the next, so a series that swings on every step scores higher than one that drifts once.
- Packet loss: (sent − min(received, sent)) / sent · 100, to one decimal. The function computes it only when both counts are present and sent > 0, and leaves the field out otherwise, so a missing count never reads as zero loss. More received than sent gives 0.0.

## Anomaly and Quality Rules

A result is an anomaly when packet loss is above 5 % or, for latency and jitter, when the largest sample is above `threshold_ms` (default 30 ms). A sample equal to the threshold is no breach.

Quality is `critical` on an anomaly. It is `nominal` when there is no loss and, for latency and jitter, the average is at most 0.6 · `threshold_ms`. Everything else is `degraded`, so any loss at all rules out `nominal`. Throughput has no delay rule, so only lo1s decides its quality.

Workflow C can judge the same samples against a new threshold. The statistics stay the same; only `threshold_ms`, `anomaly_detected` and `quality` change.

## Events Module (`aic_common/events.py`)

Every function parses and emits its events through this module.

- It defines Pydantic models for the four event bodies: `measurement.created`, `measurement.analysis.requested`, `analysis.completed` and `measurement.failed`.
- `parse()` wraps `cloudevents.http.from_http`, checks the event type and validates the body. An invalid event raises `MalformedEvent`, and `get_job_id()` recovers the `job_id` for the error line where it can. A valid event gets one receive line with `id`, `type`, `source` and `job_id`.
- `emit()` POSTs a binary-mode CloudEvent to `BROKER_URL` with `httpx` and raises `EmitError` when the Broker is unreachable or answers non-2xx. It logs the outgoing event ID next to the `incoming_id`, so `kubectl logs` can follow one job through all functions by its `job_id` (`evidence/eventing-trace.md`). Event types and sources come only from `EventTypes` and `EventSources`.
- `emit_failure()` sends `measurement.failed` without raising, and `configure_logging()` takes the log level from `LOG_LEVEL`.

## Delivery and Idempotency

The handler answers `204` only after it has set `analyzed` and the Broker has accepted `analysis.completed`. The status comes first because the Report Function can complete a job only from `analyzed`. If the event went out first, a fast Report Function could find the job still at `stored` (or `queued` in Workflow C) and fail to complete it.

| Case | Job status | Response |
|---|---|---|
| Success | `analyzed`, then `analysis.completed` | `204` |
| Redelivery while `analyzed` | unchanged; the same result is emitted again under a new event ID and the report overwrites the same `r-…` object | `204` |
| Redelivery after `completed` | unchanged, nothing emitted (`InvalidJobTransition`) | `204` |
| Malformed event or unknown job | none, logged with the `job_id` | `204` |
| Raw object missing, object holds another measurement, no samples, unknown metric | `failed_analysis`, plus `measurement.failed` | `204` |
| Garage, Redis or Broker unreachable | unchanged | `503` |

On a `503` the Broker retries up to 5 times with exponential backoff, starting at 0.5 s. The function does not set a `failed_*` status here, because `state.py` allows no step forward from one, and a retry that succeeds still has to be able to set `analyzed`.

## Verification Summary

- `test_qos.py` (51 tests): the worked examples from the assignment for Workflows B and C, rounding half up, jitter versus drift, a single sample, missing, zero and excess packet counts, the boundaries at the threshold, 60 % and 5 %, the default threshold, a Workflow C threshold override, all three metrics and invalid input.
- `test_analytics_function.py` (10 tests): the handler with `fakeredis`, `moto` and a stub Broker. It covers Workflows B and C, status before emit, a missing object, an unknown job, a malformed event, `503` on a Garage, Redis or Broker outage, and both redelivery cases.
- `test_events.py` (19 tests): parsing, binary mode, malformed events, the receive and emit log lines, dropping empty result fields, and a Broker that rejects the event, is unreachable or has no `BROKER_URL`.
- Cluster evidence: `evidence/eventing-trace.md` follows one Workflow B job through the logs of all three functions, and `evidence/scale-to-zero.md` shows the function at zero and its cold start.
