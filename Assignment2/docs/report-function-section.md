# Report Function

*Owner: Ioana Salaru. Code: `services/report_function/main.py`. Tests: `services/tests/test_report.py`. Manifest: `knative/report-function.yaml`. Evidence: `evidence/idempotency.md`.*

The Report Function is a private Knative Service that consumes `analysis.completed` CloudEvents through the Knative Broker. It generates and stores the final JSON report in the `reports` Garage bucket and updates the corresponding job in Redis.

## Report Generation

For each event, the function derives the report identifier deterministically from the measurement identifier. For example, measurement `m-a1b2` produces report ID `r-a1b2`.

The generated JSON document contains:

- `report_id`: the derived report identifier;
- `job_id`: the job associated with the analysis;
- `measurement_id`: the identifier of the analyzed measurement;
- `measurement_timestamp`: the timestamp received in the event;
- `generated_at`: the UTC timestamp at which the report is generated;
- `result`: the analysis result embedded in the report.

Before storing the report, the function validates the job identifier, checks that the analysis result refers to the same measurement as the event, and verifies that the referenced job exists in Redis and belongs to that measurement.

## Storage and Job Completion

The report is written to the `reports` bucket in Garage using a key derived from its report ID. After a successful write, the function updates the Redis job by recording the `report_id` and setting its status to `completed`. These two Redis updates are performed through `complete_job_with_report`.

The report itself is stored in Garage, while Redis retains the report reference and job state. The Report Function does not expose a report retrieval endpoint. Clients retrieve reports through the Measurement API using `GET /reports/{report_id}`.

## Idempotency

The report ID is derived from the measurement ID rather than generated randomly. Consequently, repeated deliveries of the same event, or a new analysis of the same measurement, target the same Garage object.

A repeated delivery overwrites the existing report instead of creating another object. If Garage storage succeeds but the Redis update fails, the function returns an error so that Knative can redeliver the event. On redelivery, the report is written to the same key and the Redis completion update is attempted again.

A new analysis of an existing measurement also overwrites the previous report. The report therefore represents the latest successfully processed analysis for that measurement.

## Error Handling

Malformed CloudEvents are discarded with HTTP `204`, since redelivery cannot correct an invalid event. Events referring to unknown jobs, invalid identifiers, inconsistent measurement IDs, or invalid job-state transitions are also discarded with HTTP `204`.

If writing the report to Garage fails, the function attempts to mark the job as `failed_report_storage` in Redis and returns HTTP `500`. This allows the Knative Broker to retry delivery. If Garage succeeds but the Redis completion update fails, the error is propagated and the function also returns HTTP `500`, allowing the same event to be retried.

The function logs successful report storage, job completion, and processing failures. It does not emit a `measurement.failed` event in its current implementation.

## Testing

The Report Function is covered by unit and endpoint tests. The test suite verifies:

- deterministic report ID generation and rejection of invalid identifiers;
- report construction, including timestamps and the embedded analysis result;
- successful Garage storage and Redis job completion;
- rejection of unknown jobs and inconsistent measurement identifiers;
- handling of Garage storage failures and Redis failures after a successful storage operation;
- idempotency for duplicate event delivery and for a new analysis of the same measurement;
- retry behavior after a temporary Garage failure;
- HTTP responses for successful, malformed, invalid, and failed event processing.
